"""Compare recorded output with and without authenticated dispatch settlement."""

import asyncio
from pathlib import Path

import enrollment_helpers
import pytest
import test_submission_review as sr
from pydantic import ValidationError as InputError
from test_worker_output_delivery import _read_request
from test_worker_thread_lifecycle_core import _prepare_runtime_recovery

from cao_control_plane import runtime_enrollment as enrollment
from cao_control_plane.database import utc_after
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import ArtifactContentReadInput, ReportInput
from cao_control_plane.notifications import render_notification

ANSWER = "9 of 10 requests succeeded, 90%."


def local_transport(mp):
    tickets = {}

    async def start(broker):
        tickets[broker.path] = broker

    async def close(broker):
        tickets.pop(broker.path, None)

    async def exchange(path, **kwargs):
        broker = tickets.pop(path)
        return broker._exchange(bytes(broker._ticket).decode())

    mp.setattr(enrollment, "_effective_socket_root", lambda *_: Path.cwd() / ".f")
    mp.setattr(enrollment.EnrollmentCapabilityBroker, "start", start)
    mp.setattr(enrollment.EnrollmentCapabilityBroker, "close", close)
    mp.setattr(enrollment.EnrollmentCapabilityBroker, "bind_runner_pid", lambda *_: None)
    mp.setattr(enrollment_helpers, "receive_enrollment_capability", exchange)


def register(service, worker, work):
    attempt = work["current_attempt"]
    common = dict(
        expected_generation=work["generation"],
        expected_goal_version=work["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"],
    )
    service.report(
        worker,
        attempt["id"],
        ReportInput(
            kind="progress",
            summary="Sample inspected",
            **common,
            progress_event="execution_started",
            evidence=[{"observation": "Read log"}],
            idempotency_key="start",
        ),
    )
    r = service.report(
        worker,
        attempt["id"],
        ReportInput(
            kind="artifact",
            summary="Retain counts",
            **common,
            artifacts=[sr._attachment("counts.txt", b"9/10")],
            idempotency_key="counts",
        ),
    )
    assert r["report_receipt"]["artifacts"][0]["verified"]
    # A synthetic invalid request, not an inference about any historical report.
    with pytest.raises(InputError):
        MCPServer(service).call_tool(
            worker,
            "cao_report",
            dict(**common, attempt_id=attempt["id"], kind="completion_claim", summary=""),
        )


def hold(service, actor, current):
    [b] = current["open_boundaries"]
    turn = service.acquire_reasoner_turn(
        actor,
        current["id"],
        boundary_id=b["id"],
        expected_generation=current["generation"],
        idempotency_key="observe",
    )
    decision = service.dispose_boundary(
        actor,
        b["id"],
        sr.BoundaryDispositionInput(
            kind="wait_system",
            reason="Check the execution record",
            resume_condition="Exact outcome is reconciled",
            expected_purpose_version=1,
            expected_generation=current["generation"],
            turn_id=turn["id"],
            lease_token=turn["lease_token"],
        ),
    )
    assert decision["kind"] == "wait_system"
    mid = service.get_work(current["id"])["system_recovery"]["message_id"]
    [item] = service.get_inbox(actor, message_id=mid)["items"]
    assert item["payload"]["disposition_id"] == decision["id"]
    text = render_notification(item, item["payload"])
    print("hold", text.splitlines()[0])
    return text


@pytest.mark.parametrize("case", ["normal", "revise", "prelaunch", "expiry", "incomplete"])
def test_transfer(system, monkeypatch, case):
    local_transport(monkeypatch)
    if case == "prelaunch":
        actor = sr._attached(system)
        _, current, b, _ = _prepare_runtime_recovery(
            system, actor, ordinal=3703, reason="runtime_unavailable", acquire_turn=False
        )
        print(b["summary"])
        assert "before launch" in b["summary"]
        assert "起動時に実行環境" in hold(system["service"], actor, current)
        return
    seen = sr._judge(monkeypatch, "revise" if case == "revise" else "ready")
    actors = []
    original = sr._task

    def task(*args, **kw):
        result = original(*args, **kw)
        actors.append(result[1])
        return result

    monkeypatch.setattr(sr, "_task", task)
    service, w, adapter, d = sr._provider(
        system,
        ["" if case == "incomplete" else ANSWER],
        contract="completion_required",
        before_output=register,
    )
    db = service.db
    actor = actors[0]
    wid = w["id"]
    aid = w["current_attempt"]["id"]
    claim = d._claim_delivery()
    source = claim["message_id"]
    rid = claim["runtime_session_id"]

    def snapshot():
        return [
            tuple(r)
            for r in db.fetchall(
                "SELECT m.kind,d.state FROM messages m LEFT JOIN message_deliveries d ON m.id=d.message_id WHERE m.work_item_id=? order by m.sequence",
                (wid,),
            )
        ]

    def committed():
        return db.fetchone(
            "SELECT COUNT(*) FROM events WHERE event_type='runtime.message_delivered' AND aggregate_id=? AND causation_id=?",
            (rid, source),
        )[0]

    def receipts():
        return [
            tuple(r)
            for r in db.fetchall(
                """SELECT o.id,o.event_kind,o.turn_status,o.content_digest FROM worker_output_receipts o JOIN worker_output_streams s ON o.stream_id=s.id WHERE s.attempt_id=? AND s.source_message_id=? AND s.runtime_session_id=? AND s.delivery_generation=? AND s.enrollment_generation=o.enrollment_generation ORDER BY o.sequence""",
                (aid, source, rid, claim["generation"]),
            )
        ]

    original_settle = d._settle_worker_delivery
    saved = []

    async def at_settlement(*args):
        saved.extend(receipts())
        assert saved[-1][1:3] == ("turn_end", "completed")
        assert snapshot() == [("assignment", "handled"), ("progress", None), ("artifact", None)]
        current = service.get_work(wid)
        delivery = current["current_attempt"]["assignment_delivery"]
        assert delivery["heartbeat_observed"] and delivery["outcome"] == "delivered"
        assert not current["open_boundaries"] and not seen and not committed()
        assert not service.reconcile_abandoned_worker_output_captures()
        assert not service.get_work(wid)["open_boundaries"]
        print(
            "saved",
            snapshot(),
            [r[1:3] for r in saved],
            "heartbeat, no claim, no settlement, no boundary",
        )
        if case in ("normal", "revise"):
            await original_settle(*args)

    monkeypatch.setattr(d, "_settle_worker_delivery", at_settlement)
    asyncio.run(d._process_delivery(claim))
    assert saved
    if case in ("expiry", "incomplete"):
        db.execute(
            "UPDATE runtime_sessions SET lease_expires_at=? WHERE id=?", (utc_after(-60), rid)
        )
        db.execute(
            "UPDATE worker_enrollments SET lease_expires_at=? WHERE runtime_session_id=?",
            (utc_after(-60), rid),
        )
        service.expire_runtime_leases()
    for _ in range(2):
        service.reconcile_completed_worker_turns()
        service.reconcile_abandoned_worker_output_captures()
    current = service.get_work(wid)
    assert not current["current_attempt"]["completion_claim"]
    assert len(adapter.deliveries) == 1 and receipts() == saved
    assert committed() == len(seen) == int(case in ("normal", "revise"))
    print("committed", committed(), "screenings", len(seen), current["state"], snapshot())
    if case == "revise":
        assert not current["open_boundaries"] and snapshot()[3:] == [("instruction", "queued")]
        return
    [b] = current["open_boundaries"]
    [notice] = db.fetchall("SELECT * FROM messages WHERE work_item_id=? AND kind='system'", (wid,))
    [item] = service.get_inbox(actor, message_id=notice["id"])["items"]
    assert item["payload"]["boundary_id"] == b["id"]
    prompt = render_notification(item, item["payload"])
    print(b["kind"], b["summary"], prompt.splitlines()[0])
    assert ANSWER not in prompt
    service.acknowledge(actor, sr.AckInput(message_ids=[notice["id"]]))
    if case != "incomplete":
        output = current["worker_outputs"][0]
        assert output["id"] == saved[0][0] and output["digest"] == saved[0][3]
        assert service.read_worker_output(actor, _read_request(w, output))["content"] == ANSWER
        print("same final read, notice acknowledged")
    if case == "normal":
        assert (
            b["kind"] == "worker_output"
            and item["payload"]["submission_review"]["verdict"] == "ready"
        )
        [art] = current["artifacts"]
        assert (
            service.read_artifact_content(
                actor,
                ArtifactContentReadInput(
                    work_item_id=wid,
                    attempt_id=aid,
                    artifact_id=art["id"],
                    expected_digest=art["digest"],
                    expected_media_type="text/plain",
                    idempotency_key="test-read",
                ),
            )["content"]
            == "9/10"
        )
        request = sr.ReviewInput(
            attempt_id=aid,
            expected_purpose_version=1,
            verdict="ok",
            summary="Retained sample shows 9/10.",
            criterion_assessments=[
                {"criterion_id": "task_1", "verdict": "met", "evidence": "Counts agree with 90%."}
            ],
            prediction_check={
                "observed": "The stored log reports nine successes in ten requests.",
                "outcome": "proxy_only",
                "verdict": "matched",
            },
            idempotency_key="review-sample",
        )
        service.review(actor, request)
        service.reconcile_completed_worker_turns()
        service.reconcile_abandoned_worker_output_captures()
        assert len(adapter.deliveries) == len(seen) == committed() == 1
        assert snapshot()[3:] == [("system", "acknowledged")]
        reread = service.get_work(wid)["current_attempt"]["completion_claim"]
        print("explicit supervisor review", reread["source"])
        assert reread["source"] == "cao_reviewed_worker_output"
        return
    assert b["kind"] == "failure" and b["recovery_action"] == "system_reconciliation"
    assert not current["current_attempt"]["assignment_delivery"]["safe_to_redeliver"]
    text = hold(service, actor, current)
    assert not any(k == "instruction" for k, _ in snapshot())
    assert "before launch" not in b["summary"] and "起動時" not in text
    assert ("回答保存済み" in text) == (case == "expiry")
    assert ("saved a final answer" in b["summary"]) == (case == "expiry")
    assert len(adapter.deliveries) == 1 and not committed() and not seen
