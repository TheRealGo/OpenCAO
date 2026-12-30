"""Exercise a registered artifact read failure inside normal provider settlement."""

import asyncio
from pathlib import Path

import enrollment_helpers
import pytest
import test_submission_review as sr
from test_worker_output_delivery import _read_request

from cao_control_plane import runtime_enrollment as enrollment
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


@pytest.mark.parametrize("case", ["fault", "clear", "oserror"])
def test_read_settlement(system, monkeypatch, case):
    local_transport(monkeypatch)
    seen = sr._judge(monkeypatch, "ready")
    actors = []
    original = sr._task

    def task(*args, **kw):
        result = original(*args, **kw)
        actors.append(result[1])
        return result

    monkeypatch.setattr(sr, "_task", task)
    service, w, adapter, d = sr._provider(
        system,
        [ANSWER],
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

        await original_settle(*args)

    monkeypatch.setattr(d, "_settle_worker_delivery", at_settlement)
    import hashlib

    from cao_control_plane import submission_review

    store = service.owner_private_artifact_preservation
    original_read = type(store).read_verified_text
    digest_expected = hashlib.sha256(b"9/10").hexdigest()
    broken = case != "clear"
    failed = []
    calls = []
    screen = submission_review.screen_tx

    def screening(*args, **kwargs):
        calls.append("entered")
        result = screen(*args, **kwargs)
        calls.append(result["verdict"])
        return result

    monkeypatch.setattr(submission_review, "screen_tx", screening)

    def read(self, *, digest):
        if broken and digest == digest_expected:
            failed.append(case)
            raise (OSError if case == "oserror" else ValueError)("synthetic-read")
        return original_read(self, digest=digest)

    monkeypatch.setattr(type(store), "read_verified_text", read)
    escaped = False
    try:
        asyncio.run(d._process_delivery(claim))
    except ValueError as exc:
        assert str(exc) == "synthetic-read"
        escaped = True

    def reviews():
        return db.fetchall("SELECT verdict FROM reviews WHERE attempt_id=?", (aid,))

    def reconcile():
        for _ in range(2):
            service.reconcile_completed_worker_turns()
            service.reconcile_abandoned_worker_output_captures()
        assert receipts() == saved and len(adapter.deliveries) == 1

    reconcile()
    current = service.get_work(wid)
    assert not reviews() and not current["current_attempt"]["completion_claim"]
    assert saved and saved[0][3] == hashlib.sha256(ANSWER.encode()).hexdigest()
    print(
        "escaped",
        escaped,
        "read failures",
        len(failed),
        "screen",
        calls,
        "inferences",
        len(seen),
        "commits",
        committed(),
        "reviews",
        len(reviews()),
        current["state"],
        snapshot(),
    )
    if escaped:
        broken = False
        reconcile()
        print(
            "read restored without redispatch",
            committed(),
            len(service.get_work(wid)["open_boundaries"]),
            snapshot(),
        )
        assert store.read_verified_text(digest=digest_expected) == "9/10"
        assert not committed() and not service.get_work(wid)["open_boundaries"]
        assert (
            not reviews()
            and not service.get_work(wid)["current_attempt"]["assignment_delivery"][
                "safe_to_redeliver"
            ]
        )
        assert not escaped, "read error escaped settlement"
    assert committed() == 1 and len(seen) == int(not broken)
    assert len(failed) == int(broken)
    [b] = current["open_boundaries"]
    [notice] = db.fetchall("SELECT * FROM messages WHERE work_item_id=? AND kind='system'", (wid,))
    [item] = service.get_inbox(actor, message_id=notice["id"])["items"]
    assert item["payload"]["boundary_id"] == b["id"]
    prompt = render_notification(item, item["payload"])
    print(b["kind"], b["summary"], prompt.splitlines()[0])
    assert ANSWER not in prompt
    service.acknowledge(actor, sr.AckInput(message_ids=[notice["id"]]))

    assert b["kind"] == "worker_output" and "synthetic-read" not in str(item)
    check = item["payload"]["submission_review"]
    assert calls == ["entered"] * (1 + len(seen)) + [check["verdict"]]
    print("notice ACK", check["verdict"], check.get("reason"))
    if broken:
        assert check["verdict"] == "escalate" and check["reason"] == "incomplete_evidence"
    else:
        assert check["verdict"] == "ready"
    output = current["worker_outputs"][0]
    assert output["id"] == saved[0][0] and output["digest"] == saved[0][3]
    assert service.read_worker_output(actor, _read_request(w, output))["content"] == ANSWER
    print("same final read, notice acknowledged")

    [art] = current["artifacts"]
    assert art["digest"] == digest_expected

    def read_art():
        return service.read_artifact_content(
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

    if broken:
        with pytest.raises(ValueError if case == "fault" else OSError):
            read_art()
        reconcile()
        assert len(failed) == 2 and not reviews() and committed() == 1
        print("supervisor read failed, preserved", len(reviews()), "reviews")
        broken = False
    assert read_art() == "9/10"
    assert service.read_worker_output(actor, _read_request(w, output))["content"] == ANSWER
    assert not reviews()
    print(
        "readable again",
        output["id"] == saved[0][0],
        "same digest",
        output["digest"] == saved[0][3],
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

    reconcile()
    assert snapshot()[3:] == [("system", "acknowledged")]
    assert committed() == len(reviews()) == 1 and reviews()[0][0] == "ok"
    assert (
        service.get_work(wid)["current_attempt"]["completion_claim"]["source"]
        == "cao_reviewed_worker_output"
    )
    assert len(calls) == 2 + len(seen) and len(seen) == int(case == "clear")
    print(
        "verified artifact, explicit review reread",
        reviews()[0][0],
        "deliveries",
        len(adapter.deliveries),
        "commits",
        committed(),
        "screen",
        calls,
        "reviews",
        len(reviews()),
        snapshot(),
    )
