"""Exercise both report paths through real work, evidence, and delivery transactions."""

import asyncio
import json

import pytest
from enrollment_helpers import EnrollmentHandshakeAdapter, EnrollmentHandshakeRegistry
from test_worker_business_purpose import (
    _connect_seeded_managed_runtime,
    _instruction,
    _purpose,
    _reported,
    _turn,
    _worker,
)
from test_worker_thread_lifecycle_core import _attached, _seed_managed_thread

from cao_control_plane.instruction_review import CodexInstructionReviewer
from cao_control_plane.models import AckInput, BoundaryDispositionInput, ReportInput, ReviewInput
from cao_control_plane.runtime import Dispatcher
from cao_control_plane.submission_review import SubmissionReview
from cao_control_plane.supervision_control import work_history_tx
from cao_control_plane.worker_output import WorkerOutputEvent


def test_review_output_limits_criteria_and_comparisons_to_each_frozen_task(monkeypatch):
    from cao_control_plane.config import Settings

    schemas = []

    async def capture(argv, root, *args, **kwargs):
        schemas.append(json.loads((root / "schema.json").read_text()))
        (root / "decision.json").write_text(json.dumps(dict(
            verdict="escalate", checks=[], repair_keys=[], impact="Inspection only.", advisory="",
        )))
        return {}

    monkeypatch.setattr("cao_control_plane.instruction_review._run_review_process", capture)
    monkeypatch.setattr("cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"])
    reviewer = CodexInstructionReviewer(Settings())
    for ids in (["task_1", "task_2"], ["task_instruction"]):
        reviewer._run("Review", {
            "contract": {"criteria": [{"id": "reliability"}]},
            "criteria": [{"id": cid, "condition": "Report a measurement."} for cid in ids],
        }, SubmissionReview)
        check = schemas[-1]["$defs"]["Check"]["properties"]
        assert set(check) == set(schemas[-1]["$defs"]["Check"]["required"])
        assert "default" not in check["zero_byte_proof"]
        assert "default" not in check["pass_only_keys"]
        assert {"requirement", "keys"} == set(schemas[-1]["$defs"]["ZeroByteProof"]["required"])
        assert check["criterion_id"]["enum"] == ids
        assert check["compare_with"]["items"]["enum"] == ids
    assert "enum" not in SubmissionReview.model_json_schema()["$defs"]["Check"]["properties"]["criterion_id"]


def _judge(monkeypatch, *answers, gap_keys=()):
    old = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return old(self, prompt, inputs, schema)
        answer = answers[len(seen)]
        seen.append(inputs)
        if answer == "unavailable":
            raise TimeoutError
        available = [*inputs["changes"], *inputs.get("current_at_findings", {})]
        for document in inputs.get("text_in_order", {}).values():
            available.extend(piece["key"] for piece in document)
        source = next(
            (
                k
                for k in available
                if k == "claim"
                or k.startswith("answer.")
                or (k.startswith("artifact.") and k.count(".") == 2)
            ),
            "claim",
        )
        return SubmissionReview(
            repair_keys=[source] if inputs["mode"] == "delta" else [],
            verdict=answer,
            impact="The evidence determines reproducibility.",
            advisory="A chart could be useful.",
            checks=[
                {
                    "criterion_id": c["id"],
                    "compare_with": [],
                    "member_keys": [], "outside_keys": [], "across_items": False,
                    "evidence_keys": [source] if answer == "ready" else list(gap_keys),
                    "basis": "The sample count is missing."
                    if answer == "revise"
                    else "The ratio and sample size are included.",
                    "status": "gap" if answer == "revise" else "met",
                }
                for c in inputs["criteria"]
            ],
        )

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    return seen


def _claim(service, worker, work, key, text, **fields):
    attempt = work["current_attempt"]
    return service.report(
        worker,
        attempt["id"],
        ReportInput(
            kind="completion_claim",
            summary=text,
            expected_generation=work["generation"],
            expected_goal_version=work["goal_version"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"],
            idempotency_key=key,
            **fields,
        ),
    )


def _task(system, connect=True, *, acceptance=None, adapter="codex-app-server",
          contract="no_artifact_expected"):
    service, cao = system["service"], _attached(system)
    ids = _seed_managed_thread(system, cao, ordinal=8101, with_purpose=False, adapter=adapter)
    _purpose(service, cao, ids)
    worker = _connect_seeded_managed_runtime(service, ids) if connect else None
    work = _instruction(
        service,
        cao,
        ids,
        "Provide the requested report." if acceptance else "Report availability of the service from the stored log.",
        acceptance=acceptance or ["Give successful requests divided by total requests and percentage."],
        completion_contract=contract,
    )
    return service, cao, ids, worker, work


def test_review_before_claim_and_idempotent_resubmission(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "ready")
    service, _, _, worker, work = _task(system)
    common = {"source": "Stored December sample."}
    for _ in range(2):
        result = _claim(
            service,
            worker,
            work,
            "incomplete",
            "Availability 90%.",
            evidence=[common, {"region": "east"}],
        )
        receipt = result["report_receipt"]
        assert result["state"] == "active" and not result["open_boundaries"]
        assert (
            receipt["kind"] == "progress"
            and "sample count" in receipt["submission_review"]["next_action"]
        )
        assert (
            service.db.fetchone(
                "SELECT 1 FROM message_deliveries WHERE message_id=?", (receipt["message_id"],)
            )
            is None
        )
    assert len(seen) == 1
    result = _claim(
        service,
        worker,
        work,
        "fixed",
        "9 successes / 10 total, 90%.",
        evidence=[common, {"region": "west"}],
    )
    assert result["state"] == "waiting_supervisor" and len(result["open_boundaries"]) == 1
    assert result["report_receipt"]["submission_review"]["advisory"]
    assert seen[0]["mode"] == "full" and seen[1]["mode"] == "delta"
    assert seen[1]["previous"]["checks"][0]["status"] == "gap"
    assert "evidence.0" not in seen[1]["changes"] and seen[1]["changes"]["evidence.1"] == {
        "region": "west"
    }
    assert seen[1]["criteria"] == seen[0]["criteria"] and seen[0]["purpose"]


@pytest.mark.parametrize("kind", ["question", "blocker", "progress"])
def test_noncompletion_bypasses_screen(system, monkeypatch, kind):
    seen = _judge(monkeypatch)
    *_, work = _reported(system, kind=kind)
    assert not seen and work["report_receipt"]["kind"] == kind


@pytest.mark.parametrize(
    "case,reason",
    [
        ("unavailable", "review_unavailable"),
        ("same", "unchanged_evidence"),
        ("cycle", "repeated_evidence"),
    ],
)
def test_no_silent_loss_or_infinite_loop(system, monkeypatch, case, reason):
    answers = {
        "unavailable": ["90%."],
        "same": ["90%.", "90%."],
        "cycle": ["90%.", "9 successes.", "90%."],
    }[case]
    seen = _judge(monkeypatch, *(["unavailable"] if case == "unavailable" else ["revise"] * 3))
    service, _, _, worker, work = _task(system)
    for n, answer in enumerate(answers):
        claim = _claim(service, worker, work, str(n), answer)
    assert len(seen) == (2 if case == "cycle" else 1)
    assert claim["report_receipt"]["submission_review"]["reason"] == reason
    assert len(claim["open_boundaries"]) == 1


@pytest.mark.parametrize("claimed", [[], ["evidence.0"], ["absent"]])
def test_rewording_without_a_repair_goes_to_cao_once(system, monkeypatch, claimed):
    seen = _judge(monkeypatch, "revise", "revise", gap_keys=("claim",))
    judge = CodexInstructionReviewer.infer

    def review(self, prompt, inputs, schema):
        result = judge(self, prompt, inputs, schema)
        if schema is SubmissionReview and inputs["mode"] == "delta":
            result.repair_keys = claimed
        return result

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    service, _, _, worker, work = _task(system)
    for n, answer in enumerate(["75%.", "Seventy-five percent."]):
        claim = _claim(service, worker, work, str(n), answer, evidence=[{"source": "stored"}])
    assert len(seen) == 2 and seen[1]["edits_at_findings"] == ["claim"]
    decision = claim["report_receipt"]["submission_review"]
    assert decision["verdict"] == "escalate" and decision["reason"] == "no_repair_evidence"
    assert claim["state"] == "waiting_supervisor" and len(claim["open_boundaries"]) == 1
    assert "next_action" not in decision


def test_actionable_omissions_continue_on_same_task_until_ready(system, monkeypatch):
    answers = [
        "December.",
        "December, nine successes.",
        "December, nine successes in ten.",
        "December, nine successes in ten (90%).",
    ]
    seen = _judge(monkeypatch, "revise", "revise", "revise", "ready")
    service, _, _, worker, work = _task(system)
    for n, answer in enumerate(answers):
        report = _claim(service, worker, work, str(n), answer)
        review = report["report_receipt"]["submission_review"]
        assert review["round"] == n + 1
        assert report["current_attempt"]["id"] == work["current_attempt"]["id"]
        if n < 3:
            assert review["verdict"] == "revise" and not report["open_boundaries"]
        else:
            assert review["verdict"] == "ready" and len(report["open_boundaries"]) == 1
    assert [call["mode"] for call in seen] == ["full", "delta", "delta", "delta"]
    assert all(call["criteria"] == seen[0]["criteria"] for call in seen)


def test_terminal_output_continues_beyond_two_corrections(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "revise", "revise", "ready")
    service, work, adapter, dispatcher = _provider(
        system, ["December.", "December, 9.", "December, 9 of 10.", "December, 9 of 10, 90%."]
    )
    for n in range(4):
        assert asyncio.run(dispatcher.run_once()) == 1
        current = service.get_work(work["id"])
        assert current["current_attempt"]["id"] == work["current_attempt"]["id"]
        assert len(current["open_boundaries"]) == int(n == 3)
    assert len(adapter.deliveries) == 4 and len({a["runtime_id"] for a in adapter.deliveries}) == 1
    assert len(seen) == 4 and current["state"] == "waiting_supervisor"


def _provider(system, answers, *, measured=False, acceptance=None, provider="codex-app-server",
              contract="no_artifact_expected", before_output=None):
    service, _, _, _, work = _task(system, connect=False, acceptance=acceptance, adapter=provider,
                                   contract=contract)

    class Adapter(EnrollmentHandshakeAdapter):
        async def dispatch(self, runtime, message):
            result = await super().dispatch(runtime, message)
            service.acknowledge(self.actors[-1], AckInput(message_ids=[message["id"]]))
            if before_output:
                before_output(service, self.actors[-1], work)
            turn = str(len(self.actors))
            thread = runtime.get("native_session_id") or "native-submission"
            answer = answers[int(turn) - 1]
            texts = [answer] if isinstance(answer, str) else answer
            for index, text in enumerate([*texts, ""]):
                kind = "message" if index < len(texts) else "turn_end"
                runtime["_worker_output_observer"](
                    WorkerOutputEvent(
                        native_thread_id=thread,
                        turn_id="turn-" + turn,
                        item_id=f"{kind}-{turn}-{index}",
                        kind=kind,
                        status="completed" if kind == "turn_end" else "running",
                        phase="final",
                        text=text,
                        token_usage=(20, 5) if measured and kind == "turn_end" else None,
                    )
                )
            return result.model_copy(
                update={
                    "native_session_id": thread,
                    "metadata": {"turn_status": "completed"},
                }
            )

    adapter = Adapter(service)
    dispatcher = Dispatcher(
        service, system["settings"], registry=EnrollmentHandshakeRegistry(adapter)
    )
    return service, work, adapter, dispatcher


def test_final_only_reaches_same_worker_then_cao(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "ready")
    service, work, adapter, dispatcher = _provider(
        system, ["90%.", "9 of 10 requests succeeded, 90%."]
    )
    assert asyncio.run(dispatcher.run_once()) == 1
    current = service.get_work(work["id"])
    assert len(seen) == 1, current["state"]
    assert not current["open_boundaries"], current["open_boundaries"]
    assert current["state"] == "active"
    assert asyncio.run(dispatcher.run_once()) == 1
    current = service.get_work(work["id"])
    assert len(seen) == 2 and seen[-1]["mode"] == "delta"
    assert current["state"] == "waiting_supervisor" and len(current["open_boundaries"]) == 1
    assert current["current_attempt"]["id"] == work["current_attempt"]["id"]
    assert len(adapter.deliveries) == 2 and len({a["runtime_id"] for a in adapter.deliveries}) == 1
    messages = service.db.fetchall(
        "SELECT payload_json FROM messages WHERE work_item_id=? AND kind='system'", (work["id"],)
    )
    assert [json.loads(m[0])["submission_review"]["verdict"] for m in messages] == ["ready"]


@pytest.mark.parametrize("repeat", [False, True])
def test_cao_can_reopen_and_teach_next_full_review(system, monkeypatch, repeat):
    from cao_control_plane.errors import ValidationError

    seen = _judge(monkeypatch, "ready", "revise", "revise", "ready", "ready", gap_keys=("claim",))
    service, cao, ids, worker, reported = _reported(system)
    attempt = reported["current_attempt"]
    assessment = (
        "Success was asserted without identifying the source of the availability measurement."
    )

    def decide(work, passed, lesson=None):
        observation = (
            "Stored availability log is identified after the missing source was corrected."
            if passed
            else assessment
        )
        return service.review(
            cao,
            ReviewInput(
                attempt_id=attempt["id"],
                expected_purpose_version=1,
                summary=observation,
                verdict="ok" if passed else "needs_work",
                criterion_assessments=[
                    {
                        "criterion_id": "task_1",
                        "verdict": "met" if passed else "unverified",
                        "evidence": observation,
                    }
                ],
                prediction_check={
                    "observed": observation,
                    "outcome": "proxy_only",
                    "verdict": "matched",
                    "lesson": lesson,
                },
                idempotency_key="after" if passed else "before",
            ),
        )

    decide(reported, False)
    turn = _turn(service, cao, reported)
    service.dispose_boundary(
        cao,
        reported["open_boundaries"][0]["id"],
        BoundaryDispositionInput(
            turn_id=turn["id"],
            lease_token=turn["lease_token"],
            kind="correct",
            expected_purpose_version=1,
            expected_generation=reported["generation"],
            reason=assessment,
            instruction="Name the stored log source.",
        ),
    )
    instruction = service.db.fetchone(
        "SELECT id FROM messages WHERE attempt_id=? AND kind='instruction'", (attempt["id"],)
    )[0]
    service.acknowledge(worker, AckInput(message_ids=[instruction]))
    service.mark_message_handled(worker, instruction, evidence="Checked the original measurement.")
    for i, text in enumerate(["Stored log only.", "Stored log, 1999 successes."]):
        pending = _claim(service, worker, reported, f"try-{i}", text)
        assert pending["report_receipt"]["submission_review"]["verdict"] == "revise"
        assert seen[-1]["cao_corrections"] == [
            {"reason": assessment, "instruction": "Name the stored log source."}
        ]
    if repeat:
        same = _claim(service, worker, reported, "repeat", text)
        assert same["report_receipt"]["submission_review"]["reason"] == "unchanged_evidence"
        assert len(seen) == 3
        return
    fixed = _claim(
        service, worker, reported, "revised", "Stored log. Measured availability was 99.95 percent."
    )
    assert seen[3]["cao_corrections"] == seen[1]["cao_corrections"]
    assert fixed["report_receipt"]["submission_review"]["lesson_due"]
    with pytest.raises(ValidationError, match="prior independent"):
        decide(fixed, True)
    lesson = {
        "primary_abstraction": "Verify availability measurement source.",
        "cue_anchors": ["availability", "service", "信頼性"],
        "value": "The percentage hid a missing source. Verify which stored log supports availability.",
    }
    accepted = decide(fixed, True, lesson)
    assert accepted["state"] != "completed"
    prediction = next(
        v for v in accepted["reviews"][-1]["evidence"] if v["kind"] == "prediction_check"
    )
    assert prediction["memory_id"] and prediction["submission_misses"] == 1
    other = _instruction(
        service,
        cao,
        ids,
        "Measure service availability from stored logs.",
        acceptance=["Cite the measurement source."],
        completion_contract="no_artifact_expected",
    )
    _claim(
        service,
        worker,
        other,
        "different-task",
        "The stored December log confirms 90% availability.",
    )
    assert seen[4]["mode"] == "full" and not seen[4]["previous"]
    assert not seen[4]["cao_corrections"]
    assert seen[4]["lessons"][0]["experience"] == lesson["value"]


def test_artifact_review_and_removal(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "ready")
    service, _, _, worker, work = _task(system)

    _claim(
        service,
        worker,
        work,
        "first",
        "Attached.",
        evidence=[{"region": "west"}],
        artifacts=[_attachment("source.txt", b"90%.")],
    )
    _claim(
        service,
        worker,
        work,
        "second",
        "Attached.",
        artifacts=[_attachment("source.txt", b"9 successes of 10, 90%.")],
    )
    assert seen[0]["changes"]["artifact.0.0"] == "90%."
    assert "reopened_evidence" not in seen[1]
    assert "claim" not in seen[1]["changes"] and "evidence.0" in seen[1]["removed"]
    assert "9 successes" in seen[1]["changes"]["artifact.0.0"]
    assert "data:text" not in json.dumps(seen)
    records = service.db.fetchall(
        "SELECT data_json FROM events WHERE event_type='submission.reviewed'"
    )
    assert len(records) == 2 and "9 successes" not in str([r[0] for r in records])


def test_rejected_correction_routes_once_without_dispatching_again(system, monkeypatch):
    from test_instruction_review import outcome

    _judge(monkeypatch, "revise")
    service, work, adapter, dispatcher = _provider(system, ["90%."])
    monkeypatch.setattr(service.instruction_reviewer, "review", lambda _: outcome("reject"))
    assert asyncio.run(dispatcher.run_once()) == 1
    current = service.get_work(work["id"])
    assert len(current["open_boundaries"]) == 1 and len(adapter.deliveries) == 1
    assert not service.db.fetchone(
        "SELECT 1 FROM messages WHERE work_item_id=? AND kind='instruction'", (work["id"],)
    )


def test_two_workers_and_shared_impact_are_kept_on_delta(system, monkeypatch):
    from conftest import business_purpose_contract
    from test_goal_graph import choice, roster, verdict
    from test_worker_thread_lifecycle_core import _seed_managed_thread

    from cao_control_plane.mcp import MCPServer

    seen = _judge(monkeypatch, "revise", "ready", gap_keys=("evidence.0",))
    service, actor, first = _worker(system)
    other = _seed_managed_thread(system, actor, ordinal=9202, with_purpose=False)
    server = MCPServer(service)

    def decide(revision, **fields):
        return server.call_tool(
            actor,
            "cao_decide_shared_goal",
            dict(goal_id="doors", expected_revision=revision, **fields),
        )

    decide(
        0,
        definition=roster(),
        allocations=[choice("roster", "today")],
        judgments=[verdict(k) for k in ("roster", "backup", "east", "west")],
    )
    for i, (ids, node) in enumerate([(first, "roster"), (other, "east")]):
        contract = business_purpose_contract()
        contract["criteria"][0]["condition"] = node + " supports admission"
        server.call_tool(
            actor,
            "cao_set_worker_purpose",
            dict(
                worker_thread_id=ids["thread_id"],
                purpose="Maintain " + node,
                contract=contract,
                reason="Use the shared roster for admission.",
                idempotency_key="scope" + str(i),
                shared_goal=dict(
                    goal_id="doors",
                    expected_revision=i + 1,
                    links=[
                        dict(
                            node=node,
                            criterion_id="reliability",
                            role="produce" if not i else "verify",
                        )
                    ],
                ),
            ),
        )
    worker = _connect_seeded_managed_runtime(service, first)
    work = _instruction(
        service,
        actor,
        first,
        "Check admission against the roster.",
        prediction="Both entrances can admit visitors.",
        completion_contract="no_artifact_expected",
    )
    _claim(service, worker, work, "early", "The roster was tested.", evidence=[{"site": "east"}])
    decide(3, judgments=[verdict("roster", "unmet")])
    _claim(
        service,
        worker,
        work,
        "late",
        "East depends on the broken roster. West has a backup.",
        evidence=[{"site": "east"}],
    )
    assert seen[-1]["current_at_findings"] == {"evidence.0": {"site": "east"}}
    assert "evidence.0" not in seen[-1]["changes"]
    current = seen[-1]["changes"]["shared"]
    assert seen[-1]["mode"] == "delta" and current["assigned_goals"][0]["revision"] == 3
    graph = current["shared_goals"][0]
    assert graph["revision"] == 4 and "east" in graph["impact"]["roster"]
    assert {b["node"] for b in graph["affected_bindings"]} == {"east"}


def test_structured_claim_through_worker_mcp(system, monkeypatch):
    from test_report_first_supervision import _report

    from cao_control_plane.mcp import MCPServer

    seen = _judge(monkeypatch, "revise", "ready")
    service, cao, _, worker, work = _task(system)
    server = MCPServer(service)
    attempt = work["current_attempt"]
    for n, text in enumerate(("90%.", "9 / 10 = 90%.")):
        result = server.call_tool(
            worker,
            "cao_report",
            dict(
                attempt_id=attempt["id"],
                kind="completion_claim",
                summary=text,
                expected_goal_version=work["goal_version"],
                expected_generation=work["generation"],
                expected_goal_packet_digest=attempt["goal_packet_digest"],
                expected_task_packet_digest=attempt["task_packet_digest"],
                decision_report=_report(outcome=text).model_dump(mode="json"),
                idempotency_key=str(n),
            ),
        )
        assert result["report_receipt"]["submission_review"]["verdict"] == (
            "ready" if n else "revise"
        )
    assert len(seen) == 2 and "decision_report.verification.0" not in seen[1]["changes"]
    notice = server.call_tool(
        cao, "cao_get_inbox", {"message_id": result["report_receipt"]["message_id"]}
    )
    assert notice["items"][0]["payload"]["submission_review"]["round"] == 2


def _attachment(name, data):
    import base64
    import hashlib

    return {
        "name": name,
        "media_type": "text/plain",
        "digest": hashlib.sha256(data).hexdigest(),
        "uri": "data:text/plain;base64," + base64.b64encode(data).decode(),
    }


def test_review_reads_complete_verified_files_and_only_modified_tail(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "ready")
    service, _, _, worker, work = _task(system)
    first = "集計結果の確認。\n" * 3100
    second = "根拠を確認。\n" * 2450
    for n, tail in enumerate(["9 successes", "9 successes of 10, 90%"]):
        report = _claim(
            service,
            worker,
            work,
            str(n),
            "Attached.",
            artifacts=[
                _attachment("a.txt", (first + tail).encode()),
                _attachment("b.txt", second.encode()),
            ],
        )
        assert report["report_receipt"]["submission_review"]["verdict"] == ("revise", "ready")[n]
    for i, expected in enumerate([first + "9 successes", second]):
        assert (
            "".join(
                value
                for key, value in seen[0]["changes"].items()
                if key.startswith(f"artifact.{i}.")
            )
            == expected
        )
    assert seen[1]["file_context"]["artifact.0"]["name"] == "a.txt"
    assert not seen[1]["changes"] and list(seen[1]["text_in_order"]) == ["artifact.0"]
    tail, = seen[1]["text_in_order"]["artifact.0"]
    assert tail["source"] == "changes" and tail["key"] == f"artifact.0.{len(first) // 1200}"
    assert tail["text"].endswith("9 successes of 10, 90%")


def test_review_sees_end_of_long_provider_final(system, monkeypatch):
    seen = _judge(monkeypatch, "ready")
    answer = "ログの確認済み。\n" * 3000 + "Last observation: 9 / 10, 90%."
    service, work, _, dispatcher = _provider(system, [answer])
    assert asyncio.run(dispatcher.run_once()) == 1
    assert (
        "".join(text for key, text in seen[0]["changes"].items() if key.startswith("answer.0."))
        == answer
    )
    assert len(service.get_work(work["id"])["open_boundaries"]) == 1


@pytest.mark.parametrize(
    "data", [b"\xff", b"x" * (1024 * 1024 + 1)], ids=["binary", "outside_archive_read_limit"]
)
def test_unreadable_artifact_goes_to_cao(system, monkeypatch, data, tmp_path):
    import hashlib

    path = tmp_path / "log.txt"
    path.write_bytes(data)
    artifact = {
        "name": path.name,
        "media_type": "text/plain",
        "uri": path.as_uri(),
        "digest": hashlib.sha256(data).hexdigest(),
    }
    _judge(monkeypatch)
    service, _, _, worker, work = _task(system)
    claim = _claim(service, worker, work, "text", "Attached file.", artifacts=[artifact])
    assert len(claim["open_boundaries"]) == 1
    assert claim["report_receipt"]["submission_review"]["reason"] == "incomplete_evidence"


def test_cao_receives_no_correction_when_review_loses_scope(system, monkeypatch):
    service, _, _, worker, work = _task(system)
    previous = CodexInstructionReviewer.infer

    def inspect(self, prompt, inputs, schema):
        assert schema is SubmissionReview
        # Write on a second connection while the review is in flight.
        service.db.execute("UPDATE work_items SET state='canceled' WHERE id=?", (work["id"],))
        return previous(self, prompt, inputs, schema)

    from cao_control_plane.errors import ConflictError

    monkeypatch.setattr(CodexInstructionReviewer, "infer", inspect)
    with pytest.raises(ConflictError):
        _claim(service, worker, work, "stale", "90%.")
    assert (
        service.db.fetchone("SELECT state FROM work_items WHERE id=?", (work["id"],))[0]
        == "canceled"
    )
    assert not service.db.fetchone("SELECT 1 FROM events WHERE event_type='submission.reviewed'")


def test_unsettled_effect_is_not_repeated(system, monkeypatch):
    _judge(monkeypatch, "revise")
    service, _, _, worker, work = _task(system)
    service.db.execute(
        """INSERT INTO effect_operations(id,principal_id,kind,target,action,status,created_at,updated_at)
           VALUES('effect-1',?,'external','destination','publish','unknown',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)""",
        (worker["id"],),
    )
    claim = _claim(service, worker, work, "unsettled", "The outcome is unclear.")
    check = claim["report_receipt"]["submission_review"]
    assert check["reason"] == "effect_outcome_unsettled" and "next_action" not in check
    assert len(claim["open_boundaries"]) == 1
    assert (
        service.db.fetchone("SELECT status FROM effect_operations WHERE id='effect-1'")[0]
        == "unknown"
    )


def test_screen_cannot_clear_missing_required_delivery(system, monkeypatch):
    _judge(monkeypatch, "ready")
    *_, work = _reported(system, completion_contract="completion_required")
    screening = work["report_receipt"]["submission_review"]
    assert screening["verdict"] == "escalate" and screening["reason"] == "delivery_missing"


@pytest.mark.parametrize("key", ["shared", "artifact.0", "evidence.0"])
def test_cannot_clear_a_condition_with_a_goal_filename_or_removed_evidence(
    system, monkeypatch, key
):
    seen = _judge(monkeypatch, "revise", "ready")
    original = CodexInstructionReviewer.infer

    def review(self, prompt, inputs, schema):
        result = original(self, prompt, inputs, schema)
        if schema is SubmissionReview and result.verdict == "ready":
            result.checks[0].evidence_keys = [key]
        return result

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    service, _, _, worker, work = _task(system)
    attachment = _attachment("report.txt", b"90%.")
    _claim(
        service,
        worker,
        work,
        "first",
        "Partial.",
        evidence=[{"counts": "not recorded"}],
        artifacts=[attachment],
    )
    claim = _claim(service, worker, work, "second", "Done.", artifacts=[attachment])
    assert "evidence.0" in seen[-1]["removed"]
    assert claim["report_receipt"]["submission_review"]["reason"] == "unsubstantiated_check"
    assert len(claim["open_boundaries"]) == 1


@pytest.mark.parametrize("revision", ["unchanged", "repaired", "removed"])
def test_recheck_finding_and_other_edits_without_clean_material(system, monkeypatch, revision):
    service, cao, ids = _worker(system)
    _purpose(service, cao, ids)
    worker = _connect_seeded_managed_runtime(service, ids)
    work = _instruction(
        service,
        cao,
        ids,
        "Document availability in the supplied log.",
        acceptance=[
            "Provide request counts.",
            "Show the success rate.",
            "Identify the stored sample.",
        ],
        completion_contract="no_artifact_expected",
    )
    original = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        if len(seen) == 1:
            checks = [
                ("gap", "Counts missing from appendix.", ["evidence.2"]),
                ("met", "Rate is shown.", ["evidence.1"]),
                ("met", "Source already checked.", ["evidence.0"]),
            ]
        else:
            checks = [
                ("met", "Counts supplied.", ["evidence.2"])
                if revision == "repaired"
                else ("gap", "Counts still missing.", []),
                ("gap", "The change to the rate conflicts with the log.", ["evidence.1"]),
            ]
        return SubmissionReview(
            repair_keys=["evidence.2"] if revision == "repaired" and len(seen) > 1 else [],
            verdict="revise",
            advisory="",
            impact="Check the rate as well.",
            checks=[
                dict(
                    criterion_id=inputs["criteria"][i]["id"],
                    status=status,
                    basis=basis,
                    evidence_keys=keys, member_keys=[], outside_keys=[], across_items=False, compare_with=[],
                )
                for i, (status, basis, keys) in enumerate(checks)
            ],
        )

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    clean = {"log": "A retained, unchanged sample."}
    old = {"counts": "omitted"}
    extra = {"rate": "4%"}
    _claim(
        service, worker, work, "initial", "See evidence.", evidence=[clean, {"rate": "90%"}, old]
    )
    current = {"counts": "9 of 10"} if revision == "repaired" else old
    second = _claim(
        service,
        worker,
        work,
        "second",
        "See evidence.",
        evidence=[clean, extra] + ([] if revision == "removed" else [current]),
    )
    follow = seen[1]
    assert [c["basis"] for c in follow["previous"]["checks"]] == ["Counts missing from appendix."]
    assert follow["current_at_findings"] == {
        "evidence.2": None if revision == "removed" else current
    }
    assert follow["changes"] == {"evidence.1": extra}
    assert follow["carried"] == [seen[0]["criteria"][2]["id"]]
    assert "A retained, unchanged sample." not in json.dumps(follow)
    assert "Source already checked." not in json.dumps(follow)
    review = second["report_receipt"]["submission_review"]
    assert review["checks"][2]["basis"] == "Source already checked."
    assert follow["edits_at_findings"] == ([] if revision == "unchanged" else ["evidence.2"])
    if revision == "repaired":
        assert "change to the rate" in review["next_action"]
    else:
        assert review["reason"] == "no_repair_evidence"
        assert "change to the rate" in review["checks"][1]["basis"]


def test_citation_tracks_inserted_file_and_deletion(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "revise", "ready", gap_keys=("artifact.0.0",))
    s, _, _, w, work = _task(system)
    appendix = _attachment("appendix.txt", b"Sample source A.")
    for i, files in enumerate([
        [_attachment("report.txt", b"9 / 1 = 90%")],
        [_attachment("report.txt", b"9 / 10 = 90%"), appendix],
        [appendix],
    ]):
        _claim(s, w, work, str(i), "Attached.", artifacts=files)
        if i == 1:
            assert seen[i]["current_at_findings"] == {"artifact.0.0": "9 / 10 = 90%"}
            assert seen[i]["changes"]["artifact.1.0"] == "Sample source A."
            assert seen[i]["file_context"]["artifact.0"]["name"] == "report.txt"
    assert seen[2]["current_at_findings"] == {"artifact.0.0": None}
    assert not seen[2]["changes"]


def test_long_insertions_do_not_resend_unchanged_body(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "revise", "ready", gap_keys=("artifact.0.0",))
    s, _, _, w, work = _task(system)
    rows = "".join(f"Row {i:05d}: 10 successes of 10 requests.\n" for i in range(1800))
    for i, label in enumerate(["9 / 1 = 90%", "9 / 10 = 90%", "9 / 100 = 9%"]):
        text = label + "\n" + rows
        if i == 2:
            text = text.replace("Row 01750:", "Amended row 01750:")
        _claim(s, w, work, str(i), "Attached.", artifacts=[_attachment("report.txt", text.encode())])
        if i:
            pieces = seen[i]["text_in_order"]["artifact.0"]
            assert pieces[0]["key"] == "artifact.0.0" and pieces[0]["source"] == "current_at_findings"
            cited = pieces[0]["text"]
            other = "".join(p["text"] for p in pieces if p["source"] == "changes")
            assert cited.startswith(label)
            assert "Row 00900:" not in json.dumps(seen[i])
            assert len(cited + other) < 4000
            assert ("Amended row 01750:" in other) == (i == 2)


def test_structured_insertion_retains_original_finding(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "ready", gap_keys=("evidence.0",))
    s, _, _, w, work = _task(system)
    _claim(s, w, work, "first", "Results.", evidence=[{"monday": "85%"}, {"tuesday": "70%"}])
    _claim(s, w, work, "second", "Results.",
           evidence=[{"sunday": "90%"}, {"monday": "60%"}, {"tuesday": "70%"}])
    assert seen[1]["current_at_findings"] == {"evidence.0": {"monday": "60%"}}
    assert list(seen[1]["changes"].values()) == [{"sunday": "90%"}]


def test_submission_usage_counts_real_calls_once_per_work(system, monkeypatch):
    from cao_control_plane.mcp import MCPServer

    seen = _judge(monkeypatch, "revise", "revise", "ready")
    judge = CodexInstructionReviewer.infer

    def measured(self, prompt, inputs, schema):
        result = judge(self, prompt, inputs, schema)
        if schema is SubmissionReview:
            self.usage = {"input_tokens": 90, "cached_input_tokens": 40, "output_tokens": 10,
                          "reasoning_output_tokens": 3, "private": "do not expose"}
        return result

    monkeypatch.setattr(CodexInstructionReviewer, "infer", measured)
    s, c, ids, w, task = _task(system)
    for key, text in [("first", "90%"), ("first", "90%"), ("second", "9 successes"), ("third", "90%")]:
        _claim(s, w, task, key, text)
    assert len(seen) == 2
    other = _instruction(s, c, ids, "Verify a different log.", completion_contract="no_artifact_expected")
    _claim(s, w, other, "fourth", "9 / 10 = 90%")
    data = MCPServer(s).call_tool(c, "cao_read_work_history", {"work_item_id": task["id"]})
    assert data["work_usage"]["worker"]["unmeasured"] == 1
    usage = data["independent_review_usage"]
    assert usage["submission"] == {
        "calls": 2, "unmeasured": 0, "input_tokens": 180, "output_tokens": 20, "total_tokens": 200
    }
    assert usage["combined"]["total_tokens"] == 200 + usage["instruction"]["total_tokens"]
    assert "private" not in str(usage)


def test_missing_token_measurement_is_visible_even_when_correction_rejected(system, monkeypatch):
    from test_instruction_review import outcome

    _judge(monkeypatch, "revise")
    service, work, adapter, dispatcher = _provider(system, ["90%."])
    monkeypatch.setattr(service.instruction_reviewer, "review", lambda _: outcome("reject"))
    assert asyncio.run(dispatcher.run_once()) == 1
    assert len(adapter.deliveries) == 1
    with service.db.connection_scope() as db:
        data = work_history_tx(db, work["id"], before_sequence=None, limit=10)
    usage = data["independent_review_usage"]
    assert usage["submission"]["calls"] == usage["submission"]["unmeasured"] == 1
    assert usage["combined"]["unmeasured"] >= 1


def test_repeated_submission_tracks_content_across_replaced_attachments(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "revise", "revise")
    s, _, _, w, work = _task(system)
    original = _attachment("report.txt", b"90%")
    other = _attachment("correction.txt", b"9 successes.")
    for i, file in enumerate([original, other, original]):
        receipt = _claim(s, w, work, str(i), "Attached.", artifacts=[file])
    assert len(seen) == 2
    assert receipt["report_receipt"]["submission_review"]["reason"] == "repeated_evidence"


def test_missing_previous_archive_requires_full_check(system, monkeypatch):
    from cao_control_plane import submission_review

    seen = _judge(monkeypatch, "revise", "ready", gap_keys=("artifact.0.0",))
    s, _, _, w, work = _task(system)
    _claim(s, w, work, "initial", "Attached.", artifacts=[_attachment("report.txt", b"90%")])
    read = submission_review._read

    def without_previous(service, digest):
        value = read(service, digest)
        return None if value == "90%" else value

    monkeypatch.setattr(submission_review, "_read", without_previous)
    revised = _attachment("report.txt", b"9 / 10 = 90%")
    _claim(s, w, work, "revised", "Attached.", artifacts=[revised])
    assert seen[1]["mode"] == "full"
    assert seen[1]["changes"]["artifact.0.0"] == "9 / 10 = 90%"


def test_multi_answer_insertion_preserves_finding(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "ready", gap_keys=("answer.0.0",))
    _, _, _, dispatcher = _provider(
        system, [["9 of 10.", "90%."], ["Stored log.", "9 of 10.", "90%."]]
    )
    for _ in range(2):
        assert asyncio.run(dispatcher.run_once()) == 1
    assert seen[1]["current_at_findings"] == {"answer.0.0": "9 of 10."}
    assert seen[1]["changes"] == {"answer.2.0": "Stored log."}


def test_order_only_repair_and_return_to_rejected_order(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "revise", gap_keys=("evidence.0", "evidence.1"))
    judge = CodexInstructionReviewer.infer

    def partial(self, prompt, inputs, schema):
        result = judge(self, prompt, inputs, schema)
        if schema is SubmissionReview and inputs["mode"] == "delta":
            result.repair_keys = ["evidence.1"]
        return result

    monkeypatch.setattr(CodexInstructionReviewer, "infer", partial)
    service, _, _, worker, work = _task(system)
    original = [{"step": "Calculate."}, {"step": "Validate."}]
    for i, rows in enumerate([original, original[::-1], original]):
        result = _claim(service, worker, work, str(i), "Steps.", evidence=rows)
        review = result["report_receipt"]["submission_review"]
        if i == 1:
            assert review["verdict"] == "revise"
            assert seen[1]["order"]["evidence"] == ["evidence.1", "evidence.0"]
            assert seen[1]["edits_at_findings"] == ["evidence.0", "evidence.1"]
    assert review["reason"] == "repeated_evidence" and len(seen) == 2


def test_unrequested_permutation_reopens_only_affected_checks(system, monkeypatch):
    s, cao, ids = _worker(system)
    _purpose(s, cao, ids)
    w = _connect_seeded_managed_runtime(s, ids)
    task = _instruction(
        s, cao, ids, "Supply ordered steps, source and historical rate.",
        acceptance=["Validate before calculating.", "Identify source.", "Correct rate."],
        completion_contract="no_artifact_expected",
    )
    stub = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return stub(self, prompt, inputs, schema)
        seen.append(inputs)
        first = inputs["mode"] == "full"
        return SubmissionReview(
            verdict="revise",
            repair_keys=[] if first else ["evidence.3"],
            impact="Order determines correctness.", advisory="",
            checks=[dict(criterion_id=inputs["criteria"][i]["id"],
                         status="gap" if i == (2 if first else 0) else "met",
                         basis="Compare the returned rows.", evidence_keys=keys, member_keys=[], outside_keys=[], across_items=False, compare_with=[])
                    for i, keys in enumerate([["evidence.0", "evidence.1"], ["evidence.2"], ["evidence.3"]])
                    if first or i != 1],
        )

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    rows = [{"step": "Validate."}, {"step": "Calculate."}]
    for n, steps in enumerate([rows, rows[::-1]]):
        result = _claim(s, w, task, str(n), "Results.", evidence=[*steps,
            {"source": "Unchanged log ID."}, {"rate": ["9/10=70%", "9/10=90%"][n]},
        ])
    assert seen[1]["carried"] == [seen[1]["criteria"][1]["id"]]
    assert "Unchanged log ID." not in json.dumps(seen[1])
    assert seen[1]["changes"]["evidence.1"] == rows[1]
    assert seen[1]["order"]["evidence"][:2] == ["evidence.1", "evidence.0"]
    assert result["report_receipt"]["submission_review"]["verdict"] == "revise"


def test_answer_permutation_is_visible_with_original_citations(system, monkeypatch):
    seen = _judge(monkeypatch, "revise", "ready", gap_keys=("answer.0.0", "answer.1.0"))
    _, _, _, dispatcher = _provider(system, [["Compute.", "Validate."], ["Validate.", "Compute."]])
    for _ in range(2):
        assert asyncio.run(dispatcher.run_once()) == 1
    assert len(seen) == 2
    assert seen[1]["order"]["answer"] == ["answer.1", "answer.0"]
    assert seen[1]["current_at_findings"]["answer.0.0"] == "Compute."


def test_work_usage_links_exact_turns_and_counts_retries_once(system, monkeypatch, tmp_path):
    from uuid import uuid4

    _judge(monkeypatch, "revise", "ready")
    s, task, _, dispatcher = _provider(system, ["90%", "9/10 = 90%"], measured=True)
    for _ in range(2):
        assert asyncio.run(dispatcher.run_once()) == 1
    thread = str(uuid4())
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    path = tmp_path / "sessions/2026/01/01" / f"rollout-test-{thread}.jsonl"
    path.parent.mkdir(parents=True)
    work = task["id"]
    attempt = task["current_attempt"]["id"]
    with s.db.transaction() as db:
        db.execute(
            """UPDATE cao_session_attachments SET native_thread_id=? WHERE id=(
                 SELECT supervisor_attachment_id FROM work_items WHERE id=?)""", (thread, work)
        )

    def history():
        from cao_control_plane.mcp import _work_history_projection

        with s.db.connection_scope() as db:
            result = work_history_tx(db, work, before_sequence=None, limit=1)
        return _work_history_projection(result)

    before = history()["work_usage"]
    assert before["worker"] == dict(calls=2, unmeasured=0, input_tokens=40, output_tokens=10, total_tokens=50)
    assert before["cao"]["unmeasured"] == 1

    def event(turn, kind, **fields):
        return json.dumps(dict(type="event_msg", payload=dict(
            type=kind, turn_id=turn, thread_id=thread, **fields
        )))

    def call(turn, tool, args, **result):
        return event(turn, "item_completed", item=dict(
            type="McpToolCall", tool=tool, status="completed", arguments=args,
            server="cao_control_plane", result=dict(structuredContent=result),
        ))

    def cost(turn, amount):
        return json.dumps(dict(type="token_usage_record", payload=dict(
            turn_id=turn, thread_id=thread, turn_token_usage=dict(
                input_tokens=amount, output_tokens=10, cached_input_tokens=5, extra="private"
            ),
        )))

    path.write_text("\n".join([
        call("a", "cao_instruct_worker_thread", {}, task={"work_item_id": work}),
        cost("a", 10), cost("a", 90), event("a", "task_complete"),
        call("b", "cao_review", {"attempt_id": attempt}),
        call("b", "cao_get_work", {"work_item_id": work}),
        call("b", "cao_instruct_worker_thread", {}, task={"work_item_id": "another"}),
        cost("b", 50), event("b", "task_complete"),
        call("c", "cao_read_work_history", {"work_item_id": work}),
        call("c", "cao_review", {"summary": work}),
        call("c", "cao_get_work", {"work_item_id": work}).replace(thread, str(uuid4())),
        cost("c", 500), event("c", "task_complete"),
        call("d", "cao_review", {"attempt_id": attempt}), cost("d", 80),
    ]) + "\n")
    result = history()
    measured = result["work_usage"]
    assert measured["cao"]["calls"] == 2
    assert measured["cao"]["unmeasured"] == 1
    assert measured["cao"]["total_tokens"] == 100
    assert measured["cao_shared"]["total_tokens"] == 60
    independent = result["independent_review_usage"]["combined"]["total_tokens"]
    assert measured["combined"]["total_tokens"] == 150 + independent
    assert measured["including_shared"]["total_tokens"] == 210 + independent
    assert "private" not in str(measured) and thread not in str(measured)
    with path.open("a") as out:
        print(event("d", "task_complete"), file=out)
    assert history()["work_usage"]["cao"]["total_tokens"] == 190
    path.write_text('{"type":"token_usage_record",')
    assert history()["work_usage"]["cao"]["unmeasured"] == 1


def test_usage_links_next_instruction_and_ends_at_acceptance_turn(tmp_path):
    from cao_control_plane.work_usage import _supervisor_turns

    def decision(turn, work, receipt, next_key=None):
        args = {"work_item_id": work}
        if next_key:
            args["next_action"] = {"next_instruction": {"idempotency_key": next_key}}
        item = dict(type="McpToolCall", server="cao_control_plane", tool="cao_dispose_boundary",
                    arguments=args, result={"structuredContent": {"id": receipt}}, status="completed")
        return [
            dict(type="event_msg", payload=dict(thread_id="native", turn_id=turn,
                                                type="item_completed", item=item)),
            dict(type="token_usage_record", payload=dict(thread_id="native", turn_id=turn,
                                                         turn_token_usage=dict(input_tokens=40, output_tokens=5))),
            dict(type="event_msg", payload=dict(turn_id=turn, type="task_complete")),
        ]

    path = tmp_path / "native.jsonl"
    path.write_text("\n".join(json.dumps(r) for r in [
        *decision("first", "old", "old-receipt", "issued"),
        *decision("accept", "next", "receipt"),
        *decision("later", "next", "other"),
    ]))
    exclusive, shared = _supervisor_turns(path, "native", "next", {}, {"issued": "next"}, "receipt")
    assert exclusive["calls"] == shared["calls"] == 1
    assert exclusive["total_tokens"] == shared["total_tokens"] == 45
    assert exclusive["unmeasured"] == shared["unmeasured"] == 0


def test_comparison_survives_partial_corrections_without_unrelated_evidence(system, monkeypatch):
    s, cao, ids = _worker(system)
    _purpose(s, cao, ids)
    worker = _connect_seeded_managed_runtime(s, ids)
    task = _instruction(
        s, cao, ids, "Report service metrics for one sample.",
        acceptance=["Report availability and sample ID.", "Report latency for that same sample.",
                    "State the independent escalation contact."],
        completion_contract="no_artifact_expected",
    )
    original = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        first = inputs["mode"] == "full"
        rows = {**inputs["changes"], **inputs.get("current_at_findings", {}),
                **inputs.get("reopened_evidence", {})}
        if not first:
            assert inputs["carried"] == ["task_3"]
            assert "Independent contact" not in json.dumps(inputs)
            assert inputs["previous"]["comparisons"]["task_2"] == ["task_1"]
        matches = rows["evidence.0"]["sample"] == rows["evidence.1"]["sample"]
        return SubmissionReview(
            verdict="ready" if matches else "revise",
            repair_keys=[] if first else ["evidence.1"],
            impact="The samples must match.", advisory="",
            checks=[
                dict(criterion_id=f"task_{i + 1}", evidence_keys=[f"evidence.{i}"],
                     # Only the initial reviewer recorded the connection, on one side.
                     member_keys=[], outside_keys=[], across_items=False, compare_with=["task_1"] if first and i == 1 else [],
                     status="gap" if i == 1 and not matches else "met",
                     basis="The latency sample is missing or different." if i == 1 and not matches
                     else "Observation checked.")
                for i in range(3 if first else 2)
            ],
        )

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    for n, sample in enumerate(["missing", "other", "original"]):
        result = _claim(s, worker, task, str(n), "Measurements.", evidence=[
            {"sample": "original", "availability": "90%"},
            {"sample": sample, "latency": "82 ms"},
            {"contact": "Independent contact"},
        ])
        assert result["report_receipt"]["submission_review"]["verdict"] == (
            "ready" if n == 2 else "revise"
        )
    assert len(seen) == 3


@pytest.mark.parametrize("changed", ["a", "c"])
def test_comparison_reopens_both_directions_and_chains(changed):
    from cao_control_plane.submission_review import _comparisons, _scope_delta

    checks = [dict(criterion_id=k, status="met", evidence_keys=[k], compare_with=related)
              for k, related in [("a", ["b"]), ("b", ["c"]), ("c", []), ("d", [])]]
    inputs = {"changes": {changed: "new"}, "removed": []}
    units = {k: "proof-" + k for k in "abcd"}
    carried = _scope_delta(inputs, checks, units, set(), _comparisons(checks), False)
    assert set(carried) == {"d"}
    assert set(inputs["reopened_evidence"]) == set("abc") - {changed}
    assert inputs["changes"] == {changed: "new"}


@pytest.mark.parametrize("missing", ["compare_with", "across_items", "member_keys", "outside_keys"])
def test_legacy_check_gets_full_evidence_on_next_edit(system, monkeypatch, missing):
    from cao_control_plane import submission_review

    seen = _judge(monkeypatch, "revise", "ready", gap_keys=("evidence.1",))
    s, _, _, w, task = _task(system)
    _claim(s, w, task, "initial", "Metrics.", evidence=[{"source": "first"}, {"rate": "pending"}])
    previous = submission_review._previous

    def legacy(db, work):
        data = previous(db, work)
        for check in data["review"]["checks"]:
            check.pop(missing)
        return data

    monkeypatch.setattr(submission_review, "_previous", legacy)
    _claim(s, w, task, "revision", "Metrics.", evidence=[{"source": "first"}, {"rate": "90%"}])
    assert seen[1]["mode"] == "full"
    assert seen[1]["changes"]["evidence.0"] == {"source": "first"}
    assert seen[1]["previous"]["checks"][0]["status"] == "gap"


def test_new_comparison_cannot_clear_a_hidden_reference():
    from cao_control_plane.submission_review import _checked

    result = SubmissionReview(
        verdict="ready", repair_keys=["claim"], impact="Compare samples.", advisory="",
        checks=[dict(criterion_id="a", status="met", basis="Claim reported.",
                     evidence_keys=["claim"], member_keys=[], outside_keys=[], across_items=False, compare_with=["b"])],
    )
    review = _checked(result, [{"id": "a"}, {"id": "b"}], {"claim": "New sample."},
                      {"b": {"criterion_id": "b", "status": "met"}}, {}, visible={"claim"})
    assert review["verdict"] == "escalate"


@pytest.mark.parametrize("group", ["artifact.0", "answer.0"])
@pytest.mark.parametrize("position", [1, 2])
def test_reviewer_sees_where_text_was_inserted(system, monkeypatch, group, position):
    from cao_control_plane.submission_review import _BLOCK

    def section(title):
        return title.ljust(_BLOCK - 1, ".") + "\n"

    original = [section(name) for name in ("Prepare", "Publish", "Archive")]
    revised = original.copy()
    revised.insert(position, section("Validate"))
    documents = ["".join(parts) for parts in (original, revised)]
    keys = [f"{group}.{i}" for i in range(3)]
    seen = _judge(monkeypatch, "revise", "ready", gap_keys=keys)
    if group == "answer.0":
        _, _, _, dispatcher = _provider(system, documents)
        for _ in documents:
            assert asyncio.run(dispatcher.run_once()) == 1
    else:
        s, _, _, worker, work = _task(system)
        for i, text in enumerate(documents):
            _claim(s, worker, work, str(i), "Checklist attached.",
                   artifacts=[_attachment("checklist.txt", text.encode())])

    first, delta = seen
    assert [entry["key"] for entry in first["order"][group]] == delta["previous"]["order"][group] == keys
    pieces = delta["text_in_order"][group]
    assert not delta["changes"] and not delta["current_at_findings"]
    assert [p["key"] for p in pieces] == [entry["key"] for entry in delta["order"][group]]
    assert [entry["starts_with"] for entry in delta["order"][group]] == [text[:64] for text in revised]
    assert [p["position"] for p in pieces] == [1, 2, 3, 4]
    assert [p["text"] for p in pieces] == revised
    assert [p["key"] for p in pieces if p["source"] == "changes"] == [f"{group}.3"]
    assert [p["key"] for p in pieces if p["source"] == "current_at_findings"] == keys


def test_lesson_review_receives_every_cao_return_in_order(system, monkeypatch):
    from cao_control_plane.futura import Forecast

    fields = ["sample size", "time range", "exclusions", "site"]
    seen = _judge(monkeypatch, *(["ready"] * (len(fields) + 1)))
    judge = CodexInstructionReviewer.infer
    misses = []

    def capture(self, prompt, inputs, schema):
        if schema is Forecast:
            misses.extend(inputs.get("missed_checks", []))
        return judge(self, prompt, inputs, schema)

    monkeypatch.setattr(CodexInstructionReviewer, "infer", capture)
    s, cao, _, worker, work = _reported(system)
    attempt = work["current_attempt"]["id"]

    def decide(key, observation, lesson=None):
        return s.review(cao, ReviewInput(
            attempt_id=attempt, expected_purpose_version=1, summary=observation,
            verdict="ok" if lesson else "needs_work",
            criterion_assessments=[{"criterion_id": "task_1", "evidence": observation,
                                    "verdict": "met" if lesson else "unverified"}],
            prediction_check={"observed": observation, "outcome": "proxy_only",
                              "verdict": "matched", "lesson": lesson},
            idempotency_key=key,
        ))

    answer = "Availability 90%."
    for name, detail in zip(fields, ["9 of 10.", "Friday.", "No exclusions.", "Site A."], strict=True):
        reason = f"Missing {name} for this measurement."
        decide(name, reason)
        boundary = work["open_boundaries"][0]["id"]
        turn = s.acquire_reasoner_turn(
            cao, work["id"], boundary_id=boundary, expected_generation=work["generation"],
            idempotency_key=f"turn-{name}",
        )
        s.dispose_boundary(cao, boundary, BoundaryDispositionInput(
            turn_id=turn["id"], lease_token=turn["lease_token"], kind="correct",
            expected_purpose_version=1, expected_generation=work["generation"],
            reason=reason, instruction=f"Include the {name} in the report.",
        ))
        message = s.db.fetchone(
            "SELECT id FROM messages WHERE attempt_id=? AND kind='instruction' ORDER BY sequence DESC LIMIT 1",
            (attempt,),
        )[0]
        s.acknowledge(worker, AckInput(message_ids=[message]))
        s.mark_message_handled(worker, message, evidence="Checked the stored sample.")
        answer += " " + detail
        work = _claim(s, worker, work, name, answer)

    accepted = decide("final", answer, {
        "primary_abstraction": "Verify availability measurement scope.",
        "cue_anchors": ["availability", "measurement", "scope"],
        "value": "Percentages hid missing scope. Check counts, time range, exclusions and site first.",
    })
    prediction = next(item for item in accepted["reviews"][-1]["evidence"] if item["kind"] == "prediction_check")
    assert len(seen[-1]["cao_corrections"]) == len(fields)
    assert [m["correction"] for m in misses] == [c["instruction"] for c in seen[-1]["cao_corrections"]]
    assert all(m["prior_checks"] for m in misses)
    assert prediction["submission_misses"] == len(fields) and prediction["memory_id"]


def test_order_never_excerpts_hidden_or_withheld_passages():
    from cao_control_plane.instruction_review import _safe
    from cao_control_plane.submission_review import _present_text

    rows = [f"answer.0.{i}" for i in range(3)]
    inputs = {
        "mode": "delta", "order": {"answer.0": rows},
        "changes": {rows[0]: "Revised section\nFull details."},
        # Redaction needs context beyond the excerpt.
        "reopened_evidence": {rows[2]: "Sample " * 12 + "password=" + "x" * 18},
    }
    _present_text(inputs)
    view = _safe(inputs)
    assert view["order"]["answer.0"] == [
        {"key": rows[0], "starts_with": "Revised section"},
        {"key": rows[1]},
        {"key": rows[2], "starts_with": "[credential-bearing evidence withheld]"},
    ]
    passages = view["text_in_order"]["answer.0"]
    assert [p["position"] for p in passages] == [1, 3]
    assert passages[0]["text"].endswith("Full details.")
    assert "Sample" not in json.dumps(view)


@pytest.mark.parametrize("file_key", ["artifact.0", "artifact.1"])
def test_file_label_is_redundant_only_with_its_own_passage(file_key):
    from cao_control_plane.submission_review import _checked

    keys = [file_key, "artifact.0.2"]
    review = _checked(
        SubmissionReview(
            verdict="revise", repair_keys=keys, impact="A step is out of order.", advisory="",
            checks=[dict(criterion_id="a", status="gap", basis="Check validation order.",
                         evidence_keys=keys, member_keys=[], outside_keys=[], across_items=False, compare_with=[])],
        ),
        [{"id": "a"}],
        {"artifact.0": {"name": "steps.txt"}, "artifact.1": {"name": "other.txt"},
         "artifact.0.2": "Publish before validation."},
        {}, {}, visible={"artifact.0.2"},
    )
    if file_key == "artifact.0":
        assert review["verdict"] == "revise"
        assert review["checks"][0]["evidence_keys"] == review["repair_keys"] == ["artifact.0.2"]
    else:
        assert review["reason"] == "unsubstantiated_check"


@pytest.mark.parametrize(("team", "repair", "counts_changed"), [
    ("north", ["evidence.1"], True), ("south", ["evidence.1"], True),
    ("south", [], True), ("south", ["evidence.0", "evidence.1"], True),
    ("south", [], False),
])
def test_new_members_reopen_the_whole_condition_only(system, monkeypatch, team, repair, counts_changed):
    service, cao, ids = _worker(system)
    _purpose(service, cao, ids)
    worker = _connect_seeded_managed_runtime(service, ids)
    work = _instruction(
        service, cao, ids, "Report ownership and availability.",
        acceptance=["All incidents must use one team.", "Give counts and rate.", "Name the auditor."],
        completion_contract="no_artifact_expected",
    )
    original = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        first = len(seen) == 1
        current = {**inputs["changes"], **inputs.get("reopened_evidence", {}),
                   **inputs.get("current_at_findings", {})}
        checks = []
        for index, keys in enumerate([["evidence.0"], ["evidence.1"], ["evidence.2"]], 1):
            cid = f"task_{index}"
            if cid in inputs.get("carried", []):
                continue
            gap = first and index == 2
            if not first and index == 1:
                keys.append("evidence.3")
                gap = current["evidence.0"]["team"] != current["evidence.3"]["team"]
            checks.append(dict(criterion_id=cid, compare_with=[], member_keys=[],
                               outside_keys=["evidence.2"] if first and index == 1 else [],
                               across_items=index == 1,
                               status="gap" if gap else "met", evidence_keys=keys,
                               basis="Compare teams." if index == 1 else "Check the original report."))
        return SubmissionReview(
            checks=checks, repair_keys=[] if first else repair,
            verdict="revise" if any(c["status"] == "gap" for c in checks) else "ready",
            advisory="", impact="The incident report requires consistent ownership.",
        )

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    initial = [{"incident": "A", "team": team}, {"rate": "90%"}, {"auditor": "Omitted auditor"}]
    _claim(service, worker, work, "original", "Summary.", evidence=initial)
    rate = {"rate": "9/10=90%"} if counts_changed else initial[1]
    fixed = [initial[0], rate, initial[2], {"incident": "B", "team": "north"}]
    result = _claim(service, worker, work, "fixed", "Summary.", evidence=fixed)
    assert len(seen) == 2
    delta = seen[1]
    assert delta["mode"] == "delta" and delta["carried"] == ["task_3"]
    assert delta["reopened_evidence"] == {"evidence.0": initial[0]}
    assert delta["current_at_findings"] == {"evidence.1": fixed[1]}
    assert delta["changes"] == {"evidence.3": fixed[3]}
    assert "Omitted auditor" not in json.dumps(delta)
    decision = result["report_receipt"]["submission_review"]
    if not counts_changed:
        # A reviewer changing its mind about unchanged evidence is not a repair.
        assert decision["verdict"] == "escalate" and decision["reason"] == "no_repair_evidence"
        return
    assert decision["verdict"] == ("ready" if team == "north" else "revise")
    assert decision["repair_keys"] == ["evidence.1"]
    assert len(result["open_boundaries"]) == (1 if team == "north" else 0)


@pytest.mark.parametrize("citation", ["fresh", "replacement", "repair"])
def test_fresh_check_cannot_cite_an_omitted_row(system, monkeypatch, citation):
    service, cao, ids = _worker(system)
    _purpose(service, cao, ids)
    worker = _connect_seeded_managed_runtime(service, ids)
    work = _instruction(
        service, cao, ids, "Report service availability.",
        acceptance=["Name the source.", "Provide counts."], completion_contract="no_artifact_expected",
    )
    original = CodexInstructionReviewer.infer

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        first = inputs["mode"] == "full"
        if not first:
            assert inputs["carried"] == ["task_1"] and "Archived source" not in json.dumps(inputs)
        keys = ["evidence.1"]
        if not first and citation == "fresh":
            keys.append("evidence.0")
        checks = [dict(criterion_id="task_2", compare_with=[], member_keys=[], outside_keys=[], across_items=False,
                       evidence_keys=keys, status="gap" if first else "met", basis="Check counts.")]
        if first or citation == "replacement":
            checks.append(dict(criterion_id="task_1", compare_with=[], member_keys=[], outside_keys=[], across_items=False,
                               evidence_keys=["evidence.0"], status="met", basis="Source present."))
        repair = "evidence.0" if citation == "repair" else "evidence.1"
        return SubmissionReview(verdict="revise" if first else "ready", checks=checks,
                                impact="Verify counts.", advisory="", repair_keys=[] if first else [repair])

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    for i, counts in enumerate(["missing", "9 of 10"]):
        result = _claim(service, worker, work, str(i), "Summary.", evidence=[
            {"source": "Archived source"}, {"counts": counts},
        ])
    decision = result["report_receipt"]["submission_review"]
    assert decision["verdict"] == "escalate"
    assert decision["reason"] == ("no_repair_evidence" if citation == "repair" else "unsubstantiated_check")
    assert len(result["open_boundaries"]) == 1


def test_collection_scope_survives_partial_repair_and_new_file(system, monkeypatch):
    service, cao, ids = _worker(system)
    _purpose(service, cao, ids)
    worker = _connect_seeded_managed_runtime(service, ids)
    work = _instruction(
        service, cao, ids, "Check report attachments and counts.",
        acceptance=["All attachments must cover one period.", "Include successes and total."],
        completion_contract="completion_required",
    )
    original = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        final = len(seen) == 3
        keys = ["artifact.0.0", "artifact.1.0"] if final else ["artifact.0.0"]
        return SubmissionReview(
            verdict="revise", repair_keys=["claim"] if len(seen) > 1 else [],
            impact="Need matching periods and counts.", advisory="",
            checks=[
                dict(criterion_id="task_1", status="gap" if final else "met",
                     basis="Periods differ." if final else "One period.",
                     evidence_keys=keys, compare_with=[], member_keys=[], outside_keys=[], across_items=len(seen) == 1),
                dict(criterion_id="task_2", status="met" if final else "gap",
                     basis="Counts supplied." if final else "Need totals.",
                     evidence_keys=["claim"], compare_with=[], member_keys=[], outside_keys=[], across_items=False),
            ],
        )

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    for i, text in enumerate(["Available.", "Nine successes.", "Nine of ten succeeded."]):
        files = [_attachment("log.txt", b"April sample")]
        if i == 2:
            files.append(_attachment("appendix.txt", b"May sample"))
        submitted = _claim(service, worker, work, str(i), text, artifacts=files)
        assert submitted["report_receipt"]["submission_review"]["verdict"] == "revise"
    assert seen[2]["previous"]["across_items"] == ["task_1"]
    assert seen[2]["reopened_evidence"] == {"artifact.0.0": "April sample"}
    assert seen[2]["changes"]["artifact.1.0"] == "May sample"


@pytest.mark.parametrize("first_ref,duplicate", [("A08", True), ("A09", False)])
@pytest.mark.parametrize("initial_conflict", [True, False])
def test_collection_comparison_survives_a_narrower_finding(
    system, monkeypatch, first_ref, duplicate, initial_conflict,
):
    service, cao, ids = _worker(system)
    _purpose(service, cao, ids)
    worker = _connect_seeded_managed_runtime(service, ids)
    work = _instruction(
        service, cao, ids, "Report incidents and availability.",
        acceptance=["Use unique incident references.", "Give request counts and availability."],
        completion_contract="no_artifact_expected",
    )
    original = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        first = len(seen) == 1
        rows = {**inputs["changes"], **inputs.get("current_at_findings", {}),
                **inputs.get("reopened_evidence", {})}
        refs = {k: v["ref"] for k, v in rows.items() if k.startswith("evidence.")}
        clashes = [k for k, ref in refs.items() if list(refs.values()).count(ref) > 1]
        # The reviewer cites only the conflict, even if it occurs on the first submission.
        missing_counts = first and not initial_conflict
        checks = [dict(criterion_id="task_1", status="gap" if clashes else "met",
                       basis="References overlap." if clashes else "References differ.",
                       evidence_keys=clashes or list(refs), compare_with=[], member_keys=[], outside_keys=[], across_items=first)]
        if "task_2" not in inputs.get("carried", []):
            checks.append(dict(criterion_id="task_2", status="gap" if missing_counts else "met",
                               basis="Counts missing." if missing_counts else "Nine out of ten.",
                               evidence_keys=["claim"], compare_with=[], member_keys=[], outside_keys=[], across_items=False))
        return SubmissionReview(
            verdict="revise" if missing_counts or clashes else "ready", checks=checks,
            repair_keys=["claim"] if not initial_conflict and len(seen) == 2 else [],
            impact="Check the incident list.", advisory="",
        )

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    initial = [{"day": "Mon", "ref": first_ref}, {"day": "Tue", "ref": "B02"}]
    sequence = ["B02", "A08"] if initial_conflict else [None, "B02", "A08"]
    for n, ref in enumerate(sequence):
        rows = initial + ([{"day": "Wed", "ref": ref}] if ref else [])
        result = _claim(service, worker, work, str(n), "90%" if ref is None else "9/10 = 90%", evidence=rows)
        decision = result["report_receipt"]["submission_review"]
        if n < len(sequence) - 1:
            assert decision["verdict"] == "revise"
    assert len(seen) == len(sequence)
    last = seen[-1]
    assert last["mode"] == "delta" and last["carried"] == ["task_2"]
    assert "9/10" not in json.dumps(last)
    assert set(last["previous"]["checks"][0]["evidence_keys"]) == {"evidence.1", "evidence.2"}
    assert last["current_at_findings"] == {"evidence.1": initial[1], "evidence.2": rows[2]}
    assert last["reopened_evidence"] == {"evidence.0": initial[0]}
    assert last["changes"] == {}
    assert decision["verdict"] == ("escalate" if duplicate else "ready")
    assert len(result["open_boundaries"]) == 1


@pytest.mark.parametrize("group", ["evidence", "decision_report.verification"])
def test_initial_comparison_includes_shared_rows_but_not_independent_passes(group):
    from cao_control_plane.submission_review import _scope_delta

    peer, left, right, other, added = keys = [f"{group}.{n}" for n in range(5)]
    units = {peer: {"ref": "A", "owner": "Lee"}, left: {"ref": "B"}, right: {"ref": "A"},
             other: {"rate": "90%"}, added: {"ref": "D"}, "artifact.0.0": "Unrelated"}
    checks = [
        dict(criterion_id="unique", status="gap", evidence_keys=[left, right],
             member_keys=[], outside_keys=[other, "artifact.0.0"], across_items=True),
        dict(criterion_id="owner", status="met", evidence_keys=[peer]),
        dict(criterion_id="availability", status="met", evidence_keys=[other]),
    ]
    inputs = {"changes": {right: units[right], added: units[added]}, "removed": [],
              "order": {group: keys, "artifact.0": ["artifact.0.0"]}}
    _scope_delta(inputs, checks, units, set(), {}, False)
    assert inputs["carried"] == ["owner", "availability"]
    assert inputs["current_at_findings"] == {left: units[left], right: units[right]}
    assert inputs["edits_at_findings"] == [right]
    assert inputs["changes"] == {added: units[added]}
    assert inputs["reopened_evidence"] == {peer: units[peer]}


@pytest.mark.parametrize("kind", ["artifact", "answer"])
def test_first_comparison_uses_uncited_passages_across_texts(kind):
    from cao_control_plane.submission_review import _scope_delta

    one, two, appendix = [f"{kind}.{i}" for i in range(3)]
    peer, left, right, other = f"{one}.0", f"{two}.0", f"{two}.1", f"{appendix}.0"
    order = {one: [peer], two: [left, right], appendix: [other]}
    units = {peer: "A", left: "B", right: "A", other: "Unrelated"}
    if kind == "answer":
        order["answer"] = [one, two, appendix]
    else:
        units.update({one: "first.txt", two: "second.txt", appendix: "appendix.txt"})
    checks = [
        dict(criterion_id="unique", status="gap", evidence_keys=[left, right], member_keys=[], outside_keys=[other], across_items=True),
        dict(criterion_id="appendix", status="met", evidence_keys=[other]),
    ]
    inputs = {"changes": {right: "A"}, "removed": [], "order": order}
    _scope_delta(inputs, checks, units, set(), {}, False)
    assert inputs["reopened_evidence"] == {peer: "A"}
    assert inputs["current_at_findings"] == {left: "B", right: "A"}
    assert inputs.get("file_context", {}) == (
        {one: "first.txt", two: "second.txt"} if kind == "artifact" else {}
    )


@pytest.mark.parametrize("legacy", [False, True])
def test_comparison_uses_current_file_and_drops_deleted_reference(system, monkeypatch, legacy):
    from cao_control_plane import submission_review

    service, _, _, worker, work = _task(system)
    original = CodexInstructionReviewer.infer
    previous = submission_review._previous
    seen = []

    def prior(db, work):
        data = previous(db, work)
        if legacy and data.get("round") == 2:
            data.pop("comparison_keys", None)
        return data

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        keys = ["artifact.1.0"]
        if inputs["mode"] == "full":
            keys.append("artifact.0.0")
        return SubmissionReview(
            verdict="revise", repair_keys=["artifact.1.0"] if len(seen) > 1 else [],
            impact="Compare counts for all samples.", advisory="",
            checks=[dict(criterion_id="task_1", status="gap", basis="Missing sample counts.",
                         evidence_keys=keys, compare_with=[], member_keys=[], outside_keys=[], across_items=len(seen) == 1)],
        )

    monkeypatch.setattr(submission_review, "_previous", prior)
    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    for i, sample in enumerate([b"April", b"April", b"May", b"May", b"May", None, None]):
        files = [_attachment("totals.txt", f"Verified {i} samples.".encode())]
        if sample:
            files.append(_attachment("period.txt", sample))
        result = _claim(service, worker, work, str(i), "Samples.", artifacts=files)
        assert result["report_receipt"]["submission_review"]["verdict"] == "revise"
    key = "artifact.0.0"
    assert seen[2]["mode"] == ("full" if legacy else "delta")
    assert seen[2]["changes"][key] == "May"
    assert key not in seen[2].get("reopened_evidence", {})
    for i, follow in enumerate(seen[3:5], start=3):
        assert follow["mode"] == "delta"
        if legacy and i == 3:
            # The full review cited both files again.
            assert follow["current_at_findings"][key] == "May"
            assert key not in follow.get("reopened_evidence", {})
        else:
            assert follow["reopened_evidence"] == {key: "May"}
        assert follow["file_context"]["artifact.0"]["name"] == "period.txt"
        assert "April" not in json.dumps(follow)
    assert key in seen[5]["removed"]
    assert key not in json.dumps(seen[6])


@pytest.mark.parametrize("kind", ["answer", "artifact", "evidence"])
@pytest.mark.parametrize("first", ["N17", "N18"])
def test_passed_member_can_still_invalidate_a_repair(system, monkeypatch, kind, first):
    """The verdict depends on the unseen prefix. The reviewer only sees serialized input."""
    original = CodexInstructionReviewer.infer
    seen = []
    documents = [[first, "B02", tail, "Private appendix"] for tail in ("B02", "N17")]
    keys = [f"evidence.{i}" if kind == "evidence" else f"{kind}.{i}.0" for i in range(4)]
    peer, left, right, independent = keys

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        data = json.loads(json.dumps(inputs))
        seen.append(data)
        rows = {**data["changes"], **data.get("current_at_findings", {}),
                **data.get("reopened_evidence", {})}
        values = {k: rows[k]["ref"] if kind == "evidence" else rows[k]
                  for k in keys[:3] if k in rows}
        conflict = [k for k, v in values.items() if list(values.values()).count(v) > 1]
        checks = [dict(criterion_id="task_1", status="gap" if conflict else "met",
                       basis="Compare record references.", evidence_keys=conflict or list(values),
                       compare_with=[], member_keys=[], outside_keys=[independent] if data["mode"] == "full" else [], across_items=True)]
        if data["mode"] == "full":
            checks.extend(dict(criterion_id=f"task_{i}", status="met", basis="Checked separately.",
                               evidence_keys=[key], compare_with=[], member_keys=[], outside_keys=[], across_items=False)
                          for i, key in enumerate([peer, independent], 2))
        return SubmissionReview(checks=checks, verdict="revise" if conflict else "ready",
                                repair_keys=[], advisory="", impact="Record identity.")

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    acceptance = ["References must be unique.", "Give the first reference.", "Include an appendix."]
    if kind == "answer":
        service, work, _, dispatcher = _provider(system, documents, acceptance=acceptance)
        for _ in documents:
            assert asyncio.run(dispatcher.run_once()) == 1
    else:
        service, _, _, worker, work = _task(system, acceptance=acceptance)
        for i, doc in enumerate(documents):
            fields = ({"artifacts": [_attachment(f"{j}.txt", v.encode()) for j, v in enumerate(doc)]}
                      if kind == "artifact" else
                      {"evidence": [{"ref": v} for v in doc[:3]] + [{"note": doc[-1]}]})
            _claim(service, worker, work, str(i), "Records.", **fields)
    initial, delta = seen
    assert initial["mode"] == "full" and delta["mode"] == "delta"
    assert delta["criteria"] == initial["criteria"]
    assert delta["carried"] == ["task_2", "task_3"]
    assert "Private appendix" not in json.dumps(delta)
    assert delta["reopened_evidence"] == {peer: initial["changes"][peer]}
    assert delta["current_at_findings"] == {
        left: initial["changes"][left], right: {"ref": "N17"} if kind == "evidence" else "N17",
    }
    assert delta["edits_at_findings"] == [right] and not delta["changes"]
    event = service.db.fetchone(
        "SELECT data_json FROM events WHERE aggregate_id=? AND event_type='submission.reviewed' "
        "ORDER BY sequence DESC LIMIT 1", (work["id"],))
    decision = json.loads(event[0])["review"]
    assert decision["verdict"] == ("escalate" if first == "N17" else "ready")
    if first == "N17":
        assert decision["checks"][0]["evidence_keys"] == [peer, right]


@pytest.mark.parametrize("provider", ["claude", "codex-app-server"])
@pytest.mark.parametrize("automatic", [False, True])
@pytest.mark.parametrize("simulation_only", [False, True])
def test_frozen_scope_at_independent_process_boundary(
    system, monkeypatch, provider, automatic, simulation_only,
):
    """Use actual review serialization, with a controlled process result and synthetic log."""
    original = CodexInstructionReviewer.infer
    launches = []

    def infer(self, prompt, inputs, schema):
        if schema is SubmissionReview:
            return self._run(prompt, inputs, schema)
        return original(self, prompt, inputs, schema)

    async def process(argv, root, environment, prompt, *args, **kwargs):
        assert argv[:2] == ["codex", "exec"] and "--ephemeral" in argv
        assert argv[argv.index("--sandbox") + 1] == "read-only"
        assert {"shell_tool", "apps", "plugins", "multi_agent"} <= {
            argv[i + 1] for i, value in enumerate(argv) if value == "--disable"
        }
        assert "No tools. No authorizations." in prompt and "bounded experiment" in prompt
        data = json.loads(prompt.split("\n\nINPUT:\n")[1])
        launches.append((root, data))
        current = {**data["changes"], **data.get("current_at_findings", {})}
        key = "answer.0.0" if "answer.0.0" in current else "claim"
        simulated = current[key].startswith("Simulated")
        gap = simulated and "observed log" in data["criteria"][0]["condition"]
        (root / "decision.json").write_text(json.dumps(dict(
            repair_keys=[] if len(launches) == 1 else [key], impact="Availability evidence.",
            verdict="revise" if gap else "ready", advisory="",
            checks=[dict(criterion_id="task_1", basis="Check source of measurement.",
                         status="gap" if gap else "met", evidence_keys=[key],
                         compare_with=[], across_items=False, member_keys=[], outside_keys=[])],
        )))
        return {}

    monkeypatch.setattr(CodexInstructionReviewer, "infer", infer)
    monkeypatch.setattr("cao_control_plane.instruction_review._run_review_process", process)
    monkeypatch.setattr("cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"])
    acceptance = ["Give simulated availability only." if simulation_only else
                  "Give availability from an observed log."]
    answers = ["Simulated log 9 of 10, 90%."]
    if not simulation_only:
        answers.append("Observed log sample Dec 1, 8 of 10, 80%.")
    if automatic:
        service, work, adapter, dispatcher = _provider(
            system, answers, acceptance=acceptance, provider=provider,
        )
    else:
        service, _, _, worker, work = _task(system, acceptance=acceptance, adapter=provider)
    for i, answer in enumerate(answers):
        if automatic:
            assert asyncio.run(dispatcher.run_once()) == 1
            assert len({a["runtime_id"] for a in adapter.deliveries}) == 1
        else:
            _claim(service, worker, work, str(i), answer)
        current = service.get_work(work["id"])
        assert current["current_attempt"]["id"] == work["current_attempt"]["id"]
        assert len(launches) == i + 1
        root, data = launches[i]
        assert not root.exists() and len({p for p, _ in launches}) == i + 1
        assert data["mode"] == ("full" if i == 0 else "delta")
        assert data["criteria"] == launches[0][1]["criteria"]
        assert data["criteria"][0]["condition"] == acceptance[0]
        assert data["purpose"] and data["contribution"]["prediction"]
        if i == 0:
            assert "lessons" in data and "shared" in data["changes"]
        assert bool(current["open_boundaries"]) == (i == len(answers) - 1)
    events = service.db.fetchall(
        "SELECT data_json->>'$.review.verdict' FROM events WHERE aggregate_id=? "
        "AND event_type='submission.reviewed' ORDER BY sequence", (work["id"],))
    assert [r[0] for r in events] == (["ready"] if simulation_only else ["revise", "ready"])


@pytest.mark.parametrize("reserve", [2, 4])
def test_budget_members_cross_formats_and_survive_narrowing(system, monkeypatch, reserve):
    """Only the summary gives the reserve. Subsequent findings cite the expense alone."""
    service, cao, ids = _worker(system)
    _purpose(service, cao, ids)
    worker = _connect_seeded_managed_runtime(service, ids)
    work = _instruction(
        service, cao, ids, "Check the event budget.",
        acceptance=["Expenses plus reserve must be at most ten.", "State the reserve.", "Name host."],
        completion_contract="no_artifact_expected",
    )
    original = CodexInstructionReviewer.infer
    seen = []
    host, rent, travel = [f"evidence.{i}" for i in range(3)]

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(json.loads(json.dumps(inputs)))
        first = inputs["mode"] == "full"
        rows = {**inputs["changes"], **inputs.get("current_at_findings", {}),
                **inputs.get("reopened_evidence", {})}
        total = int(rows["claim"].split()[-1]) + sum(
            row["expense"] for row in rows.values() if isinstance(row, dict) and "expense" in row
        )
        gap = total > 10
        checks = [dict(
            criterion_id="task_1", status="gap" if gap else "met",
            basis=f"Total {total} against ten.", evidence_keys=[rent] if gap else [rent, "claim"],
            member_keys=["claim", rent, travel] if first else [], outside_keys=[host] if first else [],
            across_items=True, compare_with=[],
        )]
        if first:
            checks.extend(dict(criterion_id=f"task_{i}", status="met", basis="Present.",
                               evidence_keys=[key], compare_with=[], across_items=False,
                               member_keys=[], outside_keys=[])
                          for i, key in enumerate(["claim", host], 2))
        return SubmissionReview(
            verdict="revise" if gap else "ready", impact="Affordability.", advisory="",
            repair_keys=inputs.get("edits_at_findings", []) + inputs["removed"], checks=checks,
        )

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    location = {"host": "Hidden venue"}
    transport = {"expense": 3, "route": "travel"}
    for i, value in enumerate([11, 10, 9, 7]):
        venue = {"expense": value, "item": "rent"}
        rows = [[venue, transport], [transport, venue], [venue], [venue]][i]
        result = _claim(service, worker, work, str(i), f"Reserve {reserve}", evidence=[location, *rows])
        decision = result["report_receipt"]["submission_review"]
        assert decision["verdict"] == ("ready" if i == 3 and reserve == 2 else "revise"), (i, decision)
    assert seen[1]["order"]["evidence"] == [host, travel, rent]
    assert seen[1]["changes"] == {travel: transport}
    assert seen[2]["removed"] == [travel]
    assert travel not in json.dumps(seen[3])
    for i, data in enumerate(seen[1:], 1):
        assert data["mode"] == "delta" and data["carried"] == ["task_2", "task_3"]
        assert "Hidden venue" not in json.dumps(data)
        assert data["previous"]["checks"][0]["evidence_keys"] == [rent]
        assert "claim" in data["previous"]["collection_members"]["task_1"]
        assert data["reopened_evidence"] == {"claim": f"Reserve {reserve}"}
        assert data["current_at_findings"] == {rent: {"item": "rent", "expense": [11, 10, 9, 7][i]}}
        assert data["edits_at_findings"] == [rent]


def test_no_aggregate_cutoff_and_genuine_authority_gap(system, monkeypatch, tmp_path):
    import hashlib

    service, _, _, worker, work = _task(system)
    original = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        return SubmissionReview(
            verdict="escalate", repair_keys=[], advisory="", impact="Unavailable authority.",
            checks=[dict(criterion_id="task_1", status="uncertain",
                         basis="Live log requires authorization.", evidence_keys=["claim"],
                         member_keys=[], outside_keys=[], compare_with=[], across_items=False)],
        )

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    attachments = []
    for n in range(2):
        path = tmp_path / f"{n}.txt"
        data = bytes([65 + n]) * (600 * 1024) + b" end"
        path.write_bytes(data)
        attachments.append(dict(name=path.name, media_type="text/plain", uri=path.as_uri(),
                                digest=hashlib.sha256(data).hexdigest()))
    result = _claim(service, worker, work, "access", "Only simulation available. No live log access.",
                    artifacts=attachments)
    assert len(seen) == 1
    for n, attachment in enumerate(attachments):
        body = "".join(v for k, v in seen[0]["changes"].items() if k.startswith(f"artifact.{n}."))
        assert hashlib.sha256(body.encode()).hexdigest() == attachment["digest"]
    review = result["report_receipt"]["submission_review"]
    assert review["verdict"] == "escalate" and "next_action" not in review
    assert len(result["open_boundaries"]) == 1 and result["state"] == "waiting_supervisor"


@pytest.mark.parametrize("field", ["member_keys", "outside_keys", "both", "new_collection"])
def test_cannot_invent_membership_on_partial_input(system, monkeypatch, field):
    service, _, _, worker, work = _task(system)
    original = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        first = inputs["mode"] == "full"
        check = dict(criterion_id="task_1", status="gap" if first else "met",
                     basis="Count checked.", evidence_keys=["evidence.1"],
                     member_keys=[], outside_keys=[], across_items=not first, compare_with=[])
        if not first:
            if field == "both":
                check.update(member_keys=["evidence.1"], outside_keys=["evidence.1"])
            elif field != "new_collection":
                check[field] = ["evidence.0"]
        return SubmissionReview(
            verdict="revise" if first else "ready", repair_keys=[], checks=[check],
            impact="Check counts.", advisory="",
        )

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    for i in range(2):
        result = _claim(service, worker, work, str(i), "Report.",
                        evidence=[{"source": "Hidden log"}, {"count": i}])
    assert len(seen) == 2 and "Hidden log" not in json.dumps(seen[1])
    review = result["report_receipt"]["submission_review"]
    assert review["verdict"] == "escalate"
    assert review["reason"] == ("incomplete_review" if field in ("both", "new_collection")
                                else "unsubstantiated_check")


@pytest.mark.parametrize("kind", ["artifact", "answer"])
@pytest.mark.parametrize("conflict", [False, True])
def test_overlapping_pass_inside_one_document(system, monkeypatch, kind, conflict):
    from cao_control_plane.submission_review import _BLOCK

    def passage(label):
        return label.ljust(_BLOCK - 1, ".") + "\n"

    group = f"{kind}.0"
    peer, other, left, right = [f"{group}.{n}" for n in range(4)]
    docs = ["".join(map(passage, ["08:00" if conflict else "07:00", "Hidden venue", "09:00", end]))
            for end in ["09:00", "08:00"]]
    original = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(json.loads(json.dumps(inputs)))
        first = inputs["mode"] == "full"
        rows = inputs["changes"] if first else {
            piece["key"]: piece["text"] for piece in inputs["text_in_order"][group]
        }
        clashes = [k for k in [peer, left] if k in rows and rows[k] == rows[right]]
        checks = [dict(criterion_id="task_1", status="gap" if clashes else "met",
                       basis="Compare departure times.", evidence_keys=[*clashes, right],
                       member_keys=[], outside_keys=[other] if first else [],
                       across_items=True, compare_with=[])]
        if first:
            checks.append(dict(criterion_id="task_2", status="met", basis="Schedule opens correctly.",
                               evidence_keys=[peer, other], member_keys=[], outside_keys=[],
                               across_items=False, compare_with=[]))
        return SubmissionReview(checks=checks, repair_keys=[], impact="Departures.",
                                verdict="revise" if clashes else "ready", advisory="")

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    acceptance = ["Departures must have distinct times.", "Include opening time and venue."]
    if kind == "answer":
        service, work, _, dispatcher = _provider(system, docs, acceptance=acceptance)
        for _ in docs:
            assert asyncio.run(dispatcher.run_once()) == 1
    else:
        service, _, _, worker, work = _task(system, acceptance=acceptance)
        for i, doc in enumerate(docs):
            _claim(service, worker, work, str(i), "Schedule.",
                   artifacts=[_attachment("schedule.txt", doc.encode())])
    initial, delta = seen
    assert delta["mode"] == "delta" and delta["carried"] == ["task_2"]
    assert "Hidden venue" not in json.dumps(delta)
    assert delta["text_in_order"][group] == [
        dict(position=1, key=peer, source="reopened_evidence", text=initial["changes"][peer]),
        dict(position=3, key=left, source="current_at_findings", text=passage("09:00")),
        dict(position=4, key=right, source="current_at_findings", text=passage("08:00")),
    ]
    assert delta["edits_at_findings"] == [right]
    assert not any(delta.get(key) for key in ["changes", "current_at_findings", "reopened_evidence"])
    verdict = service.db.fetchone(
        "SELECT data_json->>'$.review.verdict' FROM events WHERE aggregate_id=? "
        "AND event_type='submission.reviewed' ORDER BY sequence DESC LIMIT 1", (work["id"],))[0]
    assert verdict == ("escalate" if conflict else "ready")


@pytest.mark.parametrize("finding,peer", [
    (a, b) for a in ("answer", "artifact", "evidence")
    for b in ("answer", "artifact", "evidence") if a != b
])
@pytest.mark.parametrize("duplicate", [False, True])
def test_mixed_collection_with_unlisted_pass(system, monkeypatch, finding, peer, duplicate):
    """Supply all three formats to screen_tx. Only the conflict gets cited for uniqueness."""
    import hashlib

    from cao_control_plane import submission_review

    service, _, _, worker, work = _task(system, acceptance=[
        "Use a distinct bay for every parcel across all formats.",
        "Mark parcel C as fragile.", "Include all three dispatch notes.",
    ])
    screen = submission_review.screen_tx
    original = CodexInstructionReviewer.infer
    scenes = []
    outputs = []

    def mixed_screen(*args, **kwargs):
        # Explicit reports and automatic finals normally use separate entry points.
        return screen(*args, outputs=outputs, **kwargs)

    def parcels(data):
        rows = {**data["changes"], **data.get("current_at_findings", {}),
                **data.get("reopened_evidence", {})}
        return {k: v["line"] if isinstance(v, dict) else v for k, v in rows.items()
                if k.startswith(("answer.", "evidence.")) or
                (k.startswith("artifact.") and k.count(".") == 2)}

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        data = json.loads(json.dumps(inputs))
        scenes.append(data)
        rows = parcels(data)
        notes = [k for k, v in rows.items() if v.startswith("note-")]
        bays = {k: v.split()[1] for k, v in rows.items() if k not in notes}
        collisions = [k for k, bay in bays.items() if list(bays.values()).count(bay) > 1]
        checks = [dict(criterion_id="task_1", status="gap" if collisions else "met",
                       basis="Compared parcel bays.", evidence_keys=collisions or list(bays),
                       across_items=True, compare_with=[], member_keys=[], outside_keys=notes)]
        if data["mode"] == "full":
            fragile = [k for k, v in rows.items() if v.endswith("fragile")]
            checks.extend(dict(criterion_id=f"task_{i}", status="met", basis="Independent audit.",
                               evidence_keys=keys, across_items=False, compare_with=[],
                               member_keys=[], outside_keys=[])
                          for i, keys in enumerate([fragile, notes], 2))
        return SubmissionReview(checks=checks, repair_keys=[], impact="Parcel placement.",
                                verdict="revise" if collisions else "ready", advisory="")

    monkeypatch.setattr(submission_review, "screen_tx", mixed_screen)
    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    third, = {"answer", "artifact", "evidence"} - {finding, peer}
    for i, bay in enumerate(["101", "303" if duplicate else "202"]):
        groups = {finding: ["A 101", f"B {bay}"], peer: ["C 303 fragile"], third: ["D 404"]}
        for kind, rows in groups.items():
            rows.append(f"note-{kind}-private")
        outputs.clear()
        for text in groups["answer"]:
            digest = hashlib.sha256(text.encode()).hexdigest()
            service.owner_private_artifact_preservation.stage_bytes(digest=digest, content=text.encode())
            outputs.append(dict(digest=digest, complete=True, capture_state="available"))
        result = _claim(service, worker, work, str(i), "Parcel manifest.",
                        evidence=[{"line": v} for v in groups["evidence"]],
                        artifacts=[_attachment(f"{j}.txt", v.encode())
                                   for j, v in enumerate(groups["artifact"])])
    initial, delta = scenes
    all_rows = parcels(initial)
    by_value = {v: k for k, v in all_rows.items()}
    assert len(all_rows) == 7 and initial["mode"] == "full" and delta["mode"] == "delta"
    assert delta["carried"] == ["task_2", "task_3"] and delta["criteria"] == initial["criteria"]
    pair = {by_value["A 101"], by_value["B 101"]}
    assert set(delta["previous"]["collection_members"]["task_1"]) == pair
    assert set(delta["current_at_findings"]) == pair
    assert delta["edits_at_findings"] == [by_value["B 101"]]
    wire = json.dumps(delta)
    assert "note-" not in wire and "Independent audit." not in wire and "B 101" not in wire
    decision = result["report_receipt"]["submission_review"]
    assert decision["verdict"] == ("escalate" if duplicate else "ready")
    assert set(delta["reopened_evidence"]) == {by_value["C 303 fragile"], by_value["D 404"]}
    assert parcels(delta) == {by_value["A 101"]: "A 101", by_value["B 101"]: f"B {bay}",
                              by_value["C 303 fragile"]: "C 303 fragile", by_value["D 404"]: "D 404"}
    assert not delta["changes"] and not delta["removed"]


def test_exclusion_is_local_to_each_active_collection():
    from cao_control_plane.submission_review import _scope_delta

    keys = ["evidence.0", "evidence.1", "evidence.2"]
    cold, fragile, receipt = keys
    units = {cold: {"temp": 4}, fragile: {"pack": "glass"}, receipt: {"paid": "hidden"},
             "answer.0.0": "Inspect labels", "artifact.0": {"name": "labels.txt"},
             "artifact.0.0": "New packaging"}
    checks = [
        dict(criterion_id="temperature", status="gap", evidence_keys=["answer.0.0"],
             across_items=True, member_keys=[], outside_keys=[fragile, receipt]),
        dict(criterion_id="packing", status="gap", evidence_keys=["artifact.0.0"],
             across_items=True, member_keys=[], outside_keys=[cold, receipt]),
        dict(criterion_id="verified", status="met", evidence_keys=keys),
    ]
    inputs = {"changes": {"artifact.0.0": units["artifact.0.0"]}, "removed": [],
              "order": {"evidence": keys, "answer.0": ["answer.0.0"], "artifact.0": ["artifact.0.0"]}}
    _scope_delta(inputs, checks, units, set(), {}, False)
    assert inputs["carried"] == ["verified"]
    assert inputs["reopened_evidence"] == {cold: units[cold], fragile: units[fragile]}
    assert "hidden" not in json.dumps(inputs)
    assert inputs["edits_at_findings"] == ["artifact.0.0"]


@pytest.mark.parametrize("ending", ["task_complete", "turn_aborted"])
@pytest.mark.parametrize("shared", [False, True], ids=["exclusive", "shared"])
@pytest.mark.parametrize("origin,expected", [
    ("other", None), ("owner", 23), ("legacy", 23), ("unfinished", None),
    ("null", None), ("empty", None), ("missing_usage", None), ("foreign_then_owner", 23),
])
def test_usage_terminal_belongs_to_accepting_thread(tmp_path, ending, shared, origin, expected):
    from cao_control_plane.work_usage import _supervisor_turns, counts

    def event(kind, **fields):
        return dict(type="event_msg", payload=dict(type=kind, turn_id="same-turn", **fields))

    def call(tool, args, result):
        item = dict(type="McpToolCall", server="cao_control_plane", tool=tool, status="completed",
                    arguments=args, result={"structuredContent": result})
        return event("item_completed", thread_id="owner", item=item)

    def measurement(tokens):
        return dict(type="token_usage_record", payload=dict(
            thread_id="owner", turn_id="same-turn",
            turn_token_usage=dict(input_tokens=tokens, output_tokens=3),
        ))

    rows = [
        call("cao_instruct_worker_thread", {}, {"task": {"work_item_id": "target"}}),
        call("cao_dispose_boundary", {"work_item_id": "target"}, {"id": "accepted"}),
    ]
    if shared:
        rows.append(call("cao_get_work", {"work_item_id": "second"}, {}))
    if origin == "foreign_then_owner":
        # A foreign end must neither freeze the earlier snapshot nor stop the scan.
        rows.extend([measurement(4), event(ending, thread_id="other")])
    if origin != "missing_usage":
        rows.append(measurement(20))
    if origin == "legacy":
        rows.append(event(ending))
    elif origin != "unfinished":
        thread = {"other": "other", "null": None, "empty": ""}.get(origin, "owner")
        rows.append(event(ending, thread_id=thread))
    if origin in {"owner", "legacy", "foreign_then_owner", "missing_usage"}:
        # Nothing after the real acceptance boundary can revise this measurement.
        rows.append(measurement(900))
    path = tmp_path / "synthetic.jsonl"
    path.write_text("\n".join(map(json.dumps, rows)))
    result = _supervisor_turns(path, "owner", "target", {}, {}, "accepted")
    measured = result[int(shared)]
    assert result[int(not shared)] == counts()
    assert measured == dict(calls=1, unmeasured=int(expected is None),
                            input_tokens=20 if expected else 0, output_tokens=3 if expected else 0,
                            total_tokens=expected or 0)


@pytest.mark.parametrize("ending", ["task_complete", "turn_aborted"])
def test_usage_foreign_end_cannot_settle_an_earlier_assignment(tmp_path, ending):
    from cao_control_plane.work_usage import _supervisor_turns, counts

    def turn(key, tool, receipt, thread, amount):
        item = dict(type="McpToolCall", server="cao_control_plane", tool=tool, status="completed",
                    arguments={}, result={"structuredContent": receipt})
        return [
            dict(type="event_msg", payload=dict(type="item_completed", thread_id="owner",
                                                turn_id=key, item=item)),
            dict(type="token_usage_record", payload=dict(thread_id="owner", turn_id=key,
                 turn_token_usage=dict(input_tokens=amount, output_tokens=3))),
            dict(type="event_msg", payload=dict(type=ending, turn_id=key, thread_id=thread)),
        ]

    path = tmp_path / "synthetic.jsonl"
    path.write_text("\n".join(map(json.dumps, [
        *turn("assign", "cao_instruct_worker_thread", {"task": {"work_item_id": "target"}}, "other", 20),
        *turn("accept", "cao_dispose_boundary", {"id": "accepted"}, "owner", 8),
        *turn("later", "cao_instruct_worker_thread", {"task": {"work_item_id": "target"}}, "owner", 900),
    ])))
    exclusive, shared = _supervisor_turns(path, "owner", "target", {}, {}, "accepted")
    assert exclusive == dict(calls=2, unmeasured=1, input_tokens=8, output_tokens=3, total_tokens=11)
    assert shared == counts()


def _submit_record_fixture(system, automatic, acceptance, answer, register):
    if automatic:
        service, work, _, dispatcher = _provider(system, [answer], acceptance=acceptance,
                                                contract="completion_required", before_output=register)
        assert asyncio.run(dispatcher.run_once()) == 1
        current = service.get_work(work["id"])
        if current["open_boundaries"]:
            decision = current["open_boundaries"][0]["metadata"]["submission_review"]
        else:
            event = service.db.fetchone(
                "SELECT data_json FROM events WHERE aggregate_id=? AND event_type='submission.reviewed'",
                (work["id"],))
            decision = json.loads(event[0])["review"]
    else:
        service, _, _, worker, work = _task(system, acceptance=acceptance, contract="completion_required")
        register(service, worker, work)
        current = _claim(service, worker, work, "submit", answer)
        decision = current["report_receipt"]["submission_review"]
    return work, current, decision


@pytest.mark.parametrize("automatic", [False, True], ids=["explicit", "automatic"])
@pytest.mark.parametrize("case,expected", [
    ("ordinary", "ready"), ("empty_stderr", "ready"), ("missing_status", "revise"),
    ("empty_stdout", "revise"), ("no_artifacts", "delivery_missing"),
    ("empty_only", "delivery_missing"), ("empty_proof", "unsubstantiated_check"),
    ("unverified", "incomplete_evidence"), ("binary", "incomplete_evidence"),
    ("lost", "incomplete_evidence"), ("tampered", "incomplete_evidence"),
])
def test_initial_review_of_execution_records(system, monkeypatch, automatic, case, expected):
    """Register real fixture bytes, then claim or let the provider finish without a claim."""
    answer = "The fixture ran 12 checks."
    acceptance = ["Attach stdout showing 12 passes, stderr (possibly empty) and exit status zero."]
    files = {"stdout.txt": b"12 passed\n", "stderr.txt": b"", "exit.txt": b"0\n"}
    if case == "ordinary":
        files["stderr.txt"] = b"diagnostics enabled\n"
    if case == "missing_status":
        del files["exit.txt"]
    if case == "empty_stdout":
        files["stdout.txt"] = b""
    if case == "no_artifacts":
        files.clear()
    if case == "empty_only":
        files = {"stderr.txt": b""}
    if case == "binary":
        files["stderr.txt"] = b"\xff"
    attachments = [_attachment(name, data) for name, data in files.items()]
    if case == "unverified":
        attachments[1]["digest"] = ""

    def register(service, worker, work):
        if not attachments:
            return
        attempt = work["current_attempt"]
        service.report(worker, attempt["id"], ReportInput(
            kind="artifact", summary="Fixture records.", artifacts=attachments,
            expected_generation=work["generation"], expected_goal_version=work["goal_version"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"], idempotency_key="records",
        ))
        if case in {"lost", "tampered"}:
            store = service.owner_private_artifact_preservation
            path = store._archive_path(attachments[1]["digest"])
            assert path.read_bytes() == b""
            if case == "lost":
                path.rename(path.with_suffix(".missing"))
            else:
                path.write_bytes(b"tampered")

    original = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(json.loads(json.dumps(inputs)))
        rows = inputs["changes"]
        names = {value["name"]: f"{key}.0" for key, value in rows.items()
                 if key.startswith("artifact.") and key.count(".") == 1}
        bodies = {name: rows[key] for name, key in names.items()}
        valid = (bodies.get("stdout.txt") == "12 passed\n" and "stderr.txt" in bodies
                 and bodies.get("exit.txt") == "0\n")
        keys = list(names.values())
        # Deliberately overclaim to exercise the delivery and citation guards.
        if case in {"no_artifacts", "empty_only"}:
            valid, keys = True, ["answer.0.0" if automatic else "claim"]
        if case == "empty_proof":
            keys = [names["stderr.txt"]]
        return SubmissionReview(
            verdict="ready" if valid else "revise", impact="Execution result.", advisory="",
            repair_keys=[], checks=[dict(criterion_id="task_1", status="met" if valid else "gap",
                basis="12 successful checks." if valid else "Supply the missing result or status.",
                evidence_keys=keys, compare_with=[], across_items=False, member_keys=[], outside_keys=[])],
        )

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    work, current, decision = _submit_record_fixture(system, automatic, acceptance, answer, register)
    assert len(seen) == int(expected != "incomplete_evidence"), decision
    if seen:
        scene, = seen
        assert scene["mode"] == "full" and scene["criteria"][0]["condition"] == acceptance[0]
        rows = scene["changes"]
        assert rows["answer.0.0" if automatic else "claim"] == answer
        assert {v["name"]: rows[f"{k}.0"].encode() for k, v in rows.items()
                if k.startswith("artifact.") and k.count(".") == 1} == files
    assert decision["verdict"] == (expected if expected in {"ready", "revise"} else "escalate")
    assert decision.get("reason", decision["verdict"]) == expected
    assert current["current_attempt"]["id"] == work["current_attempt"]["id"]
    assert len(current["open_boundaries"]) == int(expected != "revise")


def test_verified_empty_artifact_is_distinct_from_deletion_and_blank_answer(system):
    import hashlib

    from cao_control_plane.submission_review import _BLOCK, _text_blocks

    service = system["service"]
    previous = {}
    key = "artifact.0"
    for text in ["", "A" * (_BLOCK + 1), "", "", " \n", "B"]:
        digest = hashlib.sha256(text.encode()).hexdigest()
        service.owner_private_artifact_preservation.stage_bytes(digest=digest, content=text.encode())
        layout, units = {}, {}
        assert _text_blocks(service, units, layout, previous, key, digest)
        pieces = layout[key]["spans"]
        assert pieces[0][0] == 0
        assert [len(units[f"{key}.{slot}"]) for slot, _ in pieces] == [n for _, n in pieces]
        assert "".join(units.values()) == text
        if not text:
            assert units == {"artifact.0.0": ""} and pieces == [(0, 0)]
        else:
            assert all(units.values())
        if not text.strip():
            assert not _text_blocks(service, {}, {}, {}, "answer.0", digest)
        previous = {"layout": layout}


@pytest.mark.parametrize("automatic", [False, True], ids=["explicit", "automatic"])
@pytest.mark.parametrize("case,expected", [
    ("marker", "ready"), ("stderr", "ready"), ("content", "revise"),
    ("lf", "ready"), ("crlf", "revise"), ("tab", "revise"), ("empty_for_lf", "revise"),
    ("spaces", "ready"), ("count", "ready"), ("spaces_for_count", "revise"),
    ("whitespace", "revise"), ("absent", "revise"), ("tampered", "incomplete_evidence"),
    ("overclaim", "unsubstantiated_check"), ("wrong_condition", "unsubstantiated_check"),
    ("space_as_zero", "unsubstantiated_check"), ("lost", "incomplete_evidence"),
    ("no_reference", "unsubstantiated_check"), ("wrong_file", "unsubstantiated_check"),
])
def test_frozen_empty_requirement(system, monkeypatch, automatic, case, expected):
    """Identical marker bytes can satisfy delivery or leave required content missing."""
    marker = "Deliver marker.dat with a length of exactly zero bytes."
    body = "Deliver marker.dat containing the measured count."
    silent = "標準エラーの記録には1バイトも書き込まれていないこと。"
    count = "Report the observed count."
    criteria = [body if case in {"content", "overclaim"} else marker]
    files = {"marker.dat": b""}
    lf = "Deliver marker.dat containing exactly one LF byte."
    spaces = "Deliver marker.dat containing exactly two spaces."
    if case in {"lf", "crlf", "tab", "empty_for_lf"}:
        criteria = [lf]
        files["marker.dat"] = {"lf": b"\n", "crlf": b"\r\n", "tab": b"\t", "empty_for_lf": b""}[case]
    if case in {"spaces", "count", "spaces_for_count"}:
        criteria = [spaces if case == "spaces" else body]
        files["marker.dat"] = b"count=12\n" if case == "count" else b"  "
    if case in {"stderr", "wrong_condition"}:
        criteria = [count, silent]
        files = {"stdout.log": b"count=12\n", "stderr.log": b""}
    if case in {"whitespace", "space_as_zero"}:
        files["marker.dat"] = b" \t\n"
    if case == "absent":
        files = {"other.log": b"not the requested file"}
    answer = "Records attached."
    attachments = [_attachment(name, value) for name, value in files.items()]
    seen = []
    original = CodexInstructionReviewer.infer

    def register(service, worker, work):
        attempt = work["current_attempt"]
        service.report(worker, attempt["id"], ReportInput(
            kind="artifact", summary=answer, artifacts=attachments,
            expected_generation=work["generation"], expected_goal_version=work["goal_version"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"], idempotency_key="files",
        ))
        if case in {"lost", "tampered"}:
            path = service.owner_private_artifact_preservation._archive_path(attachments[0]["digest"])
            assert path.read_bytes() == b""
            if case == "lost":
                path.rename(path.with_suffix(".removed"))
            else:
                path.write_bytes(b"modified")

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        data = json.loads(json.dumps(inputs))
        seen.append(data)
        rows = data["changes"]
        names = {v["name"]: f"{k}.0" for k, v in rows.items()
                 if k.startswith("artifact.") and k.count(".") == 1}
        checks = []
        for criterion in data["criteria"]:
            requirement = criterion["condition"]
            filename, target = {lf: ("marker.dat", "\n"), spaces: ("marker.dat", "  "),
                                marker: ("marker.dat", ""), body: ("marker.dat", "count=12\n"),
                                count: ("stdout.log", "count=12\n"), silent: ("stderr.log", "")}[requirement]
            key = names.get(filename)
            met = key is not None and rows[key] == target
            if case in {"space_as_zero", "overclaim"}:
                met = True
            proof = None
            if met and target == "":
                proof = dict(requirement=count if case == "wrong_condition" else requirement, keys=[key])
                if case == "wrong_file":
                    proof["keys"] = ["artifact.1.0"]
                if case == "no_reference":
                    key = None
            checks.append(dict(criterion_id=criterion["id"], status="met" if met else "gap",
                               zero_byte_proof=proof,
                               basis="Required length is zero and the file has zero bytes."
                               if met and not target else (
                                   "The cited file matches the requested sequence exactly." if met
                                   else "Supply the required file contents."),
                               evidence_keys=[key] if key else [], compare_with=[], across_items=False,
                               member_keys=[], outside_keys=[]))
        return SubmissionReview(checks=checks, repair_keys=[], advisory="", impact="Delivery.",
                                verdict="revise" if any(c["status"] == "gap" for c in checks) else "ready")

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    _, current, decision = _submit_record_fixture(system, automatic, criteria, answer, register)
    assert len(seen) == int(case not in {"lost", "tampered"})
    if seen:
        scene, = seen
        assert [c["condition"] for c in scene["criteria"]] == criteria
        assert scene["mode"] == "full" and scene["task"]["completion_contract"] == "completion_required"
        rows = scene["changes"]
        assert {v["name"]: rows[f"{k}.0"].encode() for k, v in rows.items()
                if k.startswith("artifact.") and k.count(".") == 1} == files
    assert decision.get("reason", decision["verdict"]) == expected
    assert decision["verdict"] == (expected if expected in {"ready", "revise"} else "escalate")
    assert len(current["open_boundaries"]) == int(expected != "revise")
    if expected == "ready":
        assert decision["checks"][-1]["evidence_keys"] == ["artifact.0.0"]
        proof = decision["checks"][-1]["zero_byte_proof"]
        if case in {"marker", "stderr"}:
            assert proof == dict(requirement=criteria[-1], keys=["artifact.0.0"])
        else:
            assert proof is None


@pytest.mark.parametrize("change", ["carry", "delete", "replace"])
def test_zero_byte_proof_survives_only_an_unchanged_pass(system, monkeypatch, change):
    criterion = "Supply a marker with no bytes."
    service, _, _, worker, work = _task(
        system, acceptance=[criterion, "Report the count."], contract="completion_required",
    )
    original = CodexInstructionReviewer.infer
    seen = []
    marker = "artifact.0.0"

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        first = inputs["mode"] == "full"
        checks = [dict(criterion_id="task_2", status="gap" if first else "met",
                       basis="Missing count." if first else "Count is twelve.", evidence_keys=["claim"],
                       compare_with=[], across_items=False, member_keys=[], outside_keys=[])]
        if "task_1" not in inputs.get("carried", []):
            # Attempt to reuse the same assertion even after a deletion or edit.
            checks.append(dict(criterion_id="task_1", status="met", basis="Marker size is zero.",
                               evidence_keys=[marker], compare_with=[], across_items=False,
                               member_keys=[], outside_keys=[],
                               zero_byte_proof=dict(requirement="no bytes", keys=[marker])))
        return SubmissionReview(verdict="revise" if first else "ready", repair_keys=[],
                                checks=checks, impact="Verify both deliverables.", advisory="")

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    empty = _attachment("marker.dat", b"")
    first = _claim(service, worker, work, "first", "Count pending.", artifacts=[empty])
    assert first["report_receipt"]["submission_review"]["verdict"] == "revise"
    replacement = {"carry": empty, "delete": _attachment("other.txt", b"other"),
                   "replace": _attachment("marker.dat", b" ")}[change]
    revised = _claim(service, worker, work, "second", "Count 12.", artifacts=[replacement])
    decision = revised["report_receipt"]["submission_review"]
    initial, delta = seen
    assert initial["changes"][marker] == "" and delta["mode"] == "delta"
    if change == "carry":
        assert delta["carried"] == ["task_1"] and marker not in delta["changes"]
        assert decision["verdict"] == "ready" and decision["checks"][0]["zero_byte_proof"]
    else:
        assert delta["carried"] == []
        if change == "delete":
            assert marker in delta["removed"]
        else:
            assert delta["changes"][marker] == " "
        assert decision["verdict"] == "escalate" and decision["reason"] == "unsubstantiated_check"


@pytest.mark.parametrize("target", ["claim", "answer.0.0", "decision_report.outcome",
                                    "decision_report.verification.0"])
@pytest.mark.parametrize("edit", ["unchanged", "changed", "removed"])
@pytest.mark.parametrize("records_only", [False, True])
def test_uncited_gap_uses_current_content_independently_of_collection_scope(target, edit, records_only):
    from cao_control_plane.submission_review import _scope_delta

    left, right, clean, empty = "evidence.0", "evidence.1", "evidence.2", "artifact.0.0"
    units = {left: {"left": 13}, right: {"right": 12}, clean: "PRIVATE-PASS", empty: "",
             "shared": {"context": "GRAPH-ONLY"}, "artifact.0": {"name": "marker.dat"}}
    order = {"evidence": [left, right, clean], "artifact.0": [empty]}
    if edit != "removed":
        units[target] = "pending" if edit == "unchanged" else "12"
        if target != "claim":
            order.setdefault(target.rsplit(".", 1)[0], []).append(target)
    cited = [left, right] if records_only else []
    checks = [
        dict(criterion_id="report", status="gap", evidence_keys=cited),
        dict(criterion_id="logs", status="met", evidence_keys=[left, right], across_items=True,
             member_keys=[left, right], outside_keys=[target, clean, empty]),
        dict(criterion_id="label", status="met", evidence_keys=[clean]),
        dict(criterion_id="marker", status="met", evidence_keys=[empty]),
    ]
    inputs = {"changes": {left: units[left]}, "removed": [target] if edit == "removed" else [],
              "order": order}
    if edit == "changed":
        inputs["changes"][target] = units[target]
    _scope_delta(inputs, checks, units, set(), {"report": {"logs"}, "logs": {"report"}}, False)
    assert inputs["carried"] == ["label", "marker"]
    assert inputs["previous"]["checks"][0]["evidence_keys"] == cited
    assert inputs["edits_at_findings"] == ([left] if records_only else [])
    if records_only:
        assert left not in inputs["changes"] and "reopened_evidence" not in inputs
    else:
        assert inputs["changes"][left] == {"left": 13}
        assert inputs["reopened_evidence"] == {right: {"right": 12}}
    expected = {key: units[key] for key in cited}
    if edit == "unchanged":
        expected[target] = "pending"
    assert inputs["current_at_findings"] == expected
    assert inputs["removed"] == ([target] if edit == "removed" else [])
    assert (target in inputs["changes"]) == (edit == "changed")
    assert all(value not in json.dumps(inputs) for value in ("PRIVATE-PASS", "GRAPH-ONLY", "marker.dat"))


@pytest.mark.parametrize("answer,delete", [
    ("pending", False), ("APPROVED pending", False), ("pending", True), ("12", False),
])
def test_uncited_answer_gap_does_not_make_log_edits_progress(system, monkeypatch, answer, delete):
    criteria = ["Report the count.", "Both logs and any reported count must agree.", "Supply a label."]
    service, _, _, worker, work = _task(system, acceptance=criteria)
    shared = answer == "APPROVED pending"
    label_key = "claim" if shared else "evidence.2"
    original = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        first = inputs["mode"] == "full"
        visible = {**inputs["changes"], **inputs.get("current_at_findings", {}),
                   **inputs.get("reopened_evidence", {})}
        supplied = visible["claim"].isdigit()
        logs = [key for key in ("evidence.0", "evidence.1") if key in visible]
        checks = [
            dict(criterion_id="task_1", status="met" if supplied else "gap",
                 evidence_keys=["claim"] if supplied else [], compare_with=["task_2"],
                 basis="Count stated." if supplied else "No count reported.",
                 across_items=False, member_keys=[], outside_keys=[]),
            dict(criterion_id="task_2", status="met" if first else "gap", evidence_keys=logs,
                 compare_with=["task_1"], basis="Logs agree." if first else "Reconcile both logs.",
                 across_items=True, member_keys=logs,
                 outside_keys=["claim", *([] if shared else ["evidence.2"])] if first else []),
        ]
        if first or delete:
            checks.append(dict(criterion_id="task_3", status="met", evidence_keys=[label_key],
                               compare_with=[], basis="Label present.", across_items=False,
                               member_keys=[], outside_keys=[]))
        return SubmissionReview(checks=checks, verdict="revise", repair_keys=[], advisory="",
                                impact="Count verification.")

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    right, label = {"right": 12}, {"label": "ARCHIVE-Z61"}
    labels = [] if shared else [label]
    initial = _claim(service, worker, work, "initial", answer if shared else "pending",
                     evidence=[{"left": 12}, right, *labels])
    assert not initial["open_boundaries"]
    rows = [right, label] if delete else [{"left": 13}, right, *labels]
    result = _claim(service, worker, work, "edit", answer, evidence=rows)
    first, delta = seen
    assert delta["criteria"] == first["criteria"]
    assert delta["current_at_findings"] == ({"claim": answer} if not answer.isdigit() else {})
    if not answer.isdigit():
        assert delta["changes"] == ({} if delete else {"evidence.0": {"left": 13}})
        assert delta["edits_at_findings"] == []
        assert delta["previous"]["checks"][0]["evidence_keys"] == []
    assert delta["removed"] == (["evidence.0"] if delete else [])
    if delete:
        # The label changed position when the first row disappeared.
        assert delta["reopened_evidence"] == {"evidence.1": right, "evidence.2": label}
        assert not delta["carried"]
    else:
        assert delta["reopened_evidence"] == {"evidence.1": right}
        assert delta["carried"] == ["task_3"] and "ARCHIVE-Z61" not in json.dumps(delta)
    decision = result["report_receipt"]["submission_review"]
    if not answer.isdigit():
        assert decision["reason"] == "no_repair_evidence" and len(result["open_boundaries"]) == 1
    else:
        assert delta["changes"] == {"claim": "12", "evidence.0": {"left": 13}}
        assert decision["repair_keys"] == ["claim"] and decision["verdict"] == "revise"
        assert not result["open_boundaries"]


@pytest.mark.parametrize("target", ["claim", "answer.0.0", "decision_report.outcome",
                                    "decision_report.verification.0"])
@pytest.mark.parametrize("mixed", [True, False])
def test_uncited_gap_preserves_mixed_answer_only(system, monkeypatch, target, mixed):
    from test_report_first_supervision import _report

    criteria = ["Report the count.", "Compare both logs.", "Supply a label."]
    provider = target.startswith("answer.")
    left, right = ("answer.1.0", "answer.2.0") if provider else ("evidence.0", "evidence.1")
    separate = "answer.3.0" if provider else "evidence.2" if target == "claim" else "claim"
    label_key = target if mixed else separate
    label = "TAG-Q17"
    answer = (label + " " if mixed else "") + "Count pending."
    original = CodexInstructionReviewer.infer
    seen = []

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        first = inputs["mode"] == "full"
        checks = [
            dict(criterion_id="task_1", status="gap", basis="Count missing.", evidence_keys=[],
                 compare_with=["task_2"], across_items=False, member_keys=[], outside_keys=[]),
            dict(criterion_id="task_2", status="met" if first else "gap", basis="Check both logs.",
                 evidence_keys=[left, right], compare_with=["task_1"], across_items=True,
                 member_keys=[left, right], outside_keys=sorted(set(inputs["changes"]) - {left, right, "shared"})
                 if first else []),
        ]
        if first:
            checks.append(dict(criterion_id="task_3", status="met", basis="Label present.",
                               evidence_keys=[label_key], compare_with=[], across_items=False,
                               pass_only_keys=[] if mixed or target == "claim" else [label_key],
                               member_keys=[], outside_keys=[]))
        return SubmissionReview(checks=checks, verdict="revise", repair_keys=[], advisory="",
                                impact="Missing count.")

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    if provider:
        answers = [[answer, line, "Right 12", *([] if mixed else [label])]
                   for line in ("Left 12", "Left 13")]
        _, _, _, dispatcher = _provider(system, answers, acceptance=criteria)
        for _ in answers:
            assert asyncio.run(dispatcher.run_once()) == 1
    else:
        service, _, _, worker, work = _task(system, acceptance=criteria)
        fields = {}
        if target != "claim":
            report = _report(criterion_assessments=[
                dict(criterion_id=f"task_{i}", verdict="met", evidence=condition)
                for i, condition in enumerate(criteria, 1)
            ])
            if target == "decision_report.outcome":
                report.outcome = answer
            else:
                report.verification[0].evidence = answer
            fields["decision_report"] = report
        summary = answer if target == "claim" else "Report." if mixed else label
        for n in (12, 13):
            rows = [{"left": n}, {"right": 12}]
            if label_key == "evidence.2":
                rows.append({"label": label})
            _claim(service, worker, work, str(n), summary, evidence=rows, **fields)
    first, delta = seen
    assert first["mode"] == "full" and delta["mode"] == "delta"
    assert [c["condition"] for c in first["criteria"]] == criteria
    assert delta["criteria"] == first["criteria"]
    assert delta["previous"]["checks"][0]["evidence_keys"] == []
    assert delta["carried"] == ["task_3"]
    assert delta["changes"] == {left: "Left 13" if provider else {"left": 13}}
    assert delta["reopened_evidence"] == {right: first["changes"][right]}
    assert answer in json.dumps(first["changes"][target])
    assert delta["current_at_findings"][target] == first["changes"][target]
    assert json.dumps(delta).count(label) == int(mixed)


@pytest.mark.parametrize("status,citation,exclusive", [
    ("gap", "claim", "claim"),
    ("met", "claim", "decision_report.outcome"),
    ("met", "evidence.0", "evidence.0"),
])
def test_pass_only_requires_a_cited_answer_on_a_pass(status, citation, exclusive):
    from cao_control_plane.submission_review import _checked

    units = {"claim": "Label.", "decision_report.outcome": "Pending.", "evidence.0": "Record."}
    result = SubmissionReview(
        verdict="ready" if status == "met" else "revise", repair_keys=[], impact="Label.", advisory="",
        checks=[dict(criterion_id="a", status=status, basis="Inspect label.", evidence_keys=[citation],
                     pass_only_keys=[exclusive], member_keys=[], outside_keys=[], across_items=False,
                     compare_with=[])],
    )
    review = _checked(result, [{"id": "a"}], units, {}, {}, visible=set(units))
    assert review == {"verdict": "escalate", "reason": "unsubstantiated_check"}


@pytest.mark.parametrize("edit", ["legacy", "changed", "removed"])
def test_pass_only_never_hides_edits_or_assumes_legacy_exclusivity(edit):
    from cao_control_plane.submission_review import _scope_delta

    units = {} if edit == "removed" else {"claim": "Current answer."}
    checks = [dict(criterion_id="count", status="gap", evidence_keys=[]),
              dict(criterion_id="label", status="met", evidence_keys=["claim"])]
    if edit != "legacy":
        checks[1]["pass_only_keys"] = ["claim"]
    inputs = {"changes": units.copy() if edit == "changed" else {},
              "removed": ["claim"] if edit == "removed" else []}
    _scope_delta(inputs, checks, units, set(), {}, False)
    assert inputs["carried"] == (["label"] if edit == "legacy" else [])
    assert inputs["current_at_findings"] == (units if edit == "legacy" else {})
    assert inputs["changes"] == (units if edit == "changed" else {})
    assert inputs["removed"] == (["claim"] if edit == "removed" else [])


@pytest.mark.parametrize("mixed,citation", [
    (False, "records"), (True, "records"), (True, "direct"),
    (False, "empty"), (True, "empty"),
])
def test_count_omission_with_comparison_records(system, monkeypatch, mixed, citation):
    criteria = ["State the final count.", "Both records must agree.", "Supply the approval label."]
    label = "承認ラベル Q17"
    detail = "照合記録　午前の部。通常18行、取消3行。取消行は集計対象外。"
    tail = [label + " " + detail] if mixed else [label, detail]
    answers = [[line, "右21", *tail] for line in ("左21", "左22")]
    left, right, tag = "answer.0.0", "answer.1.0", "answer.2.0"
    answer = tag if mixed else "answer.3.0"
    cited = {"empty": [], "records": [left, right], "direct": [left, right, answer]}[citation]
    seen = []
    original = CodexInstructionReviewer.infer

    def review(self, prompt, inputs, schema):
        if schema is not SubmissionReview:
            return original(self, prompt, inputs, schema)
        seen.append(inputs)
        first = inputs["mode"] == "full"
        checks = [
            dict(criterion_id="task_1", status="gap", basis="Final count missing.",
                 evidence_keys=cited, compare_with=[], across_items=False, member_keys=[], outside_keys=[]),
            dict(criterion_id="task_2", status="met" if first else "gap", basis="Compare records.",
                 evidence_keys=[left, right], compare_with=[], across_items=True,
                 member_keys=[left, right], outside_keys=sorted({tag, answer}) if first else []),
        ]
        if first:
            checks.append(dict(criterion_id="task_3", status="met", basis="Approved.",
                               evidence_keys=[tag], pass_only_keys=[] if mixed else [tag],
                               compare_with=[], across_items=False, member_keys=[], outside_keys=[]))
        return SubmissionReview(checks=checks, verdict="revise", repair_keys=[], advisory="",
                                impact="Final count unavailable.")

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    service, work, _, dispatcher = _provider(system, answers, acceptance=criteria)
    for _ in answers:
        assert asyncio.run(dispatcher.run_once()) == 1
    rows = service.db.fetchall(
        "SELECT data_json FROM events WHERE aggregate_id=? AND event_type='submission.reviewed' "
        "ORDER BY sequence", (work["id"],))
    before, after = [json.loads(row[0])["review"] for row in rows]
    assert before["verdict"] == "revise"
    assert after["verdict"] == "escalate" and after["reason"] == "no_repair_evidence"
    assert [c["status"] for c in after["checks"]] == ["gap", "gap", "met"]
    first, delta = seen
    assert [c["condition"] for c in first["criteria"]] == criteria
    assert delta["criteria"] == first["criteria"] and delta["mode"] == "delta"
    assert delta["previous"]["checks"][0]["evidence_keys"] == cited
    assert delta["edits_at_findings"] == ([left] if cited else [])
    assert delta["carried"] == ["task_3"]
    assert delta["current_at_findings"].get(answer) == tail[-1]
    body = json.dumps(delta, ensure_ascii=False)
    assert all(body.count(text) == 1 for text in ("左22", "右21", detail))
    assert body.count(label) == int(mixed)


@pytest.mark.parametrize("direct", [True, False])
def test_removed_comparison_member_does_not_locate_an_answer(direct):
    from cao_control_plane.submission_review import _scope_delta

    left, right, detail = "evidence.0", "evidence.1", "answer.0.0"
    units = {right: "Right", detail: "Detail", "claim": "Other context"}
    cited = [left, right, detail] if direct else [left, right]
    checks = [
        dict(criterion_id="count", status="gap", evidence_keys=cited),
        dict(criterion_id="logs", status="met", across_items=True, evidence_keys=[right],
             outside_keys=[detail]),
    ]
    inputs = {"changes": {}, "removed": [left], "order": {"answer.0": [detail]}}
    _scope_delta(inputs, checks, units, set(), {}, False, comparison_keys={"logs": [left]})
    assert inputs["previous"]["collection_members"] == {"logs": [right]}
    assert inputs["edits_at_findings"] == [left] and inputs["removed"] == []
    assert inputs["current_at_findings"][left] is None
    assert inputs["current_at_findings"][detail] == "Detail"
    assert ("claim" in inputs["current_at_findings"]) == (not direct)


def test_new_collection_cannot_clear_an_unseen_passage(system, monkeypatch):
    from cao_control_plane.submission_review import _BLOCK

    seen = _judge(monkeypatch, "revise", "ready", gap_keys=("artifact.0.0",))
    judge = CodexInstructionReviewer.infer

    def review(self, prompt, inputs, schema):
        result = judge(self, prompt, inputs, schema)
        if schema is SubmissionReview and inputs["mode"] == "delta":
            result.checks[0].across_items = True
        return result

    monkeypatch.setattr(CodexInstructionReviewer, "infer", review)
    service, _, _, worker, work = _task(system)
    for index, title in enumerate(("Missing", "9 of 10")):
        text = title.ljust(_BLOCK - 1, ".") + "\nUnchanged second section."
        result = _claim(service, worker, work, str(index), "Attached.",
                        artifacts=[_attachment("counts.txt", text.encode())])

    assert len(seen) == 2
    assert seen[1]["order"]["artifact.0"][1] == {"key": "artifact.0.1"}
    assert [p["key"] for p in seen[1]["text_in_order"]["artifact.0"]] == ["artifact.0.0"]
    decision = result["report_receipt"]["submission_review"]
    assert (decision["verdict"], decision["reason"]) == ("escalate", "incomplete_review")
    assert len(result["open_boundaries"]) == 1


@pytest.mark.parametrize("case", ["indexed", "malformed_userinfo", "later_userinfo"])
def test_saved_source_review(system, monkeypatch, case):
    from test_protocols import _modern

    from cao_control_plane.mcp import MCPServer

    seen = _judge(monkeypatch, "ready")
    service, cao, _, worker, work = _task(system, contract="completion_required")
    server = MCPServer(service)
    attempt = work["current_attempt"]

    def call(actor, name, **arguments):
        request = _modern("tools/call", {"name": name, "arguments": arguments})
        response = server.handle_modern(actor, request)
        return response["result"]["structuredContent"]

    def report(kind, **fields):
        return call(
            worker, "cao_report", kind=kind, attempt_id=attempt["id"],
            expected_generation=work["generation"], expected_goal_version=work["goal_version"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"],
            summary="Availability 9 of 10 (90%).", idempotency_key=kind, **fields,
        )

    guide = "Run the local check."
    loopback = "http://127.0.0.1"
    port_expression = "{ports[0]}"
    source = f'+endpoint = f"{loopback}:{port_expression}"'
    if case != "indexed":
        host = "[broken" if case == "malformed_userinfo" else "example.invalid"
        source += "\nhttps://" + "x" * 4 + "@" + host
    files = [_attachment("guide.txt", guide.encode()), _attachment("check.patch", source.encode())]
    saved = report("artifact", artifacts=files)["report_receipt"]["artifacts"]

    def read(file):
        item = next(a for a in saved if a["name"] == file["name"])
        return call(
            cao, "cao_read_artifact", work_item_id=work["id"], attempt_id=attempt["id"],
            artifact_id=item["id"], expected_digest=file["digest"], expected_media_type="text/plain",
            byte_offset=0, max_bytes=65536, idempotency_key="read-" + file["name"],
        )

    assert read(files[0])["content"] == guide
    result = read(files[1])
    claim = report("completion_claim")
    errors = [value["error"] for value in (result, claim) if "error" in value]
    if case != "indexed":
        assert source.splitlines()[-1] not in json.dumps([result, claim, seen])
        assert "artifact_content_contains_generic_credential" in json.dumps(result["error"])
        assert claim["report_receipt"]["submission_review"]["reason"] == "incomplete_evidence"
        assert not seen
    else:
        assert not errors, json.dumps(errors)
        assert result["content"] == source
        assert claim["report_receipt"]["submission_review"]["verdict"] == "ready"
        review, = seen
        assert set(claim["report_receipt"]["completion_artifact_ids"]) == {a["id"] for a in saved}
        assert {
            review["changes"][key]["name"]: review["changes"][key + ".0"]
            for key in ("artifact.0", "artifact.1")
        } == {"guide.txt": guide, "check.patch": source}
