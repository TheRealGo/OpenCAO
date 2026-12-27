"""A passed proxy, an actual failure, and a successful end-user outcome are different facts."""
from __future__ import annotations

import json
import sqlite3
from contextlib import closing, nullcontext
from itertools import count
from unittest.mock import patch

import pytest
from conftest import business_purpose_contract
from pydantic import ValidationError as SchemaError
from test_worker_business_purpose import (
    _connect_seeded_managed_runtime,
    _disposition,
    _instruction,
    _purpose,
    _turn,
    _worker,
)

from cao_control_plane.database import Database
from cao_control_plane.errors import ValidationError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import (
    CheckpointNextInput,
    PredictionCheck,
    ReportInput,
    ReviewInput,
    SetWorkerPurposeInput,
    WorkerPurposeContract,
)
from cao_control_plane.service import ControlPlane
from cao_control_plane.supervision_memory import search_memories_tx

SCENE = {
    "beneficiary": "A person working at their desk", "situation": "Normal office noise on a laptop",
    "action": "Ask aloud to open the calendar", "observable_result": "The calendar window appears",
}
HYPOTHESIS = "The recording opens the calendar in the test harness."
LESSON = {
    "primary_abstraction": "Calendar voice launch requires live microphone testing.",
    "cue_anchors": ["calendar", "voice launch", "microphone"],
    "value": "An injected recording skipped the microphone. Test live input before judging usability.",
}


def _setup(system, *, capture_worker=None, action=SCENE["action"], prediction=HYPOTHESIS, dependent=True):
    service, actor, ids = _worker(system)
    contract = business_purpose_contract()
    contract.update(future={**SCENE, "action": action}, outcome="Open the requested app by voice.", criteria=[
        {"id": "capture", "condition": "The microphone captures the request.", "evidence": "Live recording."},
        {"id": "launch", "condition": "The requested window appears.", "evidence": "Visible window.",
         "depends_on": ["capture"] if dependent else []},
    ])
    service.set_worker_purpose(actor, SetWorkerPurposeInput(
        worker_thread_id=ids["thread_id"], purpose="Use an application hands-free at the desk.",
        contract=contract, reason="The requester needs real voice operation.", idempotency_key="speech"))
    worker = _connect_seeded_managed_runtime(service, ids)
    if capture_worker is not None:
        capture_worker.update(worker)
    work = _instruction(service, actor, ids, "Run a recorded sample through the test harness.",
                        prediction=prediction, completion_contract="no_artifact_expected",
                        purpose_contribution={"criterion_ids": ["launch"], "reason": "Isolate the app launch."})
    attempt = work["current_attempt"]
    report = service.report(worker, attempt["id"], ReportInput(
        kind="completion_claim", expected_goal_version=work["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"],
        expected_generation=work["generation"], summary="Finished the comparison.",
        idempotency_key="scene-report"))
    return service, actor, ids, report


def _review(work, outcome="proxy_only", **changes):
    fields = dict(
        attempt_id=work["current_attempt"]["id"], expected_purpose_version=1, verdict="ok",
        summary="The requested comparison was performed.", idempotency_key="scene-review",
        criterion_assessments=[{"criterion_id": "task_instruction", "verdict": "met",
                                "evidence": "The test execution is recorded."}],
        prediction_check={"verdict": "matched", "outcome": outcome,
                          "observed": "Replay succeeded. The live microphone has not been exercised."},
    )
    return ReviewInput(**{**fields, **changes})


def _accept(service, actor, work, turn, **changes):
    fields = dict(kind="achieved", reason="All checkpoints passed.", evidence="Observed the end state.",
                  criterion_assessments=[{"criterion_id": k, "verdict": "met", "evidence": "Checked."}
                                         for k in ("capture", "launch")])
    request = _disposition(work, turn, version=work["worker_purpose"]["version"]).model_copy(
        update={"next_action": CheckpointNextInput(**{**fields, **changes})})
    return service.dispose_boundary(actor, work["open_boundaries"][0]["id"], request)


def test_prediction_is_required_before_any_assignment_and_scene_is_not_inferred(system):
    service, actor, ids = _worker(system)
    contract = business_purpose_contract()
    del contract["future"]
    with pytest.raises(ValidationError, match="future"):
        service.set_worker_purpose(actor, SetWorkerPurposeInput(
            worker_thread_id=ids["thread_id"], purpose="Stable operation.", reason="Required.",
            contract=contract, idempotency_key="no-future"))
    _purpose(service, actor, ids)
    with pytest.raises(ValidationError, match="Predict"):
        _instruction(service, actor, ids, "Perform a measurement.", prediction=None)
    with pytest.raises(ValidationError, match="cannot replace"):
        _instruction(service, actor, ids, "Perform a measurement.", initial_future=SCENE)
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0


@pytest.mark.parametrize("dep", ["missing", "reliability"])
def test_prerequisites_must_be_known_and_acyclic(dep):
    contract = business_purpose_contract()
    contract["criteria"][0]["depends_on"] = [dep]
    with pytest.raises(SchemaError):
        WorkerPurposeContract.model_validate(contract)


def test_report_replays_frozen_scene_and_proxy_pass_cannot_finish_even_with_all_checks(system):
    service, actor, ids, work = _setup(system)
    service = ControlPlane(Database(system["settings"]), system["settings"])
    server = MCPServer(service)
    notice = service.get_inbox(actor)["items"][0]
    item = server.call_tool(actor, "cao_get_inbox", {"message_id": notice["id"]})["items"][0]
    assert item["futura"]["future"] == SCENE
    assert item["futura"]["prediction"] == HYPOTHESIS
    turn = _turn(service, actor, work)
    assert turn["purpose_progress"]["ready_conditions"] == ["capture"]
    assert turn["purpose_progress"]["criteria"]["launch"]["waiting_for"] == ["capture"]
    with pytest.raises(ValidationError, match="frozen prediction"):
        service.review(actor, _review(work, prediction_check=None))
    service.review(actor, _review(work))
    with pytest.raises(ValidationError, match="intended use"):
        _accept(service, actor, work, turn)
    assert service.get_work(work["id"], actor)["purpose_continuations"] == []
    _accept(service, actor, work, turn, kind="continue", criterion_assessments=[
        {"criterion_id": "launch", "verdict": "unverified", "evidence": "Only a recorded sample."}],
        next_instruction={"worker_thread_id": ids["thread_id"], "expected_purpose_version": 1,
                          "instruction": "Measure microphone capture in the office.",
                          "prediction": "The microphone captures the actual utterance in office noise.",
                          "purpose_contribution": {"criterion_ids": ["capture"], "reason": "Check real input."},
                          "idempotency_key": "real-capture"})
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 2
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 0


def test_real_failure_teaches_once_and_a_new_task_recalls_it(system):
    service, actor, ids, work = _setup(system)
    check = {"verdict": "matched", "observed": "Playback passed but the live microphone failed.",
             "outcome": "direct_failure", "lesson": LESSON}
    request = _review(work, prediction_check=check)
    service.review(actor, request)
    service.review(actor, request)
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 1
    reference = next(x for x in service.get_work(work["id"], actor)["reviews"][-1]["evidence"]
                     if x["kind"] == "prediction_check")
    assert reference["outcome"] == "direct_failure" and reference["memory_revision"] == 1
    with pytest.raises(ValidationError, match="intended use"):
        _accept(service, actor, work, _turn(service, actor, work))
    new = _instruction(service, actor, ids, "Investigate calendar voice launch through the microphone.",
                       prediction="The microphone records the trigger.",
                       purpose_contribution={"criterion_ids": ["capture"], "reason": "Check live capture."})
    assert not new["supervision_memory"]["recall"]["memories"]  # Exact Work history stays separate.
    hits = new["purpose_progress"]["lessons"]
    assert reference["memory_id"] in {h["memory_id"] for h in hits}


def test_missed_prediction_requires_safe_lesson_and_rollback_leaves_no_trace(system):
    service, actor, _, work = _setup(system)
    with pytest.raises(SchemaError):
        PredictionCheck(verdict="missed", observed="Launch failed.", outcome="not_tested")
    check = {"verdict": "missed", "observed": "Launch failed.", "outcome": "not_tested", "lesson": LESSON}
    with (patch.object(service, "_event", side_effect=RuntimeError("rollback")),
          pytest.raises(RuntimeError, match="rollback")):
        service.review(actor, _review(work, prediction_check=check))
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 0
    assert service.db.fetchone("SELECT count(*) FROM reviews")[0] == 0
    with service.db.connection_scope() as connection:
        from cao_control_plane.models import MemorySearchInput
        assert not search_memories_tx(connection, actor, MemorySearchInput(query="calendar"))["memories"]


def test_direct_outcome_can_finish_only_with_evidence_for_every_condition(system):
    service, actor, _, work = _setup(system)
    turn = _turn(service, actor, work)
    service.review(actor, _review(work, prediction_check={
        "verdict": "matched", "outcome": "direct_success",
        "observed": "Playback passed. The live voice command also opened the calendar at the desk."}))
    with pytest.raises(ValidationError, match="every fixed"):
        _accept(service, actor, work, turn, criterion_assessments=[])
    _accept(service, actor, work, turn)
    assert service.get_work(work["id"], actor)["purpose_progress"]["last_decision"]["kind"] == "achieved"


def test_pre_futura_purpose_acquires_one_scene_without_a_new_version(system):
    from cao_control_plane.worker_purpose import purpose_packet

    service, actor, ids = _worker(system)

    def old_packet(**fields):
        fields["contract"].pop("future")
        return purpose_packet(**fields)

    with patch("cao_control_plane.service.purpose_packet", old_packet):
        original = _purpose(service, actor, ids)
    assert "future" not in original["contract"]
    with pytest.raises(ValidationError, match="initial_future"):
        _instruction(service, actor, ids, "Verify capture.")
    worker = _connect_seeded_managed_runtime(service, ids)
    scene = dict(beneficiary="Service operator", situation="An interruption during normal operation",
                 action="Resume processing", observable_result="Service recovers without manual intervention.")
    prediction = "The service recovers without manual intervention within five minutes."
    first = _instruction(service, actor, ids, "Measure recovery.", initial_future=scene,
                         prediction=prediction, completion_contract="no_artifact_expected")
    service = ControlPlane(Database(system["settings"]), system["settings"])
    attempt = first["current_attempt"]
    reported = service.report(worker, attempt["id"], ReportInput(
        kind="completion_claim", expected_goal_version=first["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"],
        expected_generation=first["generation"], summary="Recovery required a manual restart.",
        idempotency_key="legacy-report"))
    notice = next(i for i in service.get_inbox(actor)["items"] if i["work_item_id"] == first["id"])
    item = MCPServer(service).call_tool(actor, "cao_get_inbox", {"message_id": notice["id"]})["items"][0]
    assert item["futura"]["prediction"] == prediction
    assert item["futura"]["future"] == scene
    turn = _turn(service, actor, reported)
    service.review(actor, _review(reported, prediction_check=dict(
        verdict="missed", outcome="direct_failure", observed="Recovery required a manual restart.",
        lesson=dict(primary_abstraction="Measure recovery before operator intervention.",
                    cue_anchors=["service recovery"], value="Manual restart masked a failed automatic restart."))))
    _accept(service, actor, reported, turn, kind="continue", reason="Repair automatic recovery.",
            criterion_assessments=[dict(criterion_id="reliability", verdict="unmet", evidence="Manual restart.")],
            next_instruction=dict(worker_thread_id=ids["thread_id"], expected_purpose_version=1,
                                  instruction="Locate the missing recovery signal.",
                                  prediction="The log identifies where automatic recovery stopped.",
                                  idempotency_key="legacy-followup"))
    progress = service.get_work(first["id"], actor)["purpose_progress"]
    other = service.get_work(progress["last_decision"]["next_work_item_id"], actor)
    assert other["id"] != first["id"]
    assert service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0] == 2
    assert first["worker_purpose"] == other["worker_purpose"] == original
    assert other["purpose_progress"]["future"] == scene
    assert progress["ready_conditions"] == ["reliability"]
    with pytest.raises(ValidationError, match="cannot replace"):
        _instruction(service, actor, ids, "Change method.", initial_future={**SCENE, "action": "Play a file."})


@pytest.mark.parametrize("prior", ["open", "partial", "achieved"])
def test_later_real_failure_invalidates_an_older_success(system, prior):
    worker = {}
    service, actor, ids, work = _setup(system, capture_worker=worker)
    turn = _turn(service, actor, work)
    service.review(actor, _review(work, prediction_check={
        "verdict": "matched", "outcome": "direct_success",
        "observed": "The calendar opened on the first spoken request at the desk."}))
    second = _instruction(service, actor, ids, "Repeat the spoken request at the desk.",
                          completion_contract="no_artifact_expected",
                          prediction="The calendar opens on the next request.",
                          purpose_contribution={"criterion_ids": ["launch"], "reason": "Check repeatability."})
    attempt = second["current_attempt"]
    if prior == "achieved":
        _accept(service, actor, work, turn)
    elif prior == "partial":
        _accept(service, actor, work, turn, kind="continue", next_work_item_id=second["id"])
        assert service.get_work(work["id"], actor)["purpose_progress"]["remaining"] == []
    report = service.report(worker, attempt["id"], ReportInput(
        kind="completion_claim", expected_goal_version=second["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"],
        expected_generation=second["generation"], summary="Repeat did not open the app.",
        idempotency_key="second-report"))
    retry_turn = service.acquire_reasoner_turn(
        actor, report["id"], boundary_id=report["open_boundaries"][0]["id"],
        expected_generation=report["generation"], idempotency_key="repeat-turn")
    request = _review(report, idempotency_key="second-review", prediction_check={
        "verdict": "missed", "outcome": "direct_failure", "observed": "Repeat failed.", "lesson": LESSON})
    service.review(actor, request)
    service.review(actor, request)
    service = ControlPlane(Database(system["settings"]), system["settings"])
    if prior != "open":
        progress = service.get_work(work["id"], actor)["purpose_progress"]
        assert progress["last_decision"]["kind"] == ("reconsider" if prior == "achieved" else "continue")
        assert progress["criteria"]["capture"]["verdict"] == "met"
        assert progress["ready_conditions"] == ["launch"]
    else:
        with pytest.raises(ValidationError, match="later real-world failure"):
            _accept(service, actor, work, turn)
    _accept(service, actor, report, retry_turn, kind="continue", reason="Repair the failure.",
            criterion_assessments=[dict(criterion_id="launch", verdict="unmet", evidence="No window.")],
            next_instruction=dict(worker_thread_id=ids["thread_id"], expected_purpose_version=1,
                                  instruction="Diagnose the missing window.", prediction="Isolate the cause.",
                                  purpose_contribution={"criterion_ids": ["launch"], "reason": "Restore use."},
                                  idempotency_key="repair"))
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 3
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 1
    current = service.get_work(report["id"], actor)
    assert current["purpose_progress"]["last_decision"]["next_work_item_id"]
    assert current["purpose_continuations"][0]["state"] == "assigned"


def test_new_scene_combines_relevant_experiences_instead_of_repeating_one_match():
    from cao_control_plane.futura import complementary_lessons

    memories = [{"memory_id": str(i), "revision": 1, "primary_abstraction": label, "cue_anchors": [cue]}
                for i, (label, cue) in enumerate([
                    ("input level", "microphone"), ("input level again", "microphone"),
                    ("input level once more", "microphone"), ("background noise", "office"),
                    ("confirm the window", "calendar")])]
    hits = complementary_lessons(memories, ["microphone", "office", "calendar"])
    assert [hit["memory_id"] for hit in hits] == ["0", "3", "4"]


def test_reverse_plan_shares_prerequisites_and_keeps_independent_steps(system):
    from cao_control_plane.futura import project_tx

    deps = {"launch": ["intent"], "verify": ["capture"], "intent": ["capture"], "capture": [], "access": []}
    purpose = {"contract": {"future": SCENE, "criteria": [{"id": k, "depends_on": v} for k, v in deps.items()]}}
    result = {"criteria": {k: {"verdict": "unverified"} for k in deps}}
    with system["service"].db.connection_scope() as connection:
        project_tx(connection, purpose, result)
    assert result["ready_conditions"] == ["capture", "access"]
    assert result["criteria"]["launch"]["waiting_for"] == ["intent"]


@pytest.mark.parametrize("turnover", [False, True], ids=["same-cao", "maintenance-handoff"])
def test_cao_acts_on_unmet_purpose_after_final_notice_and_preserves_hold(system, tmp_path, turnover):
    """Rebuild the decision from durable evidence alone. Normal operation needs no replacement."""
    from test_purpose_continuation import (
        _card_notice,
        _handle,
        _new_thread,
        _same_project_conversation,
    )

    from cao_control_plane import purpose_continuation
    from cao_control_plane.models import CloseCAOConversationInput

    service, actor, ids = _worker(system)
    scene = dict(beneficiary="A requester entrusting a result to CAO",
                 situation="The last of several reports arrives after a long session.",
                 action="Leave the requested outcome in CAO's hands without repeating the direction.",
                 observable_result="The next authorized gap is acted on and the held task stays on hold.")
    contract = business_purpose_contract()
    contract.update(future=scene, outcome="Continue to a usable result without requiring another reminder or a new supervisor.", criteria=[
        {"id": "decide", "condition": "A runnable priority is chosen.", "evidence": "An actual assignment.",
         "depends_on": ["context"]},
        {"id": "context", "condition": "The original conditions and holds survive.", "evidence": "Readback."},
    ])
    service.set_worker_purpose(actor, SetWorkerPurposeInput(
        worker_thread_id=ids["thread_id"], contract=contract, purpose="Sustain autonomous supervision.",
        reason="Preserve the entrusted outcome after handoff.", idempotency_key="supervision-purpose"))
    held = _new_thread(service, actor, tmp_path, suffix="hold")
    other = _new_thread(service, actor, tmp_path, suffix="available")
    server = MCPServer(service)
    inbox = [_card_notice(system, actor, held, "wait"), _card_notice(system, actor, other, "low"),
             _card_notice(system, actor, ids["thread_id"], "high")]
    for message in inbox[:-1]:
        assert "assignment_review" not in _handle(server, actor, message)
    decision = _handle(server, actor, inbox[-1])["assignment_review"]
    # Drop all transient planning state. Only an exceptional maintenance
    # turnover changes the principal's attachment.
    owner = actor
    if turnover:
        owner = _same_project_conversation(service, actor, suffix="next-supervisor")
        service.close_cao_conversation(actor, CloseCAOConversationInput(idempotency_key="turnover"))
        purpose_continuation.handoff_observations(
            service, system["cao"], actor["_cao_attachment_id"], owner["_cao_attachment_id"])
    fresh = MCPServer(ControlPlane(Database(system["settings"]), system["settings"]))
    current = fresh.call_tool(owner, "cao_list_managed_workers", {})["assignment_review"]
    for view in [decision, current]:
        assert [c["worker_thread_id"] for c in view["candidates"]] == [ids["thread_id"], other]
        top = view["candidates"][0]
        assert top["future"] == scene and top["ready_conditions"] == ["context"]
        assert top["criteria"]["decide"]["waiting_for"] == ["context"]
    request = dict(worker_thread_id=top["worker_thread_id"], expected_purpose_version=top["expected_purpose_version"],
                   prediction="The current evidence identifies the highest priority gap and preserves the hold.",
                   purpose_contribution={"criterion_ids": top["ready_conditions"], "reason": "Check remaining inputs."},
                   instruction="Compare the authorized priorities and held items before assigning the next step.",
                   idempotency_key="priority-gap")
    sent = fresh.call_tool(owner, "cao_instruct_worker_thread", request)
    replay = fresh.call_tool(owner, "cao_instruct_worker_thread", request)
    assert sent["task"]["work_item_id"] == replay["task"]["work_item_id"]
    [remaining] = fresh.call_tool(owner, "cao_list_managed_workers", {})["assignment_review"]["candidates"]
    assert remaining["worker_thread_id"] == other
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 1
    assert service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0] == 1
    assert not service.db.fetchone("SELECT id FROM work_items WHERE managed_worker_thread_id=?", (held,))


def test_discovery_sees_lessons_before_the_plan_is_committed_and_revises_it(system, monkeypatch):
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    infer = CodexInstructionReviewer.infer
    recordings = []

    def observe(self, prompt, inputs, schema):
        from cao_control_plane.futura import Rehearsal
        if not issubclass(schema, Rehearsal):
            return infer(self, prompt, inputs, schema)
        service = system["service"]
        with service.db.connection_scope() as conn:
            conn.execute("BEGIN IMMEDIATE")
            recordings.append((conn.execute("SELECT count(*) FROM worker_purpose_revisions").fetchone()[0],
                               inputs["lessons"], inputs["new_counterevidence"]))
            conn.rollback()
        plan = infer(self, prompt, inputs, schema)
        plan.steps[0].test = "Check the physical microphone." if inputs["lessons"] else "Check the input."
        if inputs["lessons"]:
            plan.lesson_checks[0].criterion_id = plan.steps[0].criterion_id
            plan.lesson_checks[0].test_excerpt = "physical microphone"
            plan.lesson_checks[0].reason = "A recording bypasses the live input."
        return plan

    monkeypatch.setattr(CodexInstructionReviewer, "infer", observe)
    service, actor, ids, work = _setup(system)
    assert recordings == [(0, [], "")]
    service.review(actor, _review(work, prediction_check={
        "verdict": "missed", "observed": "A recording bypassed the broken microphone.",
        "outcome": "direct_failure", "lesson": LESSON}))
    assert recordings[1][2] == "A recording bypassed the broken microphone."
    current = service.get_work(work["id"], actor)
    assert current["purpose_progress"]["rehearsal"][0]["test"] == "Check the physical microphone."
    contract = current["worker_purpose"]["contract"]
    request = SetWorkerPurposeInput(worker_thread_id=ids["thread_id"], expected_purpose_version=1,
                                   purpose="Provide reliable calendar voice launch.", contract=contract,
                                   reason="Revised purpose.", idempotency_key="second-plan")
    result = service.set_worker_purpose(actor, request)
    assert recordings[2] == (1, [LESSON["primary_abstraction"]], "")
    assert result["rehearsal"][0]["test"] == "Check the physical microphone."
    service.set_worker_purpose(actor, request)
    assert len(recordings) == 3
    assert current["worker_purpose"]["version"] == 1


@pytest.mark.parametrize("bad_quote", [False, True])
def test_conflicting_direct_label_or_invented_quote_cannot_finish(system, monkeypatch, bad_quote):
    from cao_control_plane.futura import Comparison
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    service, actor, _, work = _setup(system)
    turn = _turn(service, actor, work)
    service.review(actor, _review(work, outcome="direct_success"))

    def compare(_self, _prompt, inputs, schema):
        assert schema is Comparison
        assert inputs["future"] == SCENE and inputs["prediction"] == HYPOTHESIS
        assert inputs["scope"] == work["worker_purpose"]["contract"]["scope"]
        assert inputs["outcome"] == work["worker_purpose"]["contract"]["outcome"]
        assert inputs["report"] == "Finished the comparison."
        assert "has not been exercised" in inputs["observed"]
        assert len(inputs["rehearsal"]) == 2
        assert all(set(s) == {"criterion_id", "prerequisite", "requires"} for s in inputs["rehearsal"])
        assert inputs["rehearsal"][1]["prerequisite"] == "The requested window appears."
        return Comparison(required="Test the intended use.", entry_quote="", bypassed=None, coverage=[], demonstrated=bad_quote, quote="The microphone worked." if bad_quote else "",
                          finding="Check a spoken request at the desk.")

    monkeypatch.setattr(CodexInstructionReviewer, "infer", compare)
    with pytest.raises(ValidationError, match="Direct observation"):
        _accept(service, actor, work, turn)
    assert service.get_work(work["id"], actor)["purpose_continuations"] == []


@pytest.mark.parametrize("accepted", [False, True])
def test_requester_rejection_reopens_only_exact_proof_without_a_new_assignment(system, accepted):
    from cao_control_plane.models import RequesterDecisionInput

    service, actor, _, work = _setup(system)
    turn = _turn(service, actor, work)
    service.review(actor, _review(work, prediction_check={
        "outcome": "direct_success", "verdict": "matched",
        "observed": "The calendar opened at the desk after a live spoken request."}))
    _accept(service, actor, work, turn)
    current = service.get_work(work["id"], actor)
    assert current["purpose_progress"]["last_decision"]["kind"] == "achieved"
    decision = RequesterDecisionInput(
        review_id=current["reviews"][0]["id"], expected_purpose_version=1,
        verdict="rejected", summary="In routine use the live microphone does not work.",
        conversation_evidence_id="feedback-1", idempotency_key="reject")
    if accepted:
        service.record_requester_decision(actor, decision.model_copy(update={
            "verdict": "accepted", "summary": "Initially worked.", "idempotency_key": "accept",
            "conversation_evidence_id": "initial-feedback"}))
    response = service.record_requester_decision(actor, decision)
    assert response["purpose_progress"]["last_decision"]["kind"] == "reconsider"
    assert service.record_requester_decision(actor, decision) == response
    if accepted:
        assert service.db.fetchone("SELECT verdict FROM requester_decisions")[0] == "accepted"
        assert service.db.fetchone("SELECT state FROM work_items")[0] == "completed"
    updated = service.get_work(work["id"], actor)
    assert updated["purpose_progress"]["last_decision"]["kind"] == "reconsider"
    assert updated["purpose_progress"]["ready_conditions"] == ["capture"]
    assert updated["worker_purpose"] == current["worker_purpose"]
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 1


def _external_purpose(service, actor, thread, version, steps):
    """Exercise the real purpose write and readback with a deterministic planner."""
    from cao_control_plane.futura import ExternalWait, Rehearsal, Step
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    contract = business_purpose_contract()
    contract["criteria"] = []
    plan = []
    for key, (condition, subject, change, blocker, event) in steps.items():
        contract["criteria"].append({"id": key, "condition": condition, "evidence": "Direct observation."})
        wait = ExternalWait(subject=subject, change=change, blocked_by=blocker) if subject else None
        plan.append(Step(criterion_id=key, requires=[], prerequisite=event, external_wait=wait,
                         counterexample="The input is still missing.", test="Read the source record."))
    with patch.object(CodexInstructionReviewer, "infer", return_value=Rehearsal(steps=plan, lesson_checks=[])):
        service.set_worker_purpose(actor, SetWorkerPurposeInput(
            worker_thread_id=thread, expected_purpose_version=version, contract=contract,
            purpose="Process the required inputs.", reason="A fixed dependency was identified.",
            idempotency_key=f"input-{thread}-{version}",
        ))


_APPROVAL = ("担当者の申請書の承認が必要", "申請書", "承認", "申請書の承認待ち", "担当者が申請書を承認した時")
_INVOICE = ("経理担当が請求書を共有する", "請求書", "共有", "経理担当から請求書の共有待ち", "経理担当が請求書を共有した時")
_FEED = ("The vendor must restore the feed.", "feed", "restore",
         "waiting for the vendor to restore the feed", "the vendor restores the feed")


@pytest.mark.parametrize("independent", [False, True])
def test_stop_honors_only_the_ready_condition_waiting_for_requester(system, tmp_path, monkeypatch, independent):
    from test_purpose_continuation import _handle

    from cao_control_plane.adaptation import AdaptationStore, run_native_hook
    from cao_control_plane.config import Settings
    from cao_control_plane.models import BoundaryDispositionInput

    service, actor, ids = _worker(system)
    contract = business_purpose_contract()
    contract["criteria"].append({
        "id": "coverage", "condition": "Check field coverage.", "evidence": "Measured coverage.",
        "depends_on": [] if independent else ["reliability"],
    })
    service.set_worker_purpose(actor, SetWorkerPurposeInput(
        worker_thread_id=ids["thread_id"], contract=contract, purpose="Measure field reliability.",
        reason="Verify real conditions.", idempotency_key="field-purpose"))
    worker = _connect_seeded_managed_runtime(service, ids)
    work = _instruction(service, actor, ids, "Measure the supplied field sample.",
                        purpose_contribution={"criterion_ids": ["reliability"], "reason": "Check the sample."})
    attempt = work["current_attempt"]
    report = service.report(worker, attempt["id"], ReportInput(
        kind="blocker", expected_goal_version=work["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"],
        expected_generation=work["generation"], summary="The private sample is missing.",
        idempotency_key="missing-sample"))
    turn = _turn(service, actor, report)
    service.dispose_boundary(actor, report["open_boundaries"][0]["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_purpose_version=1,
        expected_generation=report["generation"], kind="wait_user", requester_input_kind="private_information",
        reason="Only the requester has the sample.", instruction="Supply the field sample.",
        resume_condition="The sample is available."))
    server = MCPServer(service)
    notice = service.get_work(work["id"], actor)["requester_escalation"]["message_id"]
    blocker = next(m["id"] for m in service.get_inbox(actor)["items"] if m["kind"] == "blocker")
    _handle(server, actor, blocker)
    server.call_tool(actor, "cao_ack", {"message_ids": [notice]})
    before = service.list_managed_workers(actor, after_report=True)
    assert before[0]["purpose_progress"]["ready_conditions"][0] == "reliability"
    final = server.call_tool(actor, "cao_mark_handled", {
        "message_id": notice, "evidence": "Asked for the missing field sample.", "expected_purpose_version": 1,
    })
    # A fresh requester turn may contain the answer.
    assert "reliability" in service.list_managed_workers(actor)[0]["purpose_progress"]["ready_conditions"]
    if independent:
        assert final["assignment_review"]["candidates"][0]["ready_conditions"] == ["coverage"]
    else:
        assert "assignment_review" not in final
    session = service.db.fetchone("SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
                                  (actor["_cao_attachment_id"],))[0]
    monkeypatch.setattr(Settings, "load", classmethod(lambda cls, path=None: service.settings))
    store = AdaptationStore(tmp_path / "local")
    with store.transaction() as conn:
        conn.execute("INSERT INTO notification_turns(session_id,turn_id,message_id) VALUES(?,?,?)",
                     (session, "report", notice))
    event = {"hook_event_name": "Stop", "session_id": session, "turn_id": "report"}
    result = run_native_hook(store, event, None)
    if independent:
        assert result["decision"] == "block" and ids["thread_id"] in result["reason"]
    else:
        assert result == {}
        _purpose(service, actor, ids, version=1)
        assert run_native_hook(store, event, None)["decision"] == "block"


def test_stop_rechecks_action_after_final_notice_for_a_free_gap(system, tmp_path, monkeypatch):
    from test_purpose_continuation import _card_notice, _handle, _new_thread

    from cao_control_plane.adaptation import AdaptationStore, run_native_hook
    from cao_control_plane.config import Settings

    service, actor, ids = _worker(system)
    _purpose(service, actor, ids)
    held = _new_thread(service, actor, tmp_path, suffix="stay-paused")
    pending = _card_notice(system, actor, ids["thread_id"], "high")
    hold = _card_notice(system, actor, held, "wait")
    session = service.db.fetchone("SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
                                 (actor["_cao_attachment_id"],))[0]
    monkeypatch.setattr(Settings, "load", classmethod(lambda cls, path=None: service.settings))
    store = AdaptationStore(tmp_path / "local")
    event = {"hook_event_name": "Stop", "session_id": session, "turn_id": "report-1"}
    with store.transaction() as conn:
        conn.executemany("INSERT INTO notification_turns(session_id,turn_id) VALUES(?,?)",
                         [(session, "report-1"), (session, "report-2"), (session, "report-3")])
    server = MCPServer(service)
    _handle(server, actor, hold)
    assert not run_native_hook(store, event, None, "feedback")
    _handle(server, actor, pending)
    result = run_native_hook(store, event, None, "feedback")
    assert result["decision"] == "block"
    assert ids["thread_id"] in result["reason"] and held not in result["reason"]
    assert run_native_hook(store, event, None, "feedback")["decision"] == "block"
    continued = {**event, "stop_hook_active": True, "last_assistant_message": "I will do that."}
    # A continuation from an unrelated hook is not a disposition.
    other = {**event, "turn_id": "report-2", "stop_hook_active": True}
    assert run_native_hook(store, other, None, "feedback")["decision"] == "block"
    for placeholder in (
        "保留理由 まだ未着手です 再開条件 次回にします",
        "Blocked by: I have not yet started. Resume when: I get around to it.",
    ):
        result = run_native_hook(store, {**other, "last_assistant_message": placeholder}, None, "feedback")
        assert result["decision"] == "block"
    unresolved = run_native_hook(store, continued, None, "feedback")
    assert unresolved["decision"] == "block"
    assert ids["thread_id"] in unresolved["reason"] and held not in unresolved["reason"]
    dependency = "保留理由 元資料を編集中。再開条件 編集者が確定版を共有した時。"
    independent = {**event, "turn_id": "report-3"}
    wrong_target = run_native_hook(store, {**independent, "last_assistant_message":
        held + " " + dependency}, None, "feedback")
    assert wrong_target["decision"] == "block"
    # A plausible but unrelated explanation cannot excuse this service purpose.
    assert run_native_hook(store, {**independent, "stop_hook_active": True,
                                  "last_assistant_message": dependency}, None, "feedback")["decision"] == "block"
    failed = run_native_hook(store, other, None, "feedback")
    assert failed["continue"] is False and ids["thread_id"] in failed["stopReason"]
    assert "未解決" in failed["stopReason"]
    store = AdaptationStore(tmp_path / "local")
    def subsequent_input(turn):
        prompt = dict(hook_event_name="UserPromptSubmit", session_id=session, turn_id=turn, prompt="Status?")
        return run_native_hook(store, prompt, None, "feedback")
    assert "unresolved supervision failure" in subsequent_input("later-request")["hookSpecificOutput"]["additionalContext"]
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0
    _connect_seeded_managed_runtime(service, ids)
    _instruction(service, actor, ids, "Collect the remaining evidence.")
    assert not run_native_hook(store, continued, None, "feedback")
    assert not run_native_hook(store, {**event, "turn_id": "report-2"}, None, "feedback")
    assert subsequent_input("after-assignment") == {}


@pytest.mark.parametrize("exhausted", [False, True])
def test_notification_read_recovers_from_a_locked_ledger_and_respects_a_hold(
    system, tmp_path, monkeypatch, exhausted,
):
    from test_purpose_continuation import _card_notice, _handle

    from cao_control_plane import adaptation
    from cao_control_plane.config import Settings
    from cao_control_plane.runtime import render_message

    service, actor, ids = _worker(system)
    _purpose(service, actor, ids)
    notice = _card_notice(system, actor, ids["thread_id"], "wait")
    session = service.db.fetchone("SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
                                 (actor["_cao_attachment_id"],))[0]
    monkeypatch.setattr(Settings, "load", classmethod(lambda cls, path=None: service.settings))
    monkeypatch.setattr(adaptation, "default_root", lambda: tmp_path / "local")
    store = adaptation.AdaptationStore(adaptation.default_root())
    service.db.execute("UPDATE message_deliveries SET delivered_at=created_at WHERE message_id=?", (notice,))
    prompt = render_message(service._message_view(service.db.fetchone("SELECT * FROM messages WHERE id=?", (notice,))))
    turn = {"session_id": session, "turn_id": "hold"}
    submit = dict(turn, hook_event_name="UserPromptSubmit", prompt=prompt)
    adaptation.run_native_hook(store, submit, None, "feedback")
    _handle(MCPServer(service), actor, notice)
    stop = dict(turn, hook_event_name="Stop")
    with closing(sqlite3.connect(service.settings.database_path)) as writer:
        writer.execute("PRAGMA locking_mode=EXCLUSIVE")
        writer.execute("BEGIN EXCLUSIVE")
        result = adaptation.run_native_hook(store, stop, None, "feedback")
        assert result["decision"] == "block" and "ledger unavailable" in result["reason"]
    if exhausted:
        with patch("cao_control_plane.purpose_continuation.last_report_gaps_tx",
                   side_effect=sqlite3.OperationalError("database is locked")):
            for _ in range(2):
                assert adaptation.run_native_hook(store, stop, None, "feedback")["decision"] == "block"
            assert adaptation.run_native_hook(store, stop, None, "feedback")["continue"] is False
        assert adaptation.stalled_notifications() == [(session, notice)]
        # A queued report defers the check. Neither the pending read nor a
        # different session's stale hint can count as a verified clear result.
        later = _card_notice(system, actor, ids["thread_id"], "high")
        assert service.reconcile_cao_supervision_obligations() == 0
        assert adaptation.stalled_notifications() == [(session, notice)]
        _handle(MCPServer(service), actor, later)
        with store.transaction() as conn:
            conn.execute("INSERT INTO notification_turns(session_id,turn_id,message_id,stalled) VALUES(?,?,?,1)",
                         ("other", "hold", notice))
        assert service.reconcile_cao_supervision_obligations() == 0
        assert adaptation.stalled_notifications() == [("other", notice)]
    else:
        assert not adaptation.run_native_hook(store, dict(stop, stop_hook_active=True), None, "feedback")
        assert not adaptation.stalled_notifications()
    assert service.reconcile_cao_supervision_obligations() == 0
    assert service.get_inbox(actor)["items"] == []
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0


def test_notification_read_errors_share_the_stop_budget_with_verified_gaps(system, tmp_path, monkeypatch):
    from test_purpose_continuation import _card_notice, _handle

    from cao_control_plane import adaptation
    from cao_control_plane.config import Settings

    service, actor, ids = _worker(system)
    _purpose(service, actor, ids)
    notice = _card_notice(system, actor, ids["thread_id"], "high")
    session = service.db.fetchone("SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
                                 (actor["_cao_attachment_id"],))[0]
    monkeypatch.setattr(Settings, "load", classmethod(lambda cls, path=None: service.settings))
    store = adaptation.AdaptationStore(tmp_path / "local")
    with store.transaction() as conn:
        conn.execute("INSERT INTO notification_turns(session_id,turn_id,message_id) VALUES(?,?,?)",
                     (session, "report", notice))
    _handle(MCPServer(service), actor, notice)
    event = {"hook_event_name": "Stop", "session_id": session, "turn_id": "report"}

    def stop(**overrides):
        return adaptation.run_native_hook(store, {**event, **overrides}, None, "feedback")

    with patch("cao_control_plane.purpose_continuation.last_report_gaps_tx",
               side_effect=sqlite3.OperationalError("database is locked")) as read:
        assert not stop(turn_id="unrelated", stop_hook_active=True)
        first = stop()
        read.assert_called_once()
    assert first["decision"] == "block" and "unknown" in first["reason"]
    assert ids["thread_id"] not in first["reason"] and "database is locked" not in first["reason"]
    assert store.intake(session, "hook-generated", first["reason"]) is None
    assert ids["thread_id"] in stop(stop_hook_active=True)["reason"]
    with patch.object(adaptation, "cao_hook_source", side_effect=sqlite3.OperationalError("database is locked")):
        assert not stop(turn_id="other")
        assert not stop(session_id="other")
        assert stop(stop_hook_active=True)["decision"] == "block"
    failed = stop(stop_hook_active=True)
    assert failed["continue"] is False and ids["thread_id"] in failed["stopReason"]
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0


@pytest.mark.parametrize(("step", "allowed"), [
    (_APPROVAL, True),
    (("納品先で端末の開通が必要", "端末", "開通", "通信会社による端末の開通待ち", "端末の開通を通信会社が確認"), True),
    (("Verify the delivered device.", *_APPROVAL[1:]), False),
    ((_APPROVAL[0], "次回", "到着", "次回の到着待ち", "次回が到着した時"), False),
    ((*_APPROVAL[:4], "担当者が申請書を提出した時"), False),
    ((*_APPROVAL[:4], "担当者が発注書を承認した時"), False),
    ((*_APPROVAL[:3], "申請書の提出待ち", _APPROVAL[4]), False),
])
def test_stop_external_wait_must_be_grounded_in_the_actual_current_condition(
    system, tmp_path, monkeypatch, step, allowed,
):
    from test_purpose_continuation import _card_notice, _handle

    from cao_control_plane.adaptation import AdaptationStore, run_native_hook
    from cao_control_plane.config import Settings

    service, actor, ids = _worker(system)
    thread = ids["thread_id"]
    _external_purpose(service, actor, thread, 0, {"current": step})
    server = MCPServer(service)
    _handle(server, actor, _card_notice(system, actor, thread, "high"))
    review = server.call_tool(actor, "cao_list_managed_workers", {})["assignment_review"]
    [candidate] = review["candidates"]
    assert ("external_wait.blocked_by" in review["instructions"]) is allowed
    assert candidate["ready_conditions"] == ["current"]
    [planned] = candidate["rehearsal"]
    assert ("external_wait" in planned) is allowed
    session = service.db.fetchone("SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
                                  (actor["_cao_attachment_id"],))[0]
    monkeypatch.setattr(Settings, "load", classmethod(lambda cls, path=None: service.settings))
    store = AdaptationStore(tmp_path / "local")
    with store.transaction() as conn:
        conn.execute("INSERT INTO notification_turns(session_id,turn_id) VALUES(?,?)", (session, "report"))
    event = {"hook_event_name": "Stop", "session_id": session, "turn_id": "report"}
    for claim in ("保留理由 次回待ち。再開条件 次回が到着した時。",
                  "保留理由 申請書の承認待ち。再開条件 担当者が申請書を提出した時。"):
        result = run_native_hook(store, dict(event, last_assistant_message=claim), None, "feedback")
        assert result["decision"] == "block" and thread in result["reason"]
    claim = f"保留理由 {step[3]}。再開条件 {step[4]}。"
    result = run_native_hook(store, dict(event, last_assistant_message=claim), None, "feedback")
    if allowed:
        assert not result
        # No durable disposition is created by quoting a matching dependency.
        assert run_native_hook(store, event, None, "feedback")["decision"] == "block"
    else:
        assert result["decision"] == "block"
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0


def test_stop_exempts_only_the_gap_with_a_linked_external_event(system, tmp_path, monkeypatch):
    from test_purpose_continuation import _card_notice, _handle, _new_thread

    from cao_control_plane.adaptation import AdaptationStore, run_native_hook
    from cao_control_plane.config import Settings

    service, actor, ids = _worker(system)
    first = ids["thread_id"]
    second = _new_thread(service, actor, tmp_path, suffix="other-gap")
    _external_purpose(service, actor, first, 0, {"invoice": _INVOICE})
    _external_purpose(service, actor, second, 1, {"approval": _APPROVAL})
    server = MCPServer(service)
    for thread in (first, second):
        _handle(server, actor, _card_notice(system, actor, thread, "high"))
    session = service.db.fetchone("SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
                                  (actor["_cao_attachment_id"],))[0]
    monkeypatch.setattr(Settings, "load", classmethod(lambda cls, path=None: service.settings))
    store = AdaptationStore(tmp_path / "local")
    turns = count()

    def check(text):
        # Each proposed explanation is an independent notification, not another retry.
        turn = f"report-{next(turns)}"
        with store.transaction() as conn:
            conn.execute("INSERT INTO notification_turns(session_id,turn_id) VALUES(?,?)", (session, turn))
        return run_native_hook(store, {"hook_event_name": "Stop", "session_id": session,
            "turn_id": turn, "last_assistant_message": text}, None, "feedback")

    held = first[-8:] + " 保留理由 経理担当から請求書の共有待ち。再開条件 経理担当が請求書を共有した時。"
    approved = second[-8:] + " 保留理由 申請書の承認待ち。再開条件 担当者が申請書を承認した時。"
    assert not check(held + "\n" + approved)
    assert first in check(held.replace("請求書を共有", "勤務表を共有") + "\n" + approved)["reason"]
    assert first in check(held.replace("請求書を共有", "請求書一覧を共有") + "\n" + approved)["reason"]
    assert first in check(held.replace("請求書を共有", "請求書を提出") + "\n" + approved)["reason"]
    for vague in (
        "保留理由 申請書の承認待ち。再開条件 担当者が申請書を提出した時。",
        "保留理由 申請書の承認待ち。再開条件 担当者が申請書を共有した時。",
        "保留理由 申請書の提出待ち。再開条件 担当者が申請書を提出した時。",
        "保留理由 次回待ち。再開条件 次回が到着した時。",
        "保留理由 未着手 再開条件 次回",
        "保留理由 待ち。再開条件 待ちが届いた時。",
        "保留理由 原稿を編集中。再開条件 編集者が復旧した時。",
        "保留理由 作業中。再開条件 作業が完了した時。",
        "保留理由 請求書の到着待ち。再開条件 請求先が復旧した時。",
        "保留理由 経理担当から請求書の到着待ち。再開条件 経理担当が勤務表を共有した時。",
        "保留理由 経理担当から請求書の到着待ち。再開条件 経理担当から勤務表が届いた時。",
        "保留理由 経理担当から請求書の到着待ち。再開条件 経理担当が復旧した時。",
        "保留理由 元資料を編集中。再開条件 編集者が昼食メニューを共有した時。",
        "保留理由 元資料を編集中。再開条件 編集者が別資料の確定版を共有した時。",
        "保留理由 原稿と明細を編集中。再開条件 編集者が確定版を共有した時。",
        "保留理由 経理担当から請求書の到着待ち。再開条件 経理担当が請求書一覧を共有した時。",
        "保留理由 経理担当から請求書一覧の到着待ち。再開条件 経理担当が請求書を共有した時。",
        "保留理由 日程を調整中。再開条件 日程を改めて考えます。",
        "保留理由 請求書の到着待ち。再開条件 編集者が校了原稿を共有した時。",
        "保留理由 まだ未着手です。再開条件 編集者が校了原稿を共有した時。",
        "Blocked by: not started. Resume when: later.",
        "Blocked by pending. Resume when pending arrives.",
        "Blocked by pending work. Resume when work completes.",
        "Blocked by pending bank release. Resume when I have more time for the bank.",
        "Blocked by pending bank release. Resume when the editor sends the manuscript.",
        "Blocked by pending bank release. Resume when the bank sends the settled balance.",
        "Blocked by pending invoice from accounting. Resume when accounting sends the timesheet.",
        "Blocked by pending invoice from accounting. Resume when accounting replies.",
        "Blocked by pending invoice summary from accounting. Resume when accounting sends the invoice.",
    ):
        result = check(held + "\n" + second[-8:] + " " + vague)
        assert result.get("decision") == "block", vague
        assert first not in result["reason"] and second in result["reason"]
    # The same wording is insufficient for a different Worker or a newer purpose.
    assert second in check(held + "\n" + held.replace(first[-8:], second[-8:]))["reason"]
    _external_purpose(service, actor, second, 2, {"feed": _FEED})
    assert second in check(held + "\n" + approved)["reason"]
    feed = second[-8:] + " Blocked by waiting for the vendor to restore the feed. Resume when the vendor restores the feed."
    assert not check(held + "\n" + feed)
    assert second in check(held + "\n" + feed.replace("restores", "checks"))["reason"]
    _external_purpose(service, actor, second, 3, {"approval": _APPROVAL, "feed": _FEED})
    assert second in check(held + "\n" + approved)["reason"]
    assert not check(held + "\n" + approved + "\n" + feed)
    runnable = ("Run an independent check.", "", "", "", "The check is complete.")
    _external_purpose(service, actor, second, 4, {"approval": _APPROVAL, "check": runnable})
    assert second in check(held + "\n" + approved)["reason"]
    # Neither an ambiguous line nor an earlier explanation creates a durable hold.
    reason = check(second[-8:] + " " + held)["reason"]
    assert first in reason and second in reason
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0


def test_stop_requires_a_pending_checkpoint_decision_even_with_blocker_text(system, tmp_path, monkeypatch):
    from test_purpose_continuation import _checkpoint, _next_request, _pending

    from cao_control_plane.adaptation import AdaptationStore, run_native_hook
    from cao_control_plane.config import Settings
    from cao_control_plane.models import AckInput

    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    pending = _pending(service, work)
    messages = service.get_inbox(actor)["items"]
    service.acknowledge(actor, AckInput(message_ids=[item["id"] for item in messages]))
    session = service.db.fetchone("SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
                                 (actor["_cao_attachment_id"],))[0]
    monkeypatch.setattr(Settings, "load", classmethod(lambda cls, path=None: service.settings))
    store = AdaptationStore(tmp_path / "local")
    event = {"hook_event_name": "Stop", "session_id": session, "turn_id": "report",
             "last_assistant_message": "保留理由 元資料を編集中。再開条件 編集者が確定版を共有した時。"}
    with store.transaction() as conn:
        conn.execute("INSERT INTO notification_turns(session_id,turn_id) VALUES(?,?)", (session, "report"))
    result = run_native_hook(store, event, None, "feedback")
    assert result["decision"] == "block" and pending["id"] in result["reason"]
    service.instruct_worker_thread(actor, _next_request(thread, pending))
    assert not run_native_hook(store, event, None, "feedback")


@pytest.mark.parametrize("dependency", ["capture", "cycle", "unknown"])
def test_only_cao_dependencies_govern_readiness(system, monkeypatch, dependency):
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    infer = CodexInstructionReviewer.infer

    def derive(self, prompt, inputs, schema):
        plan = infer(self, prompt, inputs, schema)
        plan.steps[1].requires = ["unknown" if dependency == "unknown" else "capture"]
        if dependency == "cycle":
            plan.steps[0].requires = ["launch"]
        return plan

    monkeypatch.setattr(CodexInstructionReviewer, "infer", derive)
    service, actor, ids = _worker(system)
    contract = business_purpose_contract()
    contract.update(future=SCENE, outcome="Operate by voice.", criteria=[
        {"id": "capture", "condition": "Recognize the spoken request.", "evidence": "Live microphone."},
        {"id": "launch", "condition": "The requested window appears.", "evidence": "Visible window."},
    ])
    request = SetWorkerPurposeInput(worker_thread_id=ids["thread_id"], purpose="Use an app by voice.",
                                    contract=contract, reason="A real request.", idempotency_key="derive")
    if dependency != "capture":
        with pytest.raises(ValidationError) as error:
            service.set_worker_purpose(actor, request)
        assert error.value.details["reason_code"] == ("rehearsal_cycle" if dependency == "cycle"
                                                       else "rehearsal_unknown_condition")
        assert service.db.fetchone("SELECT count(*) FROM worker_purpose_revisions")[0] == 0
        return
    result = service.set_worker_purpose(actor, request)
    assert not result["worker_purpose"]["contract"]["criteria"][1].get("depends_on")
    progress = service.list_managed_workers(actor)[0]["purpose_progress"]
    assert set(progress["ready_conditions"]) == {"capture", "launch"}
    assert "waiting_for" not in progress["criteria"]["launch"]
    assert progress["rehearsal"][1]["suggested_requires"] == ["capture"]
    assert progress["rehearsal"][1]["requires"] == []


@pytest.mark.parametrize("invalid", ["", "orphan", "cycle"])
def test_discovered_prerequisite_is_advisory_until_cao_adopts_it(system, monkeypatch, invalid):
    from cao_control_plane.futura import Rehearsal, Step
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    infer = CodexInstructionReviewer.infer

    def discover(self, prompt, inputs, schema):
        result = infer(self, prompt, inputs, schema)
        if schema is Rehearsal and len(inputs["criteria"]) == 1:
            prerequisite = Step(criterion_id="access", external_wait=None, requires=["read"] if invalid == "cycle" else [],
                                prerequisite="The intended reader has access.",
                                counterexample="Only the author has access.", test="Open as the intended reader.")
            if invalid != "orphan":
                result.steps[0].requires.append("access")
            result.steps.append(prerequisite)
        return result

    monkeypatch.setattr(CodexInstructionReviewer, "infer", discover)
    service, actor, ids = _worker(system)
    contract = business_purpose_contract()
    contract.update(outcome="The reviewer can read the report.", criteria=[
        {"id": "read", "condition": "The reviewer sees the report.", "evidence": "Reviewer's confirmation."}],
        future={"beneficiary": "The reviewer", "situation": "Opening a shared link as a guest",
                "action": "Read the report", "observable_result": "The report text appears."})
    request = SetWorkerPurposeInput(worker_thread_id=ids["thread_id"], purpose=contract["outcome"],
                                    contract=contract, reason="Check delivery.", idempotency_key="reader")
    if invalid:
        with pytest.raises(ValidationError) as exc:
            service.set_worker_purpose(actor, request)
        assert exc.value.details["reason_code"] == ("rehearsal_cycle" if invalid == "cycle"
                                                    else "rehearsal_unrelated_condition")
        return
    purpose = service.set_worker_purpose(actor, request)["worker_purpose"]
    assert [c["id"] for c in purpose["contract"]["criteria"]] == ["read"]
    [candidate] = MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["assignment_review"]["candidates"]
    assert candidate["ready_conditions"] == ["read"]
    assert "access" not in candidate["criteria"]
    step, = candidate["rehearsal"]
    assert step["suggested_requires"] == ["access"]
    assert step["suggested_conditions"][0]["prerequisite"] == "The intended reader has access."
    # Only a new, explicitly authored purpose promotes the proposed condition.
    contract["criteria"][0]["depends_on"] = ["access"]
    contract["criteria"].append(dict(id="access", condition="The guest has access.", evidence="Guest login."))
    adopted = SetWorkerPurposeInput(**{**request.model_dump(), "contract": contract,
        "expected_purpose_version": 1, "idempotency_key": "guest-access"})
    service.set_worker_purpose(actor, adopted)
    [candidate] = MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["assignment_review"]["candidates"]
    assert candidate["ready_conditions"] == ["access"]
    assert candidate["criteria"]["read"]["waiting_for"] == ["access"]
    worker = _connect_seeded_managed_runtime(service, ids)
    work = _instruction(service, actor, ids, "Check existing access without changing permissions.",
                        version=2, completion_contract="no_artifact_expected",
                        prediction="The guest can read the report.",
                        purpose_contribution={"criterion_ids": ["access"], "reason": "Check the guest account."})
    assert work["purpose_contribution"]["criterion_ids"] == ["access"]
    assert "prerequisites" not in work["purpose_contribution"]
    attempt = work["current_attempt"]
    report = service.report(worker, attempt["id"], ReportInput(
        kind="completion_claim", expected_goal_version=work["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"],
        expected_generation=work["generation"], summary="The guest opened and verified the report text.",
        idempotency_key="report"))
    turn = _turn(service, actor, report)
    service.review(actor, _review(report, expected_purpose_version=2, prediction_check={
        "outcome": "direct_success", "verdict": "matched", "observed": "The guest confirmed the report text."}))
    evidence = [{"criterion_id": "read", "verdict": "met", "evidence": "The report text matches."}]
    with pytest.raises(ValidationError, match="every fixed purpose criterion"):
        _accept(service, actor, report, turn, criterion_assessments=evidence)
    evidence.append({"criterion_id": "access", "verdict": "met", "evidence": "Confirmed guest session."})
    _accept(service, actor, report, turn, criterion_assessments=evidence)
    progress = service.get_work(work["id"], actor)["purpose_progress"]
    assert progress["remaining"] == [] and progress["last_decision"]["kind"] == "achieved"


def test_review_does_not_bounce_when_a_planning_delta_disappears(system, monkeypatch):
    from cao_control_plane.futura import Forecast, PlanningDelta
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    service, actor, _, work = _setup(system)
    observation = "Replay succeeded. The microphone was not needed."
    calls = []

    def compare(self, prompt, inputs, schema):
        assert schema is Forecast
        calls.append(inputs)
        # The comparison initially flags a resource difference. On review
        # it recognizes that the forecast was limited to a recording.
        deltas = [PlanningDelta(dimension="resource", estimate="", actual="The microphone was not needed.")]
        return Forecast(verdict="matched", direct_failure=False, quote="Replay succeeded.",
                        planning_deltas=deltas if len(calls) == 1 else [], lesson_supported=False)

    monkeypatch.setattr(CodexInstructionReviewer, "infer", compare)
    check = dict(verdict="matched", outcome="proxy_only", observed=observation)
    with pytest.raises(ValidationError, match="CAO must supply"):
        service.review(actor, _review(work, prediction_check=check))
    retry = _review(work, prediction_check={**check, "lesson": LESSON}, idempotency_key="with-lesson")
    service.review(actor, retry)
    service.review(actor, retry)
    assert len(calls) == 2
    assert calls[1] == {**calls[0], "proposed_lesson": LESSON}
    [review] = service.get_work(work["id"], actor)["reviews"]
    [result] = [e for e in review["evidence"] if e["kind"] == "prediction_check"]
    assert (result["verdict"], result["outcome"]) == ("matched", "proxy_only")
    assert result["memory_decision"] == {"saved": False, "reason_code": "forecast_lesson_unnecessary"}
    assert "memory_id" not in result
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 0


@pytest.mark.parametrize("gap", ["missed", "direct_failure", "resource"])
def test_review_still_rejects_unsupported_lesson_for_a_gap(system, monkeypatch, gap):
    from cao_control_plane.futura import Forecast, PlanningDelta
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    service, actor, _, work = _setup(system)
    observation = "Replay required an extra device."

    def compare(self, prompt, inputs, schema):
        assert schema is Forecast
        return Forecast(verdict="matched", direct_failure=False, quote=observation,
                        planning_deltas=[PlanningDelta(dimension="resource", estimate="", actual=observation)]
                        if gap == "resource" else [], lesson_supported=False)

    monkeypatch.setattr(CodexInstructionReviewer, "infer", compare)
    check = dict(verdict="missed" if gap == "missed" else "matched", observed=observation,
                 outcome="direct_failure" if gap == "direct_failure" else "proxy_only", lesson=LESSON)
    with pytest.raises(ValidationError, match="Narrow CAO's lesson"):
        service.review(actor, _review(work, prediction_check=check))
    assert service.db.fetchone("SELECT count(*) FROM reviews")[0] == 0
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 0


@pytest.mark.parametrize("outcome", ["proxy_only", "not_tested", "direct_success"])
def test_false_match_is_compared_to_exact_forecast_and_learned_once(system, monkeypatch, outcome):
    from cao_control_plane.futura import Forecast
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    service, actor, _, work = _setup(system)
    before = service.get_work(work["id"], actor)["purpose_progress"]["rehearsal"]
    calls = []

    def compare(self, prompt, inputs, schema):
        if schema is Forecast:
            calls.append(inputs)
            return Forecast(verdict="missed", direct_failure=False, quote="No window opened.", planning_deltas=[],
                            lesson_supported="proposed_lesson" in inputs)
        pytest.fail("A task forecast miss alone cannot change the purpose's prerequisites")

    monkeypatch.setattr(CodexInstructionReviewer, "infer", compare)
    check = dict(verdict="matched", outcome=outcome, observed="Replay failed. No window opened.")
    with pytest.raises(ValidationError, match="CAO must supply"):
        service.review(actor, _review(work, prediction_check=check))
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 0
    request = _review(work, prediction_check={**check, "verdict": "missed", "lesson": LESSON})
    service.review(actor, request)
    service.review(actor, request)
    assert calls[1]["proposed_lesson"] == LESSON
    assert calls[:1] == [dict(prediction=HYPOTHESIS, observed=check["observed"], future=SCENE,
                          report="Finished the comparison.")]
    after = service.get_work(work["id"], actor)
    assert after["purpose_progress"]["rehearsal"] == before
    assert after["purpose_progress"]["lessons"][0]["primary_abstraction"] == LESSON["primary_abstraction"]
    evidence = after["reviews"][0]["evidence"]
    [result] = [e for e in evidence if e["kind"] == "prediction_check"]
    assert result["verdict"] == "missed" and result["outcome"] == outcome
    assert result["memory_revision"] == 1
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 1


@pytest.mark.parametrize("accepted", [False, True])
def test_correction_survives_outage_then_replans_without_erasing_independent_evidence(
    system, monkeypatch, tmp_path, accepted,
):
    from cao_control_plane.adaptation import AdaptationStore, run_native_hook
    from cao_control_plane.config import Settings
    from cao_control_plane.futura import LessonEvidence, Reassessment
    from cao_control_plane.instruction_review import CodexInstructionReviewer
    from cao_control_plane.models import MemoryWriteInput, RequesterDecisionInput

    service, actor, _, work = _setup(system)
    turn = _turn(service, actor, work)
    service.review(actor, _review(work, outcome="direct_success"))
    _accept(service, actor, work, turn)
    current = service.get_work(work["id"], actor)
    request = RequesterDecisionInput(
        review_id=current["reviews"][0]["id"], expected_purpose_version=1, verdict="rejected",
        summary="The request was captured. Nothing opened for the reviewer.", conversation_evidence_id="later",
        idempotency_key="new-observation")
    if accepted:
        service.record_requester_decision(actor, request.model_copy(update={
            "verdict": "accepted", "idempotency_key": "first", "conversation_evidence_id": "earlier"}))
    with patch.object(CodexInstructionReviewer, "infer", side_effect=TimeoutError):
        receipt = service.record_requester_decision(actor, request)
    assert receipt["purpose_progress"]["replan_pending"]
    reopened = service.get_work(work["id"], actor)["purpose_progress"]
    assert reopened["last_decision"]["kind"] == "reconsider" and reopened["verify_outcome"]
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 0
    infer = CodexInstructionReviewer.infer

    def correct(self, prompt, inputs, schema):
        if schema is LessonEvidence:
            assert inputs["correction"] == request.summary
            return LessonEvidence(supported=inputs["proposed_lesson"]["value"] == "Check the actual window.",
                                  quote="Nothing opened for the reviewer.")
        plan = infer(self, prompt, inputs, schema)
        if schema is Reassessment:
            assert inputs["new_counterevidence"] == request.summary
            plan.invalidated = ["launch"]
        return plan

    monkeypatch.setattr(CodexInstructionReviewer, "infer", correct)
    updated = service.record_requester_decision(actor, request)
    assert updated == service.record_requester_decision(actor, request)
    progress = updated["purpose_progress"]
    assert progress["remaining"] == progress["ready_conditions"] == ["launch"]
    assert progress["criteria"]["capture"]["verdict"] == "met"
    assert not progress.get("replan_pending")
    assert "cao_remember_memory" in progress["learning_guidance"]
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 0
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 1
    session = service.db.fetchone("SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
                                 (actor["_cao_attachment_id"],))[0]
    monkeypatch.setattr(Settings, "load", classmethod(lambda cls, path=None: service.settings))
    event = {"session_id": session, "turn_id": "next-request", "hook_event_name": "UserPromptSubmit",
             "prompt": "Plan calendar access in an office."}
    hook = run_native_hook(AdaptationStore(tmp_path / "local"), event, None, "feedback")
    assert hook == {}
    proposal = MemoryWriteInput(work_item_id=work["id"], scope="project", idempotency_key="correction",
                                primary_abstraction="Check the real window", cue_anchors=["launch"],
                                value="Replace the input device.")
    with pytest.raises(ValidationError, match="observed correction"):
        service.remember_memory(actor, proposal)
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 0
    saved = service.remember_memory(actor, proposal.model_copy(update={"value": "Check the actual window."}))
    assert saved["revision"] == 1
    assert "learning_guidance" not in service.get_work(work["id"], actor)["purpose_progress"]


@pytest.mark.parametrize("invented", ["", "estimate", "actual"])
def test_cost_and_effort_surprises_change_a_different_plan_without_failing_a_success(
    system, monkeypatch, invented,
):
    from test_worker_thread_lifecycle_core import _seed_managed_thread

    from cao_control_plane.futura import Forecast, PlanningDelta, Rehearsal
    from cao_control_plane.instruction_review import CodexInstructionReviewer
    from cao_control_plane.models import PlanningLesson

    service, actor, ids = _worker(system)
    _purpose(service, actor, ids)
    worker = _connect_seeded_managed_runtime(service, ids)
    forecast = "A service export takes ten minutes, costs two units, uses one disk and needs conversion."
    observed = "The export succeeded in twenty minutes, cost four units, required two disks and needed no conversion."
    first = _instruction(service, actor, ids, "Measure the service export.", prediction=forecast,
                         completion_contract="no_artifact_expected")
    attempt = first["current_attempt"]
    work = service.report(worker, attempt["id"], ReportInput(
        kind="completion_claim", expected_goal_version=first["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"],
        expected_generation=first["generation"], summary=observed, idempotency_key="export-report"))
    lesson = PlanningLesson(primary_abstraction="Check service export capacity before scheduling.",
                            cue_anchors=["service export", "service outcomes"],
                            value="Check scratch disk space and native format support before allocating conversion.")
    infer = CodexInstructionReviewer.infer
    deltas = [
        PlanningDelta(dimension="time", estimate="ten minutes", actual="twenty minutes"),
        PlanningDelta(dimension="cost", estimate="two units", actual="four units"),
        PlanningDelta(dimension="resource", estimate="one disk", actual="two disks"),
        PlanningDelta(dimension="unnecessary_work", estimate="needs conversion", actual="needed no conversion"),
    ]
    if invented:
        setattr(deltas[0], invented, "invented duration")

    def reason(self, prompt, inputs, schema):
        if schema is Forecast:
            assert inputs["prediction"] == forecast and inputs["report"] == observed
            return Forecast(verdict="matched", direct_failure=False, quote="The export succeeded",
                            planning_deltas=deltas, lesson_supported=inputs.get("proposed_lesson") == lesson.model_dump())
        assert schema is Rehearsal
        plan = infer(self, prompt, inputs, schema)
        if inputs["lesson_details"]:
            assert inputs["lesson_details"][0]["experience"] == lesson.value
            plan.steps[0].test = "Measure scratch disk space before starting a service export."
        return plan

    monkeypatch.setattr(CodexInstructionReviewer, "infer", reason)
    before = _purpose(service, actor, _seed_managed_thread(system, actor, ordinal=8120, with_purpose=False))
    request = _review(work, prediction_check=dict(verdict="matched", outcome="direct_success", observed=observed, lesson=lesson))
    if invented:
        with pytest.raises(ValidationError, match="literal forecast"):
            service.review(actor, request)
        assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 0
        assert service.db.fetchone("SELECT count(*) FROM reviews")[0] == 0
        return
    service.review(actor, request)
    service.review(actor, request)
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 1
    service = ControlPlane(Database(system["settings"]), system["settings"])
    entry = service.get_work(work["id"], actor)["reviews"][0]["evidence"]
    [result] = [e for e in entry if e["kind"] == "prediction_check"]
    assert result["verdict"] == "matched" and result["outcome"] == "direct_success"
    assert result["planning_deltas"] == [delta.model_dump() for delta in deltas]
    after = _purpose(service, actor, _seed_managed_thread(system, actor, ordinal=8121, with_purpose=False))
    assert before["contract"] == after["contract"]
    workers = {w["worker_thread_id"]: w for w in service.list_managed_workers(actor)}
    for purpose, changed in ((before, False), (after, True)):
        plan = workers[purpose["worker_thread_id"]]["purpose_progress"]["rehearsal"]
        assert ("scratch disk" in plan[0]["test"]) == changed


@pytest.mark.parametrize("recovered", [False, True])
@pytest.mark.parametrize("unreadable", [False, True])
def test_last_notification_failure_recovers_once_without_another_user_turn(
    system, tmp_path, monkeypatch, recovered, unreadable,
):
    import asyncio

    from test_cao_session_wake import _CAOBrokerAdapter, _Registry
    from test_purpose_continuation import _card_notice, _handle

    from cao_control_plane import adaptation
    from cao_control_plane.config import Settings
    from cao_control_plane.projection import verify_projection
    from cao_control_plane.runtime import Dispatcher, render_message

    service, actor, ids = _worker(system)
    _purpose(service, actor, ids)
    session = service.db.fetchone("SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
                                 (actor["_cao_attachment_id"],))[0]
    monkeypatch.setattr(Settings, "load", classmethod(lambda cls, path=None: service.settings))
    monkeypatch.setattr(adaptation, "default_root", lambda: tmp_path / "local")

    def fail_turn(notice, turn):
        store = adaptation.AdaptationStore(adaptation.default_root())
        service.db.execute("UPDATE message_deliveries SET delivered_at=created_at WHERE message_id=?", (notice,))
        prompt = render_message(service._message_view(service.db.fetchone("SELECT * FROM messages WHERE id=?", (notice,))))
        ids_for_turn = {"session_id": session, "turn_id": turn}
        submit = {**ids_for_turn, "hook_event_name": "UserPromptSubmit", "prompt": prompt}
        adaptation.run_native_hook(store, submit, None, "feedback")
        _handle(MCPServer(service), actor, notice)
        stop = {**ids_for_turn, "hook_event_name": "Stop", "stop_hook_active": True}
        fault = patch("cao_control_plane.purpose_continuation.last_report_gaps_tx",
                      side_effect=sqlite3.OperationalError("database is locked"))
        with fault if unreadable else nullcontext():
            for _ in range(3):
                result = adaptation.run_native_hook(store, stop, None, "feedback")
                assert result["decision"] == "block"
                assert ("ledger unavailable" in result["reason"]) is unreadable
                assert (session, notice) not in adaptation.stalled_notifications()
            failure = adaptation.run_native_hook(store, stop, None, "feedback")
        assert ("未達の有無を確認できません" in failure["stopReason"]) is unreadable
        assert (session, notice) in adaptation.stalled_notifications()
        return failure

    notice = _card_notice(system, actor, ids["thread_id"], "high")
    assert fail_turn(notice, "last")["continue"] is False
    service = ControlPlane(Database(system["settings"]), system["settings"])

    if unreadable:
        with patch("cao_control_plane.purpose_continuation.last_report_gaps_tx",
                   side_effect=sqlite3.OperationalError("database is locked")) as read:
            assert service.reconcile_cao_supervision_obligations() == 0
            read.assert_called_once()
        assert (session, notice) in adaptation.stalled_notifications()
        assert service.get_inbox(actor)["items"] == []
        assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0

    adapter = _CAOBrokerAdapter(service)
    dispatcher = Dispatcher(service, system["settings"], registry=_Registry(adapter))
    asyncio.run(dispatcher.run_once())
    [call] = adapter.calls
    assert call["runtime"]["native_session_id"] == session
    assert call["message"]["payload"]["action"] == "assignment_review"
    assert service.reconcile_cao_supervision_obligations() == 0
    wake = call["message"]["id"]
    snapshot = verify_projection(service.db)
    assert snapshot.healthy, snapshot.violations
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0
    submit = {"session_id": session, "turn_id": "recovery", "hook_event_name": "UserPromptSubmit",
              "prompt": render_message(call["message"])}
    assert adaptation.cao_hook_source(submit, None) == "notification"
    if recovered:
        store = adaptation.AdaptationStore(adaptation.default_root())
        adaptation.run_native_hook(store, submit, None, "feedback")
        server = MCPServer(service)
        item = server.call_tool(actor, "cao_get_inbox", {"message_id": wake})["items"][0]
        assert "assignment_review" in item["processing_instructions"]
        _connect_seeded_managed_runtime(service, ids)
        # Only the attached conversation may issue work, never the wake runtime.
        [gap] = server.call_tool(actor, "cao_list_managed_workers", {})["assignment_review"]["candidates"]
        server.call_tool(actor, "cao_instruct_worker_thread", {
            "worker_thread_id": gap["worker_thread_id"],
            "expected_purpose_version": gap["expected_purpose_version"],
            "instruction": "Check the outstanding requirement.",
            "prediction": "The reliability result is reproducible after a restart.",
            "idempotency_key": "recover-once",
        })
        _handle(server, actor, wake)
        stop = {"session_id": session, "turn_id": "recovery", "hook_event_name": "Stop"}
        assert not adaptation.run_native_hook(store, stop, None, "feedback")
        assert not adaptation.stalled_notifications()
        assert service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0] == 1
    else:
        assert fail_turn(wake, "recovery")["continue"] is False
        assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0
    assert service.reconcile_cao_supervision_obligations() == 0
    assert service.get_inbox(actor)["items"] == []


@pytest.mark.parametrize("timing", ["before_ack", "between", "after_supersession"])
def test_assignment_review_checks_when_origin_was_acknowledged(system, timing):
    from cao_control_plane.models import AckInput, MessageKind
    from cao_control_plane.projection import verify_projection

    service, actor, _, work = _setup(system)
    service = ControlPlane(Database(system["settings"]), system["settings"])
    boundary = work["open_boundaries"][0]["id"]
    source = service.db.fetchone(
        "SELECT id FROM messages WHERE work_item_id=? AND kind='completion_claim'",
        (work["id"],),
    )[0]
    service.db.execute(
        "UPDATE message_deliveries SET state='delivered', delivered_at=created_at WHERE message_id=?",
        (source,),
    )

    def create_review():
        with service.db.transaction() as connection:
            service._message(
                connection, sender_id=actor["id"], recipient_id=actor["id"],
                recipient_cao_attachment_id=actor["_cao_attachment_id"], kind=MessageKind.SYSTEM,
                causation_id=source, idempotency_key="assignment-review:" + source,
                payload={"action": "assignment_review", "reason": "supervision_action_missing"},
            )

    if timing == "before_ack":
        create_review()
    service.acknowledge(actor, AckInput(message_ids=[source]))
    if timing == "between":
        create_review()
        assert verify_projection(service.db).healthy
    with service.db.transaction() as connection:
        service._supersede_boundary_deliveries_tx(
            connection, boundary_id=boundary, recipient_id=actor["id"], reason="Superseded wake",
        )
    if timing == "after_supersession":
        create_review()
    assert service.db.fetchone(
        "SELECT state FROM message_deliveries WHERE message_id=?", (source,)
    )[0] == "dead"
    snapshot = verify_projection(service.db)
    if timing == "between":
        assert snapshot.healthy, snapshot.violations
    else:
        assert [v.code for v in snapshot.violations] == ["delivery.attachment_binding_mismatch"]


def test_assignment_review_cannot_target_another_conversation_in_the_same_project(system):
    from test_purpose_continuation import _card_notice, _handle, _same_project_conversation

    from cao_control_plane.models import MessageKind
    from cao_control_plane.projection import verify_projection

    service, actor, ids = _worker(system)
    _purpose(service, actor, ids)
    other = _same_project_conversation(service, actor)
    notice = _card_notice(system, actor, ids["thread_id"], "high")
    service.db.execute("UPDATE message_deliveries SET delivered_at=created_at WHERE message_id=?", (notice,))
    _handle(MCPServer(service), actor, notice)
    service = ControlPlane(Database(system["settings"]), system["settings"])
    assert verify_projection(service.db).healthy
    with service.db.transaction() as connection:
        service._message(
            connection, sender_id=actor["id"], recipient_id=actor["id"],
            recipient_cao_attachment_id=other["_cao_attachment_id"], kind=MessageKind.SYSTEM,
            causation_id=notice, idempotency_key="assignment-review:" + notice,
            payload={"action": "assignment_review", "reason": "supervision_action_missing"},
        )
    [violation] = verify_projection(service.db).violations
    assert violation.code == "delivery.attachment_binding_mismatch"


@pytest.mark.parametrize("error", ["missing", "duplicate", "other", "contradicted", "invented"])
def test_overall_quote_cannot_replace_local_evidence(system, monkeypatch, error):
    from cao_control_plane.futura import Comparison
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    service, actor, _, work = _setup(system)
    turn = _turn(service, actor, work)
    service.review(actor, _review(work, outcome="direct_success"))
    infer = CodexInstructionReviewer.infer

    def check(self, prompt, inputs, schema):
        assert schema is Comparison
        result = infer(self, prompt, inputs, schema)
        if error == "missing":
            result.coverage.pop()
        elif error == "duplicate":
            result.coverage.append(result.coverage[0])
        elif error == "other":
            result.coverage[0].criterion_id = "different"
        elif error == "contradicted":
            result.coverage[0].status = "contradicted"
        else:
            result.coverage[0].quote = "A live request was recognized."
        return result

    monkeypatch.setattr(CodexInstructionReviewer, "infer", check)
    with pytest.raises(ValidationError, match="Direct observation"):
        _accept(service, actor, work, turn)
    assert service.get_work(work["id"], actor)["purpose_continuations"] == []


@pytest.mark.parametrize("unlinked", [True, False])
def test_each_recalled_experience_is_considered_in_this_plan(system, monkeypatch, unlinked):
    from cao_control_plane.futura import Rehearsal
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    service, actor, ids, work = _setup(system)
    service.review(actor, _review(work, prediction_check={
        "verdict": "missed", "observed": "The microphone failed.", "outcome": "direct_failure", "lesson": LESSON,
    }))
    current = service.get_work(work["id"], actor)["worker_purpose"]
    infer = CodexInstructionReviewer.infer

    def plan(self, prompt, inputs, schema):
        assert schema is Rehearsal and inputs["lessons"]
        result = infer(self, prompt, inputs, schema)
        if unlinked:
            result.lesson_checks[0].criterion_id = "launch"
            result.lesson_checks[0].test_excerpt = "An unrelated test."
        else:
            result.lesson_checks = []
        return result

    monkeypatch.setattr(CodexInstructionReviewer, "infer", plan)
    with pytest.raises(ValidationError, match="lesson"):
        service.set_worker_purpose(actor, SetWorkerPurposeInput(
            worker_thread_id=ids["thread_id"], expected_purpose_version=1,
            purpose="Use an application hands-free.", contract=current["contract"],
            reason="Review the input.", idempotency_key="new-plan"))
    assert service.get_work(work["id"], actor)["worker_purpose"] == current


@pytest.mark.parametrize(("quote", "matches"), [
    ("“Temperature was 4 °C.”", True),
    ("「Temperature was 4 °C.」", True),
    ("“Temperature remained 4 °C.”", False),
    ("“4°C”", False),
    ("“  ”", False),
])
def test_literal_evidence_allows_only_enclosing_quotes(quote, matches):
    from cao_control_plane.futura import _literal

    assert bool(_literal(quote, "Temperature was 4 °C.")) is matches


def test_recalled_lesson_must_be_authored_by_cao_and_supported(system, monkeypatch):
    from cao_control_plane.futura import Forecast
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    service, actor, _, work = _setup(system)
    proposal = {**LESSON, "value": "Every environment requires a new microphone."}

    def compare(self, prompt, inputs, schema):
        assert schema is Forecast and "lesson" not in schema.model_fields
        return Forecast(verdict="missed", direct_failure=False, quote="Replay failed.", planning_deltas=[],
                        lesson_supported=inputs["proposed_lesson"] == LESSON)

    monkeypatch.setattr(CodexInstructionReviewer, "infer", compare)
    check = dict(verdict="missed", observed="Replay failed.", outcome="proxy_only")
    with pytest.raises(ValidationError, match="Narrow"):
        service.review(actor, _review(work, prediction_check={**check, "lesson": proposal}))
    assert not service.db.fetchall("SELECT value FROM supervision_memory_revisions")
    service.review(actor, _review(work, prediction_check={**check, "lesson": LESSON}))
    rows = service.db.fetchall("SELECT value FROM supervision_memory_revisions")
    assert [row[0] for row in rows] == [LESSON["value"]]


def test_quoted_clause_is_an_exact_span_even_when_rendered_as_a_sentence():
    from cao_control_plane.futura import _literal

    text = "The receiver started, but the screen remained blank."
    assert _literal("“The receiver started.”", text) == "The receiver started"
    assert not _literal("The screen worked.", text)
    assert not _literal("Cost was 4.", "Cost was 40, including postage.")
    assert not _literal("Cost was 4.", "Cost was 4.95, including postage.")
    assert not _literal("95", "Cost was 4.95, including postage.")
    assert _literal("“But the screen remained blank.”", text) == "but the screen remained blank."


def test_independent_audit_cannot_replace_the_conversation_plan(system, monkeypatch):
    from cao_control_plane.futura import Rehearsal
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    service, actor, ids = _worker(system)
    contract = business_purpose_contract()
    contract.update(future=SCENE, completion="Three independent uses in the stated setting.",
                    authority="Use the local device only.", unmet_action="Check missing conditions first.",
                    criteria=[{"id": "sound", "condition": "Live sound is captured.", "evidence": "Live trace."},
                              {"id": "screen", "condition": "The window opens.", "evidence": "Observe the window.",
                               "depends_on": ["sound"]}])
    request = SetWorkerPurposeInput(worker_thread_id=ids["thread_id"], purpose="Everyday hands-free use.",
                                    reason="The user cannot type during the task.", contract=contract,
                                    idempotency_key="audit-intent")
    infer = CodexInstructionReviewer.infer
    seen = []

    def audit(self, prompt, inputs, schema):
        assert schema is Rehearsal
        seen.append(inputs)
        result = infer(self, prompt, inputs, schema)
        result.steps[1].prerequisite = "A simulation passed."
        result.steps[1].test = "Check the native window after the request."
        return result

    monkeypatch.setattr(CodexInstructionReviewer, "infer", audit)
    response = service.set_worker_purpose(actor, request)
    assert seen and seen[0]["purpose"] == request.purpose and seen[0]["reason"] == request.reason
    for field in ("completion", "authority", "unmet_action", "criteria"):
        assert seen[0][field] == contract[field]
    assert response["worker_purpose"]["contract"]["criteria"] == contract["criteria"]
    assert response["rehearsal"][1]["prerequisite"] == contract["criteria"][1]["condition"]
    assert response["rehearsal"][1]["test"] == "Check the native window after the request."

def test_old_reviewer_plan_is_projected_as_advice_without_editing_history(system):
    from cao_control_plane import futura

    service, actor, ids, work = _setup(system)
    purpose = work["worker_purpose"]
    with service.db.transaction() as db:
        steps = futura.rehearsal_tx(db, purpose)
        steps[0]["requires"] = ["preparation"]
        steps.append({**steps[0], "criterion_id": "preparation", "requires": [],
                      "prerequisite": "Check a guessed requirement."})
        service._event(db, "worker.purpose_rehearsed", "worker_thread", ids["thread_id"], actor["id"],
                       {"purpose_digest": purpose["digest"], "rehearsal": steps})
    progress = service.get_work(work["id"], actor)["purpose_progress"]
    assert progress["ready_conditions"] == ["capture"]
    assert "preparation" not in progress["criteria"]
    assert progress["rehearsal"][0]["suggested_requires"] == ["preparation"]
    assert progress["rehearsal"][0]["suggested_conditions"][0]["criterion_id"] == "preparation"
    assert service.db.fetchone(
        "SELECT json_array_length(data_json,'$.rehearsal') FROM events "
        "WHERE event_type='worker.purpose_rehearsed' ORDER BY sequence DESC LIMIT 1")[0] == 3


def test_reviewed_output_separates_cao_task_checks_from_delivered_content():
    from cao_control_plane.futura import _report

    evidence = [{"kind": "criterion_assessment", "criterion_id": "task_1",
                 "verdict": "met", "evidence": "Compared all three results with the original."}]
    claim = {"source": "cao_reviewed_worker_output", "summary": "Three rows.", "evidence": evidence}
    report = _report(json.dumps(claim))
    assert "Three rows." in report and evidence[0]["evidence"] in report
    assert "task_1" not in report and "cao_task_review" in report
    # Ordinary submission data, including its own IDs, must stay intact.
    del claim["source"]
    assert _report(json.dumps(claim)) == "Three rows.\n" + json.dumps(evidence)


def test_comparison_schema_only_admits_current_criteria(monkeypatch):
    from cao_control_plane.config import Settings
    from cao_control_plane.futura import Comparison
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    schemas = []

    async def capture(argv, root, *args, **kwargs):
        schemas.append(json.loads((root / "schema.json").read_text()))
        (root / "decision.json").write_text(json.dumps(dict(
            required="Check", entry_quote="", bypassed=None, quote="",
            finding="Not observed", coverage=[], demonstrated=False)))
        return {}

    monkeypatch.setattr("cao_control_plane.instruction_review._run_review_process", capture)
    monkeypatch.setattr("cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"])
    for ids in (["judgment"], ["entry", "exit"]):
        CodexInstructionReviewer(Settings())._run("Compare", {
            "criteria": [{"id": cid} for cid in ids], "report": "task_1",
        }, Comparison)
        item = schemas[-1]["$defs"]["Observation"]["properties"]
        assert item["criterion_id"]["enum"] == ids
    assert "enum" not in Comparison.model_json_schema()["$defs"]["Observation"]["properties"]["criterion_id"]


@pytest.mark.parametrize(("fault", "reason"), [
    ("entry", "entry_quote"), ("result", "quote"), ("coverage", "launch"),
    ("duplicate", "criterion_id"), ("out_of_scope", "criterion_id")])
def test_positive_finding_cannot_mask_invalid_observation(system, monkeypatch, fault, reason):
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    service, actor, _, work = _setup(system)
    turn = _turn(service, actor, work)
    service.review(actor, _review(work, outcome="direct_success"))
    infer = CodexInstructionReviewer.infer

    def compare(self, prompt, inputs, schema):
        judgment = infer(self, prompt, inputs, schema)
        judgment.finding = "All evidence is sufficient."
        if fault == "entry":
            judgment.entry_quote = "Invented start."
        elif fault == "result":
            judgment.quote = "Invented result."
        elif fault == "coverage":
            judgment.coverage[-1].quote = "Untraceable citation."
        elif fault == "duplicate":
            judgment.coverage.append(judgment.coverage[0])
        else:
            judgment.coverage[-1].criterion_id = "task_1"
        return judgment

    monkeypatch.setattr(CodexInstructionReviewer, "infer", compare)
    with pytest.raises(ValidationError, match="Direct observation") as error:
        _accept(service, actor, work, turn)
    assert reason in error.value.details["missing_check"]
    assert "sufficient" not in error.value.details["missing_check"]
    assert service.get_work(work["id"], actor)["purpose_continuations"] == []


def test_observation_uses_only_the_verified_answer_from_the_reviewed_turn(system, monkeypatch):
    import asyncio

    import test_submission_review as submission
    from test_worker_output_delivery import _read_request

    from cao_control_plane.futura import Comparison
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    actor = submission._attached(system)
    monkeypatch.setattr(submission, "_attached", lambda system: actor)
    answer = "Nine of ten requests succeeded (90%)."
    submission._judge(monkeypatch, "revise", "ready")
    service, work, _, dispatcher = submission._provider(system, ["Incomplete.", answer])
    for _ in range(2):
        assert asyncio.run(dispatcher.run_once()) == 1
    current = service.get_work(work["id"])
    for output in current["worker_outputs"]:
        if output.get("digest"):
            service.read_worker_output(actor, _read_request(current, output))
    turn = _turn(service, actor, current)
    service.review(actor, _review(current,
        criterion_assessments=[dict(criterion_id="task_1", verdict="met", evidence="Verified the ratio.")],
        prediction_check=dict(verdict="matched", outcome="direct_success",
                              observed="The operator inspected the request log.")))
    infer = CodexInstructionReviewer.infer

    def compare(self, prompt, inputs, schema):
        assert schema is Comparison
        assert inputs["reviewed_answers"] == [answer]
        assert "task_1" not in inputs["report"]
        decision = infer(self, prompt, inputs, schema)
        decision.quote = decision.coverage[0].quote = answer
        return decision

    monkeypatch.setattr(CodexInstructionReviewer, "infer", compare)
    _accept(service, actor, current, turn, criterion_assessments=[
        dict(criterion_id="reliability", verdict="met", evidence="The original output identifies the result.")])
    assert service.get_work(work["id"], actor)["purpose_progress"]["last_decision"]["kind"] == "achieved"


@pytest.mark.parametrize("case", [
    "alternative", "prescribed", "proxy", "wrong_condition", "prior_only", "partial",
    "copy", "copy_wrapped", "copy_offline", "copy_before", "copy_after", "new_trial", "new_after", "no_copy",
    "rejected", "corrected", "old_purpose", "unverified", "missing_result",
    "copy_after/same_trial", "copy_after/same_trial_marked", "copy_after/same_trial_span",
    "copy_after/same_trial_limited", "copy_after/same_trial_observed", "same_trial_uncertain",
    "copy_after/same_trial_independent", "copy_after/same_trial_marked_independent",
    "copy_before/same_trial", "same_trial_empty", "same_trial_missing", "same_trial_unknown",
    "same_trial_unmatched", "same_trial_all_copied", "same_trial_included",
    "copy_before/wrapped", "copy_after/wrapped",
    "copy_before/tail", "copy_after/tail", "copy_before/head", "copy_after/head",
    "copy_before/ja", "copy_after/ja", "new_trial/tail", "new_after/tail",
    "new_trial/short", "new_after/short", "new_trial/full", "new_after/full",
    "copy_before/shared", "copy_after/shared", "copy_before/bare", "copy_after/bare",
    "copy_before/label", "copy_after/label", "new_trial/mixed", "new_after/mixed",
    *[f"{timing}/mixed{spacing}:{extent}"
      for timing in ("new_trial", "new_after") for spacing in ("@adjacent", "")
      for extent in ("display", "recording_display", "whole")],
    "new_trial/mixed@adjacent:gap", "new_trial/mixed@adjacent:other_result",
    *[f"{timing}/full@adjacent:{extent}"
      for timing in ("new_trial", "new_after") for extent in ("display", "recording_display", "whole")],
    "new_trial/full@adjacent:gap", "new_trial/full@adjacent:other_result",
    *[f"{timing}/short@adjacent:{extent}"
      for timing in ("new_trial", "new_after") for extent in ("display", "recording_display")],
    "copy_before/bare@adjacent:recording_display", "copy_after/bare@adjacent:recording_display",
    "new_trial/short@adjacent:recording_only", "new_trial/short@adjacent:other_result",
    *[f"{timing}/{quotation}@{spacing}"
      for timing in ("new_trial", "new_after", "copy_before", "copy_after")
      for quotation in (("short", "full") if timing.startswith("new") else ("shared", "bare"))
      for spacing in ("spaced", "adjacent")],
])
def test_checkpoint_observations_at_achievement(system, monkeypatch, case):
    from cao_control_plane.futura import Comparison, ResultScope
    from cao_control_plane.instruction_review import CodexInstructionReviewer
    from cao_control_plane.models import RequesterDecisionInput

    same_trial = "same_trial" in case
    independent_checks = case.endswith("_independent")
    case = case.removesuffix("_independent")
    case, _, extent = case.partition(":")
    case, _, variant = case.partition("/")
    variant, _, spacing = variant.partition("@")
    gap = " " if spacing == "spaced" else ""
    worker = {}
    hypothesis = "The headset microphone captures the request."
    service, actor, ids, first = _setup(system, capture_worker=worker, prediction=hypothesis,
        dependent=not independent_checks,
        action="Use the headset microphone to open the calendar" if case == "prescribed" else SCENE["action"])
    turn = _turn(service, actor, first)
    entry = "Desk request A was captured live by the built-in microphone since the headset was unavailable."
    result = "The calendar window appeared for request A."
    note = "The display brightness was unchanged."
    shared = "The built-in microphone captured the spoken request."
    separate_sentences = variant in {"short", "full", "shared", "bare", "label", "mixed"}
    if same_trial:
        entry = "The built-in microphone recorded the live spoken request A07 at the desk in normal office noise."
        result = ("The requested calendar window appeared in response to live request A07, "
                  "in the same trial, without other intervention.")
    if separate_sentences:
        entry = "In trial A07 the operator spoke a fresh request. " + shared
        result = "The calendar window appeared in trial A07."
    if spacing:
        shared = "内蔵マイクがその発話を収録した。"
        entry = f"試行{gap}A07{gap}で本人が机の前でカレンダーを開くよう発話した。" + shared
        result = f"試行{gap}A07{gap}の要求に応じて他の操作なしでカレンダーの画面が開いた。"
    if variant == "ja":
        entry = "試行Aの発話を机上の内蔵マイクで収録した。"
    observed = {"head": note + " " + entry, "tail": entry + " " + note,
                "ja": entry + "画面の明るさは変わらなかった。"}.get(variant, entry)
    if case == "same_trial_all_copied":
        observed += " " + result
    service.review(actor, _review(first, prediction_check={
        "verdict": "missed", "lesson": LESSON,
        "outcome": "proxy_only" if case == "proxy" else "direct_success" if case == "prior_only" else "not_tested",
        "observed": observed + (" " + result if case == "prior_only" else "")}))
    second = _instruction(service, actor, ids, "Inspect the calendar window.",
        completion_contract="no_artifact_expected", prediction="The calendar window appears.",
        purpose_contribution={"criterion_ids": ["launch"], "reason": "Verify visible result."})
    partial = [dict(criterion_id="capture", verdict="met", evidence="Live capture checked.")]
    if case == "prior_only":
        partial.append(dict(criterion_id="launch", verdict="met", evidence="Window checked."))
    else:
        partial.append(dict(criterion_id="launch", verdict="unverified", evidence="Window pending."))
    if case == "unverified":
        partial[0]["verdict"] = "unverified"
    _accept(service, actor, first, turn, kind="continue", next_work_item_id=second["id"],
            criterion_assessments=partial)
    correction = RequesterDecisionInput(
        review_id=service.get_work(first["id"], actor)["reviews"][0]["id"], expected_purpose_version=1,
        verdict="rejected", summary="The microphone recording was actually a replay.",
        conversation_evidence_id="capture-correction", idempotency_key="reject-capture")
    if case in {"rejected", "copy_before", "new_trial"}:
        service.record_requester_decision(actor, correction)
    if case == "old_purpose":
        service.set_worker_purpose(actor, SetWorkerPurposeInput(
            worker_thread_id=ids["thread_id"], purpose="Open a different calendar by voice.",
            contract=first["worker_purpose"]["contract"], reason="Different target.", expected_purpose_version=1,
            idempotency_key="another-calendar"))
        second = _instruction(service, actor, ids, "Inspect the other calendar.", version=2,
            completion_contract="no_artifact_expected", prediction="The other calendar appears.",
            purpose_contribution={"criterion_ids": ["launch"], "reason": "Verify the new target."})
    attempt = second["current_attempt"]
    report = service.report(worker, attempt["id"], ReportInput(
        kind="completion_claim", expected_goal_version=second["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"],
        expected_generation=second["generation"],
        summary="Verified display only." if same_trial else "Inspection complete.", idempotency_key="window"))
    turn = service.acquire_reasoner_turn(actor, report["id"], boundary_id=report["open_boundaries"][0]["id"],
        expected_generation=report["generation"], idempotency_key="window-turn")
    original = entry
    if case in {"new_trial", "new_after"}:
        entry = "A fresh request B was recorded live with the desk microphone."
        result = "The calendar window appeared for request B."
        if variant == "tail":
            # Same wording and incidental context, but a distinct trial.
            entry = original.replace("request A", "request B")
    observation = "Index prepared." if case == "prior_only" else result
    prefix = "再測定なし、先行入力の転載「" if variant == "ja" else "Copied earlier input: "
    wrapped = prefix + original + ("」" if variant == "ja" else "")
    if case.startswith("copy"):
        observation += " No remeasurement. " + wrapped
    if case in {"new_trial", "new_after"}:
        observation += " " + entry + (" " + note if variant == "tail" else "")
    if separate_sentences:
        if case.startswith("new"):
            entry = original.replace("A07", "B09")
            result = "The calendar window appeared in trial B09."
            if spacing:
                entry = (f"試行{gap}B09{gap}で通常のオフィス騒音下で机に向かった本人がノートパソコンに対して"
                         "新たにカレンダーを開くよう発話した。" + shared)
                result = f"試行{gap}B09{gap}の要求に応じて他の操作なしでカレンダーの画面が開いた。"
            observation = entry + " " + result
        else:
            wrapped = "Copied earlier input: " + shared
            if variant == "label":
                wrapped = "Display check B09 used the old recording. " + wrapped
                result = "The calendar window appeared in display check B09."
            observation = "No remeasurement. " + wrapped + " " + result
            if spacing:
                wrapped = "再測定なし、先行入力の転載「" + shared + "」"
                observation = wrapped + result
    if same_trial:
        observation = "From the earlier measurement only, with no new input measurement: " + original
        if case not in {"same_trial_missing", "same_trial_unmatched"}:
            observation += " " + result
        if variant == "same_trial_marked":
            observation = f'Earlier input only: "{original}" Display observed separately: {result}'
        if variant == "same_trial_limited":
            observation = "Only the input is copied: " + original + " " + result
        if variant == "same_trial_observed":
            observation = "Prior notes: " + original + " I observed the display directly in this check. " + result
        if case == "same_trial_unknown":
            observation = "Earlier notes, scope unknown: " + original + " " + result
        if case == "same_trial_included":
            observation = "Both statements are from the earlier notes: " + original + " " + result
    if extent:
        if extent == "other_result":
            result = result.replace("B09", "C10")
        joiner = "" if spacing else " "
        observation = (entry if case.startswith("new") else "再測定なし。先行入力の転載\uff1a" + shared) + joiner + result
    service.review(actor, _review(report, idempotency_key="window-review",
        expected_purpose_version=second["worker_purpose"]["version"], prediction_check={
        "verdict": "matched", "outcome": "not_tested" if case == "prior_only" else "direct_success",
        "observed": observation}))
    infer = CodexInstructionReviewer.infer

    scopes = []

    def compare(self, prompt, inputs, schema):
        if schema is ResultScope:
            # Replay the attribution judgment separately from the same affirmative
            # comparison. No report, verdict or suggested answer reaches it.
            assert set(inputs) == {"observed", "prior_observations", "result_quote"}
            assert inputs["observed"] == observation and inputs["prior_observations"] == [observed]
            assert inputs["result_quote"] == result
            scope = {"same_trial_unknown": "unclear", "same_trial_included": "included"}.get(case, "separate")
            if case == "same_trial_uncertain":
                scope = "unclear"
            scopes.append(scope)
            return ResultScope(attribution=scope)
        assert schema is Comparison
        prior = inputs.get("prior_observations", [])
        assert not prior or case not in {"proxy", "rejected", "copy_before", "new_trial", "old_purpose", "unverified"}
        if prior:
            assert prior[0]["prediction"] == hypothesis
            assert prior[0]["work_item_id"] == first["id"] and original in prior[0]["observed"]
            assert prior[0]["criterion_ids"] == [a["criterion_id"] for a in partial if a["verdict"] == "met"]
            assert "hypotheses" in prompt and "prescribed" in prompt
        decision = infer(self, prompt, inputs, schema)
        if same_trial:
            assert inputs["report"] == "Verified display only."
            assert inputs["observed"] == observation
            assert inputs["current_outcome"] == "direct_success"
            if case != "copy_before":
                assert len(prior) == 1 and prior[0]["observed"] == observed
                assert prior[0]["outcome"] == "not_tested"
                assert prior[0]["criterion_ids"] == ["capture"]
            # Hold the semantic answer fixed, including the reported empty
            # excerpt on exactly the same input as the positive control.
            decision.entry_quote = decision.coverage[0].quote = original
            decision.coverage[1].quote = decision.quote = result
            if variant == "same_trial_span" or case == "same_trial_all_copied":
                decision.quote = observation
            if case in {"same_trial_empty", "same_trial_missing"}:
                decision.quote = decision.coverage[1].quote = ""
                decision.coverage[1].status = "missing"
                decision.demonstrated = False
                decision.finding = "Cannot attribute a direct result."
            return decision
        if case == "no_copy":
            # Extract from the supplied evidence, without injecting the expected quotation.
            assert original not in inputs["observed"] and original not in inputs["report"]
            measured = prior[0]["observed"]
            assert "request A" in measured and "request A" in inputs["observed"]
            decision.entry_quote = decision.coverage[0].quote = measured
        elif variant in {"short", "mixed"}:
            decision.entry_quote = entry.removesuffix(shared).strip() if variant == "short" else entry
            decision.coverage[0].quote = shared
        elif variant == "bare":
            decision.entry_quote = decision.coverage[0].quote = shared
        elif case == "copy_wrapped" or (variant and case.startswith("copy")):
            assert wrapped in inputs["observed"]
            decision.entry_quote = decision.coverage[0].quote = wrapped
        else:
            decision.entry_quote = decision.coverage[0].quote = entry
        decision.quote = entry if case == "missing_result" else result
        decision.coverage[1].quote = entry if case == "wrong_condition" else result
        if extent:
            assert inputs["observed"] == observation
            if extent in {"recording_display", "other_result"}:
                decision.quote = shared + joiner + result
            elif extent == "whole":
                decision.quote = observation
            elif extent == "gap":
                decision.quote = entry.removesuffix(shared) + result
            elif extent == "recording_only":
                decision.quote = shared
            assert (decision.quote in observation) == (extent != "gap")
            if variant == "mixed":
                assert decision.entry_quote == entry and entry.endswith(shared)
            if variant == "full":
                assert decision.entry_quote == decision.coverage[0].quote == entry
            assert [c.quote for c in decision.coverage] == [entry if variant == "full" else shared, result]
        if case == "partial":
            decision.coverage[1].status = "missing"
        if "headset" in inputs["future"]["action"]:
            decision.bypassed = "Prescribed headset was unavailable."
        return decision

    monkeypatch.setattr(CodexInstructionReviewer, "infer", compare)
    if extent in {"recording_only", "other_result", "gap"}:
        with pytest.raises(ValidationError, match="Direct observation"):
            _accept(service, actor, report, turn)
        assert service.get_work(report["id"], actor)["purpose_progress"]["ready_conditions"] == ["capture"]
        return
    if case in {"alternative", "prior_only", "corrected", "copy", "copy_after", "copy_wrapped",
                "copy_offline", "new_trial", "new_after", "no_copy"}:
        _accept(service, actor, report, turn)
        service = ControlPlane(Database(system["settings"]), system["settings"])
        saved = service.get_work(report["id"], actor)
        assert saved["worker_purpose"] == first["worker_purpose"]
        decision = saved["purpose_progress"]["last_decision"]
        if same_trial:
            assert scopes == ["separate"]
        if case in {"copy_after", "copy_offline", "corrected"}:
            monkeypatch.setattr(CodexInstructionReviewer, "infer", infer)
            outage = patch.object(CodexInstructionReviewer, "infer", side_effect=TimeoutError)
            with outage if case == "copy_offline" else nullcontext():
                service.record_requester_decision(actor, correction)
            reopened = ControlPlane(Database(system["settings"]), system["settings"]).get_work(
                report["id"], actor)["purpose_progress"]
            if independent_checks:
                assert reopened["remaining"] == ["capture"]
                assert reopened["criteria"]["launch"]["verdict"] == "met"
                assert reopened["criteria"]["launch"]["work_item_id"] == report["id"]
            elif same_trial:
                # The original fixture declares launch depends_on capture.
                assert reopened["criteria"]["launch"]["waiting_for"] == ["capture"]
            assert reopened["last_decision"]["kind"] == "reconsider"
            assert reopened["ready_conditions"] == ["capture"]
            assert reopened["criteria"]["capture"]["verdict"] == "unverified"
            assert bool(reopened.get("replan_pending")) == (case == "copy_offline")
        if case == "new_after":
            monkeypatch.setattr(CodexInstructionReviewer, "infer", infer)
            service.record_requester_decision(actor, correction)
            retained = ControlPlane(Database(system["settings"]), system["settings"]).get_work(
                report["id"], actor)["purpose_progress"]
            assert retained["last_decision"] == decision
            assert retained["last_decision"]["kind"] == "achieved"
            assert retained["remaining"] == []
        independent = case in {"new_trial", "new_after"}
        if independent:
            assert not scopes
        expected = saved["reviews"][0]["id"] if independent else correction.review_id
        assert decision["outcome_sources"]["entry"]["review_id"] == expected
        assert decision["kind"] == "achieved"
        assert decision["observation_sources"]["capture"]["review_id"] == expected
        if separate_sentences or same_trial:
            assert decision["outcome_sources"]["result"]["review_id"] == saved["reviews"][0]["id"]
            assert decision["observation_sources"]["launch"]["review_id"] == saved["reviews"][0]["id"]
            assert saved["purpose_progress"]["remaining"] == []
        assert decision["observation_sources"]["launch"]["work_item_id"] == (
            first["id"] if case == "prior_only" else report["id"])
        assert saved["purpose_progress"]["criteria"]["capture"]["work_item_id"] == (
            report["id"] if independent else first["id"])
    else:
        with pytest.raises(ValidationError, match="Direct observation"):
            _accept(service, actor, report, turn)
        progress = service.get_work(report["id"], actor)["purpose_progress"]
        if case in {"same_trial_unknown", "same_trial_uncertain"}:
            assert scopes == ["unclear"]
        if case == "same_trial_included":
            assert scopes == ["included"]
        if case in {"unverified", "old_purpose", "rejected", "copy_before"}:
            assert progress["criteria"]["capture"]["verdict"] == "unverified"
            assert progress["ready_conditions"] == ["capture"]
        else:
            assert progress["ready_conditions"] == ["launch"]


@pytest.mark.parametrize(("prior", "quotation", "copied"), [
    ("Trial A read 2.75. Screen dimmed.", "Recorded earlier: Trial A read 2.75.", True),
    ("Trial A read 2.75. Screen dimmed.", "Trial A read 2.70.", False),
    ("Trial A read 2.75. Screen dimmed.", "Trial B read 2.75.", False),
    ("Other note. 2.75 units.", "New reading: 12.75 units.", False),
    ("Other note.\nTrial A read 2.75", "Recorded earlier: Trial A read 2.75", True),
])
def test_wrapped_observation_boundaries(prior, quotation, copied):
    from cao_control_plane.futura import _carries_observation

    assert _carries_observation(quotation, prior) is copied
