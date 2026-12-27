"""Outcome evidence stays separate from task acceptance and follows explicit handoffs."""

import json

import pytest
from conftest import business_purpose_contract
from test_managed_worker_command_admission import _attached, _enroll_current_runtime
from test_purpose_continuation import _checkpoint, _new_thread, _next_request, _pending
from test_worker_business_purpose import (
    _instruction,
    _purpose,
    _turn,
)

from cao_control_plane.canonical import canonical_sha256
from cao_control_plane.dashboard import DashboardReadModel
from cao_control_plane.dashboard_edge import _edge_snapshot, _edge_work_history, _worker_items
from cao_control_plane.dashboard_history import history_reference
from cao_control_plane.database import Database
from cao_control_plane.errors import ValidationError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import (
    BoundaryDispositionInput,
    NewWorkerThreadInput,
    PurposeNextActionInput,
    ReportInput,
    ReviewInput,
    SetWorkerPurposeInput,
)
from cao_control_plane.projection import verify_projection
from cao_control_plane.purpose_continuation import progress_tx
from cao_control_plane.runtime import render_message
from cao_control_plane.service import ControlPlane
from cao_control_plane.worker_purpose import CONTRIBUTION_KEY, worker_purpose_tx

LINK = {"criterion_ids": ["restore"], "reason": "Test recovery after losing connectivity."}


def _two_conditions(system, tmp_path):
    service = system["service"]
    cao = _attached(service, suffix="trace")
    directory = tmp_path / "trace"
    directory.mkdir()
    created = service.new_worker_thread(cao, NewWorkerThreadInput(
        working_directory=str(directory), idempotency_key="trace-worker"))
    ids = {"thread_id": created["worker_thread_id"]}
    contract = business_purpose_contract()
    contract["outcome"] = "Editors retain confirmed edits across a connection loss."
    contract["criteria"].append({"id": "restore", "condition": "Offline edits reappear on reconnect.",
                                 "evidence": "Compare the two saved versions."})
    service.set_worker_purpose(cao, SetWorkerPurposeInput(
        contract=contract, purpose="Editors cannot reliably resume interrupted sessions.",
        worker_thread_id=ids["thread_id"], reason="Preserve the edits the requester identified.",
        idempotency_key="two-conditions"))
    return service, cao, ids


@pytest.mark.parametrize("link", [None, {**LINK, "criterion_ids": ["wrong"]},
                                  {**LINK, "criterion_ids": ["restore", "restore"]}])
def test_multi_condition_task_requires_valid_links_before_dispatch(system, tmp_path, link):
    service, cao, ids = _two_conditions(system, tmp_path)
    with pytest.raises(ValidationError) as exc:
        _instruction(service, cao, ids, "Test restoration.", purpose_contribution=link)
    assert exc.value.details["reason_code"] == "purpose_contribution_invalid"
    assert exc.value.details["expected_criterion_ids"] == ["reliability", "restore"]
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0
    with pytest.raises(ValidationError, match="reserved metadata"):
        _instruction(service, cao, ids, "Test restoration.", metadata={CONTRIBUTION_KEY: LINK})


def test_task_review_and_partial_outcome_survive_restart_and_remain_separate(system, tmp_path):
    service, cao, ids = _two_conditions(system, tmp_path)
    worker, _ = _enroll_current_runtime(service, ids["thread_id"])
    server = MCPServer(service)
    task = server.call_tool(cao, "cao_instruct_worker_thread", {
        "worker_thread_id": ids["thread_id"], "expected_purpose_version": 1,
        "prediction": "Reconnecting loses the offline edit.",
        "instruction": "Reproduce offline editing.", "purpose_contribution": LINK,
        "completion_contract": "no_artifact_expected", "idempotency_key": "trace-1",
    })
    work_id = task["task"]["work_item_id"]
    work = service.get_work(work_id, cao)
    attempt = work["current_attempt"]
    msg = service.db.fetchone("SELECT * FROM messages WHERE work_item_id=? AND kind='assignment'", (work_id,))
    assert json.loads(msg["payload_json"])["purpose_contribution"] == {**LINK, "prediction": "Reconnecting loses the offline edit."}
    assert LINK["reason"] in render_message(service._message_view(msg))
    review = service.db.fetchone("SELECT snapshot_json FROM instruction_reviews WHERE work_item_id=?", (work_id,))
    assert json.loads(review[0])["candidate"]["message"]["purpose_contribution"] == {**LINK, "prediction": "Reconnecting loses the offline edit."}
    report = service.report(worker, attempt["id"], ReportInput(
        kind="completion_claim", expected_goal_version=1,
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"],
        expected_generation=work["generation"], summary="Reproduced the loss on reconnect.",
        idempotency_key="trace-report"))
    service.review(cao, ReviewInput(
        prediction_check={"verdict": "matched", "outcome": "direct_success", "observed": "The reported test reproduced the expected result."},
        attempt_id=attempt["id"], verdict="ok", expected_purpose_version=1,
        summary="Reproduction verified.",
        criterion_assessments=[{"criterion_id": "task_instruction", "verdict": "met",
                                "evidence": "The recorded replay demonstrates the loss."}]))
    turn = _turn(service, cao, report)
    assert turn["purpose_contribution"] == {**LINK, "prediction": "Reconnecting loses the offline edit."}
    assert set(turn["purpose_progress"]["remaining"]) == {"restore", "reliability"}
    service.dispose_boundary(cao, report["open_boundaries"][0]["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=report["generation"],
        expected_purpose_version=1, kind="accept", reason="The reproduction is complete.",
        next_action={
            "kind": "continue", "reason": "The offline edits are still lost.",
            "evidence": "The second version lacks the saved change.",
            "criterion_assessments": [{"criterion_id": "restore", "verdict": "unmet",
                                      "evidence": "Confirmed lost edit."}],
            "next_instruction": {"worker_thread_id": ids["thread_id"], "expected_purpose_version": 1,
                                 "prediction": "The edit survives reconnect.", "instruction": "Correct the loss on reconnect.", "purpose_contribution": LINK,
                                 "idempotency_key": "trace-2"},
        }))
    restarted = ControlPlane(Database(system["settings"]), system["settings"])
    public = MCPServer(restarted).call_tool(cao, "cao_get_work", {"work_item_id": work_id})
    state = public["purpose_progress"]
    assert state["criteria"]["restore"]["verdict"] == "unmet"
    assert state["criteria"]["reliability"] == {"verdict": "unverified"}
    tasks = state["criteria"]["restore"]["tasks"]
    assert tasks[1]["review"] == "ok" and tasks[1]["work_item_id"] == work_id
    assert tasks[0]["work_item_id"] == state["last_decision"]["next_work_item_id"]
    assert state["last_decision"]["reason"] == "The offline edits are still lost."
    assert public["purpose_contribution"] == {**LINK, "prediction": "Reconnecting loses the offline edit."}
    dashboard = DashboardReadModel(restarted)
    history = _edge_work_history(dashboard.work_history(work=history_reference("work", work_id)))
    assert LINK["reason"] in history["work"]["purpose_text"]
    assert "未達" in json.dumps(_edge_snapshot(dashboard.snapshot()), ensure_ascii=False)
    tree = _tree(restarted)
    assert tree["next_decision"] == state["last_decision"]["reason"]
    assert tree["conditions"][1]["verdict"] == "unmet"
    assert tree["conditions"][1]["evidence"] == "Confirmed lost edit."
    assert len(tree["conditions"][1]["tasks"]) == 2
    # The decision made after CAO wrote its display copy supersedes the old
    # assessment and next step. A display-only condition keeps its own evidence.
    note = {"worker_thread_id": ids["thread_id"], "expected_purpose_version": 1,
            "decision_digest": canonical_sha256({}), "purpose": "Keep editing",
            "outcome": "Resume editing", "next_decision": "Obsolete",
            "conditions": [{**c, "criterion_id": key, "tasks": [],
                            "verdict": "unverified", "evidence": "Prior observation"}
                           for c, key in zip(tree["conditions"], ("other", "restore"), strict=True)]}
    path = system["settings"].state_dir / "dashboard-purpose-cards.json"
    path.write_text(json.dumps([note]))
    changed = _tree(restarted)
    assert changed["conditions"][0]["evidence"] == "Prior observation"
    assert changed["conditions"][1] == tree["conditions"][1]
    assert changed["next_decision"] == tree["next_decision"]
    assert verify_projection(restarted.db).healthy
    _purpose(restarted, cao, ids, text="Recover another workspace.", version=1)
    updated = restarted.get_work(work_id, cao)
    assert updated["purpose_contribution"] == {**LINK, "prediction": "Reconnecting loses the offline edit."}
    assert updated["purpose_progress"]["version"] == 2
    assert "restore" not in updated["purpose_progress"]["criteria"]


def test_single_condition_and_cross_worker_link_are_explicit(system, tmp_path):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    target = _new_thread(service, actor, tmp_path, suffix="linked")
    successor = service.instruct_worker_thread(actor, _next_request(target, continuation).model_copy(
        update={"purpose_continuation_id": None, "expected_continuation_generation": None}))
    new_id = successor["task"]["work_item_id"]
    successor_work = service.get_work(new_id, actor)
    assert successor_work["purpose_contribution"] == {"criterion_ids": ["reliability"], "prediction": "The assigned result will be reproducible under the stated conditions."}
    assert not successor_work["purpose_progress"].get("last_decision")
    base = dict(continuation_id=continuation["id"], expected_generation=1, expected_purpose_version=1,
                reason="A second independent comparison is needed.", evidence="Only one comparison exists.",
                idempotency_key="explicit-transfer")
    assessment = {"criterion_id": "reliability", "evidence": "Only one observation.", "verdict": "unverified"}
    with pytest.raises(ValidationError, match="every fixed"):
        service.record_purpose_next_action(actor, PurposeNextActionInput(
            **base, kind="achieved", criterion_assessments=[assessment]))
    service.record_purpose_next_action(actor, PurposeNextActionInput(
        **base, kind="continue", next_work_item_id=new_id, criterion_assessments=[assessment]))
    state = service.get_work(new_id, actor)["purpose_progress"]
    assert state["criteria"]["reliability"]["work_item_id"] == work["id"]
    assert state["last_decision"]["next_work_item_id"] == new_id


def test_gap_recall_prefers_selected_condition_and_reflects_revision(system, tmp_path):
    from unittest.mock import patch

    from test_queued_task_revision import _revision

    from cao_control_plane import supervision_memory
    from cao_control_plane.models import PurposeContribution

    service, cao, ids = _two_conditions(system, tmp_path)
    _enroll_current_runtime(service, ids["thread_id"])
    work = _instruction(service, cao, ids, "Trace reconnect.", purpose_contribution=LINK)
    with patch.object(supervision_memory, "search_memories_tx",
                      wraps=supervision_memory.search_memories_tx) as search:
        service.get_work(work["id"], cao)
    query = search.call_args.args[2].query
    assert "Trace reconnect." in query
    assert "Offline edits reappear" in query
    assert query.index("Offline edits reappear") < query.index(business_purpose_contract()["criteria"][0]["condition"][:50])
    revise = _revision()
    with pytest.raises(ValidationError) as exc:
        service.revise_goal(cao, work["id"], revise)
    assert exc.value.details["reason_code"] == "purpose_contribution_invalid"
    assert exc.value.details["expected_criterion_ids"] == ["reliability", "restore"]
    revised = revise.model_copy(update={"purpose_contribution": PurposeContribution(
        criterion_ids=["reliability"], reason="Measure the remaining reliability gap.")})
    service.revise_goal(cao, work["id"], revised)
    observed = service.get_work(work["id"], cao)
    assert observed["purpose_contribution"]["criterion_ids"] == ["reliability"]
    progress = observed["purpose_progress"]["criteria"]
    assert progress["restore"]["tasks"][0]["state"] == "superseded"
    assert progress["reliability"]["tasks"][0]["goal_version"] == 2
    assert verify_projection(service.db).healthy


def test_full_handoff_alone_exposes_predecessor_progress_and_ignores_legacy_stop(system, tmp_path):
    from test_purpose_continuation import _same_project_conversation

    from cao_control_plane import purpose_continuation
    from cao_control_plane.models import CloseCAOConversationInput

    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    service.record_purpose_next_action(actor, PurposeNextActionInput(
        continuation_id=continuation["id"], expected_generation=1, expected_purpose_version=1,
        kind="wait_until", resume_at="2099-01-01T00:00:00Z", resume_condition="Check the new observation.",
        reason="Confirm results on a second day.", evidence="One day sampled.",
        criterion_assessments=[{"criterion_id": "reliability", "verdict": "unmet",
                                "evidence": "One day is insufficient."}], idempotency_key="watch"))
    other = _same_project_conversation(service, actor)
    def progress():
        return service.list_managed_workers(other)[0]["purpose_progress"]
    assert "last_decision" not in progress()
    service.close_cao_conversation(actor, CloseCAOConversationInput(idempotency_key="close"))
    assert "last_decision" not in progress()
    purpose_continuation.handoff_observations(service, system["cao"], actor["_cao_attachment_id"],
                                              other["_cao_attachment_id"])
    assert progress()["criteria"]["reliability"]["verdict"] == "unmet"
    assert progress()["last_decision"]["kind"] == "wait_until"


def _tree(service):
    snapshot = DashboardReadModel(service).snapshot()
    operator = _edge_snapshot(snapshot)["operator"]
    groups = ("working", "ready", "user_confirmation", "cao_processing", "stopped_or_failed")
    cards = [worker["purpose_card"] for group in groups
             for worker in operator[group] if "purpose_card" in worker]
    assert len(cards) == 1
    return cards[0]


def test_dashboard_reads_versioned_cao_breakdown_without_mutating_work(system, tmp_path):
    service, cao, ids = _two_conditions(system, tmp_path)
    task = _instruction(service, cao, ids, "Test recovery.", purpose_contribution=LINK)
    work_id = task["id"]
    baseline = _tree(service)
    assert baseline["purpose"].startswith("Editors cannot")
    assert baseline["conditions"][0]["tasks"] == []
    assert baseline["conditions"][1]["tasks"][0]["reason"] == {**LINK, "prediction": "Reconnecting loses the offline edit."}["reason"]
    assert baseline["conditions"][1]["verdict"] == "unverified"
    before = service.get_work(work_id, cao)
    with service.db.connection_scope() as connection:
        purpose = worker_purpose_tx(connection, ids["thread_id"])
        digest = canonical_sha256(progress_tx(connection, purpose, None))
    note = {
        "worker_thread_id": ids["thread_id"], "expected_purpose_version": 1,
        "decision_digest": digest, "purpose": "Keep edits.", "outcome": "Saved edits survive.",
        "conditions": [
            {"criterion_id": "restore", "condition": "Reopen offline changes.",
             "required": "Compare versions.", "verdict": "unmet", "evidence": "Missing edits.",
             "tasks": [{"work_item_id": work_id, "title": "Replay offline edits.",
                        "reason": "Check persistence.", "memo": "private-field"}]},
            {"criterion_id": "manual", "condition": "Respect intentional deletion.",
             "required": "Check removals.", "verdict": "unverified", "evidence": "", "tasks": []}],
        "next_decision": "Find the lost update.", "memo": "private-field",
    }
    path = system["settings"].state_dir / "dashboard-purpose-cards.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps([note, {"bad": True}]))
    tree = _tree(service)
    assert tree["purpose"] == note["purpose"] and tree["next_decision"] == note["next_decision"]
    first, second = tree["conditions"]
    assert first["verdict"] == "unmet" and first["evidence"] == "Missing edits."
    assert first["tasks"] == [{"title": "Replay offline edits.", "reason": "Check persistence."}]
    assert second["verdict"] == "unverified" and second["tasks"] == []
    assert all(secret not in json.dumps(tree) for secret in
               ("private-field", "criterion_id", ids["thread_id"], work_id, digest))
    assert service.get_work(work_id, cao)["purpose_progress"] == before["purpose_progress"]
    for old in [{"expected_purpose_version": 2}, {"worker_thread_id": "other"}]:
        path.write_text(json.dumps([{**note, **old}]))
        assert _tree(service) == baseline
    path.write_text("[")
    assert _tree(service) == baseline
    assert verify_projection(service.db).healthy


def test_edge_rebuilds_allowlist_inside_each_condition():
    payload = {"purpose": "Avoid losing data.", "outcome": "Preserve files.", "memo": "private-field",
               "conditions": [{"condition": "Verify", "required": "Check", "verdict": "unverified",
                               "evidence": "/private/secret.txt", "internal": "private-field",
                               "tasks": [{"title": "Check recovery", "reason": "https://example.com/secret",
                                          "work_item_id": "private-field"}]}]}
    edge = _worker_items([{"purpose_card": payload}])[0]["purpose_card"]
    assert all(s not in json.dumps(edge) for s in ("example.com", "/private/", "private-field"))
    payload["conditions"][0]["verdict"] = "approved"
    assert "purpose_card" not in _worker_items([{"purpose_card": payload}])[0]
