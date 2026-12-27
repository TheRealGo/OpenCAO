from __future__ import annotations

import json
from datetime import UTC, datetime
from unittest.mock import patch

import pytest
from conftest import attach_cao_session_with_peer, current_cao_session_attachment
from test_managed_worker_command_admission import _attached, _enroll_current_runtime, _new_thread

from cao_control_plane import purpose_continuation
from cao_control_plane.database import Database
from cao_control_plane.errors import (
    AuthorizationError,
    ConflictError,
    ControlPlaneError,
    NotFoundError,
    ValidationError,
)
from cao_control_plane.mcp import MCPServer, conversation_server_tools
from cao_control_plane.models import (
    AckInput,
    BoundaryDispositionInput,
    CloseCAOConversationInput,
    InstructWorkerThreadInput,
    MessageKind,
    PurposeNextActionInput,
    ReportInput,
    ResumeWorkerThreadInput,
    ReviewInput,
    SetWorkerPurposeInput,
    WorkAssignment,
    WorkerThreadLifecycleInput,
)
from cao_control_plane.projection import verify_projection
from cao_control_plane.runtime import render_message
from cao_control_plane.runtime_enrollment import ProcessIdentity
from cao_control_plane.service import ControlPlane


def _legacy_checkpoint_accept(service, actor, boundary_id, disposition):
    def legacy(connection, _actor, work, *, review_id, next_action):
        assert next_action is None
        purpose_continuation.require_tx(service, connection, work, review_id=review_id)
    with patch.object(service, "_accept_checkpoint_next_tx", legacy):
        return service.dispose_boundary(actor, boundary_id, disposition)


def _checkpoint(
    system, tmp_path, *, suffix="purpose-next", accept=True, finite=False, worker_out=None
):
    service = system["service"]
    actor = _attached(service, suffix=suffix)
    thread = _new_thread(service, actor, tmp_path, suffix=suffix)
    version = 1
    if finite:
        from conftest import business_purpose_contract

        contract = business_purpose_contract()
        contract["completion"] = (
            "This finite responsibility ends when its one fixed verification outcome is independently established."
        )
        service.set_worker_purpose(
            actor,
            SetWorkerPurposeInput(
                worker_thread_id=thread,
                purpose="Complete one finite verification responsibility.",
                contract=contract,
                expected_purpose_version=1,
                reason="The requester explicitly assigned a finite verification responsibility.",
                idempotency_key=f"finite:{suffix}",
            ),
        )
        version = 2
    worker, _ = _enroll_current_runtime(service, thread)
    if worker_out is not None:
        worker_out.append(worker)
    assigned = service.instruct_worker_thread(
        actor,
        InstructWorkerThreadInput(
            prediction="The assigned result will be reproducible under the stated conditions.",
            worker_thread_id=thread,
            expected_purpose_version=version,
            instruction="Produce one bounded verified checkpoint toward the enduring purpose.",
            completion_contract="no_artifact_expected",
            idempotency_key=f"initial:{suffix}",
        ),
    )
    work = service.get_work(assigned["task"]["work_item_id"])
    attempt = work["current_attempt"]
    reported = service.report(
        worker,
        attempt["id"],
        ReportInput(
            kind="completion_claim",
            summary="The bounded checkpoint is verified; the purpose continues.",
            expected_goal_version=work["goal_version"],
            expected_generation=work["generation"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"],
            evidence=[{"result": "verified checkpoint"}],
            idempotency_key=f"completion:{suffix}",
        ),
    )
    boundary = reported["open_boundaries"][0]
    service.review(
        actor,
        ReviewInput(
            prediction_check={"verdict": "matched", "outcome": "direct_success", "observed": "The reported test reproduced the expected result."},
            attempt_id=attempt["id"],
            expected_purpose_version=version,
            verdict="ok",
            summary="The exact checkpoint is satisfied; broader purpose remains ongoing.",
            criterion_assessments=[
                {
                    "criterion_id": "task_instruction",
                    "verdict": "met",
                    "evidence": "The bounded declared result was independently verified.",
                }
            ],
            idempotency_key=f"review:{suffix}",
        ),
    )
    turn = service.acquire_reasoner_turn(
        actor,
        work["id"],
        boundary_id=boundary["id"],
        expected_generation=work["generation"],
        idempotency_key=f"turn:{suffix}",
    )
    disposition = BoundaryDispositionInput(
        turn_id=turn["id"],
        lease_token=turn["lease_token"],
        expected_generation=work["generation"],
        expected_purpose_version=version,
        kind="accept",
        reason="Accept this satisfied checkpoint.",
    )
    if accept:
        _legacy_checkpoint_accept(service, actor, boundary["id"], disposition)
    return service, actor, thread, work, boundary, disposition


def _pending(service, work):
    values = service.get_work(work["id"])["purpose_continuations"]
    assert values
    return values[0]


def _wake(service, continuation):
    row = service.db.fetchone(
        "SELECT * FROM messages WHERE kind='system' AND "
        "json_extract(payload_json, '$.purpose_continuation_id')=? ORDER BY sequence DESC LIMIT 1",
        (continuation["id"],),
    )
    assert row is not None
    return service._message_view(row)


def _next_request(thread, continuation, *, key="next"):
    return InstructWorkerThreadInput(
        prediction="The assigned result will be reproducible under the stated conditions.",
        worker_thread_id=thread,
        expected_purpose_version=1,
        purpose_continuation_id=continuation["id"],
        expected_continuation_generation=continuation["generation"],
        instruction="Execute the next distinct bounded outcome using the verified checkpoint.",
        completion_contract="no_artifact_expected",
        idempotency_key=key,
    )


def test_accepted_checkpoint_keeps_a_separate_durable_next_decision(system, tmp_path):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    current = service.get_work(work["id"])
    assert current["state"] == "waiting_user" and current["attention_owner"] == "user"
    assert current["open_boundaries"] == []
    continuation = _pending(service, work)
    assert continuation["state"] == "pending"
    wake = _wake(service, continuation)
    assert wake["work_item_id"] == work["id"]
    assert "次の目的判断待ち" in render_message(wake)
    [exact] = service.get_inbox(actor, message_id=wake["id"])["items"]
    assert "next purpose decision" in exact["processing_instructions"]
    delivery = service.db.fetchone(
        "SELECT * FROM message_deliveries WHERE message_id=?", (wake["id"],)
    )
    assert delivery["recipient_attachment_id"] == actor["_cao_attachment_id"]
    service.acknowledge(actor, AckInput(message_ids=[wake["id"]]))
    with pytest.raises(ConflictError, match="next purpose action"):
        service.mark_message_handled(actor, wake["id"], evidence="A reminder was read.")
    restarted = ControlPlane(Database(system["settings"]), system["settings"])
    assert restarted.get_work(work["id"])["purpose_continuations"] == [continuation]
    assert restarted.reconcile_cao_supervision_obligations() == 0
    assert verify_projection(service.db).healthy


def test_next_assignment_and_continuation_resolve_atomically_and_replay_once(system, tmp_path):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    request = _next_request(thread, continuation)
    result = service.instruct_worker_thread(actor, request)
    assert service.instruct_worker_thread(actor, request) == result
    recorded = _pending(service, work)
    assert recorded["state"] == "assigned"
    assert recorded["next_work_item_id"] == result["task"]["work_item_id"]
    assert result["task"]["work_item_id"] != work["id"]
    assert (
        service.db.fetchone(
            "SELECT COUNT(*) FROM work_items WHERE managed_worker_thread_id=?", (thread,)
        )[0]
        == 2
    )
    assert service.reconcile_cao_supervision_obligations() == 0


def test_failed_continuation_commit_rolls_back_the_new_work(system, tmp_path, monkeypatch):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)

    def fail(*args, **kwargs):
        raise OSError("decision persistence unavailable")

    monkeypatch.setattr(purpose_continuation, "resolve_tx", fail)
    with pytest.raises(OSError, match="persistence unavailable"):
        service.instruct_worker_thread(actor, _next_request(thread, continuation))
    assert (
        service.db.fetchone(
            "SELECT COUNT(*) FROM work_items WHERE managed_worker_thread_id=?", (thread,)
        )[0]
        == 1
    )
    assert _pending(service, work)["state"] == "pending"


def test_acceptance_and_next_obligation_commit_together(system, tmp_path, monkeypatch):
    service, actor, _, work, boundary, disposition = _checkpoint(system, tmp_path, accept=False)
    original = service._message

    def fail_wake(connection, **kwargs):
        if kwargs.get("payload", {}).get("action") == "purpose_continuation":
            raise OSError("wake persistence unavailable")
        return original(connection, **kwargs)

    monkeypatch.setattr(service, "_message", fail_wake)
    with pytest.raises(OSError, match="wake persistence unavailable"):
        _legacy_checkpoint_accept(service, actor, boundary["id"], disposition)
    assert service.get_work(work["id"])["state"] == "waiting_supervisor"
    assert service.get_work(work["id"])["purpose_continuations"] == []
    assert (
        service.db.fetchone(
            "SELECT id FROM boundary_dispositions WHERE boundary_id=?", (boundary["id"],)
        )
        is None
    )


def test_achievement_requires_all_fixed_purpose_evidence_and_does_not_finish_worker(
    system, tmp_path
):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path, finite=True)
    continuation = _pending(service, work)
    request = dict(
        continuation_id=continuation["id"],
        expected_generation=1,
        expected_purpose_version=2,
        kind="achieved",
        reason="The entrusted outcome is verified.",
        evidence="All fixed conditions have direct verification.",
        idempotency_key="achieved",
    )
    with pytest.raises(ValidationError, match="every fixed purpose criterion"):
        service.record_purpose_next_action(actor, PurposeNextActionInput(**request))
    purpose = service.get_work(work["id"])["worker_purpose"]
    request["criterion_assessments"] = [
        {"criterion_id": item["id"], "evidence": "Direct verified result for this condition."}
        for item in purpose["contract"]["criteria"]
    ]
    result = service.record_purpose_next_action(actor, PurposeNextActionInput(**request))
    assert result["state"] == "achieved"
    assert service.record_purpose_next_action(actor, PurposeNextActionInput(**request)) == result
    completed = MCPServer(service).call_tool(actor, "cao_record_purpose_next_action", request)
    guidance = completed["processing_instructions"]
    assert "without asking first, verify and report" in guidance
    assert "optional improvement" in guidance and "requester's choice" in guidance
    assert "assignment_review" not in MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})
    assert (
        service.db.fetchone("SELECT state FROM managed_worker_threads WHERE id=?", (thread,))[0]
        == "active"
    )
    assert service.reconcile_cao_supervision_obligations() == 0


def test_observation_wait_rearms_once_when_due_without_requester_approval(
    system, tmp_path, monkeypatch
):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    request = PurposeNextActionInput(
        continuation_id=continuation["id"],
        expected_generation=1,
        expected_purpose_version=1,
        kind="wait_until",
        reason="The measurement interval must elapse.",
        evidence="The initial observation is preserved.",
        resume_at="2100-01-01T00:00:00Z",
        resume_condition="Compare the next observation with the preserved baseline.",
        idempotency_key="wait",
    )
    assert service.record_purpose_next_action(actor, request)["state"] == "waiting"
    assert service.reconcile_cao_supervision_obligations() == 0
    monkeypatch.setattr(purpose_continuation, "utc_now", lambda: "2101-01-01T00:00:00Z")
    assert service.reconcile_cao_supervision_obligations() == 1
    assert service.reconcile_cao_supervision_obligations() == 0
    assert _pending(service, work)["state"] == "pending"
    assert _pending(service, work)["generation"] == 3


def test_requester_wait_requires_concrete_input_and_another_attachment_cannot_decide(
    system, tmp_path
):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    request = PurposeNextActionInput(
        continuation_id=continuation["id"],
        expected_generation=1,
        expected_purpose_version=1,
        kind="wait_user",
        reason="An additional resource is outside the current budget.",
        evidence="The existing authorized budget is exhausted.",
        idempotency_key="input",
    )
    with pytest.raises(ValidationError, match="exact missing requester input"):
        service.record_purpose_next_action(actor, request)
    other = _attached(service, suffix="foreign-next")
    with pytest.raises(AuthorizationError):
        service.record_purpose_next_action(other, request)
    ready = request.model_copy(
        update={
            "requester_input_kind": "budget",
            "resume_condition": "Provide the specific additional budget.",
        }
    )
    assert service.record_purpose_next_action(actor, ready)["state"] == "user_needed"
    assert service.reconcile_cao_supervision_obligations() == 0


def test_worker_finish_and_resume_do_not_complete_or_consume_the_purpose(system, tmp_path):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    wake = _wake(service, _pending(service, work))
    service.finish_worker_thread(
        actor, WorkerThreadLifecycleInput(worker_thread_id=thread, idempotency_key="finish")
    )
    assert _pending(service, work)["state"] == "pending"
    assert (
        service.db.fetchone("SELECT state FROM managed_worker_threads WHERE id=?", (thread,))[0]
        == "archived"
    )
    service.resume_worker_thread(
        actor, ResumeWorkerThreadInput(worker_thread_id=thread, idempotency_key="resume")
    )
    assert _pending(service, work)["state"] == "pending"
    assert (
        service.db.fetchone(
            "SELECT state FROM message_deliveries WHERE message_id=?", (wake["id"],)
        )[0]
        == "queued"
    )
    assert service.reconcile_cao_supervision_obligations() == 0


def test_missing_wake_is_replaced_but_unknown_transport_is_not_replayed(system, tmp_path):
    service, _, _, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    wake = _wake(service, continuation)
    service.db.execute("DELETE FROM message_deliveries WHERE message_id=?", (wake["id"],))
    assert service.reconcile_cao_supervision_obligations() == 1
    successor = _wake(service, continuation)
    assert successor["id"] != wake["id"]
    service.db.execute(
        "UPDATE message_deliveries SET state='dispatched' WHERE message_id=?", (successor["id"],)
    )
    assert service.reconcile_cao_supervision_obligations() == 0
    assert _wake(service, continuation)["id"] == successor["id"]


def test_proven_incomplete_native_turn_rearms_the_same_obligation_once(system, tmp_path):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    wake = _wake(service, continuation)
    service.db.execute(
        "UPDATE message_deliveries SET state='delivered' WHERE message_id=?", (wake["id"],)
    )
    from cao_control_plane.delivery_lane import codex_delivery_client_id

    proof = dict(
        message_id=wake["id"],
        attachment_id=actor["_cao_attachment_id"],
        delivery_generation=1,
        native_thread_id=service.get_cao_attachment(actor["_cao_attachment_id"])[
            "native_thread_id"
        ],
        client_user_message_id=codex_delivery_client_id(wake["id"]),
        native_turn_id="exact-next-turn",
        terminal_status="completed",
        started_at=int(datetime.now(UTC).timestamp()) - 5,
        completed_at=int(datetime.now(UTC).timestamp()) - 1,
    )
    assert service.reconcile_incomplete_cao_provider_turn(**proof) == "scheduled"
    assert service.reconcile_incomplete_cao_provider_turn(**proof) == "not_required"
    assert (
        json.loads(
            service.db.fetchone(
                "SELECT payload_json FROM messages WHERE id=?",
                (_wake(service, continuation)["id"],),
            )[0]
        )["purpose_continuation_id"]
        == continuation["id"]
    )


def test_conversation_catalog_and_work_projection_expose_continuation_without_private_authority(
    system, tmp_path
):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    assert "cao_record_purpose_next_action" in {
        tool["name"] for tool in conversation_server_tools()
    }
    projected = MCPServer(service).call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})
    continuation = projected["purpose_continuations"][0]
    assert continuation["state"] == "pending"
    assert not {"attachment_id", "supervisor_id", "operator_scope"} & continuation.keys()


def test_purpose_revision_fences_old_continuation_without_creating_work(system, tmp_path):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    purpose = service.get_work(work["id"])["worker_purpose"]
    service.set_worker_purpose(
        actor,
        SetWorkerPurposeInput(
            worker_thread_id=thread,
            purpose="Preserve the revised entrusted service outcome.",
            contract=purpose["contract"],
            expected_purpose_version=1,
            reason="The requester explicitly revised the business direction.",
            idempotency_key="revision",
        ),
    )
    continuations = service.get_work(work["id"])["purpose_continuations"]
    assert (
        next(item for item in continuations if item["id"] == continuation["id"])["state"]
        == "superseded"
    )
    assert _pending(service, work)["state"] == "pending"
    assert _pending(service, work)["purpose_version"] == 2
    with pytest.raises(ConflictError):
        service.instruct_worker_thread(actor, _next_request(thread, continuation))
    assert (
        service.db.fetchone(
            "SELECT COUNT(*) FROM work_items WHERE managed_worker_thread_id=?", (thread,)
        )[0]
        == 1
    )
    assert service.reconcile_cao_supervision_obligations() == 0
    revised = _pending(service, work)
    next_work = service.instruct_worker_thread(
        actor,
        _next_request(thread, revised).model_copy(update={"expected_purpose_version": 2}),
    )
    assert _pending(service, work)["state"] == "assigned"
    assert _pending(service, work)["next_work_item_id"] == next_work["task"]["work_item_id"]


def test_a_previously_committed_successor_is_linked_without_another_assignment(system, tmp_path):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    request = _next_request(thread, continuation).model_copy(
        update={
            "purpose_continuation_id": None,
            "expected_continuation_generation": None,
        }
    )
    successor = service.instruct_worker_thread(actor, request)
    assert _pending(service, work)["state"] == "pending"
    result = service.record_purpose_next_action(
        actor,
        PurposeNextActionInput(
            continuation_id=continuation["id"],
            expected_generation=1,
            expected_purpose_version=1,
            kind="continue",
            next_work_item_id=successor["task"]["work_item_id"],
            reason="The distinct next Work already committed before interruption.",
            evidence="The exact current Work and sealed purpose were reread.",
            idempotency_key="recover-link",
        ),
    )
    assert result["state"] == "assigned"
    assert (
        service.db.fetchone(
            "SELECT COUNT(*) FROM work_items WHERE managed_worker_thread_id=?", (thread,)
        )[0]
        == 2
    )


def test_a_truly_missing_legacy_checkpoint_is_recovered_once(system, tmp_path):
    with patch.object(purpose_continuation, "require_tx", return_value=None):
        service, _, _, work, _, _ = _checkpoint(system, tmp_path)
    assert service.get_work(work["id"])["purpose_continuations"] == []
    assert service.reconcile_cao_supervision_obligations() == 1
    restored = service.get_work(work["id"])["purpose_continuations"]
    assert len(restored) == 1 and restored[0]["state"] == "pending"
    assert service.reconcile_cao_supervision_obligations() == 0
    assert service.get_work(work["id"])["purpose_continuations"] == restored


def test_dispatcher_skips_closed_conversations_and_running_successors(system, tmp_path):
    service, closed, _, former, _, _ = _checkpoint(system, tmp_path, suffix="former")
    former_id = _pending(service, former)["id"]
    service.close_cao_conversation(closed, CloseCAOConversationInput(idempotency_key="turnover"))
    service, actor, thread, current, _, _ = _checkpoint(system, tmp_path, suffix="current")
    assigned = _pending(service, current)
    service.instruct_worker_thread(actor, _next_request(thread, assigned))

    with service.db.transaction() as connection, patch.object(
        purpose_continuation, "get_tx", wraps=purpose_continuation.get_tx
    ) as hydrate:
        assert purpose_continuation.reconcile_tx(service, connection, limit=100) == 0
    inspected = {call.args[1] for call in hydrate.call_args_list}
    assert inspected.isdisjoint({former_id, assigned["id"]})


def _same_project_conversation(service, actor, *, suffix="other-conversation"):
    attachment = attach_cao_session_with_peer(
        service,
        current_cao_session_attachment(
            native_thread_id=f"retained-checkpoint-{suffix}",
            project_digest=actor["_cao_project_digest"],
        ),
        peer=ProcessIdentity(
            pid=1_710_200_001, parent_pid=1, start_signature=f"retained-checkpoint-{suffix}-peer"
        ),
    )
    return service.authenticate(str(attachment["context_token"]))


@pytest.mark.parametrize("active_work", [False, True])
def test_another_conversation_revision_does_not_recover_an_old_purpose_checkpoint(
    system, tmp_path, active_work
):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    other = _same_project_conversation(service, actor)
    purpose = service.get_work(work["id"])["worker_purpose"]
    service.set_worker_purpose(
        other,
        SetWorkerPurposeInput(
            worker_thread_id=thread,
            purpose="Deliver the newly entrusted service outcome.",
            contract=purpose["contract"],
            expected_purpose_version=1,
            reason="The requester assigned a new outcome in this conversation.",
            idempotency_key="other-revision",
        ),
    )
    if active_work:
        service.instruct_worker_thread(
            other,
            InstructWorkerThreadInput(
                prediction="The assigned result will be reproducible under the stated conditions.",
                worker_thread_id=thread,
                expected_purpose_version=2,
                instruction="Implement the newly entrusted bounded outcome.",
                completion_contract="no_artifact_expected",
                idempotency_key="other-current-work",
            ),
        )
    before = service.get_work(work["id"])["purpose_continuations"]
    assert before and all(value["state"] == "superseded" for value in before)
    assert service.reconcile_cao_supervision_obligations() == 0
    assert service.get_work(work["id"])["purpose_continuations"] == before
    assert service.reconcile_cao_supervision_obligations() == 0


def test_other_conversation_current_purpose_checkpoint_still_recovers(system, tmp_path):
    workers = []
    service, actor, thread, _, _, _ = _checkpoint(system, tmp_path, worker_out=workers)
    other = _same_project_conversation(service, actor)
    assigned = service.instruct_worker_thread(
        other,
        InstructWorkerThreadInput(
            prediction="The assigned result will be reproducible under the stated conditions.",
            worker_thread_id=thread,
            expected_purpose_version=1,
            instruction="Produce a distinct checkpoint within the existing purpose.",
            completion_contract="no_artifact_expected",
            idempotency_key="other-checkpoint",
        ),
    )
    with patch.object(purpose_continuation, "require_tx", return_value=None):
        work = _accept_successor(service, other, workers[0], assigned, purpose_version=1)
    assert service.get_work(work["id"])["purpose_continuations"] == []
    assert service.reconcile_cao_supervision_obligations() == 1
    [restored] = service.get_work(work["id"])["purpose_continuations"]
    assert restored["state"] == "pending" and restored["purpose_version"] == 1
    assert service.reconcile_cao_supervision_obligations() == 0


def test_cross_worker_successor_does_not_recreate_an_assigned_checkpoint(system, tmp_path):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    target = _new_thread(service, actor, tmp_path, suffix="active-handoff-next")
    successor = service.instruct_worker_thread(
        actor,
        _next_request(target, continuation).model_copy(
            update={"purpose_continuation_id": None, "expected_continuation_generation": None}
        ),
    )
    recorded = service.record_purpose_next_action(
        actor,
        PurposeNextActionInput(
            continuation_id=continuation["id"],
            expected_generation=1,
            expected_purpose_version=1,
            kind="continue",
            next_work_item_id=successor["task"]["work_item_id"],
            reason="The next outcome is assigned to another Worker with the same purpose.",
            evidence="The sealed purposes and fixed contracts match.",
            idempotency_key="active-handoff-link",
        ),
    )
    messages = service.db.fetchone("SELECT COUNT(*) FROM messages")[0]
    restarted = ControlPlane(Database(system["settings"]), system["settings"])
    assert restarted.reconcile_cao_supervision_obligations() == 0
    assert restarted.reconcile_cao_supervision_obligations() == 0
    assert restarted.get_work(work["id"])["purpose_continuations"] == [recorded]
    assert all("review_remaining" not in row["purpose_supervision"] for row in service.list_managed_workers(actor))
    assert service.db.fetchone("SELECT COUNT(*) FROM messages")[0] == messages
    assert service.db.fetchone("SELECT COUNT(*) FROM work_items")[0] == 2
    assert verify_projection(service.db).healthy


@pytest.mark.parametrize("terminal_operation", ["finish_worker_thread", "delete_worker_thread"])
def test_exact_purpose_handoff_can_link_another_worker_without_forcing_reuse(
    system, tmp_path, terminal_operation
):
    service, actor, source, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    getattr(service, terminal_operation)(
        actor, WorkerThreadLifecycleInput(worker_thread_id=source, idempotency_key="finish-source")
    )
    assert _pending(service, work)["state"] == "pending"
    target = _new_thread(service, actor, tmp_path, suffix="handoff-next")
    successor = service.instruct_worker_thread(
        actor,
        InstructWorkerThreadInput(
            prediction="The assigned result will be reproducible under the stated conditions.",
            worker_thread_id=target,
            expected_purpose_version=1,
            instruction="Continue the preserved service purpose with the next bounded outcome.",
            idempotency_key="handoff-next-work",
        ),
    )
    result = service.record_purpose_next_action(
        actor,
        PurposeNextActionInput(
            continuation_id=continuation["id"],
            expected_generation=1,
            expected_purpose_version=1,
            kind="continue",
            next_work_item_id=successor["task"]["work_item_id"],
            reason="This exact purpose and authority were explicitly preserved on the successor.",
            evidence="Both sealed purposes and complete fixed contracts match.",
            idempotency_key="handoff-link",
        ),
    )
    assert result["state"] == "assigned"


def test_live_wake_on_one_purpose_does_not_starve_another_missing_wake(system, tmp_path):
    service, _, _, first, _, _ = _checkpoint(system, tmp_path, suffix="first-next")
    _, _, _, second, _, _ = _checkpoint(system, tmp_path, suffix="second-next")
    first_wake = _wake(service, _pending(service, first))
    second_wake = _wake(service, _pending(service, second))
    service.db.execute("DELETE FROM message_deliveries WHERE message_id=?", (second_wake["id"],))
    assert service.reconcile_cao_supervision_obligations(limit=1) == 1
    assert _wake(service, _pending(service, first))["id"] == first_wake["id"]
    assert _wake(service, _pending(service, second))["id"] != second_wake["id"]


def test_reconnect_reactivates_only_typed_retryable_purpose_wakes(system, tmp_path):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    wake = _wake(service, continuation)
    runtime_id = service.get_cao_attachment(actor["_cao_attachment_id"])["runtime_session_id"]
    service.db.execute(
        "UPDATE message_deliveries SET state='dead', reactivation_policy='terminal' WHERE message_id=?",
        (wake["id"],),
    )
    with service.db.transaction() as connection:
        assert (
            purpose_continuation.reactivate_tx(
                service,
                connection,
                attachment_id=actor["_cao_attachment_id"],
                runtime_id=runtime_id,
            )
            == 0
        )
    service.db.execute(
        "UPDATE message_deliveries SET reactivation_policy='retryable' WHERE message_id=?",
        (wake["id"],),
    )
    with service.db.transaction() as connection:
        assert (
            purpose_continuation.reactivate_tx(
                service,
                connection,
                attachment_id=actor["_cao_attachment_id"],
                runtime_id=runtime_id,
            )
            == 1
        )
        assert (
            purpose_continuation.reactivate_tx(
                service,
                connection,
                attachment_id=actor["_cao_attachment_id"],
                runtime_id=runtime_id,
            )
            == 0
        )


def test_dashboard_keeps_next_decision_visible_after_the_work_boundary_is_resolved(
    system, tmp_path
):
    from cao_control_plane.dashboard import DashboardReadModel

    service, _, _, _, _, _ = _checkpoint(system, tmp_path)
    snapshot = DashboardReadModel(service).snapshot()
    workers = snapshot["operator"]["cao_processing"]
    assert any(worker["purpose_supervision_state"] == "pending" for worker in workers)


def _scheduled_observation(system, tmp_path, *, finite=False, worker_out=None):
    service, actor, worker, work, _, _ = _checkpoint(system, tmp_path, finite=finite, worker_out=worker_out)
    continuation = _pending(service, work)
    request = PurposeNextActionInput(
        continuation_id=continuation["id"], expected_generation=1, expected_purpose_version=continuation["purpose_version"],
        kind="wait_until", reason="Wait for the scheduled reading.", evidence="Baseline saved.",
        resume_at="2100-01-01T00:00:00Z", resume_condition="Compare the scheduled reading.",
        idempotency_key="scheduled-reading",
    )
    service.record_purpose_next_action(actor, request)
    return service, actor, worker, work, continuation, request


@pytest.mark.parametrize("finish", [False, True])
def test_inherited_observation_survives_another_checkpoint_achievement(system, tmp_path, monkeypatch, finish):
    actors = []
    service, first, worker, work, original, wait = _scheduled_observation(
        system, tmp_path, finite=True, worker_out=actors
    )
    second = _same_project_conversation(service, first)
    target = second["_cao_attachment_id"]
    service.close_cao_conversation(first, CloseCAOConversationInput(idempotency_key="first-close"))
    purpose_continuation.handoff_observations(service, system["cao"], first["_cao_attachment_id"], target)
    assignment = InstructWorkerThreadInput(
        prediction="The assigned result will be reproducible under the stated conditions.",
        worker_thread_id=worker, expected_purpose_version=2,
        instruction="Verify an independent outcome before the scheduled reading.",
        completion_contract="no_artifact_expected", idempotency_key="other",
    )
    assigned = service.instruct_worker_thread(second, assignment)
    other = _accept_successor(service, second, actors[0], assigned, purpose_version=2)
    final = _pending(service, other)
    criteria = service.get_work(other["id"])["worker_purpose"]["contract"]["criteria"]
    service.record_purpose_next_action(second, PurposeNextActionInput(
        continuation_id=final["id"], expected_generation=1, expected_purpose_version=2,
        kind="achieved", reason="All assigned criteria are verified.", evidence="Checked the results.",
        criterion_assessments=[{"criterion_id": item["id"], "evidence": "Verified result."} for item in criteria],
        idempotency_key="complete-other",
    ))
    summary = service.list_managed_workers(second)[0]["purpose_supervision"]
    assert summary["state"] == "achieved"
    assert summary["inherited_observations"] == [{"observation_id": original["id"], "resume_at": wait.resume_at}]
    with pytest.raises(ConflictError, match="achieved"):
        service.instruct_worker_thread(second, assignment.model_copy(update={"idempotency_key": "blocked"}))
    recipient = second
    if finish:
        service.finish_worker_thread(second, WorkerThreadLifecycleInput(worker_thread_id=worker, idempotency_key="end"))
        recipient = _same_project_conversation(service, second, suffix="read-only")
        dst = recipient["_cao_attachment_id"]
        service.close_cao_conversation(second, CloseCAOConversationInput(idempotency_key="second-close"))
        transfer = purpose_continuation.handoff_observations
        assert not transfer(service, system["cao"], target, dst)["transferred"]
        exact = transfer(service, system["cao"], target, dst, continuation_id=original["id"])
        assert exact["transferred"] == [original["id"]]
        [row] = MCPServer(service).call_tool(recipient, "cao_list_managed_workers", {})["workers"]
        assert row["state"] == "archived"
        assert row["purpose_supervision"]["inherited_observations"] == summary["inherited_observations"]
    assert service.reconcile_cao_supervision_obligations() == 0
    monkeypatch.setattr(purpose_continuation, "utc_now", lambda: wait.resume_at)
    assert service.reconcile_cao_supervision_obligations() == 1
    assert service.reconcile_cao_supervision_obligations() == 0
    notices = [m for m in service.get_inbox(recipient)["items"] if m["payload"].get("action") == "purpose_observation_due"]
    assert [m["payload"]["resume_condition"] for m in notices] == [wait.resume_condition]
    assert service.get_work(work["id"])["supervisor_attachment_id"] == first["_cao_attachment_id"]
    assert verify_projection(service.db).healthy


@pytest.mark.parametrize("operation", ["finish_worker_thread", "delete_worker_thread"])
def test_exact_handoff_cannot_revive_untransferred_or_deleted_observation(system, tmp_path, operation):
    service, source, worker, _, continuation, _ = _scheduled_observation(system, tmp_path)
    transfer = purpose_continuation.handoff_observations
    if operation == "delete_worker_thread":
        second = _same_project_conversation(service, source)
        service.close_cao_conversation(source, CloseCAOConversationInput(idempotency_key="old-close"))
        transfer(service, system["cao"], source["_cao_attachment_id"], second["_cao_attachment_id"])
        source = second
    getattr(service, operation)(source, WorkerThreadLifecycleInput(worker_thread_id=worker, idempotency_key="end"))
    successor = _same_project_conversation(service, source, suffix="unrelated")
    src, dst = source["_cao_attachment_id"], successor["_cao_attachment_id"]
    service.close_cao_conversation(source, CloseCAOConversationInput(idempotency_key="close"))
    assert not transfer(service, system["cao"], src, dst)["transferred"]
    with pytest.raises(ConflictError):
        transfer(service, system["cao"], src, dst, continuation_id=continuation["id"])


def test_authority_revision_keeps_independent_observation_until_due(system, tmp_path, monkeypatch):
    service, actor, worker, work, original, wait = _scheduled_observation(system, tmp_path)
    purpose = service.get_work(work["id"])["worker_purpose"]
    for version in (1, 2):
        revision = SetWorkerPurposeInput(
            worker_thread_id=worker, purpose=purpose["text"], expected_purpose_version=version,
            contract={**purpose["contract"], "authority": f"Read up to {version + 1} local samples."},
            reason="The requester adjusted the sampling allowance.",
            idempotency_key=f"allowance-{version}",
        )
        result = service.set_worker_purpose(actor, revision)
        assert service.set_worker_purpose(actor, revision) == result
        current, *prior = service.get_work(work["id"])["purpose_continuations"]
        assert len(prior) == version and all(x["state"] == "superseded" for x in prior)
        assert current["state"] == "waiting"
        assert current["purpose_version"] == version + 1
        assert current["source_review_id"] == original["source_review_id"]
        assert (current["resume_at"], current["resume_condition"]) == (wait.resume_at, wait.resume_condition)
        assert service.db.fetchone(
            "SELECT 1 FROM messages WHERE json_extract(payload_json, '$.purpose_continuation_id')=?",
            (current["id"],),
        ) is None
        assert service.reconcile_cao_supervision_obligations() == 0

    monkeypatch.setattr(purpose_continuation, "utc_now", lambda: "2101-01-01T00:00:00Z")
    assert service.reconcile_cao_supervision_obligations() == 1
    assert service.reconcile_cao_supervision_obligations() == 0
    notice = _wake(service, current)
    assert notice["payload"]["continuation_generation"] == _pending(service, work)["generation"]
    assert notice["payload"]["purpose_version"] == 3
    assert verify_projection(service.db).healthy


def test_changed_scope_reopens_observation_for_decision(system, tmp_path):
    service, actor, worker, work, _, _ = _scheduled_observation(system, tmp_path)
    purpose = service.get_work(work["id"])["worker_purpose"]
    service.set_worker_purpose(actor, SetWorkerPurposeInput(
        worker_thread_id=worker, purpose=purpose["text"], expected_purpose_version=1,
        contract={**purpose["contract"], "scope": "Only a different data source."},
        reason="The formerly scheduled reading may no longer apply.", idempotency_key="scope",
    ))
    current, old = service.get_work(work["id"])["purpose_continuations"]
    assert old["state"] == "superseded" and current["state"] == "pending"
    assert _wake(service, current)["payload"]["purpose_version"] == 2


def test_owner_handoff_cli_uses_running_service_without_entering_database_startup(system, tmp_path, monkeypatch, capsys):
    from fastapi.testclient import TestClient

    from cao_control_plane import cli
    from cao_control_plane.api import create_app

    app = create_app(system["settings"])
    service, source, _, _, continuation, _ = _scheduled_observation(system, tmp_path)
    successor = _same_project_conversation(service, source)
    service.close_cao_conversation(source, CloseCAOConversationInput(idempotency_key="cli-close"))
    src, dst = source["_cao_attachment_id"], successor["_cao_attachment_id"]
    monkeypatch.setenv("CAO_A2A_TOKEN", system["cao_token"])
    args = ["handoff-observations", src, dst]
    client = TestClient(app, base_url="http://127.0.0.1", client=("127.0.0.1", 50000))
    monkeypatch.setattr(cli, "_settings", lambda _: system["settings"])
    with (
        patch.object(Database, "initialize", side_effect=AssertionError("unexpected database startup")),
        patch("httpx.Client", return_value=client),
    ):
        assert cli.main(args) == 0
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["transferred"] == [continuation["id"]]
    assert receipt["predecessor_review"] == ["unverified"]
    with (
        TestClient(app, base_url="http://127.0.0.1", client=("127.0.0.1", 50000)) as local,
        patch.object(app.state.dispatcher.native_changes, "predecessor_review") as inspect,
    ):
        repair = local.post("/api/v1/cao-session-attachments:handoff-observations",
                            headers={"Authorization": f"Bearer {system['cao_token']}"},
                            json={"predecessor": src, "successor": dst, "continuation_id": continuation["id"]})
        assert repair.json()["already_transferred"] == [continuation["id"]]
        inspect.assert_not_called()
    with TestClient(app, base_url="http://127.0.0.1", client=("192.0.2.10", 50000)) as remote:
        result = remote.post("/api/v1/cao-session-attachments:handoff-observations",
                             headers={"Authorization": f"Bearer {system['cao_token']}"},
                             json={"predecessor": src, "successor": dst})
        assert result.status_code == 403


@pytest.mark.parametrize(("offset", "status", "review"), [
    (-20, "completed", []),
    (0, "completed", ["turn_since_close"]),
    (22, "completed", ["turn_since_close"]),
    (22, "inProgress", ["turn_since_close"]),
    (-20, "inProgress", ["unverified"]),
    (-20, "missing", ["unverified"]),
    (-20, "disconnect", ["unverified"]),
    (-20, "cancelled_read", ["unverified"]),
])
def test_handoff_checks_predecessor_even_without_timers(system, tmp_path, monkeypatch, offset, status, review):
    import asyncio

    from fastapi.testclient import TestClient

    from cao_control_plane.api import create_app

    app = create_app(system["settings"])
    service, source, *_ = _checkpoint(system, tmp_path)
    successor = _same_project_conversation(service, source)
    service.close_cao_conversation(source, CloseCAOConversationInput(idempotency_key="handoff-close"))
    src, dst = source["_cao_attachment_id"], successor["_cao_attachment_id"]
    original, closed = service.db.fetchone(
        "SELECT a.native_thread_id,unixepoch(e.created_at) FROM cao_session_attachments a "
        "JOIN events e ON e.aggregate_id=a.id WHERE a.id=? AND e.event_type='cao.conversation_closed'", (src,)
    )
    calls = []

    async def read_head(method, params):
        calls.append((method, params))
        if status == "disconnect":
            raise ConnectionError("private provider diagnostic")
        if status == "cancelled_read":
            raise asyncio.CancelledError
        return {"data": [] if status == "missing" else [{
            "id": "private-turn", "startedAt": closed + offset, "status": status,
            "completedAt": closed + offset + 30 if status == "completed" else None,
            "items": [{"type": "userMessage", "text": "private correction"}],
        }]}

    feed = app.state.dispatcher.native_changes
    monkeypatch.setattr(feed, "_request", read_head)
    url = "/api/v1/cao-session-attachments:handoff-observations"
    headers = {"Authorization": f"Bearer {system['cao_token']}"}
    with TestClient(app, base_url="http://127.0.0.1", client=("127.0.0.1", 50000)) as client:
        assert client.post(url, headers=headers, json={"predecessor": dst, "successor": src}).is_error
        assert not calls
        response = client.post(url, headers=headers, json={"predecessor": src, "successor": dst})
        assert response.status_code == 200
        assert response.json()["predecessor_review"] == review
        assert not response.json()["transferred"]
        assert "private" not in response.text and original not in response.text
        assert calls == [("thread/turns/list", {
            "threadId": original, "itemsView": "summary", "limit": 1, "sortDirection": "desc",
        })]
        assert service.db.fetchone(
            "SELECT count(*) FROM events WHERE aggregate_id=? AND event_type='cao.supervision_handed_over'", (src,)
        )[0] == 1


@pytest.mark.parametrize("revise_authority", [None, "before", "after"])
def test_handoff_delivers_timed_observation_only_to_its_successor(system, tmp_path, monkeypatch, revise_authority):
    service, actor, worker, work, continuation, request = _scheduled_observation(system, tmp_path)

    def narrow(viewer):
        purpose = service.get_work(work["id"])["worker_purpose"]
        MCPServer(service).call_tool(viewer, "cao_set_worker_purpose", {
            "worker_thread_id": worker, "purpose": purpose["text"], "expected_purpose_version": 1,
            "contract": {**purpose["contract"], "authority": "Read the local measurements only."},
            "reason": "The requester narrowed access.", "idempotency_key": "narrow",
        })

    if revise_authority == "before":
        narrow(actor)
        continuation = _pending(service, work)
        assert continuation["purpose_version"] == 2
    successor = _same_project_conversation(service, actor)
    source_id, target_id = actor["_cao_attachment_id"], successor["_cao_attachment_id"]
    owner = system["cao"]

    def transfer(authority=owner, target=target_id):
        return purpose_continuation.handoff_observations(service, authority, source_id, target)

    with pytest.raises(ConflictError):
        transfer()
    service.close_cao_conversation(actor, CloseCAOConversationInput(idempotency_key="close"))
    foreign = _attached(service, suffix="outside-project")
    with pytest.raises(AuthorizationError):
        transfer(target=foreign["_cao_attachment_id"])
    with pytest.raises(AuthorizationError):
        transfer(authority=successor)

    assert service.reconcile_cao_supervision_obligations() == 0
    assert transfer()["transferred"] == [continuation["id"]]
    assert transfer()["already_transferred"] == [continuation["id"]]
    assert service.reconcile_cao_supervision_obligations() == 0
    assert _pending(service, work)["state"] == "stopped"

    def supervision(viewer):
        workers = MCPServer(service).call_tool(viewer, "cao_list_managed_workers", {})["workers"]
        return next(row["purpose_supervision"] for row in workers if row["worker_thread_id"] == worker)

    if revise_authority == "after":
        narrow(successor)
    assert "review_remaining" not in supervision(successor)
    assert supervision(successor)["inherited_observations"] == [
        {"observation_id": continuation["id"], "resume_at": "2100-01-01T00:00:00Z"}
    ]
    other = _same_project_conversation(service, successor, suffix="not-the-recipient")
    assert "inherited_observations" not in supervision(other)

    monkeypatch.setattr(purpose_continuation, "utc_now", lambda: "2100-01-01T00:00:00Z")
    assert service.reconcile_cao_supervision_obligations() == 1
    assert service.reconcile_cao_supervision_obligations() == 0
    notices = service.db.fetchall(
        "SELECT m.id, m.work_item_id, d.recipient_attachment_id FROM messages m "
        "JOIN message_deliveries d ON d.message_id=m.id "
        "WHERE json_extract(m.payload_json,'$.action')='purpose_observation_due'"
    )
    assert len(notices) == 1
    notice = notices[0]
    assert (notice["work_item_id"], notice["recipient_attachment_id"]) == (None, target_id)
    assert "inherited_observations" not in supervision(successor)
    mcp = MCPServer(service)
    [listed] = mcp.call_tool(successor, "cao_get_inbox", {})["items"]
    assert listed["id"] == notice["id"]
    [detail] = mcp.call_tool(successor, "cao_get_inbox", {"message_id": notice["id"]})["items"]
    assert detail["work_item_id"] == detail["attempt_id"] == ""
    assert detail["goal_version"] == 0
    assert detail["payload"]["action"] == "purpose_observation_due"
    assert detail["payload"]["purpose_version"] == (2 if revise_authority else 1)
    assert detail["payload"]["resume_at"] == "2100-01-01T00:00:00Z"
    assert request.resume_condition in detail["processing_instructions"]
    assert detail["payload"]["resume_condition"] == request.resume_condition
    assert detail["payload"]["worker_thread_id"] == worker
    with pytest.raises(NotFoundError):
        service.get_inbox(foreign, message_id=notice["id"])
    assert service.get_work(work["id"])["supervisor_attachment_id"] == source_id
    mcp.call_tool(successor, "cao_ack", {"message_ids": [notice["id"]]})
    mcp.call_tool(successor, "cao_mark_handled", {"message_id": notice["id"],
                  "evidence": "Compared the scheduled observation with the recorded baseline."})
    [handled] = mcp.call_tool(successor, "cao_get_inbox", {"message_id": notice["id"]})["items"]
    assert handled["delivery_state"] == "handled"
    assert verify_projection(service.db).healthy
    wrong_deliveries = set()
    for wrong_target in (foreign["_cao_attachment_id"], None):
        with service.db.transaction() as connection:
            misplaced = service._message(
                connection, sender_id=owner["id"], recipient_id=owner["id"], kind=MessageKind.SYSTEM,
                recipient_cao_attachment_id=wrong_target,
                payload={"action": "purpose_observation_due", "observation_id": continuation["id"]},
                causation_id=connection.execute("SELECT causation_id FROM messages WHERE id=?",
                                                (notice["id"],)).fetchone()[0],
            )
        wrong_deliveries.add(f"{misplaced['id']}:{owner['id']}")
    violations = verify_projection(service.db).violations
    assert {subject for v in violations if v.code == "delivery.attachment_binding_mismatch"
            for subject in v.subject_ids} == wrong_deliveries


@pytest.mark.parametrize("prior_receipt", ["future", "unclaimed", "uncertain", "handled"])
@pytest.mark.parametrize("reconfirm", [False, True])
def test_next_handoff_preserves_observation_delivery_evidence(system, tmp_path, monkeypatch, prior_receipt, reconfirm):
    service, actor, worker, work, continuation, wait = _scheduled_observation(system, tmp_path)
    second = _same_project_conversation(service, actor)
    third = _same_project_conversation(service, actor, suffix="third")
    owner = system["cao"]
    transfer = purpose_continuation.handoff_observations
    service.close_cao_conversation(actor, CloseCAOConversationInput(idempotency_key="first-close"))
    assert transfer(service, owner, actor["_cao_attachment_id"], second["_cao_attachment_id"])["transferred"]
    if prior_receipt != "future":
        monkeypatch.setattr(purpose_continuation, "utc_now", lambda: "2101-01-01T00:00:00Z")
        assert service.reconcile_cao_supervision_obligations() == 1
        if prior_receipt in {"uncertain", "handled"}:
            with service.db.transaction() as connection:
                connection.execute(
                    "UPDATE message_deliveries SET state=?, attempts=1, handled_at=? "
                    "WHERE recipient_attachment_id=?",
                    ("held_unknown" if prior_receipt == "uncertain" else "handled",
                     None if prior_receipt == "uncertain" else "2101-01-01T00:00:00Z", second["_cao_attachment_id"]),
                )
    src, dst = second["_cao_attachment_id"], third["_cao_attachment_id"]
    if reconfirm:
        service.set_worker_purpose(second, SetWorkerPurposeInput(
            worker_thread_id=worker, expected_purpose_version=1,
            purpose="Verify the independent follow-up report.",
            contract=service.get_work(work["id"])["worker_purpose"]["contract"],
            reason="The requester changed the goal.", idempotency_key="new-goal",
        ))
    service.close_cao_conversation(second, CloseCAOConversationInput(idempotency_key="second-close"))
    if reconfirm:
        with pytest.raises(ConflictError):
            transfer(service, owner, src, dst, continuation_id=continuation["id"])
        assert not transfer(service, owner, src, dst)["transferred"]
        transferred = transfer(service, owner, src, dst, continuation_id=continuation["id"])
    else:
        transferred = transfer(service, owner, src, dst)
    result = {"uncertain": "needs_reconciliation", "handled": "already_handled"}.get(prior_receipt, "transferred")
    assert transferred[result] == [continuation["id"]]
    if prior_receipt == "future":
        assert service.reconcile_cao_supervision_obligations() == 0
        assert transfer(service, owner, src, dst)["already_transferred"] == [continuation["id"]]
        assert service.list_managed_workers(third)[0]["purpose_supervision"]["inherited_observations"] == [
            {"observation_id": continuation["id"], "resume_at": wait.resume_at}
        ]
    monkeypatch.setattr(purpose_continuation, "utc_now", lambda: "2101-01-01T00:00:00Z")
    assert service.reconcile_cao_supervision_obligations() == int(result == "transferred")
    assert service.reconcile_cao_supervision_obligations() == 0
    if reconfirm and result == "transferred":
        [notice] = service.get_inbox(third)["items"]
        assert notice["payload"]["resume_condition"] == wait.resume_condition
        assert notice["payload"]["purpose_version"] == 2
        assert verify_projection(service.db).healthy
    assert _pending(service, work)["state"] == "stopped"


def test_handoff_does_not_hold_other_notifications_or_wake_a_revised_purpose(system, tmp_path, monkeypatch):
    service, source, worker, work, continuation, _ = _scheduled_observation(system, tmp_path)
    successor = _same_project_conversation(service, source)
    service.close_cao_conversation(source, CloseCAOConversationInput(idempotency_key="close-before-revision"))
    result = purpose_continuation.handoff_observations(
        service, system["cao"], source["_cao_attachment_id"], successor["_cao_attachment_id"]
    )
    assert result["transferred"] == [continuation["id"]]
    service.record_disconnected_command_result(successor, operation="cao_list_managed_workers",
                                               arguments={}, succeeded=True)
    items = service.get_inbox(successor)["items"]
    assert [item["payload"]["action"] for item in items] == ["cao_command_result_available"]
    [exact] = MCPServer(service).call_tool(successor, "cao_get_inbox", {"message_id": items[0]["id"]})["items"]
    assert exact["goal_version"] == 0 and "cao_list_managed_workers" in exact["processing_instructions"]
    assert verify_projection(service.db).healthy
    service.set_worker_purpose(successor, SetWorkerPurposeInput(
        worker_thread_id=worker, expected_purpose_version=1,
        purpose="Maintain a different verified responsibility for this project.",
        contract=service.get_work(work["id"])["worker_purpose"]["contract"],
        reason="The requester changed the purpose before the scheduled observation.",
        idempotency_key="revised-observation-purpose",
    ))
    monkeypatch.setattr(purpose_continuation, "utc_now", lambda: "2101-01-01T00:00:00Z")
    assert service.reconcile_cao_supervision_obligations() == 0
    assert [item["id"] for item in service.get_inbox(successor)["items"]] == [items[0]["id"]]


@pytest.mark.parametrize("bridge_ready", [True, False])
def test_observation_due_just_before_close_carries_only_its_unsent_wake(system, tmp_path, monkeypatch, bridge_ready):
    service, source, _, _, continuation, _ = _scheduled_observation(system, tmp_path)
    successor = _same_project_conversation(service, source)
    monkeypatch.setattr(purpose_continuation, "utc_now", lambda: "2101-01-01T00:00:00Z")
    with patch.object(purpose_continuation, "cao_automatic_wake_ready_tx", return_value=bridge_ready):
        assert service.reconcile_cao_supervision_obligations() == int(bridge_ready)
    service.close_cao_conversation(source, CloseCAOConversationInput(idempotency_key="due-close"))
    outcome = purpose_continuation.handoff_observations(
        service, system["cao"], source["_cao_attachment_id"], successor["_cao_attachment_id"],
        continuation_id=continuation["id"],
    )
    assert outcome["transferred"] == [continuation["id"]]
    assert service.reconcile_cao_supervision_obligations() == 1
    assert service.reconcile_cao_supervision_obligations() == 0


def test_conversation_close_fences_pending_continuation_without_finishing_worker(system, tmp_path):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    result = service.close_cao_conversation(
        actor, CloseCAOConversationInput(idempotency_key="close-next")
    )
    assert result["status"] == "closed"
    assert _pending(service, work)["state"] == "stopped"
    assert (
        service.db.fetchone("SELECT state FROM managed_worker_threads WHERE id=?", (thread,))[0]
        == "active"
    )
    assert service.reconcile_cao_supervision_obligations() == 0


def test_next_action_commit_can_be_confirmed_by_repeated_reads(system, tmp_path):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    server = MCPServer(service)
    current = server.call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})
    continuation = current["purpose_continuations"][0]
    request = dict(
        continuation_id=continuation["id"],
        expected_generation=1,
        expected_purpose_version=1,
        kind="wait_until",
        reason="Wait for the next observation.",
        evidence="The baseline is preserved.",
        resume_at="2100-01-01T00:00:00Z",
        resume_condition="Read the scheduled observation.",
        idempotency_key="read-after-action",
    )
    server.call_tool(actor, "cao_record_purpose_next_action", request)
    assert (
        server.call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})[
            "purpose_continuations"
        ][0]["state"]
        == "waiting"
    )
    server.call_tool(actor, "cao_record_purpose_next_action", request)
    assert server.call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})[
        "purpose_continuations"
    ][0]["state"] == "waiting"


def test_fractional_observation_time_does_not_resume_before_its_deadline(
    system, tmp_path, monkeypatch
):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    service.record_purpose_next_action(
        actor,
        PurposeNextActionInput(
            continuation_id=continuation["id"],
            expected_generation=1,
            expected_purpose_version=1,
            kind="wait_until",
            reason="Wait for the full measurement interval.",
            evidence="The initial observation is preserved.",
            resume_at="2100-01-01T00:00:00.500000Z",
            resume_condition="Collect the next measurement.",
            idempotency_key="fractional-wait",
        ),
    )
    monkeypatch.setattr(purpose_continuation, "utc_now", lambda: "2100-01-01T00:00:00Z")
    assert service.reconcile_cao_supervision_obligations() == 0
    monkeypatch.setattr(purpose_continuation, "utc_now", lambda: "2100-01-01T00:00:01Z")
    assert service.reconcile_cao_supervision_obligations() == 1


def test_formal_successor_can_resume_the_current_pause_without_inheriting_source_work(system, tmp_path):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    pause = PurposeNextActionInput(
        continuation_id=continuation["id"], expected_generation=1, expected_purpose_version=1,
        kind="pause", reason="The requester paused this purpose until the dependency is ready.",
        resume_condition="The requester-approved dependency is ready.", evidence="Recorded requester direction.",
        idempotency_key="source-pause",
    )
    service.record_purpose_next_action(actor, pause)
    first = _same_project_conversation(service, actor, suffix="first-handoff")
    successor = _same_project_conversation(service, actor, suffix="second-handoff")
    other = _same_project_conversation(service, actor, suffix="unrelated")
    resume = pause.model_copy(update={
        "kind": "resume", "expected_generation": 2, "reason": "The named dependency returned.",
        "evidence": "The recorded readiness check succeeded.", "idempotency_key": "target-resume",
    })
    def close(a):
        service.close_cao_conversation(a, CloseCAOConversationInput(idempotency_key="close-" + a["_cao_attachment_id"]))

    def transfer(src, dst):
        return purpose_continuation.handoff_observations(
            service, system["cao"], src["_cao_attachment_id"], dst["_cao_attachment_id"]
        )

    def supervision(a):
        rows = MCPServer(service).call_tool(a, "cao_list_managed_workers", {})["workers"]
        return next(row["purpose_supervision"] for row in rows if row["worker_thread_id"] == thread)

    close(actor)
    assert "resume_decision" not in supervision(first)
    with pytest.raises(AuthorizationError):
        service.record_purpose_next_action(first, resume)
    transfer(actor, first)
    transfer(actor, first)
    close(first)
    transfer(first, successor)
    assert "review_remaining" not in supervision(successor)
    assert supervision(successor)["resume_decision"] == {
        "continuation_id": continuation["id"], "expected_generation": 2,
        "expected_purpose_version": 1, "resume_condition": pause.resume_condition, "reason": pause.reason,
    }
    assert "resume_decision" not in supervision(other)
    with pytest.raises(AuthorizationError):
        service.record_purpose_next_action(other, resume)
    with pytest.raises(ConflictError):
        transfer(actor, other)
    with pytest.raises(AuthorizationError):
        service.record_purpose_next_action(successor, pause)
    with pytest.raises(ConflictError):
        service.record_purpose_next_action(successor, resume.model_copy(update={"expected_generation": 1}))
    with pytest.raises(ConflictError):
        service.record_purpose_next_action(successor, resume.model_copy(update={"expected_purpose_version": 2}))
    with pytest.raises(AuthorizationError):
        MCPServer(service).call_tool(successor, "cao_get_work", {"work_item_id": work["id"]})
    result = service.record_purpose_next_action(successor, resume)
    assert result["purpose_state"] == "resumed" and "source_work_item_id" not in result
    assert service.record_purpose_next_action(successor, resume) == result
    assert "resume_decision" not in supervision(successor)
    with pytest.raises(AuthorizationError):
        service.record_purpose_next_action(other, resume)
    assert service.get_work(work["id"])["supervisor_attachment_id"] == actor["_cao_attachment_id"]
    assignment = service.instruct_worker_thread(successor, _next_request(thread, continuation).model_copy(
        update={"purpose_continuation_id": None, "expected_continuation_generation": None}
    ))
    assert service.get_work(assignment["task"]["work_item_id"])["supervisor_attachment_id"] == successor["_cao_attachment_id"]


def test_requester_pause_fences_assignments_until_reviewed_resumption(system, tmp_path):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    direction = ["Pause this entrusted purpose until I explicitly resume it."]
    service.instruction_review_source = lambda _: [{"role": "requester", "text": direction[0]}]
    paused = service.record_purpose_next_action(
        actor,
        PurposeNextActionInput(
            continuation_id=continuation["id"],
            expected_generation=1,
            expected_purpose_version=1,
            kind="pause",
            reason="The requester explicitly paused the purpose.",
            evidence=direction[0],
            idempotency_key="purpose-pause",
        ),
    )
    assert paused["state"] == "paused"
    assert service.list_managed_workers(actor)[0]["purpose_supervision"]["state"] == "paused"
    plain = _next_request(thread, continuation).model_copy(
        update={
            "purpose_continuation_id": None,
            "expected_continuation_generation": None,
        }
    )
    with pytest.raises(ConflictError, match="explicitly paused"):
        service.instruct_worker_thread(actor, plain)
    with pytest.raises(ControlPlaneError, match="requester-directed resumption") as refused:
        MCPServer(service).call_tool(
            actor, "cao_instruct_worker_thread", plain.model_dump(mode="json", exclude_none=True)
        )
    assert refused.value.details == {
        "reason_code": "worker_purpose_paused", "retryable": False
    }
    current = service.get_work(work["id"])
    with pytest.raises(ConflictError, match="explicitly paused"):
        service.assign_work(
            actor,
            WorkAssignment(
                prediction="The assigned result will be reproducible under the stated conditions.",
                expected_purpose_version=1,
                worker_id=current["assigned_worker_id"],
                runtime_session_id=current["current_attempt"]["runtime_session_id"],
                managed_worker_thread_id=thread,
                managed_worker_thread_generation=1,
                title="A blocked assignment",
                objective="Do not escape the purpose pause.",
                acceptance=["Return only the declared bounded outcome."],
                completion_contract="no_artifact_expected",
            ),
        )
    assert (
        service.db.fetchone(
            "SELECT COUNT(*) FROM work_items WHERE managed_worker_thread_id=?", (thread,)
        )[0]
        == 1
    )
    assert service.reconcile_cao_supervision_obligations() == 0
    direction[0] = "Resume this same purpose within its existing authority and budget."
    resumed = service.record_purpose_next_action(
        actor,
        PurposeNextActionInput(
            continuation_id=continuation["id"],
            expected_generation=paused["generation"],
            expected_purpose_version=1,
            kind="resume",
            reason="The requester explicitly resumed the purpose.",
            evidence=direction[0],
            idempotency_key="purpose-resume",
        ),
    )
    assert resumed["state"] == "pending" and resumed["generation"] == 3
    next_work = service.instruct_worker_thread(actor, _next_request(thread, resumed))
    assert _pending(service, work)["next_work_item_id"] == next_work["task"]["work_item_id"]


@pytest.mark.parametrize("kind", ["pause", "achieved", "wait_until", "wait_user"])
def test_cao_only_purpose_decisions_do_not_invoke_the_instruction_checker(system, tmp_path, kind):
    from types import SimpleNamespace

    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)
    purpose = service.get_work(work["id"])["worker_purpose"]
    def unexpected(_):
        raise AssertionError("CAO-only decisions are not Worker instructions")
    service.instruction_reviewer = SimpleNamespace(review=unexpected)
    request = PurposeNextActionInput(
        continuation_id=continuation["id"],
        expected_generation=1,
        expected_purpose_version=1,
        kind=kind,
        reason="CAO determined the next action against the registered purpose.",
        evidence="The requester direction, fixed criteria and current blocker were reviewed by CAO.",
        resume_at="2099-01-01T00:00:00Z" if kind == "wait_until" else None,
        resume_condition="The declared required observation or missing business direction is available."
        if kind in {"wait_until", "wait_user"}
        else "",
        requester_input_kind="business_direction" if kind == "wait_user" else None,
        criterion_assessments=(
            [
                {"criterion_id": criterion["id"], "evidence": "CAO verified this fixed purpose condition."}
                for criterion in purpose["contract"]["criteria"]
            ]
            if kind == "achieved"
            else []
        ),
        idempotency_key=f"unjustified-{kind}",
    )
    result = service.record_purpose_next_action(actor, request)
    assert result["state"] != "pending"
    assert _pending(service, work)["generation"] == 2


def test_purpose_notification_remains_readable_after_reconciliation(
    system, tmp_path
):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    server = MCPServer(service)
    current = server.call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})
    wake = _wake(service, current["purpose_continuations"][0])
    service.db.execute("DELETE FROM message_deliveries WHERE message_id=?", (wake["id"],))
    assert service.reconcile_cao_supervision_obligations() == 1
    assert server.call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})["id"] == work["id"]
    received = _wake(service, current["purpose_continuations"][0])
    assert received["id"]
    assert server.call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})["id"] == work["id"]


def _accept_successor(service, actor, worker, assigned, *, purpose_version):
    work = service.get_work(assigned["task"]["work_item_id"])
    attempt = work["current_attempt"]
    reported = service.report(
        worker,
        attempt["id"],
        ReportInput(
            kind="completion_claim",
            summary="The second distinct bounded result is verified.",
            expected_goal_version=work["goal_version"],
            expected_generation=work["generation"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"],
            evidence=[{"result": "second verified checkpoint"}],
            idempotency_key="second-report",
        ),
    )
    boundary = reported["open_boundaries"][0]
    service.review(
        actor,
        ReviewInput(
            prediction_check={"verdict": "matched", "outcome": "direct_success", "observed": "The reported test reproduced the expected result."},
            attempt_id=attempt["id"],
            expected_purpose_version=purpose_version,
            verdict="ok",
            summary="The second frozen checkpoint is independently verified.",
            criterion_assessments=[
                {
                    "criterion_id": "task_instruction",
                    "verdict": "met",
                    "evidence": "The declared second outcome was independently checked.",
                }
            ],
            idempotency_key="second-review",
        ),
    )
    turn = service.acquire_reasoner_turn(
        actor,
        work["id"],
        boundary_id=boundary["id"],
        expected_generation=work["generation"],
        idempotency_key="second-turn",
    )
    _legacy_checkpoint_accept(
        service, actor,
        boundary["id"],
        BoundaryDispositionInput(
            turn_id=turn["id"],
            lease_token=turn["lease_token"],
            expected_generation=work["generation"],
            expected_purpose_version=purpose_version,
            kind="accept",
            reason="Accept the independently verified second checkpoint.",
        ),
    )
    return work


@pytest.mark.parametrize("operation", ["finish_worker_thread", "delete_worker_thread"])
def test_ended_unaccepted_successor_returns_the_next_decision_without_replaying_it(
    system, tmp_path, operation
):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    source = _pending(service, work)
    successor = service.instruct_worker_thread(actor, _next_request(thread, source))
    next_id = successor["task"]["work_item_id"]
    delivery = service.db.fetchone(
        "SELECT delivery.* FROM message_deliveries AS delivery JOIN messages AS message "
        "ON message.id=delivery.message_id WHERE message.work_item_id=? AND message.kind='assignment'",
        (next_id,),
    )
    assert delivery is not None
    service.db.execute(
        "UPDATE message_deliveries SET state='dispatched' WHERE message_id=?",
        (delivery["message_id"],),
    )
    unknown = dict(
        service.db.fetchone(
            "SELECT * FROM message_deliveries WHERE message_id=?", (delivery["message_id"],)
        )
    )
    getattr(service, operation)(
        actor,
        WorkerThreadLifecycleInput(worker_thread_id=thread, idempotency_key="end-next-worker"),
    )
    assert service.reconcile_cao_supervision_obligations() == 1
    current = _pending(service, work)
    assert current["id"] == source["id"] and current["generation"] == 3
    assert current["state"] == "pending" and current["prior_next_work_item_id"] == next_id
    assert service.get_work(next_id)["state"] == "canceled"
    assert (
        dict(
            service.db.fetchone(
                "SELECT * FROM message_deliveries WHERE message_id=?", (delivery["message_id"],)
            )
        )
        == unknown
    )
    assert service.reconcile_cao_supervision_obligations() == 0
    assert (
        service.db.fetchone(
            "SELECT COUNT(*) FROM work_items WHERE managed_worker_thread_id=?", (thread,)
        )[0]
        == 2
    )


def test_accepted_successor_owns_continuity_when_the_worker_is_later_finished(system, tmp_path):
    actors = []
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path, worker_out=actors)
    source = _pending(service, work)
    assigned = service.instruct_worker_thread(actor, _next_request(thread, source))
    next_work = _accept_successor(service, actor, actors[0], assigned, purpose_version=1)
    service.finish_worker_thread(
        actor,
        WorkerThreadLifecycleInput(worker_thread_id=thread, idempotency_key="finish-accepted-next"),
    )
    assert service.reconcile_cao_supervision_obligations() == 0
    assert _pending(service, work)["state"] == "assigned"
    assert _pending(service, next_work)["state"] == "pending"


def test_verified_purpose_achievement_resolves_other_pending_checkpoints(system, tmp_path):
    actors = []
    service, actor, thread, work, _, _ = _checkpoint(
        system, tmp_path, finite=True, worker_out=actors
    )
    first = _pending(service, work)
    first_wake = _wake(service, first)
    service.acknowledge(actor, AckInput(message_ids=[first_wake["id"]]))
    assigned = service.instruct_worker_thread(
        actor,
        _next_request(thread, first).model_copy(
            update={
                "expected_purpose_version": 2,
                "purpose_continuation_id": None,
                "expected_continuation_generation": None,
            }
        ),
    )
    next_work = _accept_successor(service, actor, actors[0], assigned, purpose_version=2)
    final = _pending(service, next_work)
    purpose = service.get_work(work["id"])["worker_purpose"]
    result = service.record_purpose_next_action(
        actor,
        PurposeNextActionInput(
            continuation_id=final["id"],
            expected_generation=1,
            expected_purpose_version=2,
            kind="achieved",
            reason="Both supporting checkpoints verify the fixed finite outcome.",
            evidence="The independently verified frozen results satisfy the finite boundary.",
            criterion_assessments=[
                {
                    "criterion_id": item["id"],
                    "evidence": "Both independently accepted supporting results.",
                }
                for item in purpose["contract"]["criteria"]
            ],
            idempotency_key="finite-global-achievement",
        ),
    )
    assert result["state"] == "achieved"
    assert _pending(service, work)["state"] == "achieved"
    assert _pending(service, work)["purpose_achievement_id"] == final["id"]
    service.mark_message_handled(
        actor,
        first_wake["id"],
        evidence="The same fixed purpose was independently verified as achieved.",
        expected_purpose_version=2,
    )
    assert service.list_managed_workers(actor)[0]["purpose_supervision"]["state"] == "achieved"
    with pytest.raises(ConflictError) as caught:
        service.instruct_worker_thread(
            actor,
            _next_request(thread, first, key="after-achievement").model_copy(
                update={
                    "expected_purpose_version": 2,
                    "purpose_continuation_id": None,
                    "expected_continuation_generation": None,
                }
            ),
        )
    assert caught.value.details["reason_code"] == "worker_purpose_achieved"
    with pytest.raises(ControlPlaneError, match="requester-directed new purpose") as refused:
        MCPServer(service).call_tool(
            actor,
            "cao_instruct_worker_thread",
            {
                "worker_thread_id": thread,
                "expected_purpose_version": 2,
                "prediction": "The distinct result will be recorded.", "instruction": "Record a distinct bounded outcome.",
                "idempotency_key": "public-after-achievement",
            },
        )
    assert refused.value.details == {
        "reason_code": "worker_purpose_achieved", "retryable": False
    }
    assert service.db.fetchone(
        "SELECT COUNT(*) FROM work_items WHERE managed_worker_thread_id=?", (thread,)
    )[0] == 2
    assert service.reconcile_cao_supervision_obligations() == 0


@pytest.mark.parametrize("changed", ["requester_input", "system_repair"])
def test_unchanged_next_failure_stays_durable_without_wakes_and_changed_input_resumes(system, tmp_path, changed):
    from cao_control_plane.delivery_lane import codex_delivery_client_id
    from cao_control_plane.instruction_review import requester_condition_digest

    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    continuation = _pending(service, work)

    # Include the compact message observed by the native reader after each wake.
    def with_notice(source):
        return [*source, {"role": "observation", "text": render_message(_wake(service, continuation))}]

    initial_source = with_notice(service.instruction_review_source("owned-fixture"))
    with service.db.transaction() as connection:
        service._event(connection, "cao.requester_source_observed", "cao_attachment",
            actor["_cao_attachment_id"], "", {"source_condition_digest": requester_condition_digest(initial_source),
                "source_status": "available"})


    def finish_notice():
        wake = _wake(service, continuation)
        service.db.execute("UPDATE message_deliveries SET state='delivered' WHERE message_id=?", (wake['id'],))
        proof = dict(message_id=wake['id'], attachment_id=actor['_cao_attachment_id'], delivery_generation=1,
                     native_thread_id=service.get_cao_attachment(actor['_cao_attachment_id'])['native_thread_id'],
                     client_user_message_id=codex_delivery_client_id(wake['id']), native_turn_id='turn-' + wake['id'],
                     terminal_status='completed', started_at=int(datetime.now(UTC).timestamp())-5,
                     completed_at=int(datetime.now(UTC).timestamp())-1)
        return service.reconcile_incomplete_cao_provider_turn(**proof)

    assert finish_notice() == 'scheduled'
    assert finish_notice() == 'not_required'
    count = service.db.fetchone('SELECT COUNT(*) AS n FROM messages')['n']
    candidate = purpose_continuation.pending_recovery_probes(service)[0]
    source = with_notice(service.instruction_review_source(candidate['native_thread_id']))
    assert initial_source[-1]["text"] != source[-1]["text"]
    assert requester_condition_digest(initial_source) == requester_condition_digest(source)
    changed_notice = dict(source[-1], text="Updated outcome\n" + source[-1]["text"])
    assert requester_condition_digest(source) != requester_condition_digest([*source[:-1], changed_notice])
    for _ in range(30):
        assert service.reconcile_cao_supervision_obligations() == 0
        assert purpose_continuation.record_recovery_probe(service, candidate,
            source_digest=requester_condition_digest(source), source_status='available') == 0
    assert service.db.fetchone('SELECT COUNT(*) AS n FROM messages')['n'] == count
    pending = _pending(service, work)
    assert pending['state'] == 'pending'
    assert pending['technical_recovery']['status'] == 'waiting_dependency_change'
    resumed_source = source
    if changed == 'system_repair':
        service._purpose_recovery_release_id = 'corrected-executable-release'
    else:
        resumed_source = [*source, {'role': 'requester', 'text': source[-1]['text']}]
    assert purpose_continuation.record_recovery_probe(service, candidate,
        source_digest=requester_condition_digest(resumed_source),
        source_status='available') == 1
    assert service.db.fetchone('SELECT COUNT(*) AS n FROM messages')['n'] == count + 1
    assert purpose_continuation.record_recovery_probe(service, candidate,
        source_digest=requester_condition_digest(resumed_source),
        source_status='available') == 0
    assert _pending(service, work)['state'] == 'pending'


def test_answered_input_can_leave_an_uncovered_purpose_across_handoffs(system, tmp_path):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    decision = PurposeNextActionInput(
        continuation_id=_pending(service, work)["id"], expected_generation=1, expected_purpose_version=1,
        kind="wait_user", reason="The first measurement was inconclusive.",
        evidence="The run log did not distinguish the two cases.", requester_input_kind="private_information",
        resume_condition="Which action occurred during the measurement?", idempotency_key="input-recall",
    )
    server = MCPServer(service)

    def view(owner):
        [worker] = server.call_tool(owner, "cao_list_managed_workers", {})["workers"]
        return worker

    answer = server.call_tool(actor, "cao_record_purpose_next_action", decision.model_dump(mode="json"))
    assert "chat reply" in answer["processing_instructions"]
    assert view(actor)["purpose_supervision"]["state"] == "user_needed"
    first = _same_project_conversation(service, actor, suffix="first-input")
    successor = _same_project_conversation(service, actor, suffix="next-input")
    other = _same_project_conversation(service, actor, suffix="other-input")
    for previous, current in ((actor, first), (first, successor)):
        service.close_cao_conversation(previous, CloseCAOConversationInput(
            idempotency_key="close-" + previous["_cao_attachment_id"]))
        assert "review_remaining" not in view(current)["purpose_supervision"]
        purpose_continuation.handoff_observations(
            service, system["cao"], previous["_cao_attachment_id"], current["_cao_attachment_id"]
        )
        row = view(current)
        assert row["purpose_supervision"]["state"] == "stopped"
        assert row["purpose_supervision"]["review_remaining"] == row["purpose_progress"]["remaining"]
        assert row["purpose_progress"]["last_decision"]["resume_condition"] == decision.resume_condition
        assert "prior answers" in row["supervision_guidance"]
        assert "recommend" in row["supervision_guidance"]
    assert decision.resume_condition not in str(view(other))
    assert "review_remaining" not in view(other)["purpose_supervision"]
    with pytest.raises(AuthorizationError):
        server.call_tool(successor, "cao_get_work", {"work_item_id": work["id"]})
    assert not service.get_inbox(successor)["items"]
    service.instruct_worker_thread(successor, InstructWorkerThreadInput(
        prediction="The assigned result will be reproducible under the stated conditions.",
        worker_thread_id=thread, expected_purpose_version=1, instruction="Measure a distinct authorized case.",
        completion_contract="no_artifact_expected", idempotency_key="next-case",
    ))
    assert "review_remaining" not in view(successor)["purpose_supervision"]


def test_unassigned_purpose_is_visible_only_to_its_owner_until_handoff(system, tmp_path):
    service = system["service"]
    actor = _attached(service, suffix="no-checkpoint")
    thread = _new_thread(service, actor, tmp_path, suffix="no-checkpoint")
    successor = _same_project_conversation(service, actor, suffix="takeover-without-work")

    def review(owner):
        [row] = MCPServer(service).call_tool(owner, "cao_list_managed_workers", {})["workers"]
        return row["purpose_supervision"].get("review_remaining")

    assert review(actor) == ["reliability"]
    assert review(successor) is None
    service.close_cao_conversation(actor, CloseCAOConversationInput(idempotency_key="before-assignment"))
    purpose_continuation.handoff_observations(
        service, system["cao"], actor["_cao_attachment_id"], successor["_cao_attachment_id"]
    )
    assert review(successor) == ["reliability"]
    service.finish_worker_thread(successor, WorkerThreadLifecycleInput(
        worker_thread_id=thread, idempotency_key="finish-unused"))
    assert review(successor) is None
    assert not service.db.fetchone("SELECT 1 FROM work_items")


def _card_notice(system, actor, thread, action):
    from cao_control_plane.models import PrincipalCreate, PrincipalRole

    service = system["service"]
    token = service.create_principal(system["cao"], PrincipalCreate(
        name="operator-" + thread + action, role=PrincipalRole.DASHBOARD, metadata={},
    ))["token"]
    sender = service.authenticate(token)["id"]
    with service.db.transaction() as connection:
        message = service._message(
            connection, sender_id=sender, recipient_id=actor["id"],
            recipient_cao_attachment_id=actor["_cao_attachment_id"], kind=MessageKind.SYSTEM,
            causation_id="card:" + thread, idempotency_key="card:" + thread + action,
            payload={"action": "dashboard_request", "request": action,
                     "target_attachment": actor["_cao_attachment_id"], "card_ref": thread + action,
                     "worker_thread_id": thread, "purpose_version": 1},
        )
    return message["id"]


def _handle(server, actor, message):
    server.call_tool(actor, "cao_ack", {"message_ids": [message]})
    return server.call_tool(actor, "cao_mark_handled", {
        "message_id": message, "evidence": "Incorporated the exact report and its decision.",
        "expected_purpose_version": 1,
    })


def test_final_report_prioritizes_other_unstaffed_outcomes_and_next_assignment(system, tmp_path):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    server = MCPServer(service)
    first = _new_thread(service, actor, tmp_path, suffix="high")
    other = _new_thread(service, actor, tmp_path, suffix="low")
    foreign = _same_project_conversation(service, actor, suffix="separate")
    _new_thread(service, foreign, tmp_path, suffix="foreign")
    urgent = _card_notice(system, actor, first, "high")
    later = _card_notice(system, actor, other, "low")
    # This Work already has a real successor. Only the other purposes need staffing.
    service.instruct_worker_thread(actor, _next_request(thread, _pending(service, work)))
    notices = service.get_inbox(actor)["items"]
    assert {urgent, later} <= {item["id"] for item in notices}
    for item in notices:
        if item["id"] != later and item["delivery_state"] != "dead":
            assert "assignment_review" not in _handle(server, actor, item["id"])
    receipt = _handle(server, actor, later)
    review = receipt["assignment_review"]
    assert "cao_instruct_worker_thread" in review["instructions"]
    assert [row["worker_thread_id"] for row in review["candidates"]] == [first, other]
    assert [row["requested_priority"] for row in review["candidates"]] == ["high", "low"]
    assert "reliability" in review["candidates"][0]["remaining"]
    assert review["candidates"][0]["criteria"]["reliability"] == {"verdict": "unverified"}
    assert review["candidates"][0]["outcome"]
    assert actor["_cao_attachment_id"] not in str(review)
    assert all(item["delivery_state"] == "dead" for item in service.get_inbox(actor)["items"])
    top = review["candidates"][0]
    instruction = dict(worker_thread_id=top["worker_thread_id"],
                       prediction="The measurement quantifies the reliability gap.",
                       expected_purpose_version=top["expected_purpose_version"],
                       instruction="Measure the remaining reliability gap in the approved test environment.",
                       completion_contract="no_artifact_expected", priority=90, idempotency_key="staff-first")
    server.call_tool(actor, "cao_instruct_worker_thread", instruction)
    replay = server.call_tool(actor, "cao_mark_handled", {
        "message_id": later, "evidence": "Incorporated the exact report and its decision."})
    assert [row["worker_thread_id"] for row in replay["assignment_review"]["candidates"]] == [other]
    assert service.db.fetchone("SELECT count(*) FROM work_items WHERE managed_worker_thread_id=?", (first,))[0] == 1
    assert all(item["delivery_state"] == "dead" for item in service.get_inbox(actor)["items"])
    assert verify_projection(service.db).healthy


def test_post_report_read_failure_preserves_committed_receipt(system, tmp_path, monkeypatch):
    service = system["service"]
    actor = _attached(service, suffix="receipt")
    thread = _new_thread(service, actor, tmp_path, suffix="receipt")
    notice = _card_notice(system, actor, thread, "comment")
    server = MCPServer(service)

    def unavailable(*args, **kwargs):
        raise ConflictError("No current view")

    monkeypatch.setattr(service, "list_managed_workers", unavailable)
    receipt = _handle(server, actor, notice)
    assert receipt["state"] == "handled"
    assert "assignment_review" not in receipt
    assert "Do not repeat" in receipt["supervision_guidance"]
    assert all(item["delivery_state"] == "dead" for item in service.get_inbox(actor)["items"])


def test_requester_hold_not_overridden_by_priority_or_other_reports(system, tmp_path):
    service = system["service"]
    actor = _attached(service, suffix="hold")
    thread = _new_thread(service, actor, tmp_path, suffix="held")
    server = MCPServer(service)
    for action in ("wait", "high", "comment"):
        receipt = _handle(server, actor, _card_notice(system, actor, thread, action))
        assert "assignment_review" not in receipt
    resumed = _handle(server, actor, _card_notice(system, actor, thread, "start"))
    [candidate] = resumed["assignment_review"]["candidates"]
    assert candidate["worker_thread_id"] == thread
    assert candidate["requested_priority"] == "high"
    assert not service.db.fetchone("SELECT 1 FROM work_items")


@pytest.mark.parametrize("hold", ["pause", "wait_user", "work_question", "answered"])
def test_formal_successor_can_record_an_inherited_hold_after_close(system, tmp_path, monkeypatch, hold):
    from cao_control_plane.adaptation import AdaptationStore, run_native_hook
    from cao_control_plane.config import Settings

    workers = []
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path, worker_out=workers)
    old = _pending(service, work)
    if hold in {"work_question", "answered"}:
        from test_worker_business_purpose import _turn

        issued = service.instruct_worker_thread(actor, _next_request(thread, old))
        task = service.get_work(issued["task"]["work_item_id"])
        attempt = task["current_attempt"]
        report = service.report(workers[0], attempt["id"], ReportInput(
            kind="blocker", summary="The private measurement is missing.",
            expected_goal_version=task["goal_version"], expected_generation=task["generation"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"], idempotency_key="missing-reading"))
        turn = _turn(service, actor, report)
        service.dispose_boundary(actor, report["open_boundaries"][0]["id"], BoundaryDispositionInput(
            turn_id=turn["id"], lease_token=turn["lease_token"], expected_purpose_version=1,
            expected_generation=report["generation"], kind="wait_user", requester_input_kind="private_information",
            reason="Only the requester has the reading.", instruction="Provide the reading.",
            resume_condition="The requester supplies the reading."))
        _handle(MCPServer(service), actor, service.get_work(task["id"])["requester_escalation"]["message_id"])
        if hold == "answered":
            service.reply(actor, task["id"], "The reading is 27. Continue with the comparison.",
                          expected_purpose_version=1, idempotency_key="answer")
            hold = "pause"  # No stale question. An explicit requester pause remains possible.
        else:
            hold = "wait_user"
    elif hold == "pause":
        service.instruct_worker_thread(actor, _next_request(thread, old))
    else:
        service.record_purpose_next_action(actor, PurposeNextActionInput(
            continuation_id=old["id"], expected_generation=1, expected_purpose_version=1, kind="wait_user",
            reason="Only the requester knows the missing measurement.", evidence="The log is incomplete.",
            requester_input_kind="private_information", resume_condition="The requester supplies the reading.",
            idempotency_key="original-question",
        ))
    successor = _same_project_conversation(service, actor, suffix="hold-owner")
    other = _same_project_conversation(service, actor, suffix="non-owner")
    service.close_cao_conversation(actor, CloseCAOConversationInput(idempotency_key="close-for-hold"))
    server = MCPServer(service)

    def view(owner):
        return server.call_tool(owner, "cao_list_managed_workers", {})

    def record(owner, req):
        return server.call_tool(owner, "cao_record_purpose_next_action", req)

    purpose_continuation.handoff_observations(
        service, system["cao"], actor["_cao_attachment_id"], successor["_cao_attachment_id"])
    session = service.db.fetchone("SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
                                 (successor["_cao_attachment_id"],))[0]
    monkeypatch.setattr(Settings, "load", classmethod(lambda cls, path=None: service.settings))
    store = AdaptationStore(tmp_path / "journal")
    with store.transaction() as db:
        db.executemany("INSERT INTO notification_turns(session_id,turn_id) VALUES(?,?)",
                       [(session, turn) for turn in ("first", "second")])

    def stop(turn):
        return run_native_hook(store, dict(hook_event_name="Stop", session_id=session, turn_id=turn,
                                            last_assistant_message="The requester asked to wait."), None, "test")

    initial = stop("first")
    assert initial["decision"] == "block" and "hold_decision" in initial["reason"]
    [candidate] = view(successor)["assignment_review"]["candidates"]
    ref = candidate["hold_decision"]
    assert ref["kind"] == hold
    assert ref == view(successor)["workers"][0]["purpose_supervision"]["hold_decision"]
    assert ref["continuation_id"] == old["id"] and ref["expected_generation"] == 2
    assert "hold_decision" not in str(view(other))
    request = dict(**ref, reason="Requester explicitly stopped this activity." if hold == "pause"
                   else "The previous question still needs the requested reading.",
                   evidence="Checked the requester direction and the handoff.", idempotency_key="hold")
    if hold == "pause":
        request["resume_condition"] = "Only when explicitly resumed by the requester."
    with pytest.raises(AuthorizationError):
        record(other, request)
    with pytest.raises(ConflictError):
        record(successor, {**request, "expected_generation": 1})
    with pytest.raises(ConflictError):
        record(successor, {**request, "expected_purpose_version": 2})
    with pytest.raises(AuthorizationError):
        record(successor, {**request, "kind": "achieved"})
    if hold == "wait_user":
        assert ref["resume_condition"] == "The requester supplies the reading."
        assert ref["requester_input_kind"] == "private_information"
        with pytest.raises(ConflictError):
            record(successor, {**request, "resume_condition": "When all internal checks have finished."})
    receipt = record(successor, request)
    assert record(successor, request) == receipt
    assert "source_work_item_id" not in receipt and receipt["generation"] == 3
    assert receipt["purpose_state"] == ("paused" if hold == "pause" else "user_needed")
    assert stop("first") == stop("second") == {}
    with store.transaction() as db:
        assert not db.execute("SELECT 1 FROM notification_turns WHERE stalled=1").fetchone()
    with pytest.raises(AuthorizationError):
        server.call_tool(successor, "cao_get_work", {"work_item_id": work["id"]})
    assert not service.get_inbox(successor)["items"]
    plain = _next_request(thread, old, key="fresh").model_copy(update={
        "purpose_continuation_id": None, "expected_continuation_generation": None})
    if hold == "pause":
        with pytest.raises(ConflictError, match="explicitly paused"):
            service.instruct_worker_thread(successor, plain)
        resume = view(successor)["workers"][0]["purpose_supervision"]["resume_decision"]
        record(successor, dict(continuation_id=resume["continuation_id"], expected_generation=3,
                               expected_purpose_version=1, kind="resume", reason="Requester resumed.",
                               evidence="Requester explicitly lifted the hold.", idempotency_key="release"))
        assert stop("second")["decision"] == "block"
    issued = service.instruct_worker_thread(successor, plain)
    assert service.get_work(issued["task"]["work_item_id"])["supervisor_attachment_id"] == successor["_cao_attachment_id"]
    assert stop("second") == {}
    assert verify_projection(service.db).healthy
