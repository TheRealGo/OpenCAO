from __future__ import annotations

import pytest
from test_managed_worker_command_admission import (
    _attached,
    _enroll_current_runtime,
    _instruct,
    _new_thread,
    _question,
)
from test_worker_output_delivery import _capture_fixture, _event, _terminal

from cao_control_plane.errors import AuthorizationError, ConflictError, NotFoundError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import (
    BoundaryDispositionInput,
    CloseCAOConversationInput,
    InstructWorkerThreadInput,
    ReportInput,
    ResumeWorkerThreadInput,
    StatusRequestInput,
    WorkerThreadLifecycleInput,
)
from cao_control_plane.projection import verify_projection


def _blocked_command(system, tmp_path):
    service = system["service"]
    actor = _attached(service, suffix="supervision-denial")
    thread = _new_thread(service, actor, tmp_path, suffix="supervision-denial")
    worker, _ = _enroll_current_runtime(service, thread)
    result = _instruct(service, actor, thread, suffix="supervision-denial")
    work = _question(service, worker, result["task"]["work_item_id"], suffix="supervision-denial")
    assignment = service.db.fetchone(
        "SELECT id FROM messages WHERE work_item_id = ? AND kind = 'assignment'", (work["id"],),
    )
    service.db.execute(
        "UPDATE message_deliveries SET state = 'dispatched', handled_at = NULL WHERE message_id = ?",
        (assignment["id"],),
    )
    boundary = work["open_boundaries"][0]
    turn = service.acquire_reasoner_turn(
        actor, work["id"], boundary_id=boundary["id"],
        expected_generation=work["generation"], idempotency_key="denied-correction",
    )
    request = BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=work["generation"],
        expected_purpose_version=1, kind="correct", reason="Continue toward the objective.",
        instruction="Produce the remaining evidence.",
    )
    return service, actor, work, boundary, request, assignment["id"]


def test_nonretryable_denial_retains_cao_recovery_without_replaying_unknown_operation(system, tmp_path):
    service, actor, work, boundary, request, assignment = _blocked_command(system, tmp_path)
    before = dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id = ?", (assignment,)))
    disposition = service.dispose_boundary(actor, boundary["id"], request)
    assert disposition["kind"] == "wait_system"
    assert service.dispose_boundary(actor, boundary["id"], request) == disposition
    after = dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id = ?", (assignment,)))
    assert after == before
    current = service.get_work(work["id"])
    assert current["state"] == "waiting_supervisor"
    assert current["attention_owner"] == "cao"
    assert current["requester_escalation"] is None
    assert current["system_recovery"]["notification_state"] == "queued"
    assert current["system_recovery"]["requester_action_required"] is False
    assert current["current_attempt"]["completion_claim"] == {}
    assert current["generation"] == work["generation"]
    with pytest.raises(ConflictError) as caught:
        service.close_cao_conversation(actor, CloseCAOConversationInput(idempotency_key="close-live-unknown"))
    assert caught.value.details["blockers"]["unknown_delivery"] == 1
    assert dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id = ?", (assignment,))) == before
    assert service.recover_expired_reasoner_turns() == 0
    assert service.reconcile_cao_supervision_obligations() == 0
    assert verify_projection(service.db).healthy


def test_invalid_lease_cannot_turn_a_denial_into_escalation_authority(system, tmp_path):
    service, actor, work, boundary, request, _ = _blocked_command(system, tmp_path)
    request = request.model_copy(update={"lease_token": "wrong-token"})
    with pytest.raises(AuthorizationError):
        service.dispose_boundary(actor, boundary["id"], request)
    assert service.get_work(work["id"])["requester_escalation"] is None


@pytest.mark.parametrize("command", ["correct", "continue"])
def test_get_work_distinguishes_unsent_followup_from_delivered_assignment(system, tmp_path, command):
    service, actor, work, boundary, request, assignment = _blocked_command(system, tmp_path)
    mcp = MCPServer(service)

    def current_attempt():
        return mcp.call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})["current_attempt"]

    assert "last_unissued_followup" not in current_attempt()
    decision = mcp.call_tool(actor, "cao_dispose_boundary", {
        "work_item_id": work["id"], "boundary_id": boundary["id"],
        **request.model_dump(mode="json", exclude_unset=True), "kind": command,
    })
    assert decision["id"]
    assert decision["kind"] == "wait_system"
    expected = {"kind": command, "outcome": "not_issued", "boundary_id": boundary["id"],
                "disposition_id": decision["id"]}
    assert current_attempt()["last_unissued_followup"] == expected
    source = service.get_work(work["id"])["system_recovery"]["message_id"]
    [notice] = mcp.call_tool(actor, "cao_get_inbox", {"message_id": source})["items"]
    assert "No Worker instruction was issued" in notice["processing_instructions"]
    service.db.execute("UPDATE message_deliveries SET state='handled' WHERE message_id=?", (assignment,))
    assert service.reconcile_cao_supervision_obligations() == 1
    after = current_attempt()
    assert after["assignment_delivery"]["message_id"] == assignment
    assert after["assignment_delivery"]["outcome"] == "delivered"
    assert after["last_unissued_followup"] == expected
    wake = service.db.fetchone(
        "SELECT id FROM messages WHERE attempt_id=? AND kind='system' "
        "AND json_extract(payload_json,'$.action')='review_runtime_boundary' ORDER BY sequence DESC LIMIT 1",
        (after["id"],),
    )
    [ready] = mcp.call_tool(actor, "cao_get_inbox", {"message_id": wake["id"]})["items"]
    assert "original Assignment only" in ready["processing_instructions"]
    assert not service.db.fetchone("SELECT id FROM messages WHERE attempt_id=? AND kind='instruction'",
                                   (after["id"],))

    # Older system-recorded denials identify the disposition but not which follow-up was requested.
    service.db.execute(
        "UPDATE events SET data_json=json_remove(data_json,'$.requested_kind') "
        "WHERE aggregate_id=? AND event_type='boundary.disposed' AND json_extract(data_json,'$.disposition_id')=?",
        (work["id"], decision["id"]),
    )
    assert current_attempt()["last_unissued_followup"] == {**expected, "kind": "continue_or_correct"}


@pytest.mark.parametrize("historical_state", ["canceled", "waiting_supervisor"])
@pytest.mark.parametrize("operation", ["correct", "close"])
def test_retired_other_work_unknown_delivery_cannot_veto_current_work(system, tmp_path, historical_state, operation):
    service = system["service"]
    actor = _attached(service, suffix="historical-evidence")
    thread = _new_thread(service, actor, tmp_path, suffix="historical-evidence")
    worker, runtime_id = _enroll_current_runtime(service, thread)
    old = _instruct(service, actor, thread, suffix="historical-evidence")
    if historical_state == "waiting_supervisor":
        _question(service, worker, old["task"]["work_item_id"], suffix="historical-held")
    assignment = service.db.fetchone(
        "SELECT id FROM messages WHERE work_item_id = ? AND kind = 'assignment'",
        (old["task"]["work_item_id"],),
    )
    service.db.execute("UPDATE message_deliveries SET state = 'dispatched' WHERE message_id = ?", (assignment["id"],))
    if historical_state == "waiting_supervisor":
        service.fail_runtime_enrollment(runtime_id, reason="runtime_fixture_failed")
    else:
        service.finish_worker_thread(actor, WorkerThreadLifecycleInput(
            worker_thread_id=thread, idempotency_key="finish-historical",
        ))
        service.resume_worker_thread(actor, ResumeWorkerThreadInput(
            worker_thread_id=thread, idempotency_key="resume-historical",
        ))
    instructed = service.instruct_worker_thread(actor, InstructWorkerThreadInput(
        prediction="The assigned result will be reproducible under the stated conditions.",
        worker_thread_id=thread, objective="Produce independent new evidence.",
        idempotency_key="new-independent-work", expected_purpose_version=1,
    ))
    worker, _ = _enroll_current_runtime(service, thread,
        attempt_id=service.get_work(instructed["task"]["work_item_id"])["current_attempt"]["id"])
    work = _question(service, worker, instructed["task"]["work_item_id"], suffix="new-evidence")
    unknown = dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id = ?", (assignment["id"],)))
    old_work = dict(service.db.fetchone("SELECT * FROM work_items WHERE id = ?", (old["task"]["work_item_id"],)))
    old_attempt = dict(service.db.fetchone("SELECT * FROM attempts WHERE work_item_id = ?", (old_work["id"],)))
    assert old_attempt["state"] == historical_state
    if operation == "close":
        lifecycle = dict(service.db.fetchone("SELECT * FROM managed_worker_threads WHERE id = ?", (thread,)))
        service.close_cao_conversation(actor, CloseCAOConversationInput(idempotency_key="close-retired-history"))
        assert service.get_work(work["id"])["state"] == "canceled"
        assert dict(service.db.fetchone("SELECT * FROM managed_worker_threads WHERE id = ?", (thread,))) == lifecycle
        assert dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id = ?", (assignment["id"],))) == unknown
        return
    boundary = work["open_boundaries"][0]
    turn = service.acquire_reasoner_turn(actor, work["id"], boundary_id=boundary["id"],
        expected_generation=work["generation"], idempotency_key="correct-independent-work")
    result = service.dispose_boundary(actor, boundary["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=work["generation"],
        expected_purpose_version=1, kind="correct", reason="Resolve the new question.",
        instruction="Use the verified independent input.",
    ))
    assert result["kind"] == "correct"
    assert service.get_work(work["id"])["attention_owner"] == "worker"
    assert dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id = ?", (assignment["id"],))) == unknown
    assert dict(service.db.fetchone("SELECT * FROM work_items WHERE id = ?", (old_work["id"],))) == old_work
    assert dict(service.db.fetchone("SELECT * FROM attempts WHERE id = ?", (old_attempt["id"],))) == old_attempt
    assert unknown["state"] == "dispatched"


@pytest.mark.parametrize("decision_kind", ["question", "blocker", "completion_claim"])
def test_progress_burst_is_recorded_without_wake_and_decision_still_wakes(system, decision_kind):
    service = system["service"]
    actor, work, binding = _capture_fixture(system)
    attempt = work["current_attempt"]
    fields = dict(expected_goal_version=work["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"], expected_generation=work["generation"])
    for index in range(12):
        service.report(system["worker"], attempt["id"], ReportInput(
            **fields, kind="progress", summary="Routine execution remains in progress.",
            idempotency_key=f"routine-progress-{index}",
        ))
        service.observe_worker_output(**binding, event=_event(item_id=f"comment-{index}", phase="commentary"))
    assert service.get_inbox(actor)["items"] == []
    assert len(service.get_work(work["id"])["worker_outputs"]) == 12
    service.report(system["worker"], attempt["id"], ReportInput(
        **fields, kind=decision_kind, summary="A supervision decision is now required.",
        idempotency_key="decision-report",
    ))
    assert [item["kind"] for item in service.get_inbox(actor)["items"]] == [decision_kind]
    _terminal(service, binding)
    assert len(service.get_work(work["id"])["open_boundaries"]) == 1


@pytest.mark.parametrize("terminal", ["failed", "missing"])
def test_conversation_close_preserves_unknown_on_failed_current_worker_route(system, tmp_path, terminal):
    from cao_control_plane.database import utc_after

    service, actor, work, _, _, assignment = _blocked_command(system, tmp_path)
    runtime_id = work["current_attempt"]["runtime_session_id"]
    close = CloseCAOConversationInput(idempotency_key="close-after-worker-failure")
    delivery_sql = "SELECT * FROM message_deliveries WHERE message_id = ?"
    unknown = dict(service.db.fetchone(delivery_sql, (assignment,)))

    # A failed or missing runtime alone does not fence enrollment.
    service.db.execute("UPDATE runtime_sessions SET state = ? WHERE id = ?", (terminal, runtime_id))
    with pytest.raises(ConflictError) as caught:
        service.close_cao_conversation(actor, close)
    assert caught.value.details["blockers"] == {"unknown_delivery": 1}

    if terminal == "missing":
        service.db.execute("UPDATE runtime_sessions SET state='waiting', lease_expires_at=? WHERE id=?",
                           (utc_after(-60), runtime_id))
        service.expire_runtime_leases()
        service.db.execute("UPDATE runtime_sessions SET lease_expires_at=? WHERE id=?", (utc_after(60), runtime_id))
        with pytest.raises(ConflictError) as caught:
            service.close_cao_conversation(actor, close)
        assert caught.value.details["blockers"] == {"unknown_delivery": 1}
        service.db.execute("UPDATE runtime_sessions SET lease_expires_at=? WHERE id=?", (utc_after(-60), runtime_id))
    else:
        service.fail_runtime_enrollment(runtime_id, reason="runtime_provider_rate_limited")
    epoch_sql = "SELECT * FROM managed_worker_thread_epochs WHERE runtime_session_id = ?"
    epoch = dict(service.db.fetchone(epoch_sql, (runtime_id,)))
    assert epoch["retired_at"] is None
    result = service.close_cao_conversation(actor, close)
    assert result["status"] == "closed"
    assert result["managed_workers_stopped"] == 0
    assert service.get_work(work["id"])["state"] == "canceled"
    assert dict(service.db.fetchone(delivery_sql, (assignment,))) == unknown
    assert dict(service.db.fetchone(epoch_sql, (runtime_id,))) == epoch


def test_denied_continuation_and_consultation_notification_commit_together(system, tmp_path, monkeypatch):
    service, actor, work, boundary, request, _ = _blocked_command(system, tmp_path)
    original = service._message

    def fail_consultation(connection, **kwargs):
        if kwargs.get("payload", {}).get("action") == "requester_escalation":
            raise OSError("consultation unavailable")
        return original(connection, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(service, "_message", fail_consultation)
        with pytest.raises(OSError, match="consultation unavailable"):
            service.dispose_boundary(actor, boundary["id"], request)
    current = service.get_work(work["id"])
    assert current["state"] == "waiting_supervisor"
    assert current["requester_escalation"] is None
    assert current["open_boundaries"][0]["id"] == boundary["id"]
    assert service.dispose_boundary(actor, boundary["id"], request)["kind"] == "wait_system"


def test_system_recovery_rearms_same_work_after_verified_recovery(system, tmp_path):
    service, actor, work, boundary, request, assignment = _blocked_command(system, tmp_path)
    assert service.dispose_boundary(actor, boundary["id"], request)["kind"] == "wait_system"
    # Test-only independent consumption evidence, not an automatic production repair.
    service.db.execute("UPDATE message_deliveries SET state = 'handled' WHERE message_id = ?", (assignment,))
    assert service.reconcile_cao_supervision_obligations() == 1
    ready = service.get_work(work["id"])
    assert ready["system_recovery"] is None
    assert ready["generation"] == work["generation"] + 1
    assert service.reconcile_cao_supervision_obligations() == 0
    successor_boundary = ready["open_boundaries"][0]
    turn = service.acquire_reasoner_turn(actor, work["id"],
        boundary_id=successor_boundary["id"], expected_generation=ready["generation"],
        idempotency_key="automatic-recovery-decision")
    decision = service.dispose_boundary(actor, successor_boundary["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=ready["generation"],
        expected_purpose_version=1, kind="correct", reason="The exact blocker cleared.",
        instruction="Complete only verified unmet conditions.",
    ))
    assert decision["kind"] == "correct", decision
    resumed = service.get_work(work["id"])
    assert resumed["state"] == "active"
    assert resumed["id"] == work["id"]
    assert resumed["objective"] == work["objective"]
    assert resumed["current_attempt"]["id"] == work["current_attempt"]["id"]
    assert resumed["requester_escalation"] is None
    assert verify_projection(service.db).healthy


def test_explicit_status_request_gets_one_reply_without_enabling_routine_wakes(system):
    service = system["service"]
    actor, work, _binding = _capture_fixture(system)
    service.request_status(actor, work["id"], StatusRequestInput(
        expected_generation=work["generation"], idempotency_key="explicit-status-ask",
    ))
    attempt = work["current_attempt"]
    fields = dict(expected_goal_version=work["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"], expected_generation=work["generation"])
    for index in range(2):
        service.report(system["worker"], attempt["id"], ReportInput(
            **fields, kind="progress", summary="Requested current execution status.",
            idempotency_key=f"status-reply-{index}",
        ))
    inbox = service.get_inbox(actor)["items"]
    assert len(inbox) == 1 and inbox[0]["kind"] == "progress"
    assert service.get_work(work["id"])["attention_owner"] == "worker"
    assert verify_projection(service.db).healthy


def test_execution_start_is_durable_without_waking_cao_and_keeps_worker_attention(system):
    service = system["service"]
    actor, work, _binding = _capture_fixture(system)
    attempt = work["current_attempt"]
    for index in range(2):
        service.report(system["worker"], attempt["id"], ReportInput(
            kind="progress", progress_event="execution_started",
            expected_goal_version=work["goal_version"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"],
            expected_generation=work["generation"],
            summary="The first assigned operation produced a recorded result.",
            evidence=[{"action": "The fixture result was saved and read back."}],
            idempotency_key=f"execution-start-{index}",
        ))
    inbox = service.get_inbox(actor)["items"]
    assert inbox == []
    current = service.get_work(work["id"])
    assert current["attention_owner"] == "worker"
    assert current["open_boundaries"] == []
    assert current["current_attempt"]["activity"]["execution_start"]["message_id"].startswith("msg_")
    assert service.db.fetchone("SELECT COUNT(*) AS n FROM events WHERE event_type='attempt.execution_started'")["n"] == 1
    service.report(system["worker"], attempt["id"], ReportInput(
        kind="completion_claim", expected_goal_version=work["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"],
        expected_generation=work["generation"], summary="The bounded fixture is complete.",
        idempotency_key="completion-after-start",
    ))
    assert service.reconcile_cao_progress_wake_deliveries() == 0
    assert [item["kind"] for item in service.get_inbox(actor)["items"]] == ["completion_claim"]


def test_quiet_worker_reports_remain_readable_by_the_owning_conversation(system):
    service = system["service"]
    actor, work, _ = _capture_fixture(system)
    attempt = work["current_attempt"]
    evidence = [{"observation": "The source contains the requested value.", "line": 42}]
    summary = "Checked the source records. " * 13 + "Found the requested value on line 42."
    fields = dict(
        expected_goal_version=work["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"],
        expected_generation=work["generation"],
    )
    report = service.report(system["worker"], attempt["id"], ReportInput(
        **fields, kind="progress", progress_event="execution_started", summary=summary, evidence=evidence,
    ))
    message_id = report["report_receipt"]["message_id"]
    service.report(system["worker"], attempt["id"], ReportInput(
        **fields, kind="artifact", summary="Registered the comparison results.",
    ))
    assert service.get_inbox(actor, attempt_id=attempt["id"])["items"] == []
    assert service.get_inbox(actor, include_acknowledged=True)["items"] == []

    server = MCPServer(service)
    history = {"attempt_id": attempt["id"], "include_acknowledged": True, "limit": 1}
    page = server.call_tool(actor, "cao_get_inbox", history)
    [progress] = page["items"]
    assert progress["id"] == message_id and progress["delivery_state"] == "history_only"
    assert progress["payload"]["summary"] == summary
    assert progress["payload"]["evidence"] == evidence
    [artifact] = server.call_tool(actor, "cao_get_inbox", {**history, "after": page["next_cursor"]})["items"]
    assert artifact["kind"] == "artifact"

    service.fail_runtime_enrollment(attempt["runtime_session_id"], reason="runtime_fixture_failed")
    [retained] = server.call_tool(actor, "cao_get_inbox", {"message_id": message_id})["items"]
    assert retained == progress
    assert not retained["acknowledged"] and "processing_instructions" not in retained
    assert service.db.fetchone("SELECT 1 FROM message_deliveries WHERE message_id=?", (message_id,)) is None
    other = _attached(service, suffix="other-report-reader")
    assert server.call_tool(other, "cao_get_inbox", history)["items"] == []
    with pytest.raises(NotFoundError):
        server.call_tool(other, "cao_get_inbox", {"message_id": message_id})


def test_execution_start_cannot_be_an_ack_without_evidence():
    from pydantic import ValidationError

    with pytest.raises(ValidationError, match="concrete evidence"):
        ReportInput(kind="progress", progress_event="execution_started", summary="Acknowledged.",
            expected_goal_version=1, expected_goal_packet_digest="a" * 64,
            expected_task_packet_digest="b" * 64, expected_generation=1)
