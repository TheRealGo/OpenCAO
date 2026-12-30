"""Exercise sealed notifications, independent admission and delivery retirement."""

import pytest
from test_cao_session_wake import _attach, _boundary_delivery, _terminal_cao_proof, _worker_boundary
from test_supervision_continuity import _blocked_command
from test_worker_thread_lifecycle_core import _prepare_runtime_recovery

from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import AckInput, BoundaryDispositionKind
from cao_control_plane.notifications import notification_condition_text
from cao_control_plane.runtime import Dispatcher, render_message


def test_completed_report_with_two_unfinished_decisions(system):
    service = system["service"]
    attachment = _attach(system)
    actor = service.authenticate(attachment["context_token"])
    work, _ = _worker_boundary(system, attachment)
    for index in range(2):
        delivery = Dispatcher(service, system["settings"])._claim_delivery()
        message_id = delivery["message_id"]
        service.acknowledge(actor, AckInput(message_ids=[message_id]))
        proof = _terminal_cao_proof(attachment, delivery)
        proof["native_turn_id"] = f"native-{index}"
        args = dict(
            message_id=message_id,
            attachment_id=attachment["id"],
            delivery_generation=delivery["generation"],
            **proof,
        )
        assert service.reconcile_incomplete_cao_provider_turn(**args) == "scheduled"
        assert service.reconcile_incomplete_cao_provider_turn(**args) == "not_required"
    current = service.get_work(work["id"])
    assert current["generation"] == work["generation"]
    notice_id = current["system_recovery"]["message_id"]
    [notice] = service.get_inbox(actor, message_id=notice_id)["items"]
    [exact] = MCPServer(service).call_tool(actor, "cao_get_inbox", {"message_id": notice_id})[
        "items"
    ]
    assert notice["payload"]["reason_code"] == "supervision_recovery_incomplete"
    assert "監督判断が未完了" in render_message(notice)
    assert "original report" in exact["processing_instructions"]
    assert "Execute the stored recovery_plan" not in exact["processing_instructions"]


@pytest.mark.parametrize("state", ["queued", "leased", "dispatched", "delivered", "acknowledged"])
def test_changed_admission_replaces_only_unclaimed_impact(system, tmp_path, state):
    service, actor, work, boundary, request, assignment = _blocked_command(system, tmp_path)
    decision = service.dispose_boundary(actor, boundary["id"], request)
    assert service.dispose_boundary(actor, boundary["id"], request) == decision
    notice_id = service.get_work(work["id"])["system_recovery"]["message_id"]
    [notice] = service.get_inbox(actor, message_id=notice_id)["items"]
    service.db.execute(
        "UPDATE message_deliveries SET state=? WHERE message_id=?", (state, notice_id)
    )
    assert service.reconcile_cao_supervision_obligations() == 0
    # Fixture receipt for the original input. A timer cannot establish this.
    service.db.execute(
        "UPDATE message_deliveries SET state='handled' WHERE message_id=?", (assignment,)
    )
    assert service.reconcile_cao_supervision_obligations() == 1
    assert service.reconcile_cao_supervision_obligations() == 0
    row = service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (notice_id,))
    assert row["state"] == ("dead" if state == "queued" else state)
    current = service.get_work(work["id"])
    assert current["generation"] == work["generation"] + 1
    assert len(current["open_boundaries"]) == 1
    assert not service.db.fetchone(
        "SELECT 1 FROM messages WHERE work_item_id=? AND kind='instruction'", (work["id"],)
    )
    if state == "queued":
        delivery = Dispatcher(service, system["settings"])._claim_delivery()
        [ready] = service.get_inbox(actor, message_id=delivery["message_id"])["items"]
        assert ready["payload"]["action"] == "review_runtime_boundary"
        assert "再判断" in render_message(ready)
    assert notice["payload"]["reason_code"] == "worker_command_outcome_unsettled"
    assert "No Worker instruction was issued" in notice["processing_instructions"]
    assert "追加指示は未送信" in render_message(notice)


def test_unresolved_first_hold_does_not_starve_ready_work(system):
    service = system["service"]
    actor = service.authenticate(_attach(system)["context_token"])
    inputs = []
    for ordinal in (3701, 3702):
        _, work, boundary, request = _prepare_runtime_recovery(
            system,
            actor,
            ordinal=ordinal,
            reason="worker_inactive_timeout",
        )
        assignment = service.db.fetchone(
            "SELECT id FROM messages WHERE work_item_id=? AND kind='assignment'", (work["id"],)
        )["id"]
        service.db.execute(
            "UPDATE message_deliveries SET state='dispatched' WHERE message_id=?", (assignment,)
        )
        assert service.dispose_boundary(actor, boundary["id"], request)["kind"] == "wait_system"
        inputs.append((work, assignment))
    (first, unknown), (second, settled) = inputs
    service.db.execute("UPDATE work_items SET created_at='2000-01-01' WHERE id=?", (first["id"],))
    assert service.reconcile_cao_supervision_obligations(limit=1) == 0
    service.db.execute(
        "UPDATE message_deliveries SET state='handled' WHERE message_id=?", (settled,)
    )
    assert service.reconcile_cao_supervision_obligations(limit=1) == 1
    assert service.reconcile_cao_supervision_obligations(limit=1) == 0
    assert service.get_work(first["id"])["generation"] == first["generation"]
    assert service.get_work(second["id"])["generation"] == second["generation"] + 1
    assert (
        service.db.fetchone("SELECT state FROM message_deliveries WHERE message_id=?", (unknown,))[
            "state"
        ]
        == "dispatched"
    )


def test_maintenance_lease_does_not_starve_missing_wake(system):
    service = system["service"]
    attachment = _attach(system)
    actor = service.authenticate(attachment["context_token"])
    first, _ = _worker_boundary(system, attachment)
    [boundary] = service.get_work(first["id"])["open_boundaries"]
    service.db.execute(
        "UPDATE boundaries SET created_at='2000-01-01' WHERE id=?", (boundary["id"],)
    )
    [boundary] = service.get_work(first["id"])["open_boundaries"]
    first_id = _boundary_delivery(system, first["id"])["message_id"]
    service.acquire_reasoner_turn(
        actor,
        first["id"],
        boundary_id=boundary["id"],
        expected_generation=first["generation"],
        lease_seconds=900,
        idempotency_key=f"maintenance:{first_id}",
    )
    other, _ = _worker_boundary(system, attachment)
    old = _boundary_delivery(system, other["id"])
    service.db.execute(
        "UPDATE message_deliveries SET state='handled' WHERE message_id=?", (old["message_id"],)
    )
    assert service.reconcile_cao_supervision_obligations(limit=1) == 1
    assert service.reconcile_cao_supervision_obligations(limit=1) == 0
    assert service.get_work(first["id"])["open_boundaries"] == [boundary]
    [wake] = service.db.fetchall(
        "SELECT work_item_id FROM messages WHERE json_extract(payload_json,'$.action')="
        "'rearm_supervision_boundary'"
    )
    assert wake["work_item_id"] == other["id"]


@pytest.mark.parametrize(
    ("reason", "status"),
    [
        ("worker_inactive_timeout", "担当の活動確認が期限切れ"),
        ("runtime_unavailable", "起動時に実行環境を利用できず"),
        ("runtime_dispatch_failed", "実行依頼の処理に失敗"),
        ("runtime_provider_rate_limited", "提供元の利用制限を検出"),
    ],
)
def test_technical_wait_communication_retry_is_not_a_new_decision(system, reason, status):
    service = system["service"]
    attachment = _attach(system)
    actor = service.authenticate(attachment["context_token"])
    _, work, boundary, request = _prepare_runtime_recovery(
        system,
        actor,
        ordinal=3703,
        reason=reason,
    )
    decision = service.dispose_boundary(
        actor,
        boundary["id"],
        request.model_copy(
            update={
                "kind": BoundaryDispositionKind.WAIT_SYSTEM,
                "instruction": "",
                "resume_condition": "The route is verified.",
            }
        ),
    )
    assert decision["kind"] == "wait_system"
    notices = []
    for index in range(2):
        current = service.get_work(work["id"])
        notice_id = current["system_recovery"]["message_id"]
        [notice] = service.get_inbox(actor, message_id=notice_id)["items"]
        assert notice["payload"]["disposition_id"] == decision["id"]
        notices.append(notice)
        service.acknowledge(actor, AckInput(message_ids=[notice_id]))
        delivery = service.db.fetchone(
            "SELECT * FROM message_deliveries WHERE message_id=?", (notice_id,)
        )
        args = dict(
            message_id=notice_id,
            attachment_id=attachment["id"],
            delivery_generation=delivery["generation"],
            **_terminal_cao_proof(attachment, delivery),
        )
        args.update(native_turn_id=f"interrupted-{index}", terminal_status="interrupted")
        result = service.reconcile_incomplete_cao_provider_turn(**args)
        assert result == ("scheduled" if index == 0 else "not_required")
        assert service.reconcile_incomplete_cao_provider_turn(**args) == "not_required"
    assert service.get_work(work["id"])["system_recovery"]["notification_state"] == "dead"
    assert notification_condition_text(render_message(notices[0])) == notification_condition_text(
        render_message(notices[1])
    )
    assert status in render_message(notices[0])
    assert "same disposition" in notices[1]["processing_instructions"]


def test_already_sealed_wait_keeps_its_original_prompt():
    message = {
        "id": "msg_original",
        "kind": "system",
        "payload": {
            "action": "requester_escalation",
            "disposition": "wait_system",
            "origin": "system_supervision_recovery",
            "reason_code": "supervision_recovery_incomplete",
            "notification_presentation": {"worker_label": "Worker", "task_title": "Task"},
        },
    }
    assert render_message(message).splitlines()[0] == "Worker | CAOが復旧対応中"


def test_catalog_pause_preserves_old_delivery_and_admits_independent_claim(system):
    from test_cao_catalog_wake_recovery import _reconnect, _upgrade

    service = system["service"]
    original = _attach(system)
    waiting, _ = _worker_boundary(system, original)
    old = dict(_boundary_delivery(system, waiting["id"]))
    _upgrade(service)
    independent = _reconnect(service, {**original, "native_thread_id": "independent-owner"})
    ready, _ = _worker_boundary(system, independent)
    dispatcher = Dispatcher(service, system["settings"])
    assert (
        dispatcher._claim_delivery()["message_id"]
        == _boundary_delivery(system, ready["id"])["message_id"]
    )
    assert dict(_boundary_delivery(system, waiting["id"])) == old
    _reconnect(service, original)
    assert dispatcher._claim_delivery()["message_id"] == old["message_id"]
    assert service.reconcile_cao_supervision_obligations() == 0


@pytest.mark.parametrize("communicated", [False, True], ids=["unreported", "already-reported"])
def test_unread_impact_handoff(system, tmp_path, communicated):
    # The supervisor who receives the successor never opens the old notification.
    service, actor, work, boundary, request, assignment = _blocked_command(system, tmp_path)
    assert service.dispose_boundary(actor, boundary["id"], request)["kind"] == "wait_system"
    assert service.reconcile_cao_supervision_obligations() == 0
    assert (
        service.db.fetchone(
            "SELECT state FROM message_deliveries WHERE message_id=?", (assignment,)
        )["state"]
        == "dispatched"
    )
    # Independent conversation evidence, including a report sent outside notice handling.
    prior = "先行処理が未確定で修正指示は未送信。担当は修正を開始できない。"
    conversation = [prior] if communicated else []
    service.db.execute(
        "UPDATE message_deliveries SET state='handled' WHERE message_id=?", (assignment,)
    )
    assert service.reconcile_cao_supervision_obligations() == 1
    delivery = Dispatcher(service, system["settings"])._claim_delivery()
    assert delivery is not None
    server = MCPServer(service)
    _check_successor_only(server, actor, delivery["message_id"], conversation)
    assert service.reconcile_cao_supervision_obligations() == 0
    _check_successor_only(server, actor, delivery["message_id"], conversation)
    assert len(conversation) == 1 + int(communicated)
    assert sum("未送信" in line for line in conversation) == 1
    assert sum("再判断" in line for line in conversation) == 1
    print("synthetic conversation:", conversation)
    assert service.reconcile_cao_supervision_obligations() == 0
    assert Dispatcher(service, system["settings"])._claim_delivery() is None
    assert [
        tuple(row)
        for row in service.db.fetchall(
            "SELECT kind,id FROM messages WHERE work_item_id=? AND kind IN ('assignment','instruction')",
            (work["id"],),
        )
    ] == [("assignment", assignment)]
    [old] = service.db.fetchall(
        """SELECT d.state,d.attempts,d.acknowledged_at FROM messages m JOIN message_deliveries d
           ON m.id=d.message_id WHERE m.work_item_id=? AND json_extract(m.payload_json,'$.action')='requester_escalation'""",
        (work["id"],),
    )
    assert tuple(old) == ("dead", 0, None)


def _check_successor_only(server, actor, message_id, conversation):
    """Rehearse the recipient's communication locally, using only public MCP reads."""
    import re

    [item] = server.call_tool(actor, "cao_get_inbox", {"message_id": message_id})["items"]
    guidance = item["processing_instructions"]
    source = re.search(r"Prior wait_system boundary: (bnd_[0-9a-f]+)", guidance)
    assert source is not None
    args = {"work_item_id": item["work_item_id"]}
    history = server.call_tool(actor, "cao_read_work_history", args)["cycles"]
    [held] = [row for row in history if row["boundary_id"] == source[1]]
    [ready] = [row for row in history if row["boundary_id"] == item["payload"]["boundary_id"]]
    assert held["attempt_id"] == ready["attempt_id"] == item["attempt_id"]
    assert held["generation"] + 1 == ready["generation"]
    assert held["decision"]["kind"] == "wait_system"
    assert "unsettled execution" in held["decision"]["reason"]
    assert "before a Worker instruction was issued" in held["decision"]["reason"]
    assert held["decision"]["resume_condition"]
    assert "prior system blocker cleared" in ready["observed_summary"]
    current = server.call_tool(actor, "cao_get_work", args)["current_attempt"]
    denied = current["last_unissued_followup"]
    assert denied["boundary_id"] == source[1]
    assert (denied["kind"], denied["outcome"]) == ("correct", "not_issued")
    assert current["assignment_delivery"]["outcome"] == "delivered"
    assert "cao_read_work_history" in guidance and "only the change" in guidance
    assert "conversation" in guidance and "once" in guidance
    print(
        held["decision"]["reason"],
        denied["outcome"],
        current["assignment_delivery"]["outcome"],
        ready["observed_summary"],
    )
    # No message is sent. The conversation, not the old Delivery state, determines what is new.
    if not any("再判断" in line for line in conversation):
        impact = (
            ""
            if any("未送信" in line for line in conversation)
            else "先行処理が未確定で修正指示は未送信。担当は修正を開始できなかった。"
        )
        conversation.append(impact + "元の依頼の配送が確認され、修正の可否を再判断できる。")
