"""Preserve the dedicated execution-recovery decision across maintenance."""

import pytest
from test_cao_catalog_wake_recovery import _reconnect, _upgrade
from test_cao_session_wake import _attach, _boundary_delivery, _terminal_cao_proof
from test_worker_thread_lifecycle_core import _prepare_runtime_recovery

from cao_control_plane.database import Database, utc_after, utc_now
from cao_control_plane.errors import AuthorizationError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.runtime import render_message
from cao_control_plane.service import ControlPlane


@pytest.mark.parametrize("mode", ["maintenance", "ack_only", "expired"])
def test_execution_recovery_notice(system, mode):
    service = system["service"]
    attachment = _attach(system)
    actor = service.authenticate(attachment["context_token"])
    ids, work, boundary, _ = _prepare_runtime_recovery(
        system, actor, ordinal=2201, reason="worker_inactive_timeout", acquire_turn=False
    )
    attempt = work["current_attempt"]
    delivery = _boundary_delivery(system, work["id"])
    message = delivery["message_id"]
    # Preserve both the ambiguous original dispatch and a related unknown effect.
    service.db.execute(
        """UPDATE message_deliveries SET state='dispatched',last_error='outcome_unknown',
        owner_token='test-owner',lease_until=? WHERE message_id IN
        (SELECT id FROM messages WHERE attempt_id=? AND kind='assignment')""",
        (utc_after(300), attempt["id"]),
    )
    service.db.execute(
        """INSERT INTO effect_operations(id,principal_id,kind,target,action,status,
        cleanup_work_item_id,created_at,updated_at) VALUES
        ('eff_pending',?,'external','sample','sample','unknown',?,?,?)""",
        (ids["principal_id"], work["id"], utc_now(), utc_now()),
    )

    def uncertain_inputs(plane):
        [assignment] = plane.db.fetchall(
            """SELECT d.* FROM message_deliveries d JOIN messages m ON m.id=d.message_id
            WHERE m.work_item_id=? AND m.kind IN ('assignment','instruction')""",
            (work["id"],),
        )
        [effect] = plane.db.fetchall(
            "SELECT * FROM effect_operations WHERE principal_id=?", (ids["principal_id"],)
        )
        assert assignment["state"] == "dispatched" and effect["status"] == "unknown"
        return dict(assignment), dict(effect)

    original = uncertain_inputs(service)
    server = MCPServer(service)
    [item] = server.call_tool(actor, "cao_get_inbox", {"message_id": message})["items"]
    raw = service.get_inbox(actor, message_id=message)["items"][0]
    assert raw["id"] == item["id"] == message
    short = render_message(raw)
    assert f'cao_get_inbox(message_id="{message}")' in short
    route = raw["payload"]["action"], item["payload"]["boundary_kind"], item["recovery_action"]
    assert route == ("recover_terminal_worker_attempt", "failure", "system_reconciliation")
    details = item["processing_instructions"]
    print(mode, route, short, sep="\n")
    if mode == "maintenance":
        print(details)
    assert "CAO-owned reconciliation" in details and "Continue/Correct" in details
    assert "wait_system" in details and "replay unknown effects" in details
    assert "cao_review" not in details and "kind=accept" not in details
    assert f"maintenance:{message}" in details
    assert "cao_acquire_reasoner_turn" in details and "lease_seconds" in details
    assert "include_acknowledged=true" in details and "before expiry" in details
    assert "ACK alone" in details and "unhandled" in details
    before = server.call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})
    server.call_tool(actor, "cao_ack", {"message_ids": [message]})
    args = dict(
        work_item_id=work["id"],
        boundary_id=boundary["id"],
        expected_generation=work["generation"],
        lease_seconds=900,
        idempotency_key=f"maintenance:{message}",
    )
    if mode != "ack_only":
        turn = server.call_tool(actor, "cao_acquire_reasoner_turn", args)
    leases = service.db.fetchall(
        "SELECT lease_expires_at FROM reasoner_turns WHERE boundary_id=? AND state='leased'",
        (boundary["id"],),
    )
    assert [row[0] for row in leases] == ([] if mode == "ack_only" else [turn["lease_expires_at"]])
    assert _boundary_delivery(system, work["id"])["state"] == "acknowledged"
    print(
        "ACK pending",
        message,
        boundary["id"],
        work["generation"],
        attempt["id"],
        "expiry",
        [row[0] for row in leases],
    )
    proof = dict(
        message_id=message,
        attachment_id=attachment["id"],
        delivery_generation=delivery["generation"],
        **_terminal_cao_proof(attachment, delivery),
    )
    assert service.reconcile_incomplete_cao_provider_turn(**proof) == (
        "scheduled" if mode == "ack_only" else "not_required"
    )
    _upgrade(service)
    if mode == "expired":
        service.db.execute(
            "UPDATE reasoner_turns SET lease_expires_at=? WHERE id=?", (utc_after(-30), turn["id"])
        )
    restarted = ControlPlane(Database(system["settings"]), system["settings"])
    assert restarted.recover_expired_reasoner_turns() == 0
    assert restarted.reconcile_incomplete_cao_provider_turn(**proof) == "not_required"
    fresh = _reconnect(restarted, attachment)
    assert fresh["id"] == attachment["id"]
    actor = restarted.authenticate(fresh["context_token"])
    assert restarted.recover_expired_reasoner_turns() == int(mode == "expired")
    assert restarted.recover_expired_reasoner_turns() == 0
    assert restarted.reconcile_incomplete_cao_provider_turn(**proof) == "not_required"
    assert restarted.reconcile_cao_supervision_obligations() == 0
    rows = restarted.db.fetchall(
        """SELECT m.id, d.state,json_extract(m.payload_json,'$.action') AS action
        FROM messages m JOIN message_deliveries d ON d.message_id=m.id
        WHERE m.work_item_id=? AND json_extract(m.payload_json,'$.boundary_id')=? ORDER BY m.sequence""",
        (work["id"], boundary["id"]),
    )
    print(mode, "reconnected", [dict(row) for row in rows])
    assert rows[0]["id"] == message
    assert not restarted.db.fetchall(
        "SELECT id FROM boundary_dispositions WHERE boundary_id=?", (boundary["id"],)
    )
    assert uncertain_inputs(restarted) == original
    if mode != "maintenance":
        assert [row["state"] for row in rows] == ["dead", "queued"]
        assert (
            rows[1]["action"]
            == f"recover_{'expired' if mode == 'expired' else 'incomplete'}_reasoner_turn"
        )
        return
    assert [row["state"] for row in rows] == ["acknowledged"]
    server = MCPServer(restarted)
    [same] = server.call_tool(
        actor, "cao_get_inbox", {"message_id": message, "include_acknowledged": True}
    )["items"]
    assert same["acknowledged"]
    assert same["id"] == message and same["processing_instructions"] == details
    current = server.call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})
    for field in (
        "objective",
        "worker_purpose",
        "review_criteria",
        "generation",
        "goal_version",
        "open_boundaries",
    ):
        assert current[field] == before[field]
    assert current["current_attempt"]["id"] == attempt["id"]
    receipt = current["current_attempt"]["assignment_delivery"]
    assert receipt == before["current_attempt"]["assignment_delivery"]
    assert not receipt["safe_to_redeliver"]
    print(
        "assignment",
        {
            k: receipt[k]
            for k in (
                "outcome",
                "mcp_authority_boundary",
                "heartbeat_observed",
                "safe_to_redeliver",
                "safety_reason",
            )
        },
    )
    other = _reconnect(restarted, {**attachment, "native_thread_id": "other"})
    with pytest.raises(AuthorizationError):
        server.call_tool(
            restarted.authenticate(other["context_token"]), "cao_acquire_reasoner_turn", args
        )
    resumed = server.call_tool(actor, "cao_acquire_reasoner_turn", args)
    assert resumed == turn and resumed["lease_expires_at"] > utc_now()
    for field in ("goal_packet_digest", "task_packet_digest"):
        assert resumed[field] == attempt[field]
    request = dict(
        work_item_id=work["id"],
        boundary_id=boundary["id"],
        turn_id=resumed["id"],
        lease_token=resumed["lease_token"],
        expected_generation=work["generation"],
        expected_purpose_version=current["worker_purpose"]["version"],
        kind="wait_system",
        reason="The original input and effect outcomes are unknown.",
        resume_condition="Authoritative receipts establish the original outcomes.",
    )
    decision = server.call_tool(actor, "cao_dispose_boundary", request)
    assert decision["kind"] == "wait_system"
    assert server.call_tool(actor, "cao_dispose_boundary", request)["id"] == decision["id"]
    server.call_tool(
        actor,
        "cao_mark_handled",
        {"message_id": message, "evidence": "Recorded the unsettled input and effect."},
    )
    [saved] = restarted.db.fetchall(
        "SELECT * FROM boundary_dispositions WHERE boundary_id=?", (boundary["id"],)
    )
    assert saved["id"] == decision["id"] and saved["reasoner_turn_id"] == turn["id"]
    assert saved["kind"] == "wait_system" and saved["created_at"] < turn["lease_expires_at"]
    assert saved["reason"] == request["reason"] and saved["decided_by"] == actor["id"]
    assert (
        restarted.db.fetchone(
            "SELECT state FROM message_deliveries WHERE message_id=?", (message,)
        )[0]
        == "handled"
    )
    assert not restarted.get_work(work["id"])["reviews"]
    assert restarted.reconcile_incomplete_cao_provider_turn(**proof) == "not_required"
    assert (
        restarted.db.fetchone(
            """SELECT count(*) FROM messages WHERE work_item_id=? AND
        json_extract(payload_json,'$.action') IN
        ('recover_terminal_worker_attempt','recover_incomplete_reasoner_turn','recover_expired_reasoner_turn')""",
            (work["id"],),
        )[0]
        == 1
    )
    assert saved["resume_condition"] == request["resume_condition"]
    assert uncertain_inputs(restarted) == original
    print(
        "saved once",
        saved["id"],
        saved["kind"],
        saved["created_at"],
        "handled, foreign denied, no replay",
    )
