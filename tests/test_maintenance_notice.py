"""A bounded maintenance wait uses the existing exact decision lease."""

from typing import Any

import pytest
from test_cao_catalog_wake_recovery import _reconnect, _upgrade
from test_cao_session_wake import (
    _attach,
    _boundary_delivery,
    _terminal_cao_proof,
    _worker_boundary,
)

from cao_control_plane.database import Database, utc_after
from cao_control_plane.effects import EffectExecutor, effect_argv_digest, effect_workdir_digest
from cao_control_plane.errors import AuthorizationError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import AckInput, EffectCheckInput
from cao_control_plane.runtime import Dispatcher, render_message
from cao_control_plane.service import ControlPlane


@pytest.mark.parametrize("recovery", [False, True], ids=["report", "recovery"])
@pytest.mark.parametrize("mode", ["maintenance", "ack_only", "expired"])
def test_maintenance_notice(system: dict[str, Any], mode: str, recovery: bool) -> None:
    service = system["service"]
    settings = system["settings"]
    attachment = _attach(system)
    actor = service.authenticate(attachment["context_token"])
    # An unrelated unresolved operation is evidence only. Never execute it.
    effect = EffectCheckInput(
        principal_id=system["worker"]["id"],
        kind="local",
        target="local:recovery",
        action="run",
        argv_digest=effect_argv_digest(("/usr/bin/true",)),
        workdir_digest=effect_workdir_digest(settings.state_dir),
    )
    operation = service.start_effect(system["worker"], effect)
    assert EffectExecutor(service).recover_incomplete(system["cao"]) == 1
    assert service.check_effect(effect)["decision"] == "verify_remote"
    work, _ = _worker_boundary(system, attachment)
    delivery = _boundary_delivery(system, work["id"])
    message = delivery["message_id"]
    assert delivery["state"] == "queued"
    print(mode, message, "created queued")
    dispatcher = Dispatcher(service, settings)
    claimed = dispatcher._claim_delivery()
    assert claimed and claimed["message_id"] == message
    [boundary] = service.get_work(work["id"])["open_boundaries"]
    attempt = work["current_attempt"]
    if recovery:
        # A prior unfinished native turn creates the second kind of incoming notice.
        service.acknowledge(actor, AckInput(message_ids=[message]))
        assert (
            service.reconcile_incomplete_cao_provider_turn(
                message_id=message,
                attachment_id=attachment["id"],
                delivery_generation=delivery["generation"],
                **_terminal_cao_proof(attachment, delivery),
            )
            == "scheduled"
        )
        delivery = service.db.fetchone(
            "SELECT * FROM message_deliveries WHERE recipient_attachment_id=? AND state='queued'",
            (attachment["id"],),
        )
        message = delivery["message_id"]
        claimed = dispatcher._claim_delivery()
        assert claimed and claimed["message_id"] == message
    server = MCPServer(service)
    [item] = server.call_tool(actor, "cao_get_inbox", {"message_id": message})["items"]
    assert item["id"] == message
    short = render_message(service.get_inbox(actor, message_id=message)["items"][0])
    assert f'cao_get_inbox(message_id="{message}")' in short
    instructions = item["processing_instructions"]
    print(mode, "recovery" if recovery else "report", short, sep="\n")
    if mode == "maintenance":
        print(instructions)
    before = server.call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})
    assert before["open_boundaries"][0]["id"] == boundary["id"]
    assert before["current_attempt"]["id"] == attempt["id"]
    assert before["review_criteria"][0]["id"] == "task_1"
    assert "cao_review" in instructions and "cao_dispose_boundary" in instructions
    assert f"idempotency_key=maintenance:{message}" in instructions
    assert "cao_acquire_reasoner_turn" in instructions and "lease_seconds" in instructions
    assert "include_acknowledged=true" in instructions and "before expiry" in instructions
    assert "ACK alone" in instructions and "unhandled" in instructions
    server.call_tool(actor, "cao_ack", {"message_ids": [message]})
    assert (
        service.db.fetchone("SELECT state FROM message_deliveries WHERE message_id=?", (message,))[
            "state"
        ]
        == "acknowledged"
    )
    args = dict(
        boundary_id=boundary["id"],
        expected_generation=work["generation"],
        lease_seconds=900,
        idempotency_key=f"maintenance:{message}",
    )
    print(mode, message, "received ACK", boundary["id"])
    if mode != "ack_only":
        turn = server.call_tool(
            actor, "cao_acquire_reasoner_turn", dict(work_item_id=work["id"], **args)
        )
        print(mode, "leased", turn["id"])
    leases = service.db.fetchall(
        "SELECT lease_expires_at FROM reasoner_turns WHERE boundary_id=? AND state='leased'",
        (boundary["id"],),
    )
    assert [r["lease_expires_at"] for r in leases] == (
        [] if mode == "ack_only" else [turn["lease_expires_at"]]
    )
    print(
        "pending",
        work["id"],
        work["generation"],
        attempt["id"],
        boundary["id"],
        "expiry",
        [r["lease_expires_at"] for r in leases],
    )
    assert not service.db.fetchall(
        "SELECT id FROM boundary_dispositions WHERE boundary_id=?", (boundary["id"],)
    )
    proof = dict(
        message_id=message,
        attachment_id=attachment["id"],
        delivery_generation=delivery["generation"],
        **_terminal_cao_proof(attachment, delivery),
    )
    if recovery:
        proof["native_turn_id"] = "second-native-turn"
        proof.update(started_at=102, completed_at=103)
    pre = service.reconcile_incomplete_cao_provider_turn(**proof)
    assert pre == ("scheduled" if mode == "ack_only" else "not_required")
    print(mode, "completed native turn proof before cut", pre)
    _upgrade(service)
    if mode == "expired":
        service.db.execute(
            "UPDATE reasoner_turns SET lease_expires_at=? WHERE id=?", (utc_after(-30), turn["id"])
        )
    restarted = ControlPlane(Database(settings), settings)
    assert restarted.recover_expired_reasoner_turns() == 0
    assert restarted.reconcile_incomplete_cao_provider_turn(**proof) == "not_required"
    print(mode, "catalog stale, DB reopened, recovery parked")
    fresh = _reconnect(restarted, attachment)
    assert fresh["id"] == attachment["id"]
    actor = restarted.authenticate(fresh["context_token"])
    assert restarted.recover_expired_reasoner_turns() == int(mode == "expired")
    assert restarted.recover_expired_reasoner_turns() == 0
    result = restarted.reconcile_incomplete_cao_provider_turn(**proof)
    assert result == "not_required"
    assert restarted.reconcile_incomplete_cao_provider_turn(**proof) == "not_required"
    assert restarted.reconcile_cao_supervision_obligations() == 0

    def notices():
        return restarted.db.fetchall(
            """SELECT m.id,d.state,json_extract(m.payload_json,'$.action') AS action
               FROM messages m JOIN message_deliveries d ON d.message_id=m.id
               WHERE m.work_item_id=? AND json_extract(m.payload_json,'$.boundary_id')=?
               ORDER BY m.sequence""",
            (work["id"], boundary["id"]),
        )

    rows = notices()
    print(mode, "reconnected", [dict(row) for row in rows])
    if recovery:
        assert rows[0]["state"] == "dead"
        assert rows[1]["action"] == "recover_incomplete_reasoner_turn"
        assert len(rows) == 2
        rows = rows[1:]
        if mode != "maintenance":
            [hold] = restarted.db.fetchall(
                "SELECT kind,reason FROM boundary_dispositions WHERE boundary_id=?",
                (boundary["id"],),
            )
            assert hold["kind"] == "wait_system"
            assert restarted.check_effect(effect)["decision"] == "verify_remote"
            print(mode, "second interruption", dict(hold))
            return
    assert rows[0]["id"] == message
    if mode != "maintenance":
        assert [r["state"] for r in rows] == ["dead", "queued"]
        assert (
            rows[1]["action"]
            == f"recover_{'expired' if mode == 'expired' else 'incomplete'}_reasoner_turn"
        )
        message = rows[1]["id"]
        args["idempotency_key"] = f"recovered:{message}"
    else:
        assert [r["state"] for r in rows] == ["acknowledged"]
    server = MCPServer(restarted)
    [same] = server.call_tool(
        actor, "cao_get_inbox", {"message_id": message, "include_acknowledged": True}
    )["items"]
    assert f"maintenance:{message}" in same["processing_instructions"]
    assert same["id"] == message
    if mode != "maintenance":
        restarted.acknowledge(actor, AckInput(message_ids=[message]))
        print(mode, "recovery received via inbox", message)
    assert restarted.get_work(work["id"])["open_boundaries"] == [boundary]
    other = _reconnect(restarted, {**attachment, "native_thread_id": "other-conversation"})
    with pytest.raises(AuthorizationError):
        restarted.acquire_reasoner_turn(
            restarted.authenticate(other["context_token"]), work["id"], **args
        )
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
    resumed = server.call_tool(
        actor, "cao_acquire_reasoner_turn", dict(work_item_id=work["id"], **args)
    )
    assert resumed["generation"] == work["generation"]
    assert resumed["goal_version"] == work["goal_version"]
    for field in ("goal_packet_digest", "task_packet_digest"):
        assert resumed[field] == attempt[field]
    assert resumed["lease_expires_at"] > utc_after(0)
    if mode == "maintenance":
        assert resumed == turn
    elif mode == "expired":
        assert resumed["id"] != turn["id"]
    server.call_tool(
        actor,
        "cao_review",
        dict(
            attempt_id=attempt["id"],
            verdict="ok",
            summary="Original completion evidence received",
            idempotency_key=f"review:{message}",
            criterion_assessments=[
                dict(
                    criterion_id="task_1",
                    verdict="met",
                    evidence="One durable completion boundary received",
                )
            ],
        ),
    )
    request = dict(
        work_item_id=work["id"],
        boundary_id=boundary["id"],
        turn_id=resumed["id"],
        lease_token=resumed["lease_token"],
        expected_generation=work["generation"],
        kind="accept",
        reason="Verified original report",
    )
    decision = server.call_tool(actor, "cao_dispose_boundary", request)
    assert decision["id"] == server.call_tool(actor, "cao_dispose_boundary", request)["id"]
    server.call_tool(
        actor,
        "cao_mark_handled",
        {"message_id": message, "evidence": "Original decision committed"},
    )
    assert restarted.reconcile_incomplete_cao_provider_turn(**proof) == "not_required"
    assert [r["state"] for r in notices()[int(recovery) :]] == (
        ["handled"] if mode == "maintenance" else ["dead", "handled"]
    )
    [saved] = restarted.db.fetchall(
        "SELECT kind,reasoner_turn_id FROM boundary_dispositions WHERE boundary_id=?",
        (boundary["id"],),
    )
    assert saved["kind"] == "accept" and saved["reasoner_turn_id"] == resumed["id"]
    assert restarted.get_effect_operation(operation["id"])["status"] == "unknown"
    assert restarted.check_effect(effect)["decision"] == "verify_remote"
    final = restarted.get_work(work["id"])
    [review] = final["reviews"]
    assert review["verdict"] == "ok" and review["attempt_id"] == attempt["id"]
    assert final["state"] == "waiting_user" and not final["open_boundaries"]
    print("saved", review["id"], decision["id"], attempt["id"], resumed["lease_expires_at"])
    print(
        mode, "foreign denied, unknown preserved, replay checked, review OK, accept -> waiting_user"
    )
    print(mode, message, resumed["id"], "same packet, one disposition, handled")
