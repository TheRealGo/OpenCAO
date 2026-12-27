from __future__ import annotations

import json

import pytest
from conftest import attach_cao_session_with_peer, current_cao_session_attachment
from test_cao_session_wake import _attach, _boundary_delivery, _worker_boundary
from test_managed_worker_command_admission import (
    _attached,
    _enroll_current_runtime,
    _instruct,
    _new_thread,
    _thread_route,
)

from cao_control_plane.database import Database
from cao_control_plane.errors import ConflictError
from cao_control_plane.models import BoundaryDispositionInput, CloseCAOConversationInput
from cao_control_plane.runtime import Dispatcher
from cao_control_plane.service import ControlPlane


@pytest.mark.parametrize("replace_route", [False, True])
@pytest.mark.parametrize("route_state", ["busy", "waiting"])
def test_controlled_stop_releases_desktop_wake_but_preserves_unknown_receipt(system, replace_route, route_state):
    service = system["service"]
    attachment = _attach(system, thread_id="restart-desktop-wake")
    actor = service.authenticate(attachment["context_token"])
    work, _ = _worker_boundary(system, attachment)
    wake = _boundary_delivery(system, work["id"])
    runtime = attachment["runtime_session_id"]
    ticket = service.issue_cao_runtime_launch_ticket(runtime)
    service.db.execute(
        "UPDATE message_deliveries SET state='dispatched',owner_token='former-dispatcher',"
        "lease_until='2001-01-01T00:00:00Z' WHERE message_id=? AND recipient_id=?",
        (wake["message_id"], actor["id"]),
    )
    service.db.execute("UPDATE runtime_sessions SET state=? WHERE id=?", (route_state, runtime))

    def delivery():
        return dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=? AND recipient_id=?",
                                        (wake["message_id"], actor["id"])))

    before = delivery()
    close = CloseCAOConversationInput(idempotency_key="close-restarted-desktop-wake")
    with pytest.raises(ConflictError, match="conversation close is blocked"):
        service.close_cao_conversation(actor, close)
    # A live autonomous CAO capability is independent of the Desktop queue.
    service._retire_worker_connections_after_shared_stop(restart_plan_digest="a" * 64)
    assert service.db.fetchone("SELECT state FROM runtime_sessions WHERE id=?", (runtime,))["state"] == route_state
    service.revoke_cao_runtime_launch_ticket(ticket["ticket_id"])
    # The Desktop queue handoff reserves this route without a runtime ticket.
    service.db.execute("UPDATE runtime_sessions SET state=? WHERE id=?", (route_state, runtime))
    service._retire_worker_connections_after_shared_stop(restart_plan_digest="b" * 64)
    assert service.db.fetchone("SELECT state FROM runtime_sessions WHERE id=?", (runtime,))["state"] == "stopped"
    if replace_route:
        assert service.reconcile_cao_wake_routes() == 1
        assert service.db.fetchone("SELECT runtime_session_id FROM cao_session_attachments WHERE id=?",
                                   (attachment["id"],))["runtime_session_id"] != runtime
    assert service.close_cao_conversation(actor, close)["managed_workers_stopped"] == 0
    assert delivery() == before


def test_controlled_stop_retires_busy_connection_without_replaying_closed_work(system, tmp_path):
    service = system["service"]
    actor = _attached(service, suffix="restart")
    thread = _new_thread(service, actor, tmp_path, suffix="restart")
    assigned = _instruct(service, actor, thread, suffix="restart-old")
    old_work = assigned["task"]["work_item_id"]
    old_attempt = service.get_work(old_work)["current_attempt"]["id"]
    _, runtime = _enroll_current_runtime(service, thread, attempt_id=old_attempt)
    old_delivery = service.db.fetchone(
        "SELECT d.* FROM message_deliveries d JOIN messages m ON m.id=d.message_id "
        "WHERE m.attempt_id=? AND m.kind='assignment'", (old_attempt,),
    )
    # Model a submitted input when its owning conversation closes. Its effect
    # remains unknown even after the controlled restart fences transport.
    service.db.execute(
        "UPDATE message_deliveries SET state='acknowledged',owner_token='',"
        "acknowledged_at='2026-01-01T00:00:00Z' "
        "WHERE message_id=?", (old_delivery["message_id"],),
    )
    service.db.execute(
        "UPDATE runtime_sessions SET state='busy',lease_expires_at='2999-01-01T00:00:00Z' WHERE id=?",
        (runtime,),
    )
    service.close_cao_conversation(actor, CloseCAOConversationInput(idempotency_key="close-before-restart"))
    source = service.db.fetchone("SELECT project_digest FROM cao_session_attachments WHERE id=?",
                                (actor["_cao_attachment_id"],))

    def successor(name):
        attachment = attach_cao_session_with_peer(service, current_cao_session_attachment(
            native_thread_id=name, project_digest=source["project_digest"],
        ))
        return service.authenticate(attachment["context_token"])

    next_actor = successor("restart-before-fence")
    pending = _instruct(service, next_actor, thread, suffix="restart-pending")
    dispatcher = Dispatcher(service, system["settings"])
    assert dispatcher._claim_delivery() is None  # The pre-fix, future busy lease.
    service.close_cao_conversation(next_actor, CloseCAOConversationInput(idempotency_key="close-pending"))
    old_snapshot = dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?",
                                          (old_delivery["message_id"],)))
    assert service._retire_worker_connections_after_shared_stop(restart_plan_digest="a" * 64) >= 1
    assert service._retire_worker_connections_after_shared_stop(restart_plan_digest="a" * 64) == 0
    assert dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?",
                                   (old_delivery["message_id"],))) == old_snapshot
    assert service.get_work(old_work)["state"] == "canceled"
    assert service.get_work(pending["task"]["work_item_id"])["state"] == "canceled"
    assert service.db.fetchone("SELECT state FROM runtime_sessions WHERE id=?", (runtime,))["state"] == "failed"
    assert not service.db.fetchone(
        "SELECT id FROM runtime_credentials WHERE enrollment_id=? AND state='active'",
        (_thread_route(service, thread)["enrollment_id"],),
    )
    final_actor = successor("restart-after-fence")
    final = _instruct(service, final_actor, thread, suffix="restart-after")
    route = _thread_route(service, thread)
    assert route["runtime_session_id"] != runtime
    assert route["thread_generation"] == 1
    assert service.get_work(final["task"]["work_item_id"])["worker_purpose"]["version"] == 1
    delivery = dispatcher._claim_delivery()
    assert delivery is not None and delivery["runtime_session_id"] == route["runtime_session_id"]
    event = service.db.fetchone("SELECT data_json FROM events WHERE event_type=? AND aggregate_id=?",
                               ("runtime.connection_retired_for_restart", runtime))
    assert json.loads(event["data_json"]) == {"restart_plan_digest": "a" * 64}


def test_restart_retirement_leaves_unmanaged_connections_unchanged(system):
    service = system["service"]
    runtime = system["runtime"]["id"]
    service.db.execute("UPDATE worker_enrollments SET managed=0 WHERE runtime_session_id=?", (runtime,))
    before = dict(service.db.fetchone("SELECT * FROM runtime_sessions WHERE id=?", (runtime,)))
    service._retire_worker_connections_after_shared_stop(restart_plan_digest="b" * 64)
    assert dict(service.db.fetchone("SELECT * FROM runtime_sessions WHERE id=?", (runtime,))) == before


def test_restart_preserves_submitted_unknown_delivery_and_opens_existing_recovery(system, tmp_path):
    service = system["service"]
    actor = _attached(service, suffix="unknown-restart")
    thread = _new_thread(service, actor, tmp_path, suffix="unknown-restart")
    assigned = _instruct(service, actor, thread, suffix="unknown-restart")
    work_id = assigned["task"]["work_item_id"]
    attempt = service.get_work(work_id)["current_attempt"]["id"]
    _, runtime = _enroll_current_runtime(service, thread, attempt_id=attempt)
    service.db.execute(
        "UPDATE message_deliveries SET state='dispatched',owner_token='prior-coordinator' "
        "WHERE message_id IN (SELECT id FROM messages WHERE attempt_id=? AND kind='assignment')",
        (attempt,),
    )
    service.db.execute("UPDATE runtime_sessions SET state='busy' WHERE id=?", (runtime,))
    before = dict(service.db.fetchone(
        "SELECT d.* FROM message_deliveries d JOIN messages m ON m.id=d.message_id "
        "WHERE m.attempt_id=? AND m.kind='assignment'", (attempt,),
    ))
    service._retire_worker_connections_after_shared_stop(restart_plan_digest="c" * 64)
    assert dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?",
                                   (before["message_id"],))) == before
    work = service.get_work(work_id)
    assert work["open_boundaries"]
    assert work["state"] not in {"completed", "canceled"}
    assert service.db.fetchone("SELECT state FROM managed_worker_threads WHERE id=?", (thread,))["state"] == "active"


@pytest.mark.parametrize("hold", ["none", "legacy", "new"])
def test_restart_recovers_only_the_untouched_assignment_on_the_same_native_worker(system, tmp_path, monkeypatch, hold):
    service = system["service"]
    actor = _attached(service, suffix="restart-queued")
    thread = _new_thread(service, actor, tmp_path, suffix="restart-queued")
    first = _instruct(service, actor, thread, suffix="source")["task"]["work_item_id"]
    source = service.get_work(first)["current_attempt"]["id"]
    _, runtime = _enroll_current_runtime(service, thread, attempt_id=source)
    service.db.execute("UPDATE runtime_sessions SET native_session_id='fixture-native' WHERE id=?", (runtime,))
    service.db.execute("UPDATE message_deliveries SET state='handled' WHERE message_id IN "
                       "(SELECT id FROM messages WHERE attempt_id=? AND kind='assignment')", (source,))
    followup = _instruct(service, actor, thread, suffix="followup")["task"]["work_item_id"]
    service.cancel_work(actor, first, "The saved unit ends this task.", "stop-source")
    service._retire_worker_connections_after_shared_stop(restart_plan_digest="d" * 64)
    work = service.get_work(followup)
    attempt = work["current_attempt"]["id"]
    boundary = work["open_boundaries"][0]

    def decide(work, boundary, kind):
        turn = service.acquire_reasoner_turn(actor, followup, boundary_id=boundary["id"],
            expected_generation=work["generation"], idempotency_key=f"decide-{kind}")
        return service.dispose_boundary(actor, boundary["id"], BoundaryDispositionInput(
            turn_id=turn["id"], lease_token=turn["lease_token"], kind=kind,
            expected_generation=work["generation"], expected_purpose_version=1,
            reason="Resolve the retained checkpoint.", instruction="Read the saved result.",
            resume_condition="The exact transport is available." if kind == "wait_system" else ""))

    if hold == "new":
        assert decide(work, boundary, "wait_system")["kind"] == "wait_system"
        assert service.reconcile_cao_supervision_obligations() == 0
        assert service.get_work(followup)["system_recovery"]["boundary_id"] == boundary["id"]
        return
    if hold == "legacy":
        # Persist the same hold as an older release that lacked attempt-scoped proof.
        with monkeypatch.context() as patch:
            for module in ("database", "service"):
                patch.setattr(f"cao_control_plane.{module}._retired_queued_assignment_is_proven",
                              lambda connection, attempt_id: False)
            assert decide(work, boundary, "wait_system")["kind"] == "wait_system"
        assert service.reconcile_cao_supervision_obligations() == 1
        assert service.reconcile_cao_supervision_obligations() == 0
        work = service.get_work(followup)
        boundary = work["open_boundaries"][0]
    evidence = work["current_attempt"]["assignment_delivery"]
    assert evidence["safe_to_redeliver"] and evidence["assignment_delivery_boundary"] == "not_submitted"
    assert boundary["recovery_action"] == "dispose_continue_or_correct"
    assert decide(work, boundary, "continue")["kind"] == "continue"
    resumed = service.get_work(followup)["current_attempt"]
    assert resumed["id"] != attempt
    assert resumed["goal_packet_digest"] == work["current_attempt"]["goal_packet_digest"]
    assert resumed["goal_version"] == work["goal_version"]
    assert resumed["runtime_session_id"] != runtime
    native = service.db.fetchone("SELECT native_session_id FROM runtime_sessions WHERE id=?", (resumed["runtime_session_id"],))
    assert native["native_session_id"] == "fixture-native"
    assert resumed["assignment_delivery"]["state"] == "queued"
    assert service.db.fetchone("SELECT d.state FROM message_deliveries d JOIN messages m ON m.id=d.message_id "
                               "WHERE m.kind='assignment' AND m.attempt_id=?", (attempt,))["state"] == "dead"
    assert service.get_work(first)["state"] == "canceled"


@pytest.mark.parametrize("evidence", ["prior_claim", "launch_ticket", "provider_started", "transport_receipt"])
def test_restart_keeps_ambiguous_assignment_in_reconciliation(system, tmp_path, evidence):
    service = system["service"]
    actor = _attached(service, suffix="uncertain-queue")
    thread = _new_thread(service, actor, tmp_path, suffix="uncertain-queue")
    _, runtime = _enroll_current_runtime(service, thread)
    work = _instruct(service, actor, thread, suffix="retained-input")["task"]["work_item_id"]
    attempt = service.get_work(work)["current_attempt"]["id"]
    message = service.db.fetchone("SELECT id FROM messages WHERE kind='assignment' AND attempt_id=?", (attempt,))["id"]
    service.db.execute("UPDATE runtime_sessions SET native_session_id='fixture-native' WHERE id=?", (runtime,))
    if evidence == "prior_claim":
        service.db.execute("UPDATE message_deliveries SET attempts=1 WHERE message_id=?", (message,))
    elif evidence == "launch_ticket":
        service.issue_runtime_launch_ticket(runtime, attempt_id=attempt)
    elif evidence == "provider_started":
        with service.db.transaction() as connection:
            service._event(connection, "attempt.provider_turn_started", "attempt", attempt, "", {}, causation_id=message)
    else:
        service.db.execute("UPDATE runtime_sessions SET metadata_json=json_set(metadata_json,'$.last_dispatch_message_id',?) "
                           "WHERE id=?", (message, runtime))
    service._retire_worker_connections_after_shared_stop(restart_plan_digest="d" * 64)
    current = service.get_work(work)
    assert current["open_boundaries"][0]["recovery_action"] == "system_reconciliation"
    assert not current["current_attempt"]["assignment_delivery"]["safe_to_redeliver"]
    assert current["current_attempt"]["id"] == attempt


@pytest.mark.parametrize("source_state", ["handled", "dispatched"])
@pytest.mark.parametrize("termination", ["restart", "rate_limit", "legacy_dead", "legacy_single"])
def test_retirement_parks_each_followup_behind_a_submitted_work(
    system, tmp_path, monkeypatch, source_state, termination,
):
    service = system["service"]
    actor = _attached(service, suffix="restart-siblings")
    thread = _new_thread(service, actor, tmp_path, suffix="restart-siblings")
    first = _instruct(service, actor, thread, suffix="started")["task"]["work_item_id"]
    source = service.get_work(first)["current_attempt"]["id"]
    _, runtime = _enroll_current_runtime(service, thread, attempt_id=source)
    service.db.execute("UPDATE runtime_sessions SET native_session_id='fixture-native' WHERE id=?", (runtime,))
    service.db.execute("UPDATE message_deliveries SET state=? WHERE message_id IN "
                       "(SELECT id FROM messages WHERE kind='assignment' AND attempt_id=?)", (source_state, source))
    names = ("second",) if termination == "legacy_single" else ("second", "third")
    followups = [_instruct(service, actor, thread, suffix=name)["task"]["work_item_id"] for name in names]
    legacy = termination in {"legacy_dead", "legacy_single"}

    def assignment(work_id):
        return dict(service.db.fetchone(
            "SELECT d.* FROM message_deliveries d JOIN messages m ON m.id=d.message_id "
            "WHERE m.work_item_id=? AND m.kind='assignment'", (work_id,),
        ))

    deliveries = {work_id: assignment(work_id) for work_id in [first, *followups]}
    if termination == "restart":
        service._retire_worker_connections_after_shared_stop(restart_plan_digest="e" * 64)
    else:
        with monkeypatch.context() as patch:
            if legacy:
                patch.setattr("cao_control_plane.service._retired_queued_assignment_is_proven", lambda *_: False)
            failure = service.fail_runtime_enrollment_and_recover_provider_rate_limit(
                runtime, delivery=deliveries[first],
            )
        assert failure and failure["work_item_id"] == first
        deliveries[first] = assignment(first)
        assert deliveries[first]["last_error"] == "runtime_provider_rate_limited"
        if legacy:
            for work_id in followups:
                service.db.execute(
                    "UPDATE message_deliveries SET state='dead',attempts=5,last_error='runtime_unavailable' "
                    "WHERE message_id=?", (deliveries[work_id]["message_id"],),
                )
                deliveries[work_id] = assignment(work_id)
            service._retire_worker_connections_after_shared_stop(restart_plan_digest="e" * 64)
    for work_id in followups:
        current = service.get_work(work_id)
        assert current["state"] == "waiting_supervisor"
        assert len(current["open_boundaries"]) == 1
        # The interrupted sibling still owns its own unresolved input.
        assert not current["current_attempt"]["assignment_delivery"]["safe_to_redeliver"]
        assert assignment(work_id) == deliveries[work_id]
    recovered_source = service.get_work(first)
    assert len(recovered_source["open_boundaries"]) == 1
    assert not recovered_source["current_attempt"]["assignment_delivery"]["safe_to_redeliver"]
    assert assignment(first) == deliveries[first]
    service = ControlPlane(Database(system["settings"]), system["settings"])
    if termination != "rate_limit":
        assert service._retire_worker_connections_after_shared_stop(restart_plan_digest="e" * 64) == 0
    service.db.execute("UPDATE message_deliveries SET next_attempt_at='2999-01-01T00:00:00Z' "
                       "WHERE message_id IN (SELECT id FROM messages WHERE kind<>'assignment')")
    dispatcher = Dispatcher(service, system["settings"])
    assert dispatcher._claim_delivery() is None

    if legacy:
        for work_id in followups:
            [held] = service.get_work(work_id)["open_boundaries"]
            assert held["recovery_action"] == "system_reconciliation"
            assert assignment(work_id) == deliveries[work_id]
        return

    # Once the supervisor closes the source and an obsolete followup, the
    # surviving sealed Work remains eligible through the ordinary recovery path.
    service.cancel_work(actor, first, "Finish the interrupted sample.", "stop-first")
    service.cancel_work(actor, followups[1], "Superseded sample.", "stop-third")
    current = service.get_work(followups[0])
    boundary = current["open_boundaries"][0]
    turn = service.acquire_reasoner_turn(actor, followups[0], boundary_id=boundary["id"],
        expected_generation=current["generation"], idempotency_key="recover-remaining")
    current = service.get_work(followups[0])
    assert current["open_boundaries"][0]["recovery_action"] == "dispose_continue_or_correct"
    assert current["current_attempt"]["assignment_delivery"]["safe_to_redeliver"]
    service.dispose_boundary(actor, boundary["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], kind="continue",
        expected_generation=current["generation"], expected_purpose_version=1,
        reason="Resume the remaining sample.", instruction="Read the sample once.",
    ))
    assert service.get_work(followups[0])["current_attempt"]["id"] != current["current_attempt"]["id"]
