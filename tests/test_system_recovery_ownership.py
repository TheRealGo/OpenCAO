from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import pytest
from test_supervision_continuity import _blocked_command
from test_worker_dispatch_recovery import _capture
from test_worker_output_delivery import _begin_successor_capture, _event, _terminal
from test_worker_thread_lifecycle_core import (
    _attached,
    _connect_seeded_managed_runtime,
    _prepare_runtime_recovery,
    _seed_managed_thread,
    _seeded_managed_work_assignment,
)

from cao_control_plane.database import SCHEMA_VERSION, Database
from cao_control_plane.errors import AuthorizationError, ConflictError, StaleGenerationError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import (
    BoundaryDispositionInput,
    BoundaryInput,
    CloseCAOConversationInput,
    ReportInput,
    RuntimeHeartbeat,
)
from cao_control_plane.projection import verify_projection
from cao_control_plane.runtime import Dispatcher
from cao_control_plane.runtime_recovery import (
    RuntimeRecoveryObservation,
    pending_runtime_recovery_holds,
    record_runtime_recovery_observation,
)
from cao_control_plane.service import WORKER_MCP_REQUIRED_TOOLS, ControlPlane


@pytest.mark.parametrize("captured", [False, True], ids=["worker-report", "provider-output"])
def test_fresh_worker_result_identifies_live_capacity_holds_in_exact_inbox(system, captured):
    service = system["service"]
    actor = _attached(system)
    scope = "a" * 64

    def set_scope(ids, value):
        service.db.execute("UPDATE managed_worker_specs SET provider_scope_digest=? WHERE id=?",
                           (value, ids["spec_id"]))

    def start_reporting_worker(ordinal, owner=actor):
        ids = _seed_managed_thread(system, owner, ordinal=ordinal)
        set_scope(ids, scope)
        worker = _connect_seeded_managed_runtime(service, ids)
        work = service.assign_work(owner, _seeded_managed_work_assignment(
            ids, title="Independent result", objective="Return the measured value.",
            acceptance=["A measured value is reported."], idempotency_key=f"result-{ordinal}",
        ))
        return ids, worker, work

    def report(result):
        _, worker, work = result
        attempt = work["current_attempt"]
        service.report(worker, attempt["id"], ReportInput(
            kind="completion_claim", summary="The measured value is 15.",
            expected_generation=work["generation"], expected_goal_version=work["goal_version"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"], idempotency_key="measured",
        ))
        return service.db.fetchone("SELECT id FROM messages WHERE attempt_id=? AND kind='completion_claim'",
                                   (attempt["id"],))["id"]

    def hold(ordinal, provider_scope=scope, reason="runtime_provider_rate_limited", owner=actor):
        ids, work, boundary, request = _prepare_runtime_recovery(
            system, owner, ordinal=ordinal, reason=reason, unsafe_kind="native",
        )
        set_scope(ids, provider_scope)
        wait_request = BoundaryDispositionInput(
            turn_id=request.turn_id, lease_token=request.lease_token,
            expected_generation=work["generation"], expected_purpose_version=1,
            kind="wait_system", reason="The original delivery is unsettled.",
            resume_condition="An independent operation returns in this provider scope.",
        )
        service.dispose_boundary(owner, boundary["id"], wait_request)
        return work["id"]

    def lookup(message_id):
        [notice] = MCPServer(service).call_tool(actor, "cao_get_inbox", {"message_id": message_id})["items"]
        return notice["processing_instructions"]

    in_flight = start_reporting_worker(820)
    first = hold(821)
    second = hold(822)
    other_scope = hold(823, "b" * 64)
    other_reason = hold(824, reason="runtime_unavailable")
    other_owner = hold(827, owner=_attached(system, suffix="b"))
    delayed_report = report(in_flight)
    assert first not in lookup(delayed_report)

    fresh = start_reporting_worker(825)
    if captured:
        ids, _, work = fresh
        attempt = work["current_attempt"]["id"]
        assignment = service.db.fetchone(
            "SELECT id FROM messages WHERE attempt_id=? AND kind='assignment'", (attempt,),
        )
        binding = _begin_successor_capture(
            service, {"runtime_id": ids["runtime_id"], "attempt_id": attempt}, assignment["id"],
        )
        service.observe_worker_output(**binding, event=_event(text="The measured value is 15."))
        notice = _terminal(service, binding)["notification_message_id"]
    else:
        notice = report(fresh)
    before = service.db.fetchone("SELECT MAX(sequence) FROM events")[0]
    instructions = lookup(notice)
    assert first in instructions and second in instructions
    assert all(excluded not in instructions for excluded in (other_scope, other_reason, other_owner))
    assert instructions == lookup(notice)
    assert service.db.fetchone("SELECT MAX(sequence) FROM events")[0] == before
    assert service.get_work(first)["system_recovery"]["owner"] == "cao"

    # A later provider refusal invalidates this old result, even on a new exact lookup.
    hold(826)
    assert first not in lookup(notice)

    from test_purpose_continuation import _same_project_conversation

    from cao_control_plane.purpose_continuation import handoff_observations

    successor = _same_project_conversation(service, actor)
    unrelated = _same_project_conversation(service, actor, suffix="unrelated-capacity")
    first_thread = service.get_work(first)["managed_worker_thread_id"]

    def available(owner):
        return {w["worker_thread_id"]: w["purpose_supervision"]["inherited_capacity_available"]
                for w in service.list_managed_workers(owner)
                if "inherited_capacity_available" in w["purpose_supervision"]}

    service.close_cao_conversation(actor, CloseCAOConversationInput(idempotency_key="capacity-close"))
    handoff_observations(service, system["cao"], actor["_cao_attachment_id"], successor["_cao_attachment_id"])
    assert not available(successor)
    fresh_notice = report(start_reporting_worker(828, owner=successor))
    [received] = MCPServer(service).call_tool(successor, "cao_get_inbox", {"message_id": fresh_notice})["items"]
    assert first_thread in received["processing_instructions"] and first not in received["processing_instructions"]
    inherited = available(successor)
    assert inherited[first_thread]["evidence"] == "worker_result"
    assert service.get_work(second)["managed_worker_thread_id"] in inherited
    assert all(service.get_work(w)["managed_worker_thread_id"] not in inherited for w in (other_reason, other_scope, other_owner))
    assert not available(unrelated)
    assert service.get_work(first)["state"] == "canceled"
    hold(829, owner=successor)
    assert not available(successor)


@pytest.mark.parametrize("announced_reset", [False, True], ids=["existing-hold", "provider-announced-reset"])
async def test_claude_capacity_hold_wakes_without_other_worker_input(system, tmp_path, monkeypatch, announced_reset):
    service, actor = system["service"], _attached(system)
    scope = "a" * 64
    receipt_ids = []
    for ordinal in (830, 831):
        ids, work, boundary, turn = _prepare_runtime_recovery(
            system, actor, ordinal=ordinal, reason="runtime_provider_rate_limited", unsafe_kind="native",
        )
        service.db.execute("UPDATE managed_worker_specs SET adapter='claude',effective_model='opus',"
                           "provider_scope_digest=? WHERE id=?", (scope, ids["spec_id"]))
        service.db.execute("UPDATE runtime_sessions SET adapter='claude' WHERE id=?", (ids["runtime_id"],))
        service.dispose_boundary(actor, boundary["id"], BoundaryDispositionInput(
            turn_id=turn.turn_id, lease_token=turn.lease_token, expected_generation=work["generation"],
            expected_purpose_version=1, kind="wait_system", reason="The provider rejected the operation.",
            resume_condition="Capacity is verified independently.",
        ))
        receipt_ids.append(service.db.fetchone("SELECT id FROM messages WHERE work_item_id=? AND kind='assignment'",
                                               (work["id"],))[0])

    def receipts():
        return [dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (mid,)))
                for mid in receipt_ids]

    def inbox_wakes():
        return service.db.fetchall("SELECT id FROM messages WHERE json_extract(payload_json,'$.provider_capacity') "
                                   "= 'runtime_provider_capacity_available'")

    before = receipts()
    response = tmp_path / "response"
    calls = tmp_path / "calls"
    reset = int(time.time()) + 45
    def set_response(frames):
        response.write_text("\n".join(json.dumps(dict(f, session_id="fresh")) for f in frames) + "\n")

    set_response([{"type": "rate_limit_event", "rate_limit_info": {"status": "rejected", "resetsAt": reset}},
                  {"type": "result", "subtype": "success", "is_error": True, "api_error_status": 429}])
    script = """import pathlib,sys
args=sys.argv[3:]
assert '--safe-mode' in args and '--no-session-persistence' in args and '--strict-mcp-config' in args
assert args[args.index('--tools')+1]=='' and args[args.index('--model')+1]=='opus'
assert '--resume' not in args and '--mcp-config' not in args and 'Recover only' not in ' '.join(args)
with pathlib.Path(sys.argv[2]).open('a') as log: print(pathlib.Path.cwd(), file=log)
print(pathlib.Path(sys.argv[1]).read_text(),end='')
"""
    monkeypatch.setattr("cao_control_plane.runtime._default_claude_command",
                        lambda: [sys.executable, "-c", script, str(response), str(calls)])
    if announced_reset:
        with service.db.transaction() as connection:
            for mid in receipt_ids:
                service._event(connection, "runtime.provider_rate_limit_delivery_fenced", "message", mid, "",
                               {"failure_code": "runtime_provider_rate_limited", "provider_reset_at": reset})
    def call_count():
        return len(calls.read_text().splitlines()) if calls.exists() else 0

    dispatcher = Dispatcher(service, system["settings"])
    initial = pending_runtime_recovery_holds(service)
    assert len(initial) == 2
    for item in initial:
        assert dispatcher._changed_probe("runtime", item, item["disposition_id"], item["native_session_id"])
    await dispatcher.reconcile_runtime_recovery_holds(initial)
    expected_initial = 0 if announced_reset else 1
    assert call_count() == expected_initial and not inbox_wakes()
    assert not pending_runtime_recovery_holds(service)
    for item in initial:
        status = MCPServer(service).call_tool(actor, "cao_get_work", {"work_item_id": item["work_item_id"]})
        assert status["system_recovery"]["watch_kind"] == "provider_capacity_reset"
        assert status["system_recovery"]["provider_reset_at"] == reset
    assert 0 < dispatcher._next_deadline_seconds() <= 46
    await Dispatcher(service, system["settings"]).reconcile_runtime_recovery_holds()
    assert call_count() == expected_initial

    monkeypatch.setattr("cao_control_plane.runtime_recovery.time", lambda: reset + 1)
    monkeypatch.setattr("cao_control_plane.runtime.time", lambda: reset + 1)
    due = pending_runtime_recovery_holds(service)
    assert len(due) == 2
    for item in due:
        assert dispatcher._changed_probe("runtime", item, item["disposition_id"], item["native_session_id"])
    set_response([{"type": "result", "subtype": "success", "is_error": False, "result": "CAO_CAPACITY_OK",
                   "usage": {"output_tokens": 5}}])
    await dispatcher.reconcile_runtime_recovery_holds(due)
    for mid, item in zip(inbox_wakes(), due, strict=True):
        [notice] = MCPServer(service).call_tool(actor, "cao_get_inbox", {"message_id": mid[0]})["items"]
        assert "inspect-first" in notice["processing_instructions"]
        assert service.get_work(item["work_item_id"])["system_recovery"]["diagnostic_code"] == (
            "runtime_provider_capacity_available")
    await Dispatcher(service, system["settings"]).reconcile_runtime_recovery_holds()
    assert len(inbox_wakes()) == 2 and call_count() == expected_initial + 1
    assert all(not Path(p).exists() for p in calls.read_text().splitlines())
    assert receipts() == before


async def _scheduled_reset(system, owner, ordinal, reset, *, queued_sibling=False):
    service = system["service"]
    ids, work, boundary, turn = _prepare_runtime_recovery(
        system, owner, ordinal=ordinal, reason="runtime_provider_rate_limited", unsafe_kind="native",
        queued_sibling=queued_sibling,
    )
    service.db.execute("UPDATE managed_worker_specs SET adapter='claude', effective_model='opus',"
                       "provider_scope_digest=? WHERE id=?", ("a"*64, ids["spec_id"]))
    service.db.execute("UPDATE runtime_sessions SET adapter='claude' WHERE id=?", (ids["runtime_id"],))
    service.dispose_boundary(owner, boundary["id"], BoundaryDispositionInput(
        turn_id=turn.turn_id, lease_token=turn.lease_token, expected_generation=work["generation"],
        expected_purpose_version=1, kind="wait_system", reason="The provider refused this input.",
        resume_condition="Check capacity independently at the announced reset.",
    ))
    message = service.db.fetchone("SELECT id FROM messages WHERE work_item_id=? AND kind='assignment'", (work["id"],))[0]
    with service.db.transaction() as conn:
        service._event(conn, "runtime.provider_rate_limit_delivery_fenced", "message", message, "",
                       {"failure_code": "runtime_provider_rate_limited", "provider_reset_at": reset})
    await Dispatcher(service, system["settings"]).reconcile_runtime_recovery_holds()
    return work, message


@pytest.mark.parametrize("queued_sibling", [False, True])
async def test_provider_reset_follows_only_the_formal_successor(system, tmp_path, monkeypatch, queued_sibling):
    from test_purpose_continuation import _same_project_conversation

    from cao_control_plane.purpose_continuation import handoff_observations

    service, owner = system["service"], _attached(system)
    reset = int(time.time()) + 600
    work, message = await _scheduled_reset(system, owner, 842, reset, queued_sibling=queued_sibling)

    def delivery():
        return dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (message,)))

    successor = _same_project_conversation(service, owner)
    unrelated = _same_project_conversation(service, owner, suffix="outside-capacity-handoff")
    service.close_cao_conversation(owner, CloseCAOConversationInput(idempotency_key="give-up-ownership"))
    before = delivery()

    def supervision(actor):
        return next(item["purpose_supervision"] for item in service.list_managed_workers(actor)
                    if item["worker_thread_id"] == work["managed_worker_thread_id"])

    assert "inherited_capacity_check" not in supervision(successor)
    handoff_observations(service, system["cao"], owner["_cao_attachment_id"], successor["_cao_attachment_id"])
    assert supervision(successor)["inherited_capacity_check"]["provider_reset_at"] == reset
    assert "inherited_capacity_check" not in supervision(unrelated)
    assert not pending_runtime_recovery_holds(service)

    monkeypatch.setattr("cao_control_plane.runtime_recovery.time", lambda: reset + 1)
    monkeypatch.setattr("cao_control_plane.runtime.time", lambda: reset + 1)
    [first] = pending_runtime_recovery_holds(service)
    next_owner = _same_project_conversation(service, owner, suffix="second-capacity-handoff")
    service.close_cao_conversation(successor, CloseCAOConversationInput(idempotency_key="second-turnover"))
    handoff_observations(service, system["cao"], successor["_cao_attachment_id"], next_owner["_cao_attachment_id"])
    assert not record_runtime_recovery_observation(service, first, RuntimeRecoveryObservation.capacity(
        "obsolete-recipient", "runtime_provider_capacity_available",
    ))
    [due] = pending_runtime_recovery_holds(service)
    assert due["successor_attachment_id"] == next_owner["_cao_attachment_id"]
    calls = tmp_path / "provider-calls"
    program = ("import json,pathlib,sys;assert '--no-session-persistence' in sys.argv and '--resume' not in sys.argv;"
               "pathlib.Path(sys.argv[1]).open('a').write('checked\\n');"
               "print(json.dumps(dict(type='result',session_id='fresh',subtype='success',is_error=False,"
               "result='CAO_CAPACITY_OK',usage={'output_tokens':4})))")
    monkeypatch.setattr("cao_control_plane.runtime._default_claude_command", lambda: [sys.executable, "-c", program, str(calls)])
    await Dispatcher(service, system["settings"]).reconcile_runtime_recovery_holds()
    await Dispatcher(service, system["settings"]).reconcile_runtime_recovery_holds()
    assert calls.read_text().splitlines() == ["checked"]
    [notice] = service.db.fetchall("SELECT m.id,m.work_item_id,m.attempt_id,d.recipient_attachment_id FROM messages m "
                                   "JOIN message_deliveries d ON d.message_id=m.id WHERE json_extract(m.payload_json,"
                                   "'$.provider_capacity')='runtime_provider_capacity_available'")
    assert not notice["work_item_id"] and not notice["attempt_id"] and notice["recipient_attachment_id"] == next_owner["_cao_attachment_id"]
    from cao_control_plane.projection import _delivery_violations

    with service.db.transaction() as connection:
        def misbound():
            violations = []
            _delivery_violations(connection, violations, "2099-01-01T00:00:00Z")
            return any(v.code == "delivery.attachment_binding_mismatch" and
                       any(notice["id"] in subject for subject in v.subject_ids) for v in violations)

        assert not misbound()
        connection.execute("SAVEPOINT wrong_target")
        # Simulate a misbound historical row only in this disposable database.
        connection.execute("DROP TRIGGER message_deliveries_attachment_immutable_update")
        connection.execute("UPDATE message_deliveries SET recipient_attachment_id=? WHERE message_id=?",
                           (unrelated["_cao_attachment_id"], notice["id"]))
        assert misbound()
        connection.execute("ROLLBACK TO wrong_target")
        connection.execute("RELEASE wrong_target")
    [received] = MCPServer(service).call_tool(next_owner, "cao_get_inbox", {"message_id": notice["id"]})["items"]
    assert work["managed_worker_thread_id"] in received["processing_instructions"] and work["id"] not in received["processing_instructions"]
    assert supervision(next_owner)["inherited_capacity_available"]["evidence"] == "provider_probe"
    assert "inherited_capacity_check" not in supervision(next_owner)
    assert service.get_work(work["id"])["state"] == "canceled" and delivery() == before


@pytest.mark.parametrize(("transfer_again", "extension"), [(False, 0), (True, 0), (True, 300)])
async def test_later_refusal_keeps_each_scheduled_reset(system, monkeypatch, transfer_again, extension):
    from test_purpose_continuation import _same_project_conversation

    from cao_control_plane.purpose_continuation import handoff_observations

    service, owner = system["service"], _attached(system)
    reset = int(time.time()) + 600
    probes = []

    async def probe(adapter, candidate):
        probes.append(candidate["capacity_refusal"])
        return RuntimeRecoveryObservation.capacity("shared", "runtime_provider_capacity_available")

    monkeypatch.setattr("cao_control_plane.runtime.ClaudeAdapter.probe_capacity", probe)

    def transfer(actor, suffix):
        successor = _same_project_conversation(service, actor, suffix=suffix)
        service.close_cao_conversation(actor, CloseCAOConversationInput(idempotency_key=suffix))
        handoff_observations(service, system["cao"], actor["_cao_attachment_id"], successor["_cao_attachment_id"])
        return successor

    first, _ = await _scheduled_reset(system, owner, 843, reset)
    successor = transfer(owner, "transfer-first")
    second, _ = await _scheduled_reset(system, successor, 844, reset + extension)
    if transfer_again:
        successor = transfer(successor, "transfer-second")
    inherited = {first["managed_worker_thread_id"]}
    if transfer_again:
        inherited.add(second["managed_worker_thread_id"])
    assert {w["worker_thread_id"] for w in service.list_managed_workers(successor)
            if w["purpose_supervision"].get("inherited_capacity_check", {}).get("provider_reset_at") == reset + extension} == inherited
    monkeypatch.setattr("cao_control_plane.runtime_recovery.time", lambda: reset + extension - 1)
    assert not pending_runtime_recovery_holds(service) and not probes
    monkeypatch.setattr("cao_control_plane.runtime_recovery.time", lambda: reset + extension + 1)
    monkeypatch.setattr("cao_control_plane.runtime.time", lambda: reset + extension + 1)
    due = pending_runtime_recovery_holds(service)
    assert {item["work_item_id"] for item in due} == {first["id"], second["id"]}
    # Record the newer refusal's result first, independent of random disposition IDs.
    due.sort(key=lambda item: item["work_item_id"] == first["id"])
    await Dispatcher(service, system["settings"]).reconcile_runtime_recovery_holds(due)
    assert not pending_runtime_recovery_holds(service)
    assert probes == [due[0]["capacity_refusal"]]
    notices = service.db.fetchall(
        "SELECT d.recipient_attachment_id, json_extract(m.payload_json,'$.worker_thread_id') AS thread "
        "FROM messages m JOIN message_deliveries d ON d.message_id=m.id "
        "WHERE json_extract(m.payload_json,'$.provider_capacity')='runtime_provider_capacity_available'"
    )
    assert len(notices) == 2 and {r["recipient_attachment_id"] for r in notices} == {successor["_cao_attachment_id"]}
    assert {r["thread"] for r in notices if r["thread"]} == inherited
    assert service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0] == 2


def _ready_recovery(system, tmp_path):
    service, actor, work, boundary, request, assignment = _blocked_command(system, tmp_path)
    assert service.dispose_boundary(actor, boundary["id"], request)["kind"] == "wait_system"
    # Test-only target-consumption evidence. Production must obtain it from
    # the exact provider/Delivery; elapsed time and requester approval are not proof.
    service.db.execute(
        "UPDATE message_deliveries SET state = 'handled' WHERE message_id = ?", (assignment,),
    )
    assert service.reconcile_cao_supervision_obligations() == 1
    current = service.get_work(work["id"])
    boundary = current["open_boundaries"][0]
    turn = service.acquire_reasoner_turn(
        actor, work["id"], boundary_id=boundary["id"], expected_generation=current["generation"],
        idempotency_key="recovery-owner-decision",
    )
    return service, actor, current, boundary, turn, assignment


@pytest.mark.parametrize("requester_input_kind", [None, "private_information"])
def test_technical_wait_needs_concrete_new_requester_input(system, tmp_path, requester_input_kind):
    service, actor, work, boundary, turn, _ = _ready_recovery(system, tmp_path)
    request = BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=work["generation"],
        expected_purpose_version=1, kind="wait_user", reason="Continuation needs a decision.",
        instruction="Supply the missing private source." if requester_input_kind else "Approve reconnecting.",
        resume_condition="The concrete input or safe continuation is available.",
        requester_input_kind=requester_input_kind,
    )
    decision = service.dispose_boundary(actor, boundary["id"], request)
    assert service.dispose_boundary(actor, boundary["id"], request) == decision
    current = service.get_work(work["id"])
    if requester_input_kind:
        assert decision["kind"] == "wait_user"
        assert current["state"] == "user_needed"
        assert current["system_recovery"] is None
        assert current["requester_escalation"]["decision"] == request.instruction
        assert current["requester_escalation"]["requester_input_kind"] == requester_input_kind
    else:
        assert decision["kind"] == "wait_system"
        assert current["state"] == "waiting_supervisor"
        assert current["attention_owner"] == "cao"
        assert current["requester_escalation"] is None
        assert current["system_recovery"]["requester_action_required"] is False
        projected = MCPServer(service).call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})
        assert projected["system_recovery"]["owner"] == "cao"
        assert projected["system_recovery"]["requester_action_required"] is False
        notice = service.db.fetchone(
            "SELECT * FROM messages WHERE id = ?", (current["system_recovery"]["message_id"],),
        )
        [exact] = MCPServer(service).call_tool(actor, "cao_get_inbox", {"message_id": notice["id"]})["items"]
        rendered = exact["processing_instructions"]
        assert "No requester action or approval" in rendered
        assert "Approve reconnecting" not in rendered
        assert service.reconcile_cao_supervision_obligations() == 0
    assert verify_projection(service.db).healthy


def test_cao_can_continue_a_settled_system_hold_without_requester_reply(system, tmp_path):
    service, actor, work, boundary, turn, assignment = _ready_recovery(system, tmp_path)
    assert service.db.fetchone(
        "SELECT COUNT(*) n FROM messages WHERE work_item_id=? AND json_extract(payload_json,'$.boundary_id')=?",
        (work["id"], boundary["id"]),
    )["n"] == 1
    service.dispose_boundary(actor, boundary["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=work["generation"],
        expected_purpose_version=1, kind="wait_system", reason="Diagnose the supervisor interruption.",
        resume_condition="CAO verifies the exact continuation route.",
    ))
    assert service.reconcile_cao_supervision_obligations() == 0
    instruction_text = "Continue only the verified remaining outcome. Do not read files or run commands."
    resumed = service.reply(actor, work["id"], instruction_text,
        expected_purpose_version=1, idempotency_key="cao-owned-system-continuation")
    assert service.reply(actor, work["id"], instruction_text,
        expected_purpose_version=1, idempotency_key="cao-owned-system-continuation") == resumed
    assert resumed["state"] == "active"
    assert resumed["id"] == work["id"]
    assert resumed["managed_worker_thread_id"] == work["managed_worker_thread_id"]
    assert resumed["requester_escalation"] is None
    assert resumed["system_recovery"] is None
    inline = service.db.fetchone(
        "SELECT id FROM boundaries WHERE work_item_id=? AND generation=?",
        (work["id"], resumed["generation"]),
    )
    decision = service.db.fetchone("SELECT kind FROM boundary_dispositions WHERE boundary_id=?", (inline["id"],))
    assert decision["kind"] == "correct"
    assert not service.db.fetchone(
        "SELECT 1 FROM messages WHERE work_item_id=? AND json_extract(payload_json,'$.boundary_id')=?",
        (work["id"], inline["id"]),
    )
    original = service.db.fetchone("SELECT state FROM message_deliveries WHERE message_id = ?", (assignment,))
    assert original["state"] == "handled"
    command = service.db.fetchone(
        "SELECT payload_json FROM messages WHERE work_item_id = ? AND kind = 'instruction' ORDER BY sequence DESC",
        (work["id"],),
    )
    instruction = json.loads(command["payload_json"])["instruction"]
    assert "First inspect the current task" in instruction
    assert "Report unresolved evidence back to me." in instruction
    assert "CAO" not in instruction
    # A recovery envelope must not add mandatory workspace inspection to an
    # otherwise no-file task. The original sealed restrictions still apply.
    assert "workspace" not in instruction
    assert "Do not read files or run commands." in instruction
    assert verify_projection(service.db).healthy


@pytest.mark.parametrize("has_answer", [True, False], ids=["answer", "empty-turn"])
def test_claude_wait_after_captured_answer(system, has_answer):
    service, ids, work, binding, ticket = _capture(system)
    actor = _attached(system)
    service.db.execute("UPDATE managed_worker_specs SET adapter='claude' WHERE id=?", (ids["spec_id"],))
    service.db.execute("UPDATE runtime_sessions SET adapter='claude' WHERE id=?", (ids["runtime_id"],))
    worker = service.authenticate(service.exchange_runtime_launch_ticket(ticket["ticket"])["token"])
    service.record_mcp_tool_discovery(worker, protocol_version="2025-06-18", tool_names=WORKER_MCP_REQUIRED_TOOLS)
    service.heartbeat_runtime(worker, ids["runtime_id"], RuntimeHeartbeat(
        expected_enrollment_generation=binding["enrollment_generation"], sequence=1))
    if has_answer:
        service.observe_worker_output(**binding, event=_event(native_thread_id="private-source-thread"))
    terminal = _terminal(service, binding, native_thread_id="private-source-thread")
    boundary = terminal["boundary_id"]
    turn = service.acquire_reasoner_turn(actor, work["id"], boundary_id=boundary,
        expected_generation=work["generation"], idempotency_key="wait-for-external-result")
    service.dispose_boundary(actor, boundary, BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=work["generation"],
        expected_purpose_version=1, kind="wait_system", reason="The external result is pending.",
        resume_condition="The original result arrives.",
    ))
    # A previous release may already have recorded an unsupported probe for this hold.
    with service.db.transaction() as connection:
        service._event(connection, "system_recovery.observed", "managed_worker_thread",
                       work["managed_worker_thread_id"], "", {
                           "boundary_id": boundary, "state": "unavailable",
                           "reason_code": "runtime_recovery_adapter_unavailable",
                       })
    current = service.get_work(work["id"])
    held = current["system_recovery"]
    notice = service.db.fetchone("SELECT payload_json FROM messages WHERE id=?", (held["message_id"],))
    presentation = json.loads(notice["payload_json"])["notification_presentation"]
    if has_answer:
        assert held["watch_kind"] == "none"
        assert held["diagnostic_code"] == held["diagnostic_state"] == ""
        assert presentation["notice_kind"] == "reported_blocker"
        assert pending_runtime_recovery_holds(service) == []
    else:
        assert held["watch_kind"] == "runtime_diagnostics"
        assert held["diagnostic_code"] == "runtime_recovery_adapter_unavailable"
        assert "notice_kind" not in presentation
        assert [item["boundary_id"] for item in pending_runtime_recovery_holds(service)] == [boundary]
    assert held["resume_condition"] == "The original result arrives."
    assert current["generation"] == work["generation"]


@pytest.mark.parametrize("busy_sibling", [False, True])
@pytest.mark.parametrize(("report_kind", "previous_input"), [
    ("blocker", False), ("blocker", True), ("worker_output", True),
])
def test_settled_worker_report_does_not_rearm_its_external_hold(system, busy_sibling, report_kind, previous_input):
    service, ids, work, binding, ticket = _capture(system)
    actor = _attached(system)
    worker = service.authenticate(service.exchange_runtime_launch_ticket(ticket["ticket"])["token"])
    service.record_mcp_tool_discovery(worker, protocol_version="2025-06-18", tool_names=WORKER_MCP_REQUIRED_TOOLS)
    service.heartbeat_runtime(worker, ids["runtime_id"], RuntimeHeartbeat(
        expected_enrollment_generation=binding["enrollment_generation"], sequence=1))
    if busy_sibling:
        service.assign_work(actor, _seeded_managed_work_assignment(
            ids, title="A different assignment", objective="Review a separate result.",
            acceptance=["The separate result has been reviewed."],
        ))
    attempt = work["current_attempt"]
    if report_kind == "blocker":
        service.report(worker, attempt["id"], ReportInput(
            kind="blocker", summary="The existing external result is unavailable.", trajectory="stalled",
            expected_generation=work["generation"], expected_goal_version=work["goal_version"],
            expected_goal_packet_digest=attempt["goal_packet_digest"], expected_task_packet_digest=attempt["task_packet_digest"],
        ))
    else:
        service.observe_worker_output(**binding, event=_event(native_thread_id="private-source-thread"))
    terminal = _terminal(service, binding, native_thread_id="private-source-thread")
    [boundary] = service.get_work(work["id"])["open_boundaries"]
    assert boundary["kind"] == report_kind
    assert terminal["boundary_id"] == boundary["id"]
    turn = service.acquire_reasoner_turn(actor, work["id"], boundary_id=boundary["id"],
        expected_generation=work["generation"], idempotency_key="hold-reported-result")
    decision = service.dispose_boundary(actor, boundary["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=work["generation"],
        expected_purpose_version=1, kind="wait_system", reason="The external result is missing.",
        resume_condition="New source evidence identifies the original result.",
    ))
    assert decision["kind"] == "wait_system"
    if previous_input:
        # Retained holds can carry the previous input's probe on the same Attempt.
        with service.db.transaction() as connection:
            service._event(connection, "attempt.provider_start_diagnosed", "attempt", attempt["id"], "", {
                "message_id": "msg_earlier_input", "fingerprint": "0" * 64,
                "reason_code": "runtime_assignment_running", "other_pending_input": False,
            })
            connection.execute("UPDATE boundary_dispositions SET recovery_probe_digest=? WHERE boundary_id=?",
                               ("0" * 64, boundary["id"]))
    assert bool(service.get_work(work["id"])["system_recovery"]["admission_blocker"]) == busy_sibling
    for fingerprint in ("a" * 64, "b" * 64):
        # A replacement process or release can change the provider fingerprint.
        service = ControlPlane(Database(system["settings"]), system["settings"])
        [candidate] = pending_runtime_recovery_holds(service)
        assert candidate["diagnostic_message_id"] == binding["delivery_message_id"]
        observation = RuntimeRecoveryObservation("ready", "runtime_assignment_terminal", fingerprint,
            "terminal", False, True, "input_correlation")
        assert not record_runtime_recovery_observation(service, candidate, observation)
        current = service.get_work(work["id"])
        assert current["generation"] == work["generation"]
        assert current["system_recovery"]["boundary_id"] == boundary["id"]
        assert current["system_recovery"]["diagnostic_code"] == observation.code
        assert current["open_boundaries"] == []
        assert not service.db.fetchone("SELECT 1 FROM events WHERE event_type='cao.system_recovery_ready'")
        assert not service.db.fetchone("SELECT 1 FROM messages WHERE work_item_id=? "
            "AND json_extract(payload_json,'$.action')='worker_start_diagnosed'", (work["id"],))
    changed = RuntimeRecoveryObservation("ready", "runtime_assignment_terminal", "c" * 64,
        "terminal", True, True, "input_correlation")
    assert record_runtime_recovery_observation(service, candidate, changed)
    current = service.get_work(work["id"])
    if busy_sibling:
        assert current["generation"] == work["generation"] and current["open_boundaries"] == []
        assert service.db.fetchone("SELECT count(*) n FROM messages WHERE work_item_id=? "
            "AND json_extract(payload_json,'$.action')='worker_start_diagnosed'", (work["id"],))["n"] == 1
        assert verify_projection(service.db).healthy
        return
    assert current["generation"] == work["generation"] + 1
    [new_boundary] = current["open_boundaries"]
    turn = service.acquire_reasoner_turn(actor, work["id"], boundary_id=new_boundary["id"],
        expected_generation=current["generation"], idempotency_key="hold-changed-queue")
    service.dispose_boundary(actor, new_boundary["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=current["generation"],
        expected_purpose_version=1, kind="wait_system", reason="Another input is pending.",
        resume_condition="The competing input leaves the queue.",
    ))
    [candidate] = pending_runtime_recovery_holds(service)
    assert record_runtime_recovery_observation(service, candidate, observation)
    assert verify_projection(service.db).healthy


@pytest.mark.parametrize("decision_kind", ["pause", "correct", "explicit_reply"])
def test_automatic_recovery_processes_sibling_report_before_rearming(system, tmp_path, decision_kind):
    from test_managed_worker_command_admission import _enroll_current_runtime, _instruct, _question

    service, actor, work, boundary, request, assignment = _blocked_command(system, tmp_path)
    assert service.dispose_boundary(actor, boundary["id"], request)["kind"] == "wait_system"
    service.db.execute("UPDATE message_deliveries SET state='handled' WHERE message_id=?", (assignment,))
    thread = work["managed_worker_thread_id"]
    sibling_id = _instruct(service, actor, thread, suffix="independent-report")["task"]["work_item_id"]
    sibling_attempt = service.get_work(sibling_id)["current_attempt"]["id"]
    worker, _ = _enroll_current_runtime(service, thread, attempt_id=sibling_attempt)
    sibling = _question(service, worker, sibling_id, suffix="needs-decision")
    [sibling_report] = sibling["open_boundaries"]
    [candidate] = pending_runtime_recovery_holds(service)
    observation = RuntimeRecoveryObservation("ready", "runtime_assignment_terminal", "a" * 64,
                                              "terminal", False, True, "input_correlation")
    assert not record_runtime_recovery_observation(service, candidate, observation)
    assert service.reconcile_cao_supervision_obligations() == 0
    assert service.get_work(work["id"])["system_recovery"]["boundary_id"] == boundary["id"]
    if decision_kind == "explicit_reply":
        resumed = service.reply(actor, work["id"], "Continue the verified outstanding task.",
                                expected_purpose_version=1, idempotency_key="explicit-recovery")
        assert resumed["state"] == "active"
        assert service.get_work(sibling_id)["open_boundaries"][0]["id"] == sibling_report["id"]
        return
    turn = service.acquire_reasoner_turn(actor, sibling_id, boundary_id=sibling_report["id"],
        expected_generation=sibling["generation"], idempotency_key="resolve-sibling")
    decision = service.dispose_boundary(actor, sibling_report["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=sibling["generation"],
        expected_purpose_version=1, kind=decision_kind, reason="The owner reviewed the separate question.",
        instruction="Complete the separate result using the confirmed source." if decision_kind == "correct" else "",
        resume_condition="The missing measurement is available." if decision_kind == "pause" else "",
    ))
    assert decision["kind"] == decision_kind
    if decision_kind == "pause":
        assert service.reconcile_cao_supervision_obligations() == 1
        assert service.reconcile_cao_supervision_obligations() == 0
        assert service.get_work(work["id"])["generation"] == work["generation"] + 1
    else:
        assert service.get_work(sibling_id)["attention_owner"] == "worker"
        assert service.reconcile_cao_supervision_obligations() == 0
        assert service.get_work(work["id"])["generation"] == work["generation"]


def test_lane_recovery_waits_for_capacity_after_same_worker_fails(system, tmp_path):
    from test_managed_worker_command_admission import _enroll_current_runtime, _instruct

    service, actor, work, boundary, request, assignment = _blocked_command(system, tmp_path)
    assert service.dispose_boundary(actor, boundary["id"], request)["kind"] == "wait_system"
    service.db.execute("UPDATE message_deliveries SET state='handled' WHERE message_id=?", (assignment,))
    thread = work["managed_worker_thread_id"]
    other_id = _instruct(service, actor, thread, suffix="second-operation")["task"]["work_item_id"]
    other = service.get_work(other_id)
    attempt = other["current_attempt"]
    worker, runtime = _enroll_current_runtime(service, thread, attempt_id=attempt["id"])
    service.db.execute("UPDATE managed_worker_specs SET adapter='claude', effective_model='opus', "
                       "provider_scope_digest=? WHERE runtime_session_id=?", ("a" * 64, runtime))
    service.db.execute("UPDATE runtime_sessions SET adapter='claude' WHERE id=?", (runtime,))
    service.report(worker, attempt["id"], ReportInput(
        kind="progress", summary="Measured the first sample.", idempotency_key="measured-sample",
        expected_generation=other["generation"], expected_goal_version=other["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"], expected_task_packet_digest=attempt["task_packet_digest"],
    ))
    failure = service.fail_runtime_enrollment_and_recover_provider_rate_limit(runtime)
    assert failure is not None and failure["work_item_id"] == other_id
    receipt = dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (assignment,)))
    assert service.reconcile_cao_supervision_obligations() == 0
    assert service.get_work(work["id"])["system_recovery"]["boundary_id"] == boundary["id"]

    failed = service.get_work(other_id)
    [rate_limit] = failed["open_boundaries"]
    turn = service.acquire_reasoner_turn(actor, other_id, boundary_id=rate_limit["id"],
        expected_generation=failed["generation"], idempotency_key="inspect-provider-refusal")
    service.dispose_boundary(actor, rate_limit["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=failed["generation"],
        expected_purpose_version=1, kind="wait_system", reason="The provider refused the current operation.",
        resume_condition="A fresh request to the same provider account and model succeeds.",
    ))
    candidate = next(c for c in pending_runtime_recovery_holds(service) if c["work_item_id"] == other_id)
    record_runtime_recovery_observation(service, candidate, RuntimeRecoveryObservation.capacity(
        "scope", "runtime_provider_capacity_limited", int(time.time()) + 60))
    assert service.reconcile_cao_supervision_obligations() == 0
    record_runtime_recovery_observation(service, candidate, RuntimeRecoveryObservation.capacity(
        "scope", "runtime_provider_capacity_available"))
    assert service.reconcile_cao_supervision_obligations() == 1
    assert service.reconcile_cao_supervision_obligations() == 0
    assert service.get_work(work["id"])["generation"] == work["generation"] + 1
    assert dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (assignment,))) == receipt


def _runtime_diagnostic_hold(system, tmp_path):
    service, actor, work, boundary, turn, assignment = _ready_recovery(system, tmp_path)
    service.dispose_boundary(actor, boundary["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=work["generation"],
        expected_purpose_version=1, kind="wait_system", reason="Diagnose the failed runtime binding.",
        resume_condition="Authoritative runtime evidence changes.",
    ))
    current = service.get_work(work["id"])
    assert current["system_recovery"]["watch_kind"] == "runtime_diagnostics"
    return service, actor, current, assignment


def test_unavailable_probe_keeps_the_hold_until_a_usable_diagnosis_changes(system, tmp_path):
    service, _actor, work, assignment = _runtime_diagnostic_hold(system, tmp_path)
    [candidate] = pending_runtime_recovery_holds(service)
    unavailable = RuntimeRecoveryObservation("unavailable", "runtime_recovery_probe_unavailable", "a" * 64)
    assert not record_runtime_recovery_observation(service, candidate, unavailable)
    assert not record_runtime_recovery_observation(service, candidate, unavailable)
    current = service.get_work(work["id"])
    assert current["generation"] == work["generation"]
    assert current["open_boundaries"] == []
    assert current["system_recovery"]["owner"] == "cao"
    assert current["current_attempt"]["activity"]["provider_start_diagnosis"]["reason_code"] == unavailable.code
    assert service.db.fetchone("SELECT COUNT(*) n FROM messages WHERE "
        "json_extract(payload_json,'$.action')='worker_start_diagnosed'")["n"] == 0
    reloaded = ControlPlane(Database(system["settings"]), system["settings"])
    [held] = pending_runtime_recovery_holds(reloaded)
    events = reloaded.db.fetchone("SELECT MAX(sequence) n FROM events")["n"]
    assert not record_runtime_recovery_observation(reloaded, held, unavailable)
    assert reloaded.db.fetchone("SELECT MAX(sequence) n FROM events")["n"] == events
    ready = RuntimeRecoveryObservation("ready", "runtime_binding_diagnosed", "b" * 64)
    assert record_runtime_recovery_observation(reloaded, held, ready)
    assert not record_runtime_recovery_observation(reloaded, held, ready)
    assert reloaded.get_work(work["id"])["requester_escalation"] is None
    assert reloaded.db.fetchone("SELECT state FROM message_deliveries WHERE message_id = ?", (assignment,))["state"] == "handled"
    assert verify_projection(reloaded.db).healthy


def test_runtime_probe_cannot_rearm_a_finished_worker_or_forge_a_diagnostic(system, tmp_path):
    from cao_control_plane.models import WorkerThreadLifecycleInput

    service, actor, work, _ = _runtime_diagnostic_hold(system, tmp_path)
    [candidate] = pending_runtime_recovery_holds(service)
    service.finish_worker_thread(actor, WorkerThreadLifecycleInput(
        worker_thread_id=work["managed_worker_thread_id"], idempotency_key="finish-during-diagnosis",
    ))
    events = service.db.fetchone("SELECT MAX(sequence) n FROM events")["n"]
    observation = RuntimeRecoveryObservation("ready", "runtime_binding_diagnosed", "c" * 64)
    assert not record_runtime_recovery_observation(service, candidate, observation)
    assert service.db.fetchone("SELECT MAX(sequence) n FROM events")["n"] == events
    with pytest.raises(ValueError):
        record_runtime_recovery_observation(service, candidate,
            RuntimeRecoveryObservation("ready", "private-provider-body", "/private/path"))


def test_restart_preserves_unknown_delivery_and_cao_recovery_owner(system, tmp_path):
    service, actor, work, boundary, request, assignment = _blocked_command(system, tmp_path)
    service.dispose_boundary(actor, boundary["id"], request)
    unknown = dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id = ?", (assignment,)))
    reloaded = ControlPlane(Database(system["settings"]), system["settings"])
    current = reloaded.get_work(work["id"])
    assert current["system_recovery"]["owner"] == "cao"
    assert current["requester_escalation"] is None
    assert reloaded.reconcile_cao_supervision_obligations() == 0
    assert dict(reloaded.db.fetchone("SELECT * FROM message_deliveries WHERE message_id = ?", (assignment,))) == unknown
    assert verify_projection(reloaded.db).healthy


def test_unsettled_admission_keeps_diagnosis_and_one_actionable_cao_wake(system, tmp_path):
    from cao_control_plane.mcp import _conversation_work_projection
    from cao_control_plane.runtime import Dispatcher

    service, actor, work, boundary, request, assignment = _blocked_command(system, tmp_path)
    service.dispose_boundary(actor, boundary["id"], request)
    current = service.get_work(work["id"])
    assert current["system_recovery"]["admission_blocker"] == "worker_command_outcome_unsettled"
    [candidate] = pending_runtime_recovery_holds(service)
    assert candidate["diagnostic_message_id"] == assignment
    assert candidate["recovery_blocker"] == "worker_command_outcome_unsettled"
    assert candidate["assignment_not_submitted_proven"] is False
    service.db.execute("UPDATE message_deliveries SET state='handled' WHERE recipient_id=?",
        (work["supervisor_id"],))
    original_delivery = dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (assignment,)))
    input_count = service.db.fetchone("SELECT COUNT(*) n FROM messages WHERE work_item_id=? "
        "AND kind IN ('assignment','instruction')", (work["id"],))["n"]
    observation = RuntimeRecoveryObservation("blocked", "runtime_assignment_input_unmatched", "e" * 64,
        "unmatched", False, True)
    assert record_runtime_recovery_observation(service, candidate, observation)
    current = service.get_work(work["id"])
    assert current["generation"] == work["generation"] and current["state"] == "waiting_supervisor"
    assert current["system_recovery"]["watch_kind"] == "runtime_admission_and_diagnostics"
    assert current["requester_escalation"] is None
    assert _conversation_work_projection(current)["system_recovery"]["admission_blocker"] == "worker_command_outcome_unsettled"
    diagnosis = current["current_attempt"]["activity"]["provider_start_diagnosis"]
    assert diagnosis["input_state"] == "unmatched" and diagnosis["watch_active"]
    notice = service.db.fetchone("SELECT id FROM messages WHERE work_item_id=? "
        "AND json_extract(payload_json,'$.action')='worker_start_diagnosed'", (work["id"],))
    assert notice is not None
    assert Dispatcher(service, system["settings"])._claim_delivery()["message_id"] == notice["id"]
    reloaded = ControlPlane(Database(system["settings"]), system["settings"])
    sequence = reloaded.db.fetchone("SELECT MAX(sequence) n FROM events")["n"]
    assert not record_runtime_recovery_observation(reloaded, candidate, observation)
    assert reloaded.db.fetchone("SELECT MAX(sequence) n FROM events")["n"] == sequence
    assert dict(reloaded.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (assignment,))) == original_delivery
    assert reloaded.db.fetchone("SELECT COUNT(*) n FROM messages WHERE work_item_id=? "
        "AND kind IN ('assignment','instruction')", (work["id"],))["n"] == input_count

    # An independently authorized lifecycle action wins over an in-flight probe.
    from cao_control_plane.models import WorkerThreadLifecycleInput

    service.finish_worker_thread(actor, WorkerThreadLifecycleInput(
        worker_thread_id=work["managed_worker_thread_id"], idempotency_key="finish-held-diagnosis"))
    sequence = service.db.fetchone("SELECT MAX(sequence) n FROM events")["n"]
    assert not record_runtime_recovery_observation(service, candidate,
        RuntimeRecoveryObservation("blocked", "runtime_assignment_input_unmatched", "f" * 64, "unmatched", False, True))
    assert service.db.fetchone("SELECT MAX(sequence) n FROM events")["n"] == sequence


def test_v50_upgrade_preserves_unknown_input_and_admits_empty_blocker_diagnosis(system, tmp_path):
    service, actor, work, boundary, request, assignment = _blocked_command(system, tmp_path)
    service.dispose_boundary(actor, boundary["id"], request)
    before = dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (assignment,)))
    # A legacy runtime-only hold had no admission-watch key at all.
    service.db.execute("UPDATE boundary_dispositions SET recovery_blocker='' WHERE boundary_id=?", (boundary["id"],))
    service.db.execute("ALTER TABLE boundary_dispositions DROP COLUMN recovery_probe_digest")
    service.db.execute("UPDATE metadata SET value='50' WHERE key='schema_version'")
    service.db.execute("PRAGMA user_version=50")
    service.db.execute("DELETE FROM schema_migrations WHERE version=51")
    upgraded = ControlPlane(Database(system["settings"]), system["settings"])
    [held] = pending_runtime_recovery_holds(upgraded)
    assert held["work_item_id"] == work["id"]
    assert upgraded.db.fetchone("PRAGMA user_version")[0] == SCHEMA_VERSION
    assert dict(upgraded.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (assignment,))) == before
    observation = RuntimeRecoveryObservation("ready", "runtime_binding_diagnosed", "d" * 64)
    # Unknown input still blocks execution, while CAO gets one actionable diagnosis.
    generation = upgraded.get_work(work["id"])["generation"]
    assert record_runtime_recovery_observation(upgraded, held, observation)
    assert not record_runtime_recovery_observation(upgraded, held, observation)
    assert upgraded.get_work(work["id"])["generation"] == generation
    assert dict(upgraded.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (assignment,))) == before
    assert upgraded.get_work(work["id"])["requester_escalation"] is None


def test_wait_for_external_response_does_not_diagnose_a_reported_worker_input(system):
    from test_worker_business_purpose import _instruction, _purpose, _turn, _worker

    from cao_control_plane.runtime import render_message, render_message_details

    service, actor, ids = _worker(system)
    service.db.execute("UPDATE managed_worker_specs SET adapter='claude' WHERE id=?", (ids["spec_id"],))
    service.db.execute("UPDATE runtime_sessions SET adapter='claude' WHERE id=?", (ids["runtime_id"],))
    _purpose(service, actor, ids)
    worker = _connect_seeded_managed_runtime(service, ids)
    work = _instruction(service, actor, ids, "Submit the sample and retain the reviewer's response.")
    attempt = work["current_attempt"]
    service.report(worker, attempt["id"], ReportInput(
        kind="blocker", summary="The reviewer received the sample and has yet to reply.",
        stage="Waiting for review", next_boundary="The reviewer responds.", trajectory="advancing",
        expected_generation=work["generation"], expected_goal_version=work["goal_version"],
        expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"], idempotency_key="external-response",
    ))
    report = service.db.fetchone("SELECT id, kind, payload_json FROM messages WHERE work_item_id=? AND kind='blocker'",
                                 (work["id"],))
    assert "use pause" in render_message_details({**dict(report), "payload": json.loads(report["payload_json"])})
    current = service.get_work(work["id"])
    boundary = current["open_boundaries"][0]
    turn = _turn(service, actor, current)
    request = BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=work["generation"],
        expected_purpose_version=1, kind="wait_system", reason="The reviewer has the sample.",
        resume_condition="The reviewer responds.",
    )
    decision = service.dispose_boundary(actor, boundary["id"], request)
    assert service.dispose_boundary(actor, boundary["id"], request) == decision
    held = service.get_work(work["id"])["system_recovery"]
    assert held["admission_blocker"] == ""
    assert pending_runtime_recovery_holds(service) == []
    assert held["watch_kind"] == "none"
    assert held["resume_condition"] == request.resume_condition
    assert held["diagnostic_code"] == ""
    row = service.db.fetchone("SELECT kind, payload_json FROM messages WHERE id=?", (held["message_id"],))
    notice = {"id": held["message_id"], "kind": row["kind"], "work_item_id": work["id"],
              "payload": json.loads(row["payload_json"])}
    assert "再開条件" in render_message(notice)
    assert "復旧対応中" not in render_message(notice)
    assert "external response" in render_message_details(notice)
    assert service.reconcile_cao_supervision_obligations() == 0
    assert not service.db.fetchone("SELECT 1 FROM messages WHERE work_item_id=? AND kind='instruction'",
                                   (work["id"],))


def test_exact_recovery_decision_cannot_skip_another_boundary(system, tmp_path):
    service, actor, work, boundary, turn, _ = _ready_recovery(system, tmp_path)
    attempt = work["current_attempt"]
    other = service.record_boundary(actor, BoundaryInput(
        source_event_id="independent-system-fence", work_item_id=work["id"], attempt_id=attempt["id"],
        expected_goal_version=work["goal_version"], expected_goal_packet_digest=attempt["goal_packet_digest"],
        expected_task_packet_digest=attempt["task_packet_digest"], expected_generation=work["generation"],
        kind="failure", summary="Another exact recovery remains unresolved.", runtime_state="failed",
        metadata={"system_recovery": True, "reason": "independent_execution_fence"},
    ))
    with pytest.raises(ConflictError, match="superseded"):
        service.dispose_boundary(actor, boundary["id"], BoundaryDispositionInput(
            turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=work["generation"],
            expected_purpose_version=1, kind="correct", reason="Attempt the admitted continuation.",
            instruction="Complete only verified remaining work.",
        ))
    assert other["id"] in {item["id"] for item in service.get_work(work["id"])["open_boundaries"]}
    assert service.db.fetchone(
        "SELECT COUNT(*) AS n FROM messages WHERE work_item_id = ? AND kind = 'instruction'", (work["id"],),
    )["n"] == 0


@pytest.mark.parametrize("followup_state", ["queued", "dispatched"])
def test_only_proven_unclaimed_followups_are_excluded_from_execution_ownership(system, followup_state):
    service = system["service"]
    actor = _attached(system, suffix="c")
    ids = _seed_managed_thread(system, actor, ordinal=731)
    current, followup = [service.assign_work(actor, _seeded_managed_work_assignment(
        ids, title=f"Queued scope {index}", objective=f"Complete independent outcome {index}.",
        acceptance=["Only an actual handoff counts as execution ownership."],
        idempotency_key=f"queued-scope-{index}",
    )) for index in range(2)]
    message = service.db.fetchone(
        "SELECT id FROM messages WHERE work_item_id = ? AND kind = 'assignment'", (current["id"],),
    )
    service.db.execute(
        "UPDATE message_deliveries SET state = 'dispatched' WHERE message_id = ?", (message["id"],),
    )
    followup_message = service.db.fetchone(
        "SELECT id FROM messages WHERE work_item_id = ? AND kind = 'assignment'", (followup["id"],),
    )
    service.db.execute("UPDATE message_deliveries SET state = ? WHERE message_id = ?",
        (followup_state, followup_message["id"]))
    service.fail_runtime_enrollment(ids["runtime_id"], reason="runtime_unavailable")
    recovered = service.recover_terminal_worker_attempt(ids["runtime_id"], reason="runtime_unavailable")
    assert recovered is not None
    queued = service.get_work(followup["id"])
    if followup_state == "queued":
        assert recovered["work_item_id"] == current["id"]
        assert recovered["metadata"].get("ambiguous_runtime_ownership") is not True
        assert queued["state"] == "active"
        assert queued["generation"] == followup["generation"]
        assert queued["open_boundaries"] == []
    else:
        assert recovered["metadata"].get("ambiguous_runtime_ownership") is True
        assert queued["state"] == "waiting_supervisor"
        assert queued["attention_owner"] == "cao"
    assert queued["current_attempt"]["assignment_delivery"]["state"] == followup_state


@pytest.mark.parametrize("reported_as", ["blocker", "worker_output"])
def test_reported_capability_blocker_accepts_reviewed_repair_and_continues_without_requester_input(system, monkeypatch, reported_as):
    from test_worker_business_purpose import _reported, _turn

    if reported_as == "worker_output":
        # The same provider claim may arrive through automatic output instead
        # of the reporting tool. Preserve the normal Work/Boundary transitions.
        service = system["service"]
        original = service._record_boundary_tx

        def captured(connection, *, actor, request):
            if request.kind.value == "blocker":
                from cao_control_plane.models import BoundaryKind

                request = request.model_copy(update={"kind": BoundaryKind.WORKER_OUTPUT})
            return original(connection, actor=actor, request=request)

        monkeypatch.setattr(service, "_record_boundary_tx", captured)
    service, actor, _, _, reported = _reported(system, kind='blocker')
    baseline_violations = verify_projection(service.db).violations
    work = service.get_work(reported['id'])
    boundary = work['open_boundaries'][0]
    assert boundary['kind'] == reported_as
    turn = _turn(service, actor, work)
    request = BoundaryDispositionInput(
        turn_id=turn['id'], lease_token=turn['lease_token'], expected_generation=work['generation'],
        expected_purpose_version=1, kind='wait_system', reason='The supplied tool has no connected provider.',
        instruction='Inspect the authorized provider inventory and restore the existing permitted route; do not create new authority or replay an unknown operation.',
        resume_condition='The authorized provider is connected and the remaining task can run.',
    )
    decision = service.dispose_boundary(actor, boundary['id'], request)
    assert decision['kind'] == 'wait_system'
    held = service.get_work(work['id'])
    assert held['system_recovery']['requester_action_required'] is False
    assert held['system_recovery']['recovery_plan'] == request.instruction
    assert service.reconcile_cao_supervision_obligations() == 0
    repaired = service.reply(actor, work['id'],
        'Inspect the authorized provider inventory and continue the unmet task only through the verified existing route.',
        expected_purpose_version=1, idempotency_key='capability-repair-with-standing-authority')
    assert repaired['state'] == 'active' and repaired['id'] == work['id']
    assert verify_projection(service.db).violations == baseline_violations


@pytest.mark.parametrize("reported_as", ["blocker", "worker_output"])
@pytest.mark.parametrize("recovery_plan", ["", "Diagnose the existing authorized execution route before considering a correction."])
def test_managed_diagnostic_hold_needs_no_worker_instruction_or_review(system, monkeypatch, reported_as, recovery_plan):
    from test_worker_business_purpose import _reported, _turn

    service = system["service"]
    if reported_as == "worker_output":
        original = service._record_boundary_tx

        def captured(connection, *, actor, request):
            from cao_control_plane.models import BoundaryKind

            if request.kind.value == "blocker":
                request = request.model_copy(update={"kind": BoundaryKind.WORKER_OUTPUT})
            return original(connection, actor=actor, request=request)

        monkeypatch.setattr(service, "_record_boundary_tx", captured)
    service, actor, _, _, reported = _reported(system, kind="blocker")
    work = service.get_work(reported["id"])
    boundary = work["open_boundaries"][0]
    assert boundary["kind"] == reported_as
    turn = _turn(service, actor, work)
    baseline_violations = verify_projection(service.db).violations
    before = service.db.fetchone("SELECT COUNT(*) AS n FROM messages WHERE kind='instruction'")["n"]
    reviews = service.db.fetchone("SELECT COUNT(*) AS n FROM instruction_reviews")["n"]

    review = service.instruction_reviewer.review

    def forbidden_review(_proposal):
        raise AssertionError("A passive diagnostic hold sends no instruction to review")

    monkeypatch.setattr(service.instruction_reviewer, "review", forbidden_review)
    request = BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=work["generation"],
        expected_purpose_version=1, kind="wait_system",
        reason="The Worker returns unfinished output without execution evidence; the cause needs diagnosis.",
        instruction=recovery_plan,
        resume_condition="CAO verifies the cause and an admissible continuation route.",
    )
    decision = service.dispose_boundary(actor, boundary["id"], request)
    assert decision["kind"] == "wait_system"
    assert service.dispose_boundary(actor, boundary["id"], request) == decision
    held = service.get_work(work["id"])
    assert held["state"] == "waiting_supervisor"
    assert held["attention_owner"] == "cao"
    assert held["requester_escalation"] is None
    assert held["system_recovery"]["requester_action_required"] is False
    assert held["system_recovery"]["reason"] == request.reason
    assert service.db.fetchone("SELECT COUNT(*) AS n FROM messages WHERE kind='instruction'")["n"] == before
    assert service.db.fetchone("SELECT COUNT(*) AS n FROM instruction_reviews")["n"] == reviews
    assert service.reconcile_cao_supervision_obligations() == 0
    assert service.reconcile_cao_supervision_obligations() == 0
    assert verify_projection(service.db).violations == baseline_violations

    foreign = _attached(system, suffix="b")
    with pytest.raises(AuthorizationError):
        service.dispose_boundary(foreign, boundary["id"], request)
    with pytest.raises(AuthorizationError):
        service.reply(
            foreign, work["id"], "Continue the held report.",
            expected_purpose_version=1, idempotency_key="foreign-hold-correction",
        )
    assert service.get_work(work["id"])["generation"] == held["generation"]

    reviewed = []

    def review_correction(proposal):
        reviewed.append(proposal)
        return review(proposal)

    monkeypatch.setattr(service.instruction_reviewer, "review", review_correction)
    resumed = service.reply(
        actor, work["id"], "Continue only the verified unmet task through the existing authorized route.",
        expected_purpose_version=1, idempotency_key="diagnostic-hold-correction",
    )
    assert resumed["state"] == "active"
    assert resumed["system_recovery"] is None
    assert resumed["generation"] == held["generation"] + 1
    # The original decision remains replayable, but its generation cannot grant a new turn.
    assert service.dispose_boundary(actor, boundary["id"], request) == decision
    with pytest.raises(StaleGenerationError):
        service.acquire_reasoner_turn(
            actor, work["id"], boundary_id=boundary["id"],
            expected_generation=held["generation"], idempotency_key="stale-hold-turn",
        )
    assert len(reviewed) == 1
    assert service.db.fetchone("SELECT COUNT(*) AS n FROM messages WHERE kind='instruction'")["n"] == before + 1
    assert verify_projection(service.db).violations == baseline_violations


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["exact", "turnover", "missing", "wrong-session", "wrong-uuid", "changed", "duplicate",
                                  "sidechain", "symlink", "late-ack", "new-generation"])
async def test_claude_interrupted_input_receipt(system, tmp_path, monkeypatch, case):
    from uuid import NAMESPACE_URL, uuid4, uuid5

    from cao_control_plane.database import utc_after
    from cao_control_plane.runtime import _codex_delivery_client_user_message_id, render_message

    service, ids, work, binding, ticket = _capture(system)
    actor = _attached(system)
    sid = str(uuid4())
    service.db.execute("UPDATE managed_worker_specs SET adapter='claude' WHERE id=?", (ids["spec_id"],))
    service.db.execute("UPDATE runtime_sessions SET adapter='claude',native_session_id=? WHERE id=?", (sid, ids["runtime_id"]))
    service.exchange_runtime_launch_ticket(ticket["ticket"])
    expired = utc_after(-60)
    service.db.execute("UPDATE runtime_sessions SET lease_expires_at=? WHERE id=?", (expired, ids["runtime_id"]))
    service.db.execute("UPDATE worker_enrollments SET lease_expires_at=? WHERE runtime_session_id=?", (expired, ids["runtime_id"]))
    service.expire_runtime_leases()
    assert service.reconcile_abandoned_worker_output_captures() == 1
    current = service.get_work(work["id"])
    [boundary] = current["open_boundaries"]
    turn = service.acquire_reasoner_turn(actor, work["id"], boundary_id=boundary["id"],
        expected_generation=current["generation"], idempotency_key="recover-interrupted")
    service.dispose_boundary(actor, boundary["id"], BoundaryDispositionInput(
        turn_id=turn["id"], lease_token=turn["lease_token"], expected_generation=current["generation"],
        expected_purpose_version=1, kind="correct", reason="Recover the original evidence.",
        instruction="Inspect the original state before continuing.",
    ))
    [candidate] = pending_runtime_recovery_holds(service)
    assert candidate["recovery_blocker"] == "worker_command_outcome_unsettled"
    mid = binding["delivery_message_id"]
    msg = service._message_view(service.db.fetchone("SELECT * FROM messages WHERE id=?", (mid,)))
    original = dict(service.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (mid,)))
    marker = str(uuid5(NAMESPACE_URL, _codex_delivery_client_user_message_id(msg)))
    envelope = {"type": "user", "sessionId": sid, "uuid": marker, "isSidechain": False,
                "message": {"role": "user", "content": render_message(msg)}}
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    path = tmp_path / "projects" / "fixture" / (sid + ".jsonl")
    path.parent.mkdir(parents=True)
    if case == "wrong-session":
        envelope["sessionId"] = str(uuid4())
    if case == "wrong-uuid":
        envelope["uuid"] = str(uuid4())
    if case == "changed":
        envelope["message"]["content"] = "Some other input"
    if case == "sidechain":
        envelope["isSidechain"] = True
    if case != "missing":
        path.write_text((json.dumps(envelope) + "\n") * (2 if case == "duplicate" else 1))
    if case == "symlink":
        path.symlink_to(path.rename(tmp_path / "elsewhere"))
    if case == "late-ack":
        service.db.execute("UPDATE message_deliveries SET state='acknowledged' WHERE message_id=?", (mid,))
    if case == "new-generation":
        service.db.execute("UPDATE message_deliveries SET generation=generation+1 WHERE message_id=?", (mid,))
    await Dispatcher(service, system["settings"]).reconcile_runtime_recovery_holds([candidate])
    result = service.get_work(work["id"])
    diagnosis = result["current_attempt"]["activity"]["provider_start_diagnosis"]
    if case in {"late-ack", "new-generation"}:
        assert diagnosis is None
        return
    assert not pending_runtime_recovery_holds(service)
    assert not diagnosis["watch_active"]
    assert result["system_recovery"]["watch_kind"] == "runtime_admission"
    if case not in {"exact", "turnover"}:
        assert diagnosis["reason_code"] == "runtime_recovery_probe_unavailable"
        assert not diagnosis["input_state"] and not diagnosis["history_complete"]
        assert not service.db.fetchone("SELECT 1 FROM messages WHERE work_item_id=? "
            "AND json_extract(payload_json,'$.action')='worker_start_diagnosed'", (work["id"],))
        return
    from cao_control_plane.mcp import _conversation_work_projection
    assert _conversation_work_projection(result)["current_attempt"]["activity"]["provider_start_diagnosis"] == diagnosis
    assert sid not in json.dumps(diagnosis) and marker not in json.dumps(diagnosis)
    assert diagnosis["input_state"] == "received", diagnosis
    assert diagnosis["message_id"] == mid and not diagnosis["history_complete"]
    assert result["system_recovery"]["admission_blocker"] == "worker_command_outcome_unsettled"
    assert result["generation"] == current["generation"]
    restarted = ControlPlane(Database(system["settings"]), system["settings"])
    await Dispatcher(restarted, system["settings"]).reconcile_runtime_recovery_holds()
    assert restarted.db.fetchone("SELECT COUNT(*) n FROM messages WHERE work_item_id=? "
        "AND json_extract(payload_json,'$.action')='worker_start_diagnosed'", (work["id"],))["n"] == 1
    assert dict(restarted.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (mid,))) == original
    assert restarted.db.fetchone("SELECT COUNT(*) n FROM messages WHERE work_item_id=? "
        "AND kind IN ('assignment','instruction')", (work["id"],))["n"] == 1

    if case != "turnover":
        return
    # The conversation may hand off once expiry fenced the exact runtime.
    # Diagnosis and close must both preserve the unresolved original dispatch.
    result = restarted.close_cao_conversation(
        actor, CloseCAOConversationInput(idempotency_key="close-interrupted-assignment"),
    )
    assert result["status"] == "closed" and result["managed_workers_stopped"] == 0
    assert restarted.get_work(work["id"])["state"] == "canceled"
    assert dict(restarted.db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (mid,))) == original
