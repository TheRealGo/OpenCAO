"""An authenticated assignment receipt may precede provider activation logging."""

from dataclasses import replace

import pytest
from test_worker_output_delivery import _capture_fixture

from cao_control_plane.errors import ConflictError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.worker_dispatch import WorkerDispatchObservation, observe_dispatch


@pytest.mark.parametrize("state", ["acknowledged", "handled"])
def test_assignment_ack_before_activation(system, state):
    service = system["service"]
    _, _, binding = _capture_fixture(system)
    db = service.db
    mid = binding["delivery_message_id"]
    worker = system["worker"]
    api = MCPServer(service)
    assert api.call_tool(worker, "cao_ack", {"message_ids": [mid]})["acknowledged"] == [mid]
    if state == "handled":
        api.call_tool(
            worker, "cao_mark_handled", {"message_id": mid, "evidence": "Read the assignment."}
        )

    def delivery():
        return tuple(db.fetchone("SELECT * FROM message_deliveries WHERE message_id=?", (mid,)))

    prior = delivery()
    row = db.fetchone("SELECT state,owner_token FROM message_deliveries WHERE message_id=?", (mid,))
    assert tuple(row) == (state, "")
    event = WorkerDispatchObservation(
        "turn_started",
        "output-provider-thread",
        turn_id="output-provider-turn",
        activation_source="turn_start_reply",
    )

    def starts():
        return db.fetchall("SELECT * FROM events WHERE event_type='attempt.provider_turn_started'")

    for wrong in (
        dict(owner_token="other"),
        dict(delivery_generation=binding["delivery_generation"] + 1),
        dict(enrollment_generation=binding["enrollment_generation"] + 1),
    ):
        with pytest.raises(ConflictError):
            observe_dispatch(service, **(binding | wrong), event=event)
    for other in (
        replace(event, native_thread_id="another"),
        replace(event, activation_source=""),
        WorkerDispatchObservation("queue_accepted", event.native_thread_id),
        WorkerDispatchObservation("thread_rebound", "another", event.native_thread_id),
    ):
        with pytest.raises(ConflictError):
            observe_dispatch(service, **binding, event=other)
    assert not starts() and prior == delivery()
    observe_dispatch(service, **binding, event=event)
    observe_dispatch(service, **binding, event=event)
    with pytest.raises(ConflictError):
        observe_dispatch(service, **binding, event=replace(event, turn_id="another"))
    assert len(starts()) == 1 and prior == delivery()


@pytest.mark.parametrize(
    "fence",
    [
        "unknown",
        "generation",
        "work",
        "failed",
        "settled",
        "owner",
        "no_ack",
        "runtime",
        "instruction",
        "ticket",
        "ambiguous",
    ],
)
def test_closed_activation(system, fence):
    service = system["service"]
    _, _, binding = _capture_fixture(system)
    db = service.db
    mid = binding["delivery_message_id"]
    MCPServer(service).call_tool(system["worker"], "cao_ack", {"message_ids": [mid]})
    sql = {
        "unknown": "UPDATE message_deliveries SET state='dispatched',last_error='delivery_unknown' WHERE message_id=?",
        "generation": "UPDATE worker_enrollments SET generation=generation+1 WHERE runtime_session_id=(SELECT runtime_session_id FROM message_deliveries WHERE message_id=?)",
        "work": "UPDATE work_items SET generation=generation+1 WHERE id=(SELECT work_item_id FROM messages WHERE id=?)",
        "failed": "UPDATE worker_enrollments SET state='failed' WHERE runtime_session_id=(SELECT runtime_session_id FROM message_deliveries WHERE message_id=?)",
        "settled": "UPDATE worker_output_streams SET settled_at='done' WHERE source_message_id=?",
        "owner": "UPDATE message_deliveries SET owner_token='replacement' WHERE message_id=?",
        "no_ack": "UPDATE message_deliveries SET acknowledged_at=NULL WHERE message_id=?",
        "instruction": "UPDATE messages SET kind='instruction' WHERE id=?",
        "ticket": "UPDATE runtime_enrollment_tickets SET state='revoked' WHERE attempt_id=(SELECT attempt_id FROM messages WHERE id=?)",
        "ambiguous": "UPDATE message_deliveries SET last_error='delivery_unknown' WHERE message_id=?",
    }
    if fence == "runtime":
        binding["runtime_id"] = "different-runtime"
    else:
        db.execute(sql[fence], (mid,))

    def saved():
        return [
            tuple(row)
            for row in db.fetchall("SELECT * FROM message_deliveries WHERE message_id=?", (mid,))
        ]

    before = saved()
    with pytest.raises(ConflictError):
        observe_dispatch(
            service,
            **binding,
            event=WorkerDispatchObservation(
                "turn_started",
                "output-provider-thread",
                turn_id="turn",
                activation_source="turn_start_reply",
            ),
        )
    assert before == saved()
    assert not db.fetchall("SELECT 1 FROM events WHERE event_type='attempt.provider_turn_started'")
