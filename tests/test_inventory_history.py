"""List cost and isolation should not depend on replaying unrelated history per Worker."""
from test_managed_worker_command_admission import _attached, _new_thread
from test_purpose_continuation import _checkpoint, _next_request, _pending
from test_worker_thread_lifecycle_core import _seed_managed_thread

from cao_control_plane import purpose_continuation
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import AckInput, PurposeNextActionInput


def test_inventory_preserves_handoff_decisions_and_deliveries(system, tmp_path):
    service, actor, source, work, _, _ = _checkpoint(system, tmp_path)
    target = _new_thread(service, actor, tmp_path, suffix="target")
    free = _new_thread(service, actor, tmp_path, suffix="free")
    other = _attached(service, suffix="other")
    _new_thread(service, other, tmp_path, suffix="foreign")
    server = MCPServer(service)

    def listing():
        return server.call_tool(actor, "cao_list_managed_workers", {})

    initial = listing()
    by_id = {w["worker_thread_id"]: w for w in initial["workers"]}
    assert set(by_id) == {source, target, free}
    assert by_id[source]["purpose_supervision"]["state"] == "pending"
    pending = _pending(service, work)
    request = _next_request(target, pending).model_copy(
        update={"purpose_continuation_id": None, "expected_continuation_generation": None}
    )
    successor = service.instruct_worker_thread(actor, request)["task"]["work_item_id"]
    service.record_purpose_next_action(actor, PurposeNextActionInput(
        continuation_id=pending["id"], expected_generation=1, expected_purpose_version=1,
        kind="continue", next_work_item_id=successor, reason="Explicit handoff to the target.",
        evidence="Both fixed contracts match.", idempotency_key="link",
    ))
    notice = next(item for item in service.get_inbox(actor)["items"] if item["delivery_state"] == "queued")
    service.acknowledge(actor, AckInput(message_ids=[notice["id"]]))

    def deliveries():
        return [tuple(r) for r in service.db.fetchall(
            "SELECT message_id,state,generation,acknowledged_at,handled_at FROM message_deliveries ORDER BY message_id"
        )]

    before = deliveries()
    assert {"queued", "acknowledged"} <= {r[1] for r in before}
    result = listing()
    assert result == listing()
    assert deliveries() == before
    assert [w["worker_thread_id"] for w in result["workers"]] == list(by_id)
    assert [r["worker_thread_id"] for r in result["assignment_review"]["candidates"]] == [free]
    for row in result["workers"]:
        thread = row["worker_thread_id"]
        assert row["worker_purpose"] == by_id[thread]["worker_purpose"]
        if thread in (source, target):
            assert row["purpose_progress"]["last_decision"]["next_work_item_id"] == successor


def test_unrelated_continuations_are_not_scanned_for_every_worker(system, monkeypatch):
    service = system["service"]
    actor = _attached(service, suffix="inventory")
    for i in range(12):
        _seed_managed_thread(system, actor, ordinal=300+i)
    db = service.db
    connect = db.connect
    ticks = 0

    def count():
        nonlocal ticks
        ticks += 1
        return 0

    def instrument():
        connection = connect()
        connection.set_progress_handler(count, 100)
        return connection

    monkeypatch.setattr(db, "connect", instrument)
    server = MCPServer(service)
    baseline = server.call_tool(actor, "cao_list_managed_workers", {})
    base_ticks = ticks
    with db.transaction() as connection:
        connection.executemany(
            """INSERT INTO events(id,event_type,aggregate_type,aggregate_id,data_json,created_at)
               VALUES(?,?,'purpose_continuation',?,json_object('worker_thread_id',?,'kind','continue'),?)""",
            [(f"evt_{2*i+j:032x}", kind, f"pcn_{i:032x}", f"mwt_{9000+i:032x}", "2026-01-01T00:00:00Z")
             for i in range(500) for j,kind in enumerate((purpose_continuation._REQUIRED, purpose_continuation._DECIDED))],
        )
    ticks = 0
    assert server.call_tool(actor, "cao_list_managed_workers", {}) == baseline
    # SQLite VM steps, not wall time. Allow several linear passes over 1,000 events.
    assert ticks - base_ticks < 1000
