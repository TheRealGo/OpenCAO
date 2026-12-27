"""An ordinary Work read can guide verification before any notification lookup."""

from unittest.mock import patch

from test_cao_session_wake import _worker_boundary
from test_worker_business_purpose import _reported

from cao_control_plane.mcp import MCPServer


def test_requester_verification_precedes_inbox_without_acting(system):
    service, actor, ids, _, work = _reported(system)
    server = MCPServer(service)

    def inspect():
        with patch.object(service, "get_inbox", side_effect=AssertionError("unexpected inbox read")):
            return server.call_tool(actor, "cao_get_work", {"work_item_id": work["id"]})

    first = inspect()
    guidance = first["supervision_guidance"]
    assert guidance.startswith("For requester-led verification")
    for rule in ("CAO retains acceptance and effect authority", "Reuse sufficient evidence",
                 "brief or nondelegable", "active assignments", "Do not duplicate",
                 "only the unresolved check", "authorized Worker", "independence is required",
                 "yield without waiting", "result notification against the original Work and criteria"):
        assert rule in guidance
    assert first["acceptance"] == work["acceptance"]
    assert first["worker_thread_id"] == ids["thread_id"]
    assert first["worker_purpose"] == work["worker_purpose"]

    other, reported = _worker_boundary(system, actor=actor)

    def deliveries():
        return [tuple(row) for row in service.db.fetchall(
            "SELECT message_id, state FROM message_deliveries ORDER BY message_id"
        )]

    before = deliveries()
    assert (reported["report_receipt"]["message_id"], "queued") in before
    second = inspect()
    assert deliveries() == before
    assert other["id"] not in str(second)
    assert "Worker has reached a durable review boundary" not in str(second)
    assert second["supervision_guidance"] == guidance
    assert second["reviews"] == first["reviews"] == []
