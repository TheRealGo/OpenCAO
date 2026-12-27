"""CAO sees unmet goals even with zero current Workers. No live model or service."""

import pytest
from conftest import business_purpose_contract
from test_futura import _accept, _review, _setup, _turn
from test_goal_graph import choice, roster, verdict
from test_purpose_continuation import _card_notice, _handle, _same_project_conversation
from test_worker_business_purpose import _purpose, _worker
from test_worker_thread_lifecycle_core import _attached, _seed_managed_thread

from cao_control_plane.database import Database
from cao_control_plane.errors import ConflictError, NotFoundError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.service import ControlPlane


def bind(ids, version=1, node="east"):
    return dict(
        worker_thread_id=ids["thread_id"],
        purpose_version=version,
        criterion_id="reliability",
        role="verify",
        node=node,
    )


def create(server, actor, *links, key="doors"):
    return server.call_tool(
        actor,
        "cao_decide_shared_goal",
        dict(
            goal_id=key,
            expected_revision=0,
            definition=roster(),
            bindings=list(links),
            allocations=[choice("east", "today"), choice("roster", "today")],
            judgments=[verdict("atomic"), verdict("roster", "unmet")],
        ),
    )


def listing(server, actor):
    return server.call_tool(actor, "cao_list_managed_workers", {})


def check_empty(result):
    (graph,) = result["assignment_review"]["shared_goals"]
    assert graph["goal_id"] == "doors" and graph["revision"] == 1
    assert graph["status"] == "unmet" and graph["unassigned"]
    assert not graph["bindings"] and not graph["candidates"]
    assert graph["states"]["atomic"]["observation"]["evidence"] == "Observed atomic met"
    return graph


def test_empty_inventory_and_scope(system):
    service = system["service"]
    actor = _attached(system)
    server = MCPServer(service)
    create(server, actor)
    other = _attached(system, suffix="b")
    assert "shared_goals" not in listing(server, other)
    create(server, other, key="separate")
    fresh = MCPServer(ControlPlane(Database(system["settings"]), system["settings"]))
    peer = _same_project_conversation(service, actor)
    for who in (actor, peer):
        result = listing(fresh, who)
        assert result["workers"] == []
        check_empty(result)
        assert [g["goal_id"] for g in result["shared_goals"]] == ["doors"]


@pytest.mark.parametrize("loss", ["revised", "archived", "unbound"])
def test_final_report_preserves_unassigned_evidence(system, loss):
    service, actor, _, work = _setup(system)
    server = MCPServer(service)
    old = _seed_managed_thread(system, actor, ordinal=9621)
    unrelated = _seed_managed_thread(system, actor, ordinal=9622)
    create(server, actor, *([bind(old)] if loss != "unbound" else []))
    if loss == "revised":
        _purpose(service, actor, old, version=1, text="Separate inventory")
    elif loss == "archived":
        server.call_tool(
            actor,
            "cao_finish_worker_thread",
            dict(worker_thread_id=old["thread_id"], idempotency_key="finish"),
        )
    notice = service.get_inbox(actor)["items"][0]["id"]
    turn = _turn(service, actor, work)
    service.review(
        actor,
        _review(
            work,
            prediction_check=dict(
                verdict="matched",
                outcome="direct_success",
                observed="Live voice opened the calendar at the desk.",
            ),
        ),
    )
    _accept(service, actor, work, turn)
    final = _handle(server, actor, notice)
    graph = check_empty(final)
    assert len(graph["inactive_bindings"]) == int(loss != "unbound")
    assert check_empty(listing(server, actor)) == graph
    assert unrelated["thread_id"] not in str(graph)
    replacement = _seed_managed_thread(system, actor, ordinal=9623)

    def replace(rev, *links):
        return server.call_tool(
            actor,
            "cao_decide_shared_goal",
            dict(goal_id="doors", expected_revision=rev, bindings=list(links)),
        )

    if loss == "revised":
        with pytest.raises(ConflictError):
            replace(1, bind(old))
    other = _attached(system, suffix="b")
    foreign = _seed_managed_thread(system, other, ordinal=9624)
    with pytest.raises(NotFoundError):
        replace(1, bind(foreign))
    changed = replace(graph["revision"], bind(replacement, node="roster"))
    assert changed["states"] == graph["states"]
    with pytest.raises(ConflictError):
        replace(1, bind(unrelated))
    (current,) = listing(server, actor)["assignment_review"]["shared_goals"]
    assert not current["unassigned"] and current["revision"] == 2
    assert current["candidates"] == [bind(replacement, node="roster")]
    sent = server.call_tool(
        actor,
        "cao_instruct_worker_thread",
        dict(
            worker_thread_id=replacement["thread_id"],
            expected_purpose_version=1,
            instruction="Verify the replacement roster against the admission records.",
            prediction="The roster accounts for every attendee.",
            idempotency_key="fresh-assignment",
        ),
    )
    assigned = server.call_tool(
        actor, "cao_get_work", dict(work_item_id=sent["task"]["work_item_id"])
    )
    (frozen,) = assigned["purpose_progress"]["assigned_goals"]
    assert frozen["revision"] == 2 and frozen["roles"] == current["candidates"]
    print(loss, "unassigned at last report, current revision 2, replacement Work verified")


def test_stale_sibling_does_not_block_current_purpose_or_hold(system):
    service, actor, old = _worker(system)
    _purpose(service, actor, old)
    active = _seed_managed_thread(system, actor, ordinal=9631)
    held = _seed_managed_thread(system, actor, ordinal=9632)
    server = MCPServer(service)
    initial = create(server, actor, bind(old), bind(active, node="roster"), bind(held, node="west"))
    _purpose(service, actor, old, version=1, text="Other purpose")
    hold = _card_notice(system, actor, held["thread_id"], "wait")
    final = _handle(server, actor, hold)
    result = server.call_tool(
        actor,
        "cao_set_worker_purpose",
        dict(
            worker_thread_id=active["thread_id"],
            purpose="Check the replacement roster",
            contract=business_purpose_contract(),
            expected_purpose_version=1,
            reason="Responsibility changed",
            idempotency_key="replace",
            shared_goal=dict(
                goal_id="doors",
                expected_revision=1,
                links=[dict(node="roster", criterion_id="reliability", role="verify")],
            ),
        ),
    )
    (prior,) = final["assignment_review"]["shared_goals"]
    assert prior["candidates"] == [bind(active, node="roster")]
    (updated,) = result["shared_goals"]
    assert updated["states"] == initial["states"]
    assert updated["revision"] == 2
    assert updated["inactive_bindings"] == [bind(old)]
    assert not any(old["thread_id"] in edge for edge in updated["dependencies"])
    (current,) = listing(server, actor)["assignment_review"]["shared_goals"]
    assert current["candidates"] == [bind(active, 2, "roster")]
    assert bind(held, node="west") in current["bindings"]


def test_pause_stays_bound_without_becoming_a_candidate(system, tmp_path):
    from test_purpose_continuation import _checkpoint, _pending

    from cao_control_plane.models import PurposeNextActionInput

    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path)
    server = MCPServer(service)
    continuation = _pending(service, work)
    reason = "Pause this entrusted purpose until I explicitly resume it."
    service.instruction_review_source = lambda _: [{"role": "requester", "text": reason}]
    service.record_purpose_next_action(
        actor,
        PurposeNextActionInput(
            continuation_id=continuation["id"],
            expected_generation=1,
            expected_purpose_version=1,
            kind="pause",
            reason=reason,
            evidence=reason,
            idempotency_key="pause-goal",
        ),
    )
    create(server, actor, bind({"thread_id": thread}))
    view = listing(server, actor)
    (graph,) = view["assignment_review"]["shared_goals"]
    assert not graph["unassigned"] and not graph["candidates"]
    assert view["workers"][0]["purpose_supervision"]["state"] == "paused"
    assert graph["unassigned_gaps"] == ["roster", "backup"]


def test_explicit_unbind_preserves_only_historical_roles(system):
    from test_worker_business_purpose import _instruction

    service, actor, ids = _worker(system)
    _purpose(service, actor, ids)
    server = MCPServer(service)
    before = create(server, actor, bind(ids))
    task = _instruction(service, actor, ids, "Check the east entrance.")
    server.call_tool(
        actor, "cao_decide_shared_goal", dict(goal_id="doors", expected_revision=1, bindings=[])
    )
    current = listing(server, actor)
    (goal,) = current["assignment_review"]["shared_goals"]
    assert goal["revision"] == 2 and goal["unassigned"] and not goal["candidates"]
    assert goal["states"] == before["states"]
    assert "shared_goals" not in current["workers"][0]["purpose_progress"]
    old = server.call_tool(actor, "cao_get_work", dict(work_item_id=task["id"]))["purpose_progress"]
    assert old["assigned_goals"][0]["roles"] == [bind(ids)]
    assert old["shared_goals"][0]["unassigned"]
