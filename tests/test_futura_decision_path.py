"""Start with ordinary purposes, not a prebuilt coordination graph."""

import json

import pytest
from conftest import business_purpose_contract
from test_futura import _accept, _review, _setup
from test_goal_graph import choice, node, roster, verdict
from test_goal_reassignment import bind
from test_worker_business_purpose import _turn, _worker
from test_worker_thread_lifecycle_core import _attached, _seed_managed_thread

from cao_control_plane import instruction_review as review
from cao_control_plane.errors import ControlPlaneError, ValidationError
from cao_control_plane.futura import Comparison
from cao_control_plane.goal_graph import GoalUpdate, evaluate, project, represented_relations
from cao_control_plane.mcp import MCPServer

REAL_REVIEW = review.CodexInstructionReviewer.review


def admission(system, criteria=("reliability", "reliability")):
    service, actor, first = _worker(system)
    server = MCPServer(service)
    second = _seed_managed_thread(system, actor, ordinal=9642, with_purpose=False)

    def call(name, **values):
        return server.call_tool(actor, "cao_" + name, values)

    for i, ids in enumerate([first, second]):
        spec = business_purpose_contract()
        spec["criteria"][0]["id"] = criteria[i]
        spec["future"] = roster()["future"]
        spec["outcome"] = "Allow only one admission per pass across both entrances."
        spec["criteria"][0]["condition"] = (
            "Publish the roster for the east entrance."
            if not i
            else "Verify pass rejection at the east entrance using the published roster."
        )
        call(
            "set_worker_purpose",
            worker_thread_id=ids["thread_id"],
            purpose=spec["criteria"][0]["condition"],
            contract=spec,
            reason="One admission system.",
            idempotency_key="set" + str(i),
        )
    return service, actor, first, second, call


def send(call, worker):
    return call(
        "instruct_worker_thread",
        worker_thread_id=worker["thread_id"],
        expected_purpose_version=1,
        prediction="No reused pass accepted.",
        instruction="At the east entrance, verify that a reused pass is rejected using the roster published by the other operator. Record the observed result and roster version.",
        idempotency_key="admission",
    )


def test_review_sees_unmapped_outcome_before_first_send(system, monkeypatch):
    service, _, first, second, call = admission(system)
    foreign = _seed_managed_thread(system, _attached(system, suffix="b"), ordinal=9644)
    inspected = []

    async def model(argv, root, env, prompt, *args, **kwargs):
        inputs = json.loads(prompt.split("\nINPUT:\n")[1])
        inspected.append(inputs)
        peers = inputs["peer_purposes"]
        assert [p["worker_thread_id"] for p in peers] == [first["thread_id"]]
        assert foreign["thread_id"] not in str(inputs)
        assert "Publish the roster" in str(peers)
        (root / "decision.json").write_text(
            json.dumps(
                dict(
                    deferred=None,
                    directive="Check rejected passes.",
                    issue=None,
                    relationships=[dict(peer=1, local_criterion="reliability", peer_criterion="reliability",
                                        source="peer", kind="prerequisite", reason="The east gate needs the roster.")],
                )
            )
        )
        return {}

    # Exercise the actual typed reviewer and the transaction rollback, stubbing host discovery and inference.
    monkeypatch.setattr(
        service.instruction_reviewer, "review", REAL_REVIEW.__get__(service.instruction_reviewer)
    )
    monkeypatch.setattr("cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"])
    monkeypatch.setattr(review, "_run_review_process", model)
    with pytest.raises(ControlPlaneError) as error:
        send(call, second)
    assert inspected and "cao_decide_shared_goal" in str(error.value.details)
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0
    assert service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0] == 0
    assert (
        "Publish the roster"
        not in service.db.fetchone(
            "SELECT snapshot_json FROM instruction_reviews ORDER BY rowid DESC LIMIT 1"
        )[0]
    )


def test_no_shared_assignment_without_allocation(system):
    service, actor, first, second, call = admission(system)
    call(
        "decide_shared_goal",
        goal_id="doors",
        expected_revision=0,
        definition=roster(),
        bindings=[bind(first, node="roster"), bind(second)],
    )
    with pytest.raises(ControlPlaneError) as error:
        send(call, second)
    assert "allocation" in str(error.value).lower()
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0
    call(
        "decide_shared_goal",
        goal_id="doors",
        expected_revision=1,
        allocations=[choice("east", "today")],
    )
    result = send(call, second)
    assert send(call, second)["task"]["work_item_id"] == result["task"]["work_item_id"]
    work = service.get_work(result["task"]["work_item_id"], actor)
    assert work["purpose_progress"]["assigned_goals"][0]["allocations"][0]["node"] == "east"
    packet = service.db.fetchone(
        "SELECT packet_json FROM goal_revisions WHERE work_item_id=?", (work["id"],)
    )[0]
    assert "Publish the roster" not in packet and "Admission unsafe" not in packet


@pytest.mark.parametrize("effect", ["improves", "degrades", "enables", "conflicts"])
def test_advisory_changes_surface_without_invalidating_proof(effect):
    definition = roster()
    definition["influences"] = [
        dict(source="speed", target="east", effect=effect, reason="Throughput")
    ]
    graph = evaluate(
        {},
        GoalUpdate(
            goal_id="doors",
            expected_revision=0,
            definition=definition,
            bindings=[bind({"thread_id": "mwt_" + k}, node=k) for k in ("speed", "east", "west")],
            judgments=[verdict(k) for k in ("roster", "east", "west", "speed")],
            allocations=[choice("east", "today"), choice("west", "later")],
        ),
    )
    changed = evaluate(
        graph,
        GoalUpdate(goal_id="doors", expected_revision=1, judgments=[verdict("speed", "unmet")]),
    )
    view = project(changed)
    assert view["reconsider"] == ["east"]
    assert view["affected_bindings"] == []
    assert view["states"]["east"]["status"] == "met"
    (influence,) = view["influence_reviews"]
    assert influence["effect"] == effect and influence["targets"] == ["east", "entry"]
    assert [b["worker_thread_id"] for b in influence["bindings"]] == ["mwt_east"]
    assert not view["dependencies"] and "speed" not in view["gaps"]
    revised = evaluate(
        changed,
        GoalUpdate(goal_id="doors", expected_revision=2, allocations=[choice("east", "later")]),
    )
    assert not project(revised)["reconsider"]


@pytest.mark.parametrize("flaw", ["substituted", "invented", "absent"])
def test_all_green_cannot_hide_a_missing_entry_path(system, monkeypatch, flaw):
    service, actor, _, work = _setup(system)
    turn = _turn(service, actor, work)
    service.review(actor, _review(work, outcome="direct_success"))
    infer = review.CodexInstructionReviewer.infer

    def compare(self, prompt, inputs, schema):
        assert schema is Comparison
        result = infer(self, prompt, inputs, schema)
        return result.model_copy(
            update={
                "entry_quote": {
                    "invented": "A real user spoke",
                    "absent": "",
                    "substituted": result.quote,
                }[flaw],
                "bypassed": "The harness injected the input." if flaw == "substituted" else None,
            }
        )

    monkeypatch.setattr(review.CodexInstructionReviewer, "infer", compare)
    with pytest.raises(ValidationError, match="Direct observation"):
        _accept(service, actor, work, turn)
    assert service.get_work(work["id"], actor)["purpose_continuations"] == []


@pytest.mark.parametrize(
    ("inferred_kind", "initial_inputs"),
    [("prerequisite", []), ("enables", []), ("prerequisite", ["west_source"])],
)
def test_shared_membership_does_not_cover_a_missing_dependency(system, monkeypatch, inferred_kind, initial_inputs):
    service, _, source, target, call = admission(system)
    definition = roster()
    east = next(node for node in definition["conditions"] if node["id"] == "east")
    east["inputs"] = initial_inputs
    links = [{**bind(source, node="roster"), "role": "produce"}, bind(target)]
    call("decide_shared_goal", goal_id="doors", expected_revision=0, definition=definition,
         bindings=links, allocations=[choice("east", "today")])

    async def model(argv, root, env, prompt, *args, **kwargs):
        inputs = json.loads(prompt.split("\nINPUT:\n")[1])
        assert [p["worker_thread_id"] for p in inputs["peer_purposes"]] == [source["thread_id"]]
        assert "represented_relations" not in inputs
        (root / "decision.json").write_text(json.dumps(dict(
            directive="Verify east gate using the published roster.", deferred=None, issue=None,
            relationships=[dict(peer=1, local_criterion="reliability", peer_criterion="reliability",
                                source="peer", kind=inferred_kind, reason="The check uses this roster.")],
        )))
        return {}

    monkeypatch.setattr(review.CodexInstructionReviewer, "review", REAL_REVIEW)
    monkeypatch.setattr("cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"])
    monkeypatch.setattr(review, "_run_review_process", model)
    with pytest.raises(ControlPlaneError) as missing:
        send(call, target)
    assert "cao_decide_shared_goal" in str(missing.value.details)
    if initial_inputs:
        assert "only one possible input" in str(missing.value.details)
    assert service.db.fetchone("SELECT count(*) FROM work_items")[0] == 0
    assert service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0] == 0
    east["inputs"] = ["roster"]
    call("decide_shared_goal", goal_id="doors", expected_revision=1, definition=definition,
         allocations=[choice("east", "today")])
    sent = send(call, target)
    assert sent["task"]["work_item_id"]
    call("decide_shared_goal", goal_id="doors", expected_revision=2,
         judgments=[verdict(k) for k in ("roster", "backup", "east", "west", "atomic")])
    changed = call("decide_shared_goal", goal_id="doors", expected_revision=3,
                   judgments=[verdict("roster", "unmet")])
    assert changed["status"] == changed["states"]["east"]["status"] == "unmet"
    assert changed["states"]["west"]["status"] == "met"
    assert [b["node"] for b in changed["affected_bindings"]] == ["east"]


def test_only_represented_criteria_roles_and_directions_count():
    definition = roster()
    definition["influences"] = [
        dict(source="speed", target="east", effect="improves", reason="Less time per check"),
        dict(source="speed", target="east", effect="enables", reason="An optional extra check"),
    ]
    definition["conditions"].append({**definition["conditions"][0], "id": "orphan"})
    peers = {
        name: {**bind({"thread_id": "mwt_" + name}, node=node), "role": role, "criterion_id": criterion}
        for name, node, role, criterion in [
            ("publisher", "roster", "produce", "list"),
            ("reader", "roster", "use", "read"),
            ("verifier", "east", "verify", "check"),
            ("west", "west", "verify", "west_check"),
            ("speed", "speed", "produce", "speed_metric"),
            ("orphan", "orphan", "verify", "unused"),
        ]
    }
    graph = evaluate({}, GoalUpdate(goal_id="doors", expected_revision=0, definition=definition,
                                    bindings=list(peers.values())))
    rel = set(represented_relations([graph], "mwt_verifier", ["check"]))
    assert ("mwt_publisher", "check", "list", "peer", "prerequisite") in rel
    assert ("mwt_publisher", "check", "list", "peer", "enables") in rel
    assert ("mwt_publisher", "check", "list", "local", "enables") not in rel
    assert ("mwt_speed", "check", "speed_metric", "peer", "improves") in rel
    assert ("mwt_speed", "check", "speed_metric", "peer", "enables") in rel
    assert ("mwt_west", "check", "west_check", "local", "joint_outcome") in rel
    assert ("mwt_publisher", "check", "list", "local", "prerequisite") not in rel
    assert ("mwt_speed", "check", "speed_metric", "peer", "prerequisite") not in rel
    assert ("mwt_reader", "check", "read", "peer", "prerequisite") not in rel
    assert ("mwt_west", "check", "west_check", "peer", "prerequisite") not in rel
    assert not any(peer == "mwt_orphan" for peer, *_ in rel)
    assert not represented_relations([graph], "mwt_verifier", ["different"])
    west = represented_relations([graph], "mwt_west", ["west_check"])
    assert ("mwt_publisher", "west_check", "list", "peer", "prerequisite") not in west
    assert ("mwt_publisher", "west_check", "list", "peer", "alternative") in west
    reviewer = review.ProjectAlignmentDecision(
        directive="Accept either supply.", deferred=None, issue=None,
        relationships=[dict(peer=1, local_criterion="west_check", peer_criterion="list",
                            source="peer", kind="alternative", reason="The alternate list also works.")],
    )
    reviewer.check_relationships(
        {"selected_criteria": ["west_check"], "peer_purposes": [
            {"worker_thread_id": "mwt_publisher", "version": 1, "conditions": {"list": "Publish"}}
        ]},
        set(west),
    )
    assert reviewer.stored_decision().verdict == "pass"
    reader = represented_relations([graph], "mwt_reader", ["read"])
    assert ("mwt_publisher", "read", "list", "peer", "prerequisite") in reader


def test_same_deliverable_roles_agree_in_review_and_worker_list(system):
    _, _, producer, verifier, call = admission(system)
    source = {**bind(producer), "role": "produce"}
    target = bind(verifier)
    created = call("decide_shared_goal", goal_id="doors", expected_revision=0,
                   definition=roster(), bindings=[source, target])
    expected = [[producer["thread_id"], "east", verifier["thread_id"], "east"]]
    assert created["dependencies"] == expected
    current, = call("list_managed_workers")["shared_goals"]
    assert current["dependencies"] == expected
    for local, peer, direction in [(producer, verifier, "local"), (verifier, producer, "peer")]:
        relations = represented_relations([current], local["thread_id"], ["reliability"])
        assert [r for r in relations if r[-1] == "prerequisite"] == [
            (peer["thread_id"], "reliability", "reliability", direction, "prerequisite")
        ]


@pytest.mark.parametrize("rule", ["any", "sum", "all"])
def test_shared_prerequisite_survives_branching_without_making_every_branch_mandatory(rule):
    definition = roster()
    definition.update(
        root="service", influences=[], conditions=[
            node("power"), node("a", "power"), node("b", "power"),
            node("supply", "a", "b", rule=rule, **({"threshold": 2} if rule == "sum" else {})),
            node("service", "supply"),
        ],
    )
    links = [bind({"thread_id": "mwt_" + k}, node=k) for k in ("a", "power", "service")]
    graph = evaluate({}, GoalUpdate(goal_id="service", expected_revision=0,
                                   definition=definition, bindings=links))
    view = project(graph)
    relations = represented_relations([graph], "mwt_service", ["reliability"])
    for peer in ("a", "power"):
        mandatory = peer == "power" or rule == "all"
        assert (peer in view["required_inputs"]["service"]) == mandatory
        expected = "prerequisite" if mandatory else "alternative"
        assert ("mwt_" + peer, "reliability", "reliability", "peer", expected) in relations
        assert ["mwt_" + peer, peer, "mwt_service", "service"] in view["dependencies"]


def test_a_branch_available_today_does_not_become_a_permanent_requirement():
    graph = evaluate({}, GoalUpdate(
        goal_id="doors", expected_revision=0, definition=roster(),
        judgments=[verdict("roster"), verdict("backup", "unmet")],
        bindings=[bind({"thread_id": "mwt_roster"}, node="roster"),
                  bind({"thread_id": "mwt_gate"}, node="west")],
    ))
    west = represented_relations([graph], "mwt_gate", ["reliability"])
    assert ("mwt_roster", "reliability", "reliability", "peer", "alternative") in west
    assert "roster" not in project(graph)["required_inputs"]["west"]
    definition = roster()
    next(n for n in definition["conditions"] if n["id"] == "west")["inputs"].append("roster")
    updated = evaluate(graph, GoalUpdate(goal_id="doors", expected_revision=1, definition=definition))
    assert "roster" in project(updated)["required_inputs"]["west"]
    strict = represented_relations([updated], "mwt_gate", ["reliability"])
    assert ("mwt_roster", "reliability", "reliability", "peer", "prerequisite") in strict
