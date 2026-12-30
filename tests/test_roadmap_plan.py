"""Real tool dispatch, anonymous SQLite and disposable registrations."""

import json
from copy import deepcopy

import pytest
from test_goal_graph import roster, verdict
from test_worker_business_purpose import _purpose
from test_worker_thread_lifecycle_core import _attached, _revoke_and_reattach_cao

from cao_control_plane import goal_graph, project_map
from cao_control_plane.dashboard import DashboardReadModel
from cao_control_plane.dashboard_edge import _operator_view
from cao_control_plane.errors import ControlPlaneError
from cao_control_plane.mcp import MCPServer, _ToolInputSchemaError


def packet(prefix):
    root, left, right = [prefix + key for key in ("final", "east", "west")]
    tree = dict(
        root=root, branches=[dict(parent=root, child=k, relation="requires") for k in (left, right)]
    )
    goals = [
        dict(
            id=k,
            revision=1,
            y=y,
            reason="Both gates must reject a duplicate.",
            effect="One valid entry.",
        )
        for k, y in [(root, 0), (left, 80), (right, None)]
    ]

    def task(key, owner, z=None):
        return dict(
            id=key,
            owner=owner,
            title="Verify gate",
            criterion="roster works",
            effect="The gate can check passes.",
            z=z,
            reason="One shared roster avoids duplicate entry.",
        )

    def edge(a, b, kind="requires", **args):
        return dict(source=a, target=b, relation=kind, **args)

    tasks = [
        dict(task("shared", left, 0), condition="roster"),
        task("manual", right),
        task("scan", right, 45),
        task("help", left),
    ]
    edges = [
        edge(left, root),
        edge(right, root),
        edge("shared", left),
        edge("shared", right),
        edge("manual", right, "alternative", group="route", selected=None),
        edge("scan", right, "alternative", group="route", selected=None),
        edge("help", left, "supports"),
    ]
    return dict(
        expected_revision=0,
        tree=tree,
        plan=dict(basis="Two entrances agreed.", unit=None, goals=goals, tasks=tasks, edges=edges),
    )


def test_roadmap_roundtrip(system, tmp_path):
    service = system["service"]
    actor = _attached(system)
    server = MCPServer(service)

    def call(label="Alpha", **args):
        return server.call_tool(actor, "cao_project_goal_map", dict(project_label=label, **args))

    def decide(key, rev=0, **args):
        return server.call_tool(
            actor, "cao_decide_shared_goal", dict(goal_id=key, expected_revision=rev, **args)
        )

    def reconnect():
        nonlocal actor, server
        actor = _revoke_and_reattach_cao(system, actor, suffix="a")
        server = MCPServer(service)

    def facts():
        with service.db.transaction() as db:
            return [
                tuple(row)
                for row in db.execute(
                    "SELECT sequence,data_json FROM events WHERE aggregate_type='futura' ORDER BY sequence"
                )
            ]

    def nodes(value):
        return {n["id"]: n for n in value["plan"]["input"]["nodes"]}

    def reject(value):
        before = call()
        with pytest.raises((ControlPlaneError, _ToolInputSchemaError)):
            call(**value)
        assert call() == before

    def public():
        with service.db.transaction() as db:
            attachment = actor["_cao_attachment_id"]
            projects = project_map.Projects(db, attachment, goal_graph.current_tx(db, attachment))
            pid = projects.select("Alpha")
            visible = projects.goals[pid]
            assert project_map.public_plan_tx(db, attachment, pid, visible - {"aeast"}) is None
            return project_map.public_plan_tx(db, attachment, pid, visible)

    workers = {}
    for label, prefix in [("Alpha", "a"), ("Beta", "b")]:
        directory = tmp_path / label
        directory.mkdir()
        workers[label] = server.call_tool(
            actor,
            "cao_new_worker_thread",
            dict(
                project_label=label, working_directory=str(directory), idempotency_key="new" + label
            ),
        )["worker_thread_id"]
        for goal in packet(prefix)["plan"]["goals"]:
            decide(goal["id"], definition=roster())
    assert "plan" not in call() and public() is None
    before = facts()
    a = packet("a")
    b = packet("b")
    first = call(**a)
    second = call("Beta", **b)
    reconnect()
    assert call() == first and call("Beta") == second
    assert facts() == before and not first["instructions"]
    assert first["plan_state"] == "current"
    assert first["public_input"] == public()
    assert first["plan"]["basis"] not in json.dumps(public())
    assert set(public()) == {"root", "unit", "nodes", "edges"}
    assert len(public()["nodes"]) == 7
    assert first["public_input"]["root"] != second["public_input"]["root"]
    assert not {n["id"] for n in first["public_input"]["nodes"]} & {
        n["id"] for n in second["public_input"]["nodes"]
    }
    board = next(
        m
        for m in _operator_view(DashboardReadModel(service).snapshot())["goal_maps"]
        if m["project_label"] == "Alpha"
    )
    assert {s["goal"] for s in board["steps"]} == {
        n["id"] for n in first["public_input"]["nodes"] if n["kind"] == "goal"
    }
    initial = nodes(first)
    assert initial["shared"]["z"] == 0 and initial["shared"]["y"] == 80
    assert initial["manual"]["y"] is initial["manual"]["z"] is None
    assert all(n["status"] == "unverified" for n in initial.values())
    assert first["public_input"]["edges"][4]["selected"] is None
    assert len([e for e in first["plan"]["input"]["edges"] if e["source"] == "shared"]) == 2
    print(
        "Two projects reconnected with identical titles, distinct board refs, one shared prerequisite, null and zero."
    )
    reject(a)
    reject(dict(b, expected_revision=1))
    for change in [
        lambda p: p["tasks"][0].update(owner="bwest"),
        lambda p: p["tasks"][3].update(owner="awest"),
        lambda p: p["tasks"][0].update(status="met"),
        lambda p: p["tasks"][0].update(z=101),
        lambda p: p["tasks"][0].update(z=True),
        lambda p: p["goals"][0].update(y=1),
        lambda p: p["goals"][0].update(revision=2),
        lambda p: p["tasks"][0].update(criterion="Different observation"),
        lambda p: p["edges"].append(dict(source="aeast", target="shared", relation="supports")),
        lambda p: p["edges"].pop(),
        lambda p: p["edges"][0].update(relation="supports"),
        lambda p: p["edges"][4].update(selected=True),
        lambda p: [e.update(selected=True) for e in p["edges"][4:6]],
        lambda p: p["edges"].append(dict(p["edges"][0], relation="supports")),
    ]:
        bad = deepcopy(a)
        change(bad["plan"])
        reject(dict(bad, expected_revision=1))
    print(
        "Rejected stale, cross-project, cyclic, disconnected, duplicate, forged and inconsistent writes atomically."
    )
    _purpose(service, actor, {"thread_id": workers["Alpha"]})
    pos = server.call_tool(
        actor,
        "cao_instruct_worker_thread",
        dict(
            worker_thread_id=workers["Alpha"],
            title="Check roster",
            instruction="Verify roster reliability.",
            expected_purpose_version=1,
            prediction="The gate can check passes.",
            completion_contract="no_artifact_expected",
            idempotency_key="one-off",
            map_goal_id="aeast",
        ),
    )["map_position"]
    plan = a["plan"]
    plan["unit"] = 0.25
    plan["tasks"][0]["contribution"] = dict(
        work_item_id=pos["work_item_id"], goal_version=1, reason="Single check for both gates."
    )
    plan["edges"][4]["selected"] = False
    plan["edges"][5]["selected"] = True
    wrong = deepcopy(plan)
    wrong["tasks"][0]["contribution"]["goal_version"] = 2
    reject(dict(expected_revision=1, plan=wrong))
    foreign = deepcopy(b["plan"])
    foreign["tasks"][0]["contribution"] = plan["tasks"][0]["contribution"]
    with pytest.raises(ControlPlaneError):
        call("Beta", expected_revision=1, plan=foreign)
    placed = call(expected_revision=1, plan=plan)
    assert nodes(placed)["shared"]["status"] == "unverified"
    assert pos["work_item_id"] not in json.dumps(placed["public_input"])
    assert placed["public_input"]["edges"][5]["selected"] is True
    reconnect()
    assert call() == placed and public() == placed["public_input"]
    reject(dict(expected_revision=2, plan=dict(plan, unit=1)))
    decide(
        "aeast",
        1,
        judgments=[verdict(k) for k in ("roster", "backup", "east", "west", "atomic")],
        observed_use="The attendee presented the same pass at both gates. Only the first entry succeeded.",
    )
    assert call()["plan_state"] == "review_required" and call()["public_input"] is None
    assert public() is None
    plan["goals"][1].update(revision=2, y=60, reason="Only one gate still needs verification.")
    plan["basis"] = "Roster verified, reassess both gates."
    before = facts()
    checked = call(expected_revision=2, plan=plan)
    assert nodes(checked)["shared"]["status"] == "met" and nodes(checked)["shared"]["y"] == 60
    assert nodes(checked)["aeast"]["status"] == "met"
    assert nodes(checked)["afinal"]["status"] == "unverified"
    assert nodes(checked)["awest"]["status"] == "unverified"
    assert facts() == before
    print("One parallel goal met, other and root unverified despite the common result.")
    print(
        "One-off placement remained unverified until Futura observation. Reassessment preserved facts and unit."
    )
    scene = roster()
    scene["future"]["observable_result"] = "Only one admission across both gates."
    decide(
        "afinal",
        1,
        definition=scene,
        direction=dict(
            kind="agreement",
            facts=["Both entrances are open."],
            reason="Requester agreed to cover both.",
        ),
    )
    assert call()["public_input"] is None and call()["tree"] is None
    plan["goals"][0]["revision"] = 2
    plan["basis"] = "New agreement includes both entrances."
    latest = call(expected_revision=3, tree=a["tree"], plan=plan)
    reconnect()
    assert call() == latest and call("Beta") == second
    old = call(plan_revision=3)
    assert old["plan"] == checked["plan"] and old["public_input"] is None
    assert latest["plan"]["previous_revision"] == 3
    assert nodes(latest)["afinal"]["title"] == scene["future"]["observable_result"]
    assert nodes(latest)["shared"]["status"] == "met"
    print(
        "Agreement replaced after revalidation. Historical input preserved, second registration unchanged."
    )
    decide("awest", 1, judgments=[verdict("roster", "unmet")])
    plan["goals"][2]["revision"] = 2
    plan["tasks"][2]["condition"] = "roster"
    plan["tasks"][2]["reason"] = "Check optional route with wrk_hidden"
    before = facts()
    private = call(expected_revision=4, plan=plan)
    assert private["plan_state"] == "current" and nodes(private)["scan"]["status"] == "unmet"
    assert private["public_input"] is None and public() is None and facts() == before
    print("Unmet distinct from unverified. Unsafe display text and partial visibility withheld.")
    plan["tasks"][2]["reason"] = "Check optional route."
    plan["edges"].append(dict(source="scan", target="shared", relation="requires"))
    reject(dict(expected_revision=5, plan=plan))
    assert facts() == before
    print("A met observation cannot depend on an unmet requirement. Original judgments unchanged.")
