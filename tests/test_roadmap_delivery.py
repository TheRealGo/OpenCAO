"""Same registered plan through MCP, dashboard API and authenticated edge."""

import json
from copy import deepcopy
from math import sqrt

import httpx
import pytest
from fastapi.testclient import TestClient
from test_dashboard_edge import _bootstrap, _settings
from test_dashboard_read_model import _dashboard_app
from test_goal_graph import roster, verdict
from test_roadmap_plan import packet
from test_worker_business_purpose import _purpose
from test_worker_thread_lifecycle_core import _attached, _revoke_and_reattach_cao

from cao_control_plane.canonical import canonical_sha256
from cao_control_plane.dashboard import DashboardReadModel
from cao_control_plane.dashboard_edge import _edge_snapshot, create_dashboard_edge
from cao_control_plane.dashboard_projects import _public_maps
from cao_control_plane.mcp import MCPServer
from cao_control_plane.roadmap_metrics import initial_unit, project_roadmap


@pytest.fixture
def delivery(system, tmp_path):
    service = system["service"]
    actor = _attached(system)
    server = MCPServer(service)

    def call(label="Alpha", **args):
        return server.call_tool(actor, "cao_project_goal_map", dict(project_label=label, **args))

    def decide(key, revision=0, **args):
        return server.call_tool(
            actor, "cao_decide_shared_goal", dict(goal_id=key, expected_revision=revision, **args)
        )

    def facts():
        with service.db.transaction() as db:
            return [
                tuple(r)
                for r in db.execute(
                    "SELECT sequence,data_json FROM events WHERE aggregate_type IN "
                    "('futura','project_map') ORDER BY sequence"
                )
            ]

    def boards(body):
        return {b["project_label"]: b for b in body["operator"]["goal_maps"]}

    roles = {"Alpha": "produce", "Beta": "use"}
    workers = {}
    for label, prefix in (("Alpha", "a"), ("Beta", "b")):
        directory = tmp_path / label
        directory.mkdir()
        worker = server.call_tool(
            actor,
            "cao_new_worker_thread",
            dict(
                project_label=label, working_directory=str(directory), idempotency_key="new" + label
            ),
        )
        thread = worker["worker_thread_id"]
        _purpose(service, actor, {"thread_id": thread})
        workers[label] = canonical_sha256(["dashboard-worker", thread])
        binding = dict(
            node="roster",
            worker_thread_id=thread,
            purpose_version=1,
            criterion_id="reliability",
            role=roles[label],
        )
        for goal in packet(prefix)["plan"]["goals"]:
            links = [binding] if goal["id"] == prefix + "east" else []
            decide(goal["id"], definition=roster(), bindings=links)
        assert "roadmap" not in call(label)

    app, token = _dashboard_app(system)
    beta = call("Beta", **packet("b"))
    a = packet("a")
    plan = a["plan"]
    plan["edges"][4]["selected"] = False
    plan["edges"][5]["selected"] = True
    plan["tasks"][2]["condition"] = "roster"

    def compare(stage, prior_points=()):
        nonlocal actor, server
        actor = _revoke_and_reattach_cao(system, actor, suffix="a")
        server = MCPServer(service)
        before = facts()
        current = call()
        assert call("Beta") == beta
        edge = create_dashboard_edge(
            _settings([], dashboard_bearer=token, transport=httpx.ASGITransport(app=app))
        )
        with TestClient(edge, base_url="http://localhost") as client:
            _bootstrap(client)
            response = client.get("/dashboard/api/snapshot")
            assert response.status_code == 200, response.text
            body = response.json()
        assert before == facts() and call() == current
        maps = boards(body)
        assert set(maps) == {"Alpha", "Beta"}
        goals = {g["display_ref"]: g for g in body["operator"]["shared_goals"]}
        for label, board in maps.items():
            if "roadmap" not in board:
                continue
            graph = board["roadmap"]
            shared = graph["nodes"][3]
            owner = goals[shared["owner"]]
            links = next(n["links"] for n in owner["nodes"] if n["title"] == "roster works")
            assert all(not n["links"] for n in owner["nodes"] if n["title"] != "roster works")
            assert links == [dict(worker=workers[label], role=roles[label])]
            branches = [e for e in graph["edges"] if e["source"] == shared["id"]]
            assert len(branches) == 2
            assert {e["target"] for e in branches} == {
                step["goal"] for step in board["steps"] if step["relation"] == "requires"
            }
            assert all(
                set(e) - {"route_state"} == {"source", "target", "relation", "length"}
                for e in branches
            )
            print(stage, label, links[0]["role"], "shared branches", len(branches))
        assert maps["Beta"]["roadmap"] == beta["roadmap"]
        assert beta["roadmap"]["unit"] is beta["roadmap"]["progress"] is None
        assert beta["roadmap"]["confirmation_pending"] is False
        for private in ("wrk_hidden", plan["basis"], "aeast", "bwest", '"scan"', '"route"'):
            assert private not in json.dumps(maps)
        if stage == "await_review":
            assert current["plan_state"] == "review_required"
            assert current["public_input"] is None
            east, west = (goals[n["id"]] for n in prior_points)
            assert west["status"] == "verify_outcome"
            roster_node = next(n for n in east["nodes"] if n["title"] == "roster works")
            assert roster_node["status"] == "met"
            assert roster_node["links"] == [dict(worker=workers["Alpha"], role="produce")]
            print(stage, "dashboard roster met, west verify_outcome, role produce")
        if current["public_input"] is None:
            assert "roadmap" not in current and "roadmap" not in maps["Alpha"]
            print(stage, current["plan_state"], "withheld")
            return None
        board = maps["Alpha"]
        if stage == "verify_use":
            assert current["plan"]["conditions"]["use"] == "entry"
            saved = {n["id"]: n for n in current["plan"]["input"]["nodes"]}
            assert saved["awest"]["status"] == saved["use"]["status"] == "verify_outcome"
            waiting = [n for n in current["roadmap"]["nodes"] if n["status"] == "verify_outcome"]
            assert [n["kind"] for n in waiting] == ["goal", "task"]
            goal, task = waiting
            assert task["owner"] == goal["id"] and task["required"] and task["available"]
            assert goals[goal["id"]]["status"] == "verify_outcome"
            assert all(n["status"] == "met" for n in goals[goal["id"]]["nodes"])
            print(
                stage,
                "MCP goal and task verify_outcome, dashboard roadmap present",
                "roadmap" in board,
            )
            assert "roadmap" in board
        r = board["roadmap"]
        assert r == current["roadmap"] == project_roadmap(current["public_input"])
        if stage == "verify_use":
            for point in waiting:
                bad = deepcopy(r)
                next(n for n in bad["nodes"] if n["id"] == point["id"])["status"] = "unknown"
                board["roadmap"] = bad
                filtered = boards(_edge_snapshot(body))
                assert "roadmap" not in filtered["Alpha"]
                assert filtered["Beta"]["roadmap"] == beta["roadmap"]
            board["roadmap"] = r
            print("Invalid goal and task status withheld independently")
        if stage == "parallel":
            for bad in (beta["roadmap"], dict(r, basis="private"), deepcopy(r)):
                if bad == r:
                    bad["nodes"][0]["reason"] = "Hidden wrk_hidden"
                board["roadmap"] = bad
                filtered = boards(_edge_snapshot(body))
                assert "roadmap" not in filtered["Alpha"]
                assert filtered["Beta"]["roadmap"] == beta["roadmap"]
            board["roadmap"] = r
        assert r["unit"] == current["plan"]["unit"] == current["plan"]["input"]["unit"]
        assert {s["goal"] for s in board["steps"]} == {
            n["id"] for n in r["nodes"] if n["kind"] == "goal"
        }
        assert not {n["id"] for n in r["nodes"]} & {n["id"] for n in beta["roadmap"]["nodes"]}
        print(
            stage,
            {k: r[k] for k in ("unit", "progress", "remaining", "confirmation_pending")},
            [(n["status"], n["preview"]) for n in r["nodes"] if n["kind"] == "task"],
        )
        return r

    return call, decide, compare, a


def test_delivery(delivery):
    call, decide, compare, a = delivery
    plan = a["plan"]
    call(**a)
    unknown = compare("unrated")
    assert unknown["progress"] is unknown["unit"] is None and not unknown["confirmation_pending"]
    plan["goals"][2]["y"] = 50
    saved = call(expected_revision=1, plan=plan)
    first = compare("parallel")
    unit = first["unit"]
    assert unit == initial_unit(saved["plan"]["input"]) and first["remaining"] == pytest.approx(100)
    assert first["progress"] == 0
    shared, _, scan, _ = first["nodes"][3:]
    assert shared["available"] and scan["available"] and shared["preview"] is not None
    assert sum(e["source"] == shared["id"] for e in first["edges"]) == 2
    decide("aeast", 1, judgments=[verdict("roster")])
    assert compare("stale") is None
    plan["goals"][1]["revision"] = 2
    call(expected_revision=2, plan=plan)
    actual = compare("east")
    assert actual["progress"] == shared["preview"]
    assert actual["nodes"][3]["status"] == "met"
    assert actual["nodes"][5]["status"] == "unverified"
    assert actual["remaining"] < first["remaining"] and actual["unit"] == unit
    assert "roadmap" not in call(plan_revision=2)

    changed = roster()
    changed["future"]["observable_result"] = "Only one admission across both gates."
    decide(
        "afinal",
        1,
        definition=changed,
        direction=dict(kind="agreement", facts=["Both entrances are open."], reason="Cover both."),
    )
    assert compare("agreement") is None
    plan["goals"][0]["revision"] = 2
    plan["goals"][2]["y"] = 90
    plan["basis"] = "New privately reviewed agreement."
    revised = call(expected_revision=3, tree=a["tree"], plan=plan)
    updated = compare("reassessed")
    assert updated["unit"] == unit != initial_unit(revised["plan"]["input"])
    assert updated["progress"] != actual["progress"]
    decide("awest", 1, judgments=[verdict("roster")])
    plan["goals"][2]["revision"] = 2
    call(expected_revision=4, plan=plan)
    pending = compare("pending")
    assert pending["confirmation_pending"] is True and pending["progress"] is None
    assert pending["nodes"][0]["status"] == "unverified"
    assert pending["remaining"] is None
    plan["tasks"].append(
        dict(plan["tasks"][2], id="use", condition="entry", criterion="entry works")
    )
    plan["edges"].append(dict(source="use", target="awest", relation="requires"))
    plan["basis"] = "Confirm actual use at the west entrance."
    call(expected_revision=5, plan=plan)
    unobserved = compare("use_unverified")
    assert unobserved["nodes"][-1]["status"] == "unverified"
    decide(
        "awest", 2, judgments=[verdict(k) for k in ("backup", "east", "west", "atomic", "speed")]
    )
    plan["goals"][2]["revision"] = 3
    call(expected_revision=6, plan=plan)
    waiting = compare("verify_use")
    assert waiting["progress"] == unobserved["progress"] < 100
    assert waiting["remaining"] == unobserved["remaining"] > 0
    assert not waiting["confirmation_pending"] and waiting["unit"] == unit
    decide(
        "awest",
        3,
        observed_use="The attendee presented the same pass at both gates. Only the first entry succeeded.",
    )
    assert compare("use_stale") is None
    plan["goals"][2]["revision"] = 4
    call(expected_revision=7, plan=plan)
    confirmed = compare("use_observed")
    assert confirmed["nodes"][2]["status"] == confirmed["nodes"][-1]["status"] == "met"
    assert confirmed["confirmation_pending"] and confirmed["progress"] is None
    plan["tasks"][0]["reason"] = "Hidden wrk_hidden"
    call(expected_revision=8, plan=plan)
    assert compare("private") is None


@pytest.mark.parametrize("west_y", [50, 10], ids=["standard", "scaled"])
def test_advance_after_prerequisite(delivery, west_y):
    call, decide, compare, a = delivery
    plan = a["plan"]
    west = decide(
        "awest", 1, judgments=[verdict(k) for k in ("roster", "backup", "east", "west", "atomic")]
    )
    assert west["status"] == "verify_outcome"
    plan["goals"][2].update(y=west_y, revision=west["revision"])
    plan["tasks"][2].update(condition="speed", criterion="speed works")
    plan["tasks"].append(
        dict(plan["tasks"][2], id="use", condition="entry", criterion="entry works")
    )
    plan["edges"].append(dict(source="use", target="awest", relation="requires"))
    call(**a)

    def observe(stage):
        graph = compare(stage)
        view = call()
        assert view["plan_state"] == "current" and graph == view["roadmap"]

        def check_wire(left, right, path=""):
            if type(left) is not type(right):
                assert type(left) is int and type(right) is float and left == right == 0
                assert path.rsplit(".", 1)[-1] in {"input_z", "score_y", "score_z"}
                print("MCP 0 / dashboard 0.0", path)
            elif isinstance(left, dict):
                for key in left:
                    check_wire(left[key], right[key], f"{path}.{key}")
            elif isinstance(left, list):
                for i, (a, b) in enumerate(zip(left, right, strict=True)):
                    check_wire(a, b, f"{path}[{i}]")
            else:
                assert canonical_sha256(left) == canonical_sha256(right)

        check_wire(view["roadmap"], graph)
        revision = view["plan"]["revision"]
        assert revision == view["revision"] == (1 if stage == "before" else 2)
        assert call(plan_revision=revision)["plan"] == view["plan"]
        assert view["plan"]["versions"] == {g["goal_id"]: g["revision"] for g in view["goals"]}
        print(
            stage,
            "west_y",
            west_y,
            "saved plan",
            revision,
            "yz_scale",
            graph["yz_scale"],
            "MCP",
            canonical_sha256(view["roadmap"]),
            "dashboard",
            canonical_sha256(graph),
        )
        names = {
            n["id"]: raw["id"]
            for n, raw in zip(graph["nodes"], view["plan"]["input"]["nodes"], strict=True)
        }
        points = {names[n["id"]]: n for n in graph["nodes"]}
        assert points["awest"]["status"] == points["use"]["status"] == "verify_outcome"
        assert points["scan"]["status"] == "unverified"
        assert not graph["confirmation_pending"]
        current = graph["current"]
        assert (current["x"], current["y"], current["z"]) == (0, 0, 0)
        met = {names[key] for key in current["met"]}
        assert met == (set() if stage == "before" else {"shared"})
        candidates = {names[key] for key in current["next"]}
        assert candidates == {k for k, n in points.items() if n["available"]}
        routes = {
            (names[e["source"]], names[e["target"]]): e["route_state"] for e in graph["edges"]
        }
        for target in ("aeast", "awest"):
            assert routes["shared", target] == (
                "remaining" if stage == "before" else "from_current"
            )
        assert routes["scan", "awest"] == routes["use", "awest"] == "remaining"
        assert routes["aeast", "afinal"] == "remaining"
        assert points["scan"]["contribution_distance"] > 0
        print(
            stage,
            "origin",
            (current["x"], current["y"], current["z"]),
            "met",
            sorted(met),
            "routes",
            routes,
        )
        assert {"scan", "use"} <= candidates
        edges = {(names[e["source"]], names[e["target"]]): e["length"] for e in graph["edges"]}
        assert ("shared", "aeast") in edges and ("aeast", "afinal") in edges
        print(stage, "revision", view["revision"], "next", sorted(candidates))
        for key, n in points.items():
            if n["required"]:
                print(
                    key,
                    {
                        field: n[field]
                        for field in (
                            "status",
                            "x",
                            "y",
                            "z",
                            "distance",
                            "remaining_x",
                            "contribution_distance",
                            "preview",
                        )
                    },
                )
        print(stage, "edge lengths", edges)
        return graph, points, candidates, edges

    before, original, available, paths = observe("before")
    assert available == {"shared", "scan", "use"}
    shared = original["shared"]
    assert shared["preview"] is not None and shared["x"] > 0
    saved = call()
    decide("aeast", 1, judgments=[verdict("roster")])
    # Read both surfaces before any replacement, including a fresh attachment.
    stale = call()
    assert stale["plan_state"] == "review_required" and "roadmap" not in stale
    assert stale["plan"] == saved["plan"]
    assert compare("await_review", (original["aeast"], original["awest"])) is None
    assert call() == stale
    revisions = {g["goal_id"]: g["revision"] for g in stale["goals"]}
    assert {k for k, v in stale["plan"]["versions"].items() if v != revisions[k]} == {"aeast"}
    print("review", stale["plan"]["versions"], "latest", revisions)
    plan["goals"][1]["revision"] = revisions["aeast"]
    plan["basis"] = "Roster confirmed. Keep both entrances and the west use check."
    call(expected_revision=stale["revision"], plan=plan)
    after, current, next_steps, new_paths = observe("refreshed")
    assert next_steps == {"aeast", "scan", "use"}
    assert before["yz_scale"] == 1
    if west_y == 10:
        assert 0 < after["yz_scale"] < 1
    else:
        assert after["yz_scale"] == 1
    assert current["scan"]["contribution_distance"] == original["scan"]["contribution_distance"]
    assert current["shared"]["contribution_distance"] is None
    assert all(current["shared"][axis] == 0 for axis in ("x", "y", "z", "distance"))
    assert current["shared"]["status"] == "met" and current["shared"]["x"] == 0
    assert current["shared"]["preview"] is None
    assert current["aeast"]["status"] == "unverified"
    assert current["aeast"]["x"] < original["aeast"]["x"]
    assert current["scan"]["preview"] != original["scan"]["preview"]
    assert after["unit"] == before["unit"] and after["remaining"] < before["remaining"]
    assert after["progress"] == shared["preview"]
    assert paths.keys() == new_paths.keys()
    assert paths["aeast", "afinal"] != new_paths["aeast", "afinal"]
    old = call(plan_revision=saved["plan"]["revision"])
    assert old["plan_state"] == "historical" and "roadmap" not in old
    assert call()["roadmap"] == after


def test_extended_roadmap_wire_format(delivery, system):
    """Format examples only. No replacement of the supervisor's calculation."""
    call, decide, compare, a = delivery
    east = decide(
        "aeast",
        1,
        judgments=[verdict(k) for k in ("roster", "backup", "east", "west", "atomic")],
        observed_use="The attendee presented the same pass at both gates. Only the first entry succeeded.",
    )
    a["plan"]["goals"][1]["revision"] = east["revision"]
    a["plan"]["goals"][2]["y"] = 50
    call(**a)
    original = compare("registered")
    body = DashboardReadModel(system["service"]).snapshot()
    operator = body["operator"]
    visible = {g["display_ref"]: g["title"] for g in operator["shared_goals"]}

    def maps(items):
        return {b["project_label"]: b for b in items}

    boards = maps(operator["goal_maps"])
    assert boards["Alpha"]["roadmap"] == original
    other = boards["Beta"]["roadmap"]
    example = deepcopy(original)
    _, east, west, shared, _, scan, _ = example["nodes"]
    assert shared["status"] == east["status"] == "met" and scan["available"]
    example["current"] = dict(x=0, y=0, z=0, met=[shared["id"], east["id"]], next=[scan["id"]])
    for point in example["nodes"]:
        point.update(
            input_y=None, input_z=None, score_y=None, score_z=None, contribution_distance=None
        )
    scan.update(input_y=50, input_z=45, score_y=0, score_z=31.25, contribution_distance=12.75)
    states = [
        "from_current",
        "remaining",
        "history",
        "from_current",
        "inactive",
        "pending",
        "inactive",
    ]
    for edge, state in zip(example["edges"], states, strict=True):
        edge["route_state"] = state
    assert example["edges"][3]["source"] == shared["id"]
    assert example["edges"][3]["target"] == west["id"]

    def check(value, accepted):
        snapshot = deepcopy(body)
        items = snapshot["operator"]["goal_maps"]
        maps(items)["Alpha"]["roadmap"] = deepcopy(value)
        for result in (
            _public_maps(items, visible),
            _edge_snapshot(snapshot)["operator"]["goal_maps"],
        ):
            delivered = maps(result)
            assert delivered["Beta"]["roadmap"] == other
            if accepted:
                assert "roadmap" in delivered["Alpha"]
                assert delivered["Alpha"]["roadmap"] == value
            else:
                assert "roadmap" not in delivered["Alpha"]

    check(original, True)
    example.pop("yz_scale", None)
    check(example, True)
    check(dict(example, yz_scale=1), True)
    # Wire example with already corrected coordinates, never a substitute scorer.
    corrected = deepcopy(example)
    corrected["yz_scale"] = 1 / sqrt(5)
    point = next(n for n in corrected["nodes"] if n["id"] == scan["id"])
    point.update(y=22.360679774997898, z=20.12461179749811)
    check(corrected, True)
    print(
        "Wire only: omitted, 1 and",
        corrected["yz_scale"],
        "unchanged at both boundaries",
        {k: point[k] for k in ("x", "y", "z", "contribution_distance")},
    )
    for invalid in (None, True, "1", 0, -0.1, 1.01, float("inf"), float("nan")):
        check(dict(example, yz_scale=invalid), False)
    point["y_conflict"] = True
    check(corrected, False)
    print("Invalid scales and non-public y_conflict rejected")
    print("Wire only: legacy and extended maps identical to input at both boundaries", states)
    for field in ("met", "next"):
        for ref in (other["root"], "wrk_hidden"):
            bad = deepcopy(example)
            bad["current"][field].append(ref)
            check(bad, False)
    for path, field, value in [
        ((), "current", None),
        (("current",), "met", [scan["id"]]),
        (("current",), "next", [east["id"]]),
        (("current",), "next", [scan["id"], scan["id"]]),
        (("current",), "reason", "private"),
        (("edges", 3), "route_state", None),
        (("current",), "x", 1),
        (("edges", 3), "route_state", "private"),
        (("nodes", 0), "input_y", True),
        (("nodes", 0), "score_z", "hidden"),
        (("nodes", 0), "contribution_distance", float("inf")),
        (("nodes", 0), "basis", "private"),
    ]:
        bad = deepcopy(example)
        item = bad
        for key in path:
            item = item[key]
        item[field] = value
        check(bad, False)
    print(
        "Other-product and private references, invalid origin, labels, fields and numbers withheld"
    )
