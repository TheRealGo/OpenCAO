from copy import deepcopy
from math import sqrt

import pytest

from cao_control_plane.roadmap_metrics import initial_unit, path_length, project_roadmap


def node(key, owner=None, y=0, z=0, status="unmet"):
    return dict(
        id=key,
        title="同名",
        kind="task" if owner else "goal",
        owner=owner,
        y=y,
        z=z,
        status=status,
        criterion="確認",
        reason="必要",
        effect="前進",
    )


def edge(source, target, relation="requires", **extra):
    return dict(source=source, target=target, relation=relation, **extra)


def example():
    return dict(
        root="end",
        unit=10,
        nodes=[
            node("end"),
            node("A", y=2),
            node("B"),
            node("shared", "B"),
            node("a", "A", y=90, z=2),
            node("b", "B"),
        ],
        edges=[
            edge("shared", "a"),
            edge("a", "A"),
            edge("A", "end"),
            edge("shared", "b"),
            edge("b", "B"),
            edge("B", "end"),
        ],
    )


def index(plan):
    return {n["id"]: n for n in plan["nodes"]}


def test_geometry():
    plan = example()
    before = deepcopy(plan)
    assert initial_unit(plan) == 20
    out = project_roadmap(plan)
    assert before == plan
    nodes = index(out)
    assert out["remaining"] == 50
    span = sqrt(1700)
    assert nodes["end"]["distance"] == pytest.approx(50)
    assert nodes["end"]["x"] == pytest.approx(span)
    assert nodes["end"]["y"] == nodes["end"]["z"] == nodes["A"]["y"] == 20
    assert nodes["A"]["z"] == 0
    assert nodes["a"]["input_y"] == 90 and nodes["a"]["input_z"] == 2
    assert nodes["a"]["score_y"] == nodes["a"]["score_z"] == 2
    assert nodes["a"]["reason"] == "必要"
    assert nodes["a"]["y"] == nodes["a"]["z"] == 20
    assert nodes["a"]["distance"] == pytest.approx(sqrt(1225))
    assert nodes["a"]["remaining_x"] == pytest.approx(span / 2)
    assert path_length(out["edges"][1:3]) == pytest.approx(2 * sqrt(1700 / 16 + 400))
    assert nodes["shared"]["preview"] == 20
    assert not nodes["a"]["available"]
    assert nodes["a"]["preview"] is None
    for e in out["edges"]:
        assert 0 < nodes[e["source"]]["x"] < nodes[e["target"]]["x"]
    plan.update(view="XZ", width=320)
    plan["edges"].reverse()
    plan["nodes"].reverse()
    assert index(project_roadmap(plan)) == nodes


def test_parallel_and_confirmation():
    plan = example()
    facts = index(plan)
    facts["shared"]["status"] = "met"
    facts["a"]["status"] = "unverified"
    out = project_roadmap(plan)
    assert (out["remaining"], out["progress"]) == (40, 20)
    assert index(out)["a"]["preview"] == 80
    assert index(out)["b"]["preview"] == 40
    assert facts["a"]["status"] == "unverified"
    facts["a"]["status"] = "met"
    after = project_roadmap(plan)
    assert after["progress"] == index(out)["a"]["preview"]
    assert after["remaining"] == 10
    assert index(after)["b"]["preview"] is None
    for key in ["b", "A", "B"]:
        facts[key]["status"] = "met"
        waiting = project_roadmap(plan)
        assert waiting["remaining"] is waiting["progress"] is None
        assert waiting["confirmation_pending"]
    facts["end"]["status"] = "met"
    final = project_roadmap(plan)
    assert final["remaining"] == index(final)["end"]["distance"] == 0
    assert final["progress"] == 100


def test_alternatives_scoped_to_target():
    plan = example()
    for target, chosen in [("A", "a"), ("B", "b")]:
        plan["edges"] = [e for e in plan["edges"] if e["target"] != target]
        plan["edges"] += [
            edge(chosen, target, "alternative", group="same", selected=True),
            edge("other", target, "alternative", group="same", selected=False),
        ]
    plan["nodes"] += [node("other", "A", z=None), node("help", "B", z=100)]
    plan["edges"].append(edge("help", "end", "supports"))
    out = project_roadmap(plan)
    assert out["remaining"] == 50
    for key in ["help", "other"]:
        assert not index(out)[key]["required"]
        assert index(out)[key]["preview"] is None
    plan["edges"][-3]["selected"] = None
    assert initial_unit(plan) is None
    assert project_roadmap(plan)["remaining"] is None


def test_fixed_scale_across_revisions():
    plan = example()
    plan["unit"] = initial_unit(plan)
    assert project_roadmap(plan)["remaining"] == 100
    plan["nodes"].append(node("extra", "end", z=0))
    plan["edges"].append(edge("extra", "end"))
    assert project_roadmap(plan)["remaining"] == 120
    index(plan)["shared"]["status"] = "met"
    assert project_roadmap(plan)["progress"] == pytest.approx(100 / 6)
    plan["edges"].pop()
    out = project_roadmap(plan)
    assert (out["remaining"], out["progress"]) == (80, 20)
    assert out["unit"] == 20


@pytest.mark.parametrize(("key", "axis"), [("A", "y"), ("a", "z")])
def test_unknown(key, axis):
    plan = example()
    index(plan)[key][axis] = None
    assert initial_unit(plan) is None
    out = project_roadmap(plan)
    assert out["remaining"] is out["progress"] is index(out)["a"]["distance"] is None
    assert out["edges"][0]["length"] is None


def test_empty_and_unscaled():
    plan = example()
    plan["unit"] = None
    assert project_roadmap(plan)["remaining"] is None
    plan["edges"] = []
    assert initial_unit(plan) is None
    assert project_roadmap(plan)["progress"] is None


def test_unequal_routes_and_shortcut():
    plan = example()
    plan["edges"] += [edge("shared", "end"), edge("B", "a")]
    out = project_roadmap(plan)
    nodes = index(out)
    for e in out["edges"]:
        assert 0 < nodes[e["source"]]["x"] < nodes[e["target"]]["x"]
    assert out["remaining"] == 50
    assert nodes["shared"]["x"] == pytest.approx(sqrt(1700) / 6)
    with pytest.raises(ValueError):
        path_length(out["edges"][:1] + out["edges"][2:3])


def test_independent_owner_and_selection():
    plan = example()
    plan["nodes"] += [node("other", "A", z=3), node("help", "B", z=100)]
    plan["edges"][-1:] = [
        edge("help", "end", "supports"),
        edge("B", "end", "alternative", group="pick", selected=False),
        edge("other", "end", "alternative", group="pick", selected=True),
    ]
    out = project_roadmap(plan)
    nodes = index(out)
    assert not nodes["B"]["required"] and not nodes["b"]["required"]
    assert nodes["shared"]["required"]
    assert nodes["other"]["y"] == 20 and nodes["other"]["z"] == 30
    assert out["remaining"] == pytest.approx(10 * (4 + sqrt(14)))
    assert nodes["help"]["x"] < nodes["end"]["x"]
    assert not nodes["help"]["available"]
    # Previously the optional branch halved X twice, landing b on shared at R/4.
    r = out["remaining"]
    span = sqrt(r**2 - 40**2 - 50**2)
    assert nodes["shared"]["x"] == pytest.approx(span / 4)
    assert nodes["b"]["x"] == pytest.approx(span / 2)
    assert nodes["B"]["x"] == pytest.approx(3 * span / 4)
    for e in out["edges"]:
        assert nodes[e["source"]]["x"] < nodes[e["target"]]["x"]
    assert nodes["shared"]["preview"] == pytest.approx(100 / (4 + sqrt(14)))
    assert nodes["other"]["preview"] == pytest.approx(100 * sqrt(14) / (4 + sqrt(14)))
    assert nodes["b"]["preview"] is None
    assert out["unit"] == 10 and out["progress"] == 0

    # A longer unselected branch must not push b left of its prerequisite.
    longer = deepcopy(plan)
    longer["nodes"].append(node("extra", "B", z=100))
    longer["edges"] += [edge("b", "extra"), edge("extra", "B")]
    extended = project_roadmap(longer)
    points = index(extended)
    for e in extended["edges"]:
        assert points[e["source"]]["x"] < points[e["target"]]["x"]
    assert extended["remaining"] == r
    assert initial_unit(longer) == initial_unit(plan)
    assert points["shared"]["preview"] == nodes["shared"]["preview"]
    index(plan)["other"]["z"] = None
    assert path_length(project_roadmap(plan)["edges"][-1:]) is None


def test_repeated_titles_in_independent_products():
    one, two = example(), example()
    index(two)["shared"]["status"] = "met"
    assert project_roadmap(two)["progress"] == 20
    assert project_roadmap(one)["progress"] == 0


def check_box(out):
    nodes = index(out)
    end = nodes[out["root"]]
    assert end["distance"] == pytest.approx(out["remaining"])
    for n in nodes.values():
        if n["required"] and n["status"] != "met":
            for axis in "xyz":
                assert 0 <= n[axis] <= end[axis]
            assert n["distance"] <= out["remaining"] or n["distance"] == pytest.approx(
                out["remaining"]
            )
            assert n["remaining_x"] == pytest.approx(end["x"] - n["x"])
    for e in out["edges"]:
        start, finish = nodes[e["source"]], nodes[e["target"]]
        if start["status"] != "met" and finish["status"] != "met":
            assert start["x"] < finish["x"]


def test_mixed_directions_and_overlapping_projection():
    plan = example()
    plan["nodes"] += [node("direct", "end", z=sqrt(8)), node("excluded", "A", z=100)]
    plan["edges"] += [
        edge("direct", "end", "alternative", group="route", selected=True),
        edge("excluded", "end", "alternative", group="route", selected=False),
    ]
    out = project_roadmap(dict(plan, view="XY"))
    check_box(out)
    nodes = index(out)
    assert nodes == index(project_roadmap(dict(plan, view="XZ")))
    assert out["remaining"] == 80
    assert sum(n["contribution_distance"] or 0 for n in nodes.values()) == pytest.approx(80)
    assert nodes["excluded"]["contribution_distance"] is None
    z = 20 + 10 * sqrt(8)
    span = sqrt(80**2 - 20**2 - z**2)
    expected = {
        "end": (span, 20, z),
        "A": (3 * span / 4, 20, 0),
        "B": (3 * span / 4, 0, 0),
        "a": (span / 2, 20, 20),
        "b": (span / 2, 0, 0),
        "shared": (span / 4, 0, 0),
        "direct": (3 * span / 4, 0, 10 * sqrt(8)),
    }
    for k, point in expected.items():
        assert tuple(nodes[k][axis] for axis in "xyz") == pytest.approx(point)
    assert nodes["direct"]["score_y"] == 0
    assert nodes["direct"]["y"] == nodes["B"]["y"]
    assert nodes["direct"]["z"] != nodes["B"]["z"]
    assert not nodes["excluded"]["required"] and nodes["excluded"]["z"] == 1000
    for key, contribution in [("shared", 10), ("a", 30), ("direct", 30)]:
        prev = out
        index(plan)[key]["status"] = "met"
        out = project_roadmap(plan)
        check_box(out)
        assert index(prev)[key]["contribution_distance"] == pytest.approx(contribution)
        assert prev["remaining"] - out["remaining"] == pytest.approx(contribution)
        assert index(prev)[key]["preview"] == pytest.approx(out["progress"])
    assert index(out)["A"]["input_y"] == 2
    factor = 10 / sqrt(10**2 + 20**2)
    assert out["yz_scale"] == pytest.approx(factor)
    assert index(out)["A"]["y"] == index(out)["end"]["y"] == pytest.approx(20 * factor)
    assert index(out)["end"]["x"] == pytest.approx(10 * factor)


@pytest.mark.parametrize(("score", "height"), [(1, 10), (2, 20), (0, 0), (None, None)])
def test_shared_only_goal_and_unknown_rating(score, height):
    plan = example()
    baseline = project_roadmap(plan)
    plan["nodes"].append(node("C", y=score))
    plan["edges"] += [edge("shared", "C"), edge("C", "end")]
    out = project_roadmap(plan)
    nodes = index(out)
    c = nodes["C"]
    assert c["score_y"] == c["input_y"] == score
    assert out["yz_scale"] == 1
    assert c["y"] == height
    assert c["reason"] == "必要"
    assert nodes["end"]["y"] == 20
    assert out["remaining"] == baseline["remaining"] == 50
    assert out["progress"] == baseline["progress"] == 0
    assert initial_unit(plan) == initial_unit(example()) == 20
    for key, original in index(baseline).items():
        assert nodes[key] == original
    assert out["edges"][:-2] == baseline["edges"]
    assert c["contribution_distance"] is None
    if score == 2:
        assert c["y"] == nodes["A"]["y"] == nodes["a"]["y"]
    if height is None:
        assert c["distance"] is None
        assert all(e["length"] is None for e in out["edges"][-2:])
        return
    check_box(out)
    assert c["distance"] == pytest.approx(sqrt(1700 * 9 / 16 + height**2))
    assert path_length(out["edges"][-2:]) == pytest.approx(
        sqrt(1700 / 4 + height**2) + sqrt(1700 / 16 + (20 - height) ** 2 + 400)
    )


@pytest.mark.parametrize("score", [3, 100])
def test_shared_goal_envelope(score):
    plan = example()
    plan["nodes"].append(node("C", y=score))
    plan["edges"] += [edge("shared", "C"), edge("C", "end")]
    out = project_roadmap(plan)
    check_box(out)
    nodes = index(out)
    assert nodes == index(project_roadmap(dict(plan, view="XZ")))
    assert out["unit"] == 10 and out["remaining"] == 50
    assert out["progress"] == 0 and nodes["shared"]["preview"] == 20
    assert [nodes[k]["contribution_distance"] for k in ("shared", "a", "b")] == [10, 30, 10]
    assert nodes["C"]["score_y"] == nodes["C"]["input_y"] == score
    assert nodes["C"]["reason"] == "必要"
    assert nodes["C"]["contribution_distance"] is None
    # Height 30 fits with X=sqrt(1200). Height 1000 needs a common scale.
    factor = 1 if score == 3 else 50 / sqrt(1001300)
    span = sqrt(1200) if score == 3 else 30 * factor
    assert out["yz_scale"] == pytest.approx(factor)
    assert nodes["end"]["x"] == pytest.approx(span)
    assert nodes["C"]["x"] == pytest.approx(3 * span / 4)
    assert nodes["end"]["y"] == nodes["C"]["y"] == pytest.approx(score * 10 * factor)
    assert nodes["end"]["z"] == nodes["a"]["z"] == pytest.approx(20 * factor)
    assert 0 < nodes["a"]["y"] == nodes["A"]["y"] < nodes["C"]["y"]
    assert nodes["A"]["y"] == pytest.approx(20 * factor)
    assert nodes["a"]["score_z"] == 2 and nodes["a"]["input_y"] == 90
    assert nodes["C"]["distance"] == pytest.approx(
        sqrt((3 * span / 4) ** 2 + (score * 10 * factor) ** 2)
    )
    assert path_length(out["edges"][-2:]) == pytest.approx(
        sqrt((span / 2) ** 2 + (score * 10 * factor) ** 2)
        + sqrt((span / 4) ** 2 + (20 * factor) ** 2)
    )


def test_recompute_envelope_after_confirmation():
    plan = example()
    index(plan)["shared"]["status"] = "met"
    before = project_roadmap(plan)
    check_box(before)
    assert before["yz_scale"] == 1
    index(plan)["a"]["status"] = "met"
    after = project_roadmap(plan)
    check_box(after)
    nodes = index(after)
    assert (
        before["remaining"] - after["remaining"]
        == index(before)["a"]["contribution_distance"]
        == 30
    )
    assert after["progress"] == index(before)["a"]["preview"] == 80
    assert nodes["A"]["score_y"] == 2 and nodes["A"]["status"] == "unmet"
    assert after["unit"] == after["remaining"] == 10
    assert nodes["A"]["y"] == nodes["end"]["y"] == pytest.approx(20 / sqrt(5))
    assert nodes["end"]["x"] == pytest.approx(10 / sqrt(5))
    assert nodes["end"]["z"] == 0
    index(plan)["A"]["status"] = "met"
    restored = project_roadmap(plan)
    check_box(restored)
    assert restored["yz_scale"] == 1 and index(restored)["end"]["x"] == 10


@pytest.mark.parametrize("unit", [0.01, 1, 1e-170, 1e170])
def test_collinear_high_ratings(unit):
    plan = example()
    plan["unit"] = unit
    for key in ("A", "B"):
        index(plan)[key]["y"] = 100
    for key in ("shared", "a", "b"):
        index(plan)[key]["z"] = 100
    out = project_roadmap(plan)
    check_box(out)
    end = index(out)["end"]
    assert end["x"] / unit == pytest.approx(3)
    assert end["y"] / unit == end["z"] / unit == pytest.approx(300)


def test_current_state_and_routes_after_each_confirmation():
    plan = dict(
        root="end",
        unit=10,
        nodes=[
            node("end"),
            node("G", y=2),
            node("A", "G", z=2),
            node("B", "end"),
            node("C", "G", z=2),
            node("D", "end"),
            node("E", "end", z=100),
            node("H", "end", z=100),
        ],
        edges=[
            edge("A", "B"),
            edge("A", "G"),
            edge("B", "G"),
            edge("C", "G"),
            edge("G", "D"),
            edge("D", "end", "alternative", group="pick", selected=True),
            edge("E", "end", "alternative", group="pick", selected=False),
            edge("C", "A", "supports"),
            edge("H", "G", "supports"),
        ],
    )
    assert initial_unit(plan) == 12.5
    facts = index(plan)
    facts["A"]["status"] = "unverified"
    prior = None
    met = set()
    for key, r, progress, next_ids, span, gx in [
        (None, 80, 0, ["A", "C"], sqrt(3200), 2 / 3),
        ("H", 80, 0, ["A", "C"], sqrt(3200), 2 / 3),
        ("A", 50, 37.5, ["B", "C"], sqrt(1700), 1 / 2),
        ("B", 40, 50, ["C"], sqrt(800), 1 / 2),
        ("C", 10, 87.5, ["G"], 10 / sqrt(5), 1 / 3),
        ("G", 10, 87.5, ["D"], 10, 0),
        ("D", None, None, [], None, 0),
        ("end", 0, 100, [], 0, 0),
    ]:
        if key:
            facts[key]["status"] = "met"
            met.add(key)
        out = project_roadmap(plan)
        nodes = index(out)
        assert out["unit"] == 10
        assert (out["remaining"], out["progress"]) == (r, progress)
        assert out["current"] == dict(x=0, y=0, z=0, met=sorted(met), next=next_ids)
        assert all(nodes[k]["x"] > 0 for k in next_ids)
        assert all(nodes[k]["distance"] == 0 and not nodes[k]["available"] for k in met)
        assert nodes["A"]["score_y"] == nodes["A"]["score_z"] == 2
        if key in ("A", "B", "C"):
            prev = index(prior)[key]
            assert prev["preview"] == progress
            assert prior["remaining"] - r == prev["contribution_distance"]
        if span:
            assert nodes["end"]["x"] == pytest.approx(span)
            assert nodes["G"]["x"] == pytest.approx(span * gx)
            assert sum(n["contribution_distance"] or 0 for n in nodes.values()) == r
        if key == "D":
            assert out["confirmation_pending"] and nodes["end"]["available"]
        if key == "A":
            assert nodes["B"]["x"] == nodes["C"]["x"] == pytest.approx(span / 4)
            assert out["edges"][0]["length"] == nodes["B"]["distance"]
        for i, (original, e) in enumerate(zip(plan["edges"], out["edges"], strict=True)):
            assert original.items() <= e.items()
            src, dst = e["source"], e["target"]
            if dst in met:
                assert e["route_state"] == "history"
            elif i >= 6:
                assert e["route_state"] == "inactive"
            elif span is None:
                assert e["route_state"] == "pending"
            else:
                assert e["route_state"] == ("from_current" if src in met else "remaining")
                assert nodes[src]["x"] < nodes[dst]["x"]
        prior = out


def test_preview_without_positions_and_detached_recalculation():
    plan = example()
    plan["unit"] = None
    index(plan)["shared"]["status"] = "verify_outcome"
    before = deepcopy(plan)
    unknown = project_roadmap(plan)
    shared = index(unknown)["shared"]
    assert shared["available"] and shared["preview"] == 20
    assert shared["contribution_distance"] is shared["x"] is None
    assert unknown["current"]["next"] == [] and unknown["progress"] == 0
    assert not unknown["confirmation_pending"]
    assert all(e["route_state"] == "pending" for e in unknown["edges"])
    shared["status"] = "met"
    unknown["edges"].clear()
    assert plan == before
    plan["unit"] = 10
    scaled = project_roadmap(plan)
    assert scaled["current"]["next"] == ["shared"]
    assert scaled["progress"] == 0
    assert index(scaled)["shared"]["preview"] == 20
    index(plan)["shared"]["status"] = "met"
    assert project_roadmap(plan)["progress"] == 20
    assert scaled["current"]["met"] == []
