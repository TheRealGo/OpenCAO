import json
import subprocess
from pathlib import Path

import pytest
from test_goal_graph import choice, roster, verdict
from test_worker_business_purpose import _purpose, _worker
from test_worker_thread_lifecycle_core import (
    _attached,
    _revoke_and_reattach_cao,
    _seed_managed_thread,
)

from cao_control_plane.dashboard import DashboardReadModel
from cao_control_plane.dashboard_edge import _operator_view
from cao_control_plane.errors import ConflictError, ControlPlaneError, ValidationError
from cao_control_plane.mcp import MCPServer, _ToolInputSchemaError


def test_project_map_round_trip_and_drill_down(system):
    service, actor, first = _worker(system)
    server = MCPServer(service)

    def call(**args):
        return server.call_tool(actor, "cao_project_goal_map", args)

    def decide(key, **args):
        return server.call_tool(
            actor,
            "cao_decide_shared_goal",
            dict(goal_id=key, expected_revision=0, definition=roster(), **args),
        )

    def send(worker, title, **args):
        return server.call_tool(
            actor,
            "cao_instruct_worker_thread",
            dict(
                worker_thread_id=worker["thread_id"],
                title=title,
                instruction="Check the admission safeguard " + title,
                expected_purpose_version=1,
                prediction="Both entrances will block.",
                completion_contract="no_artifact_expected",
                idempotency_key=title,
                **args,
            ),
        )

    _purpose(service, actor, first)
    second = _seed_managed_thread(system, actor, ordinal=8102)
    decide("root")
    for key, worker in [("east", first), ("west", second)]:
        decide(
            key,
            bindings=[
                dict(
                    node="roster",
                    worker_thread_id=worker["thread_id"],
                    purpose_version=1,
                    criterion_id="reliability",
                    role="produce",
                )
            ],
            allocations=[choice("roster", "today")],
        )
    branches = [dict(parent="root", child=k, relation="requires") for k in ("east", "west")]
    tree = dict(root="root", branches=branches)
    with pytest.raises(ValidationError):
        call(expected_revision=0, tree=tree)
    assert call()["tree"] is None and call()["revision"] == 0
    assert set(call()["outside"]) == {"root", "east", "west"}
    old = send(first, "Existing")

    assert old["map_position"]["goal_id"] == "east"
    new = send(second, "Explicit", map_goal_id="root")
    assert new["map_position"]["goal_id"] == "root"
    assert new["map_position"]["assigned"] == ["west"]
    again = _attached(system, suffix="again")
    result = MCPServer(service).call_tool(again, "cao_project_goal_map", {})
    assert result["tree"] is None and result["instructions"] == []

    decide(
        "also",
        bindings=[
            dict(
                node="roster",
                worker_thread_id=first["thread_id"],
                purpose_version=1,
                criterion_id="reliability",
                role="produce",
            )
        ],
        allocations=[choice("roster", "today")],
    )
    ambiguous = send(first, "Ambiguous")["map_position"]
    assert ambiguous["assigned"] == ["also", "east"] and ambiguous["goal_id"] is None
    third = _seed_managed_thread(system, actor, ordinal=8103)
    orphan = send(third, "Independent")["map_position"]
    assert not orphan["assigned"] and orphan["goal_id"] is None
    with pytest.raises(ControlPlaneError):
        send(third, "Rejected", map_goal_id="missing")
    assert len(call()["instructions"]) == 4
    other = _attached(system, suffix="b")
    assert server.call_tool(other, "cao_project_goal_map", {})["instructions"] == []
    server.call_tool(
        other,
        "cao_decide_shared_goal",
        dict(goal_id="east", expected_revision=0, definition=roster()),
    )
    with pytest.raises(ValidationError):
        server.call_tool(
            other,
            "cao_project_goal_map",
            dict(expected_revision=0, tree=dict(root="east", branches=[])),
        )
    assert server.call_tool(other, "cao_project_goal_map", {})["tree"] is None
    place = dict(work_item_id=orphan["work_item_id"], goal_version=1, goal_id="east")
    with pytest.raises(ConflictError):
        server.call_tool(other, "cao_project_goal_map", dict(expected_revision=0, placement=place))
    with pytest.raises(ConflictError):
        server.call_tool(again, "cao_project_goal_map", dict(expected_revision=0, placement=place))
    with pytest.raises(ValidationError):
        server.call_tool(system["worker"], "cao_project_goal_map", {})
    with pytest.raises(ConflictError):
        call(expected_revision=0, placement=dict(place, goal_version=2))
    decide(
        "past",
        judgments=[verdict(k) for k in ("roster", "backup", "east", "west", "atomic")],
        observed_use="The attendee presented the same pass at both gates. Only the first entry succeeded.",
    )
    server.call_tool(
        actor,
        "cao_decide_shared_goal",
        dict(goal_id="past", expected_revision=1, counterevidence="Duplicate entry observed."),
    )

    def original():
        with service.db.connection_scope() as db:
            return db.execute(
                "SELECT * FROM events WHERE event_type LIKE 'futura.%' ORDER BY sequence"
            ).fetchall()

    before = original()
    saved = call(expected_revision=0, placement=place)
    assert saved["tree"] is None and saved["revision"] == 1
    assert saved["last_met_conditions"]["past"][-1]["status"] == "met"
    assert saved["last_met"] == {"past": 1}
    assert next(g for g in saved["goals"] if g["goal_id"] == "past")["status"] == "unmet"
    assert (
        next(i for i in saved["instructions"] if i["title"] == "Independent")["goal_id"] == "east"
    )
    stale = actor
    actor = _revoke_and_reattach_cao(system, actor, suffix="a")
    with pytest.raises(ControlPlaneError):
        server.call_tool(stale, "cao_project_goal_map", {})
    assert call() == saved
    body = DashboardReadModel(service).snapshot()
    view = _operator_view(body)
    assert view["goal_maps"] == body["operator"]["goal_maps"]
    assert original() == before
    for item in next(m for m in view["goal_maps"] if m["instructions"])["instructions"]:
        history = DashboardReadModel(service).work_history(work=item["display_ref"])
        assert history["work"]["work_title"] == item["title"]
    board = next(m for m in view["goal_maps"] if m["instructions"])
    assert len(board["instructions"]) == 4
    assert all(x["work_item_id"] not in json.dumps(view) for x in saved["instructions"])
    assert (
        next(i for i in board["instructions"] if i["title"] == "Existing")["source"] == "assignment"
    )
    assert next(i for i in board["instructions"] if i["title"] == "Ambiguous")["goal"] is None
    print(
        "Reconnected, same title, distinct scopes, ambiguity, historical met then unmet, unchanged Futura events"
    )
    tests = Path(__file__).parent
    subprocess.run(
        [
            "node",
            str(tests / "dashboard_reading_runtime.mjs"),
            str(tests.parent / "src/cao_control_plane/static/dashboard.js"),
            "--map",
        ],
        input=json.dumps([view, None]),
        text=True,
        check=True,
    )
    reset = call(expected_revision=1, placement=dict(place, goal_id=None))
    assert next(i for i in reset["instructions"] if i["title"] == "Independent")["goal_id"] is None
    assert original() == before
    print("Explicit return to unplaced passed")


def test_root_needs_registered_name_and_agreed_result(system, tmp_path):
    service, actor, worker = _worker(system)
    _purpose(service, actor, worker)
    server = MCPServer(service)

    def call(**args):
        return server.call_tool(actor, "cao_project_goal_map", args)

    def decide(key, outcome, rev=0, **fields):
        scene = roster()
        scene["future"]["observable_result"] = outcome
        server.call_tool(
            actor,
            "cao_decide_shared_goal",
            dict(goal_id=key, definition=scene, expected_revision=rev, **fields),
        )

    def reconnect():
        nonlocal actor
        actor = _revoke_and_reattach_cao(system, actor, suffix="a")

    def screen(count):
        view = _operator_view(DashboardReadModel(service).snapshot())
        roots = [
            (m["project_label"], s)
            for m in view["goal_maps"]
            for s in m["steps"]
            if s["relation"] == "root"
        ]
        assert len(roots) == count and all(label == "入場管理" for label, _ in roots)
        assert any(
            i["title"] == "Independent" and i["goal"] is None
            for m in view["goal_maps"]
            for i in m["instructions"]
        )
        return view

    def records():
        return service.db.fetchone(
            "SELECT count(*) FROM events WHERE aggregate_type='project_map'"
        )[0]

    decide("gate", "最初の入場だけが成功する")
    decide("branch", "再入場を検出する")
    decide("pending", "未定")
    server.call_tool(
        actor,
        "cao_instruct_worker_thread",
        dict(
            worker_thread_id=worker["thread_id"],
            title="Independent",
            instruction="Measure service reliability.",
            expected_purpose_version=1,
            prediction="Service remains available.",
            completion_contract="no_artifact_expected",
            idempotency_key="pending",
        ),
    )
    tree = dict(root="gate", branches=[dict(parent="gate", child="branch", relation="requires")])
    for label in [None, "", "未分類", "案件未指定", "入場管理"]:
        with pytest.raises((ControlPlaneError, _ToolInputSchemaError)):
            call(project_label=label, expected_revision=0, tree=tree)
    reconnect()
    assert records() == 0 and call()["tree"] is None and call()["registered_projects"] == []
    assert set(call()["outside"]) == {"gate", "branch", "pending"}
    zero = screen(0)
    root = tmp_path / "registered"
    root.mkdir()
    for index, label in enumerate(["所属不明", "未分類", "案件未指定", "入場管理"]):
        server.call_tool(
            actor,
            "cao_new_worker_thread",
            dict(project_label=label, working_directory=str(root), idempotency_key=f"new{index}"),
        )
    for label in [None, "所属不明", "未分類", "案件未指定"]:
        with pytest.raises(ControlPlaneError):
            call(project_label=label, expected_revision=0, tree=tree)

    def product(**args):
        return call(project_label="入場管理", **args)

    for invalid in [
        dict(root="pending", branches=[]),
        dict(root="gate", branches=tree["branches"] * 2),
        dict(
            root="gate",
            branches=[
                dict(parent="pending", child="branch", relation="requires"),
                dict(parent="branch", child="pending", relation="requires"),
            ],
        ),
        dict(root="gate", branches=[dict(parent="branch", child="gate", relation="requires")]),
        dict(root="gate", branches=[dict(parent="gate", child="unknown", relation="requires")]),
    ]:
        with pytest.raises(ValidationError):
            product(expected_revision=0, tree=invalid)
    assert records() == 0 and product()["tree"] is None
    # Anonymous registration whose last membership has already gone.
    with service.db.transaction() as db:
        db.execute("""
            INSERT INTO worker_project_roots(principal_id,scope,label,workspace_ref)
            SELECT principal_id,scope,'登録のみ',workspace_ref FROM worker_project_roots
            WHERE label='入場管理'
        """)
    registered = screen(0)
    assert {m["project_label"] for m in registered["goal_maps"] if m["project_label"]} == {
        "入場管理", "登録のみ"
    }
    saved = product(expected_revision=0, tree=tree)
    assert saved["overall_outcome"] == "最初の入場だけが成功する"
    with pytest.raises(ConflictError):
        product(expected_revision=0, tree=tree)
    reconnect()
    assert records() == 1 and product() == saved and call()["tree"] is None
    active = screen(1)
    with pytest.raises(ValidationError, match="explicit agreement"):
        decide("gate", "二重入場を防ぐ", 1)
    assert records() == 1 and product() == saved
    decide(
        "gate",
        "二重入場を防ぐ",
        1,
        direction=dict(
            kind="agreement",
            facts=["入場担当者が複数の入口での二重入場を確認した。"],
            reason="依頼者が二重入場の防止を新しい到達点として合意した。",
        ),
    )
    assert product()["tree"] is None
    assert product()["prior_relations"] == tree["branches"]
    changed = screen(0)
    reconnect()
    assert records() == 1 and product()["tree"] is None
    assert product(expected_revision=1, tree=tree)["overall_outcome"] == "二重入場を防ぐ"
    reconnect()
    assert product()["tree"] == tree
    final = screen(1)
    tests = Path(__file__).parent
    subprocess.run(
        [
            "node",
            str(tests / "dashboard_reading_runtime.mjs"),
            str(tests.parent / "src/cao_control_plane/static/dashboard.js"),
            "--roots",
        ],
        input=json.dumps([zero, [registered, active, changed, final]]),
        text=True,
        check=True,
    )
    print(
        "Rejected missing, unknown and placeholder projects, unset outcome, duplicate, cyclic, unknown and stale choices. Zero invalid writes."
    )


@pytest.mark.parametrize("merge", [False, True])
def test_project_graph_scale(system, tmp_path, merge):
    """Persist a real tree and Work. Pad only the anonymous historical display input."""
    service, actor, worker = _worker(system)
    _purpose(service, actor, worker)
    server = MCPServer(service)

    def call(tool, **args):
        return server.call_tool(actor, "cao_" + tool, args)

    call(
        "instruct_worker_thread",
        worker_thread_id=worker["thread_id"],
        title="旧依頼 検索対象",
        instruction="Measure service reliability.",
        expected_purpose_version=1,
        prediction="Service remains available.",
        completion_contract="no_artifact_expected",
        idempotency_key="search",
    )
    path = tmp_path / "registered"
    path.mkdir()
    call(
        "new_worker_thread",
        project_label="長文検査",
        working_directory=str(path),
        idempotency_key="new",
    )
    edges = []
    for n in range(17):
        definition = roster()
        definition["future"]["observable_result"] = (
            f"第{n}目標 " + "受付に必要な記録を照合する。" * (18 if n in (1, 4, 10) else 1)
        )
        call("decide_shared_goal", goal_id=f"g{n}", expected_revision=0, definition=definition)
        if n:
            edges.append(
                dict(
                    parent=f"g{(n - 1) // 3}",
                    child=f"g{n}",
                    relation=["requires", "supports", "alternative"][n % 3],
                )
            )
    if merge:
        edges.extend([
            dict(parent="g0", child="g13", relation="alternative"),
            dict(parent="g2", child="g13", relation="requires"),
        ])
    tree = dict(root="g0", branches=edges)
    call("project_goal_map", project_label="長文検査", expected_revision=0, tree=tree)
    actor = _revoke_and_reattach_cao(system, actor, suffix="a")
    assert call("project_goal_map", project_label="長文検査")["tree"] == tree
    model = DashboardReadModel(service)
    snapshot = model.snapshot()
    pending = next(m for m in snapshot["operator"]["goal_maps"] if m["project_label"] is None)
    (actual,) = pending["instructions"]
    assert not actual["goal"]
    from cao_control_plane.dashboard_edge import _edge_work_history

    detail = _edge_work_history(model.work_history(work=actual["display_ref"]))
    assert detail["work"]["work_title"] == actual["title"]
    pending["instructions"][:0] = [
        dict(
            actual,
            display_ref=f"{i:064x}",
            title=f"旧依頼 {i:04}" + (" 検索対象" if i < 25 else ""),
        )
        for i in range(4500)
    ]
    view = _operator_view(snapshot)
    if merge:
        from copy import deepcopy

        board = next(m for m in view["goal_maps"] if m["project_label"])
        joined = next(s for s in board["steps"] if s["additional_parents"])
        assert len(joined["additional_parents"]) == 2
        assert {joined["relation"], *(e["relation"] for e in joined["additional_parents"])} == {
            "requires", "alternative", "supports"
        }
        assert _operator_view({"operator": view})["goal_maps"] == view["goal_maps"]
        for invalid in (joined["parent"], joined["goal"], "f" * 64):
            malformed = deepcopy(view)
            bad = next(s for m in malformed["goal_maps"] for s in m["steps"]
                       if s["goal"] == joined["goal"])
            bad["additional_parents"][0]["parent"] = invalid
            assert not any(m["project_label"] for m in
                           _operator_view({"operator": malformed})["goal_maps"])
        print("One join with all three relations. Duplicate, cycle and unknown public parent rejected.")
    assert len(view["shared_goals"]) == 17
    assert sum(len(m["instructions"]) for m in view["goal_maps"]) == 4501
    tests = Path(__file__).parent
    subprocess.run(
        [
            "node",
            str(tests / "dashboard_reading_runtime.mjs"),
            str(tests.parent / "src/cao_control_plane/static/dashboard.js"),
            "--scale",
        ],
        input=json.dumps([view, detail]),
        text=True,
        check=True,
        timeout=30,
    )
