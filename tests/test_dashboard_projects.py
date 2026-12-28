import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

from test_goal_graph import roster, verdict
from test_worker_business_purpose import _purpose, _reported
from test_worker_thread_lifecycle_core import _seed_managed_thread

from cao_control_plane.dashboard import DashboardReadModel, build_operator_view
from cao_control_plane.dashboard_edge import _edge_snapshot, _operator_view
from cao_control_plane.goal_graph import GoalUpdate


def test_projects(system, monkeypatch):
    service, actor, first, _, _ = _reported(system, kind="progress")
    workers = [first] + [_seed_managed_thread(system, actor, ordinal=i) for i in (8102, 8103, 8104)]
    ids = [w["thread_id"] for w in workers]
    labels = dict(zip(ids, ["Alpha", "Alpha", "Beta"], strict=False))
    hidden = _seed_managed_thread(system, actor, ordinal=8105, operator_scope="acceptance-test")
    notes = service.db.settings.state_dir / "dashboard-projects.json"
    notes.write_text(json.dumps({ids[0]: "Superseded", hidden["thread_id"]: "private"}))

    def project_labels_tx(connection, worker_thread_ids):
        assert connection.in_transaction and set(worker_thread_ids) == set(ids)
        return labels

    monkeypatch.setitem(
        sys.modules,
        "cao_control_plane.worker_projects",
        SimpleNamespace(project_labels_tx=project_labels_tx),
    )
    graph = service.decide_shared_goal(
        actor,
        GoalUpdate(
            goal_id="doors",
            expected_revision=0,
            definition=roster(),
            judgments=[verdict("roster"), verdict("atomic", "unmet")],
            bindings=[
                dict(
                    node="roster",
                    worker_thread_id=ids[0],
                    purpose_version=1,
                    criterion_id="reliability",
                    role="produce",
                )
            ],
        ),
    )

    def saved():
        with service.db.connection_scope() as db:
            return db.execute(
                "SELECT data_json FROM events WHERE aggregate_type='futura' ORDER BY sequence"
            ).fetchall()

    before = saved()
    original = json.loads(before[-1][0])
    with service.db.connection_scope() as db:
        assert (
            db.execute(
                "SELECT count(DISTINCT workspace_ref) FROM managed_worker_specs WHERE id IN (?,?)",
                (first["spec_id"], workers[1]["spec_id"]),
            ).fetchone()[0]
            == 2
        )
    body = DashboardReadModel(service).snapshot()
    assert saved() == before
    view = _operator_view(body)
    print("Saved:", len(labels), "memberships,", len(graph["states"]), "conditions")
    print(
        "Displayed:",
        [
            w.get("project_label")
            for k in (
                "working",
                "ready",
                "stopped_or_failed",
                "user_confirmation",
                "cao_processing",
                "inactive_workers",
            )
            for w in view[k]
        ],
        len(view.get("shared_goals", [])),
        "goals",
    )
    (goal,) = view["shared_goals"]
    assert goal == body["operator"]["shared_goals"][0]
    assert goal["status"] == original["status"]
    conditions = original["definition"]["conditions"]
    positions = {c["id"]: i for i, c in enumerate(conditions, 1)}
    assert goal["root"] == positions[original["definition"]["root"]]
    for condition, box in zip(conditions, goal["nodes"], strict=True):
        assert box["title"] == condition["condition"]
        assert box["status"] == original["states"][condition["id"]]["status"]
        assert box["inputs"] == [positions[i] for i in condition["inputs"]]
        assert box["rule"] == condition["rule"]
    assert goal["influences"] == [
        dict(source=positions[e["source"]], target=positions[e["target"]], effect=e["effect"])
        for e in original["definition"]["influences"]
    ]
    assert original["bindings"][0]["worker_thread_id"] == ids[0]
    assert goal["nodes"][0]["links"] == [
        dict(worker=view["working"][0]["display_ref"], role="produce")
    ]
    assert all(not n["links"] for n in goal["nodes"][1:])
    for dto in (body, view):
        for raw in (
            *ids,
            "goal_id",
            "criterion_id",
            "workspace-",
            "doors",
            "result_id",
            "loss_impact",
        ):
            assert raw not in json.dumps(dto)
    # A purpose change invalidates the last link without changing the saved decision.
    _purpose(service, actor, first, text="New assignment", version=1)
    detached = _edge_snapshot(DashboardReadModel(service).snapshot())["operator"]
    assert saved() == before
    assert detached["shared_goals"] == [
        {**goal, "nodes": [{**n, "links": []} for n in goal["nodes"]]}
    ]
    tests = Path(__file__).parent
    js = tests.parent / "src/cao_control_plane/static/dashboard.js"
    html = js.with_suffix(".html").read_text()
    for section, title in (("projects", "プロジェクト"), ("shared-goals", "全体ゴール")):
        assert html.split(f'id="{section}"', 1)[1].split("<h3>", 1)[1].split("</h3>", 1)[0] == title
    css = js.with_suffix(".css").read_text()
    assert ".goal-viewport { overflow-x: auto" in css
    assert "border-bottom: 2px dashed" in css.split(".goal-effect {", 1)[1].split("}", 1)[0]
    rendered = subprocess.run(
        ["node", str(tests / "dashboard_reading_runtime.mjs"), str(js), "--projects"],
        input=json.dumps([view, detached]),
        text=True,
        capture_output=True,
        check=False,
    )
    assert rendered.returncode == 0, rendered.stderr
    print(rendered.stdout)


def test_private_notes_and_missing_provider(system, monkeypatch):
    service, actor, first, _, _ = _reported(system, kind="progress")
    second = _seed_managed_thread(system, actor, ordinal=8102)
    notes = service.db.settings.state_dir / "dashboard-projects.json"
    notes.write_text(json.dumps({first["thread_id"]: "Old", second["thread_id"]: "mwt_private"}))
    monkeypatch.setitem(sys.modules, "cao_control_plane.worker_projects", None)
    view = _operator_view(DashboardReadModel(service).snapshot())
    assert view["working"][0]["project_label"] == "Old"
    assert "project_label" not in view["ready"][0]
    notes.write_text("malformed")
    assert (
        "project_label" not in _operator_view(DashboardReadModel(service).snapshot())["working"][0]
    )


def test_both_boundaries_filter_nested_records():
    worker = dict(
        principal_id="x",
        operator_scope="production",
        display_ref="a" * 64,
        project_label="mwt_hidden",
        operator_label="Worker",
    )
    node = dict(
        title="api_key=hidden",
        status="met",
        rule="observe",
        inputs=[],
        recheck=False,
        links=[dict(worker="a" * 64, role="use", original="hidden")],
    )
    goal = dict(
        display_ref="b" * 64,
        title="/owner/hidden",
        status="verify_outcome",
        root=1,
        nodes=[node],
        influences=[],
        metadata="hidden",
    )
    first = build_operator_view(dict(operator_workers=[worker], shared_goals=[goal]))
    assert "hidden" not in json.dumps(first)
    assert first["shared_goals"][0]["status"] == "verify_outcome"
    first["shared_goals"] = [goal, {**goal, "root": 2}, {**goal, "status": "hidden"}]
    for key in ("ready", "inactive_workers", "stopped_or_failed"):
        for row in first[key]:
            row["project_label"] = "prn_hidden"
    second = _operator_view({"operator": first})
    assert "hidden" not in json.dumps(second)
    assert len(second["shared_goals"]) == 1
    node["links"][0]["worker"] = "f" * 64
    assert "shared_goals" not in _operator_view({"operator": first})


def test_archived_scope_and_same_key_elsewhere(system):
    from test_goal_graph import node
    from test_worker_thread_lifecycle_core import _attached, _command

    service = system["service"]
    for i, suffix in enumerate(("a", "b", "c")):
        actor = _attached(system, suffix=suffix)
        ids = _seed_managed_thread(
            system,
            actor,
            ordinal=9200 + i,
            runtime_state="failed",
            enrollment_state="failed",
            operator_scope="acceptance-test" if i == 2 else "production",
            with_purpose=False,
        )
        _purpose(service, actor, ids)
        definition = dict(
            root="sum",
            future={**roster()["future"], "observable_result": "Result " + suffix},
            conditions=[
                node("one"),
                node("mirror"),
                node("sum", "one", "mirror", rule="sum", threshold=1),
            ],
        )
        service.decide_shared_goal(
            actor,
            GoalUpdate(
                goal_id="shared",
                expected_revision=0,
                definition=definition,
                judgments=[verdict("one"), verdict("mirror", result="one")],
                bindings=[
                    dict(
                        node="one",
                        worker_thread_id=ids["thread_id"],
                        purpose_version=1,
                        criterion_id="reliability",
                        role="use",
                    )
                ],
            ),
        )
        if i == 0:
            service.finish_worker_thread(actor, _command(ids, 1, "finish-for-map"))
    goals = _operator_view(DashboardReadModel(service).snapshot())["shared_goals"]
    assert len(goals) == len({g["display_ref"] for g in goals}) == 2
    first, second = sorted(goals, key=lambda g: g["title"])
    assert [first["title"], second["title"]] == ["Result a", "Result b"]
    assert not first["nodes"][0]["links"]
    assert second["nodes"][0]["links"][0]["role"] == "use"
    for goal in goals:
        assert goal["status"] == "verify_outcome"
        root = goal["nodes"][goal["root"] - 1]
        assert root["status"] == "met" and root["threshold"] == root["total"] == 1
