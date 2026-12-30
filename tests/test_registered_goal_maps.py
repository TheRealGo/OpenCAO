"""One authenticated conversation, two exact project registrations, no live runner."""

import json
import subprocess
from pathlib import Path

import pytest
from conftest import business_purpose_contract
from test_goal_graph import choice, roster
from test_worker_thread_lifecycle_core import _attached, _revoke_and_reattach_cao

from cao_control_plane.dashboard import DashboardReadModel
from cao_control_plane.dashboard_edge import _operator_view
from cao_control_plane.database import Database
from cao_control_plane.errors import ControlPlaneError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.service import ControlPlane


def test_two_registered_products(system, tmp_path):
    service = system["service"]
    actor = _attached(system)
    server = MCPServer(service)

    def call(tool, **args):
        return server.call_tool(actor, "cao_" + tool, args)

    def board(product, **args):
        return call("project_goal_map", project_label=product, **args)

    def send(worker, title, **args):
        return call(
            "instruct_worker_thread",
            worker_thread_id=worker,
            title=title,
            instruction="Verify admission using the assigned condition.",
            expected_purpose_version=1,
            prediction="Only the first entry succeeds.",
            completion_contract="no_artifact_expected",
            idempotency_key=title,
            **args,
        )["map_position"]

    def view():
        return _operator_view(DashboardReadModel(service).snapshot())

    tmp_path = tmp_path / "registered"
    tmp_path.mkdir()
    workers = {}
    trees = {}
    for k in ("a", "b"):
        product = "製品" + k.upper()
        worker = call(
            "new_worker_thread",
            project_label=product,
            working_directory=str(tmp_path),
            name="担当" + k.upper(),
            idempotency_key="new" + k,
        )["worker_thread_id"]
        workers[product] = worker
        call(
            "set_worker_purpose",
            worker_thread_id=worker,
            contract=business_purpose_contract(),
            purpose="Maintain admission quality.",
            reason="Responsible for admission checks.",
            expected_purpose_version=0,
            idempotency_key="purpose" + k,
        )
        for name in ("root", "branch"):
            definition = roster()
            definition["future"]["observable_result"] = (
                product + "の入場確認" if name == "root" else "同名の受付確認"
            )
            bindings = (
                []
                if name == "root"
                else [
                    dict(
                        node="roster",
                        worker_thread_id=worker,
                        purpose_version=1,
                        criterion_id="reliability",
                        role="produce",
                    )
                ]
            )
            call(
                "decide_shared_goal",
                goal_id=k + name,
                definition=definition,
                expected_revision=0,
                bindings=bindings,
                allocations=[choice("roster", "today")],
            )
        trees[product] = dict(
            root=k + "root",
            branches=[dict(parent=k + "root", child=k + "branch", relation="requires")],
        )
        assert board(product, expected_revision=0, tree=trees[product])["revision"] == 1
    first, second = workers
    assert {
        w["project_label"]: w["worker_thread_id"] for w in call("list_managed_workers")["workers"]
    } == workers
    assert call("project_goal_map")["registered_projects"] == [first, second]
    a = send(workers[first], "依頼A")
    b = send(workers[second], "依頼B", map_goal_id="bbranch")
    assert a["goal_id"] == "abranch" and a["source"] == "assignment"
    assert b["goal_id"] == "bbranch" and b["project_label"] == second
    saved_b = board(second)
    before = view()

    def public(data, label):
        return next(m for m in data["goal_maps"] if m["project_label"] == label)

    assert len(before["goal_maps"]) == 2
    assert [i["title"] for i in public(before, second)["instructions"]] == ["依頼B"]
    place = dict(work_item_id=a["work_item_id"], goal_version=1, goal_id="aroot")
    for bad in (
        trees[second],
        dict(root="aroot", branches=[dict(parent="aroot", child="bbranch", relation="requires")]),
    ):
        with pytest.raises(ControlPlaneError):
            board(first, expected_revision=1, tree=bad)
    with pytest.raises(ControlPlaneError):
        board("製品", expected_revision=1, tree=trees[first])
    with pytest.raises(ControlPlaneError):
        send(workers[first], "不正指定", map_goal_id="bbranch")
    with pytest.raises(ControlPlaneError):
        board(first, expected_revision=1, placement=dict(place, goal_id="bbranch"))
    with pytest.raises(ControlPlaneError):
        board(second, expected_revision=1, placement=dict(place, goal_id="bbranch"))
    with pytest.raises(ControlPlaneError):
        call("project_goal_map", expected_revision=0, tree=trees[first])
    trees[first]["branches"][0]["relation"] = "supports"
    saved_a = board(first, expected_revision=1, tree=trees[first], placement=place)
    assert saved_a["revision"] == 2 and len(saved_a["instructions"]) == 1
    assert saved_a["instructions"][0]["goal_id"] == "aroot"
    actor = _revoke_and_reattach_cao(system, actor, suffix="a")
    service = ControlPlane(Database(system["settings"]), system["settings"])
    server = MCPServer(service)
    assert board(first) == saved_a and board(second) == saved_b
    after = view()
    assert public(before, second) == public(after, second)
    assert before["shared_goals"] == after["shared_goals"]
    print(
        "MCP New and list: A and B, same directory, identical branch titles, independent revisions 2 and 1."
    )
    print(
        "Reopened DB: A requires -> supports, instruction branch -> root. B map, instruction and dashboard unchanged. Cross-links rejected."
    )
    tests = Path(__file__).parent
    subprocess.run(
        [
            "node",
            str(tests / "dashboard_reading_runtime.mjs"),
            str(tests.parent / "src/cao_control_plane/static/dashboard.js"),
            "--products",
        ],
        input=json.dumps([before, after]),
        text=True,
        check=True,
    )

    # A second registered Worker without a goal remains visible in its own inbox.
    extra = call("new_worker_thread", project_label=first, name="担当追加", idempotency_key="more")[
        "worker_thread_id"
    ]
    call(
        "set_worker_purpose",
        worker_thread_id=extra,
        contract=business_purpose_contract(),
        purpose="Maintain admission quality.",
        reason="Review the independent evidence.",
        expected_purpose_version=0,
        idempotency_key="purpose-more",
    )
    pending = send(extra, "未整理の追加依頼")
    assert pending["project_label"] == first and pending["goal_id"] is None
    assert any(
        i["goal"] is None and i["title"] == "未整理の追加依頼"
        for i in public(view(), first)["instructions"]
    )
    assert board(second) == saved_b and public(view(), second) == public(before, second)
    print("Unplaced instruction only in A after registered Worker reuse. B unchanged.")


def test_unregistered_assignment_survives_product_registration(system, tmp_path):
    from test_worker_business_purpose import _purpose, _worker

    service, actor, worker = _worker(system)
    _purpose(service, actor, worker)

    def call(name, **args):
        return MCPServer(service).call_tool(actor, "cao_" + name, args)

    def legacy():
        return call("project_goal_map")["instructions"][0]

    call(
        "decide_shared_goal",
        goal_id="east",
        expected_revision=0,
        definition=roster(),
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
    sent = call(
        "instruct_worker_thread",
        worker_thread_id=worker["thread_id"],
        title="Existing",
        instruction="Check the admission safeguard",
        expected_purpose_version=1,
        prediction="Both entrances will block.",
        completion_contract="no_artifact_expected",
        idempotency_key="existing",
    )
    original = sent["map_position"]
    assert (
        original == legacy()
        and original["goal_id"] == "east"
        and original["source"] == "assignment"
    )
    root = tmp_path / "registered"
    root.mkdir()
    call(
        "new_worker_thread",
        project_label="製品A",
        working_directory=str(root),
        idempotency_key="new",
    )
    call("decide_shared_goal", goal_id="other", expected_revision=0, definition=roster())
    saved = call(
        "project_goal_map",
        project_label="製品A",
        expected_revision=0,
        tree=dict(root="other", branches=[]),
    )
    actor = _revoke_and_reattach_cao(system, actor, suffix="a")
    service = ControlPlane(Database(system["settings"]), system["settings"])
    assert original == legacy()

    def display(source):
        data = _operator_view(DashboardReadModel(service).snapshot())
        group = next(m for m in data["goal_maps"] if m["project_label"] is None)
        product = next(m for m in data["goal_maps"] if m["project_label"] == "製品A")
        assert not product["instructions"]
        assert len(group["instructions"]) == len(group["steps"]) == 1
        item = group["instructions"][0]
        assert item["source"] == source and item["title"] == "Existing"
        assert item["goal"] == group["steps"][0]["goal"] != product["steps"][0]["goal"]
        return data

    before = display("assignment")
    place = dict(work_item_id=original["work_item_id"], goal_version=1, goal_id="east")
    with pytest.raises(ControlPlaneError):
        call("project_goal_map", expected_revision=0, placement=dict(place, goal_id="other"))
    call("project_goal_map", expected_revision=0, placement=place)
    actor = _revoke_and_reattach_cao(system, actor, suffix="a")
    assert legacy()["source"] == "cao" and legacy()["goal_id"] == "east"
    assert call("project_goal_map", project_label="製品A") == saved
    after = display("cao")
    tests = Path(__file__).parent
    subprocess.run(
        [
            "node",
            str(tests / "dashboard_reading_runtime.mjs"),
            str(tests.parent / "src/cao_control_plane/static/dashboard.js"),
            "--mixed",
        ],
        input=json.dumps([before, after]),
        text=True,
        check=True,
    )
    print(
        "Mixed registration: sealed east before and after reconnect; manual east retained, other product rejected and unchanged."
    )
