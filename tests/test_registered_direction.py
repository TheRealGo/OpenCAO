"""Only the intersection of registered product maps and Futura direction changes."""

import hashlib
import json

from conftest import (
    attach_cao_session_with_peer,
    business_purpose_contract,
    current_cao_session_attachment,
)
from test_goal_graph import choice, roster, verdict

from cao_control_plane.database import Database
from cao_control_plane.mcp import MCPServer
from cao_control_plane.service import ControlPlane


def test_registered_products_direction(system, tmp_path):
    service = system["service"]
    context = attach_cao_session_with_peer(
        service,
        current_cao_session_attachment(native_thread_id="two-products", project_digest="a" * 64),
    )
    actor = service.authenticate(context["context_token"])
    server = MCPServer(service)

    def call(tool, **fields):
        return server.call_tool(actor, "cao_" + tool, fields)

    def reconnect():
        nonlocal actor, server
        reopened = ControlPlane(Database(system["settings"]), system["settings"])
        previous = actor["_cao_attachment_id"]
        actor = reopened.authenticate(context["context_token"])
        assert actor["_cao_attachment_id"] == previous
        server = MCPServer(reopened)

    def decide(goal, revision, **fields):
        return call("decide_shared_goal", goal_id=goal, expected_revision=revision, **fields)

    labels = {"arena": "競技場入場", "hall": "会館入場"}
    trees = {}
    ids = {}
    title = "入場券の再提示を確認"

    def read_map(goal, **fields):
        return call("project_goal_map", project_label=labels[goal], **fields)

    def admission():
        scene = roster()
        conditions = {item["id"]: item for item in scene["conditions"]}
        conditions["east"].update(
            condition="東口で有効な券だけを受け付ける",
            required_evidence="東口での券の有効性と入場可否の対照記録",
        )
        conditions["roster"].update(
            condition="名簿が入場資格を反映する", required_evidence="入場資格との突合記録"
        )
        return scene

    for goal, label in labels.items():
        directory = tmp_path / goal
        directory.mkdir()
        workers = []
        for role in ("assignment", "one_off"):
            key = goal + role
            worker = call(
                "new_worker_thread",
                project_label=label,
                working_directory=str(directory),
                idempotency_key="new-" + key,
            )
            assert worker["project_label"] == label
            thread = worker["worker_thread_id"]
            workers.append(thread)
            call(
                "set_worker_purpose",
                worker_thread_id=thread,
                expected_purpose_version=0,
                contract=business_purpose_contract(),
                purpose="入場確認の信頼性を維持する。",
                reason="入場担当者が確認結果を使う。",
                idempotency_key="purpose-" + key,
            )
        scene = admission()
        scene["future"]["observable_result"] = label + "で初回だけ入場できる"
        decide(
            goal,
            0,
            definition=scene,
            bindings=[
                dict(
                    node="east",
                    worker_thread_id=workers[0],
                    purpose_version=1,
                    criterion_id="reliability",
                    role="verify",
                )
            ],
            allocations=[choice("east", "today")],
            judgments=[
                dict(verdict(k), evidence=f"{goal} measured {k}")
                for k in ("roster", "east", "west", "atomic", "speed")
            ],
            observed_use=f"At {goal} an attendee presented the same pass twice. Only the first entry succeeded.",
        )
        child = goal + "_list"
        decide(child, 0, definition=roster())
        trees[goal] = dict(
            root=goal, branches=[dict(parent=goal, child=child, relation="requires")]
        )
        read_map(goal, expected_revision=0, tree=trees[goal])
        ids[goal] = {}
        for role, thread in zip(("assignment", "one_off"), workers, strict=True):
            task = call(
                "instruct_worker_thread",
                worker_thread_id=thread,
                title=title,
                instruction="同じ入場券を再提示し、入場可否を確認する。",
                expected_purpose_version=1,
                prediction="再提示では入場できない。",
                completion_contract="no_artifact_expected",
                idempotency_key=goal + role,
                **({"map_goal_id": goal} if role == "one_off" else {}),
            )
            ids[goal][role] = task["task"]["work_item_id"]
        decide(
            goal,
            1,
            contributions=[
                dict(
                    work_item_id=ids[goal]["one_off"],
                    goal_version=1,
                    source_node="east",
                    prediction="再提示を拒否する。",
                    reason=label + "で再提示を一度確認する。",
                )
            ],
        )

    def snapshot(goal):
        view = read_map(goal)
        assert set(view["registered_projects"]) == set(labels.values())
        assert {m["work_item_id"] for m in view["instructions"]} == set(ids[goal].values())
        works = {}
        for role, wid in ids[goal].items():
            (position,) = [m for m in view["instructions"] if m["work_item_id"] == wid]
            assert position["goal_id"] == goal and position["project_label"] == labels[goal]
            assert position["title"] == title and position["goal_version"] == 1
            assert position["source"] == ("cao" if role == "one_off" else "assignment")
            work = call("get_work", work_item_id=wid)
            (graph,) = work["purpose_progress"]["shared_goals"]
            assert graph["goal_id"] == position["goal_id"]
            assert {c["work_item_id"] for c in graph["contributions"]} == set(ids[goal].values())
            (link,) = [c for c in graph["contributions"] if c["work_item_id"] == wid]
            assert link["goal_version"] == position["goal_version"] and link["origin"] == role
            assert link["node"] in graph["states"]
            if works:
                assert graph == works["assignment"][0]["purpose_progress"]["shared_goals"][0]
            works[role] = (work, link)
        return view, graph, works

    def digest(value):
        return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()

    assert len(set(ids["arena"].values()) | set(ids["hall"].values())) == 4
    other = snapshot("hall")
    original, old, _ = snapshot("arena")
    for key, view in (("arena", original), ("hall", other[0])):
        assert view["tree"] == trees[key]
        print(
            "registered", labels[key], view["overall_outcome"], view["tree"], view["instructions"]
        )
    print("hall baseline", other[1]["states"]["east"]["observation"], other[2]["one_off"][1])
    assert old["status"] == other[1]["status"] == "met"
    assert old["definition"]["future"] != other[1]["definition"]["future"]

    def compare(stage):
        current = snapshot("hall")
        for part, before, after in zip(("map", "goal", "works"), other, current, strict=True):
            print(stage, "hall", part, digest(before), digest(after))
            assert before == after, part
        return snapshot("arena")

    facts = ["競技場で失効券が通った。"]
    decide(
        "arena",
        2,
        direction=dict(
            kind="method",
            facts=facts,
            method="紙の名簿を使う。",
            affected=["east"],
            reason="回線がない入口で確認するため。",
        ),
    )
    reconnect()
    view, method, works = compare("method-reopened")
    assert view["tree"] == original["tree"]
    assert view["overall_outcome"] == original["overall_outcome"]
    assert method["states"] == old["states"] and method["observed_use"] == old["observed_use"]
    assert method["definition"] == old["definition"] and method["status"] == "met"
    assert all(c["decision"] == "pending" for _, c in works.values())
    print("method", method["history"][-1]["direction"], "prior use retained, both pending")
    new = admission()
    new["future"]["observable_result"] = "競技場で失効券を初回から拒否する"
    decide(
        "arena",
        3,
        definition=new,
        direction=dict(
            kind="agreement",
            facts=facts,
            reason="主催者が失効券の初回拒否を合意した。",
            retain={"speed": "同じ独立計測を使用できる。"},
        ),
    )
    reconnect()
    view, changed, works = compare("agreement-reopened")
    assert view["tree"] is None and view["overall_outcome"] is None
    assert changed["definition"]["future"] == new["future"]
    assert changed["history"][-1]["before"]["future"] == old["definition"]["future"]
    assert changed["history"][-1]["after"]["future"] == new["future"]
    assert changed["status"] == "unverified" and "observed_use" not in changed
    assert (
        changed["states"]["east"]["recheck"] and changed["states"]["east"]["status"] == "unverified"
    )
    assert changed["states"]["east"]["observation"] == old["states"]["east"]["observation"]
    assert changed["states"]["speed"] == old["states"]["speed"]
    assert all(c["decision"] == "pending" for _, c in works.values())
    assert {row["work_item_id"] for row in changed["history"][-1]["affected_work"]} == set(
        ids["arena"].values()
    )
    assert changed["states"]["speed"]["status"] == "met"
    print("pending one-off", works["one_off"][1], changed["definition"]["future"])
    print(
        "agreement",
        changed["history"][-1]["direction"],
        "map inactive, both pending",
        changed["states"]["east"],
        "speed retained",
    )
    read_map("arena", expected_revision=view["revision"], tree=trees["arena"])
    _, reconfirmed, pending = snapshot("arena")
    assert reconfirmed == changed
    assert pending["one_off"][1]["decision"] == "pending"
    print("map reconfirmed; contributions still pending and goal unverified")
    decide(
        "arena",
        4,
        reassessments=[
            dict(
                work_item_id=ids["arena"][role],
                goal_version=1,
                source_node="east",
                decision=decision,
                node=node,
                prediction=prediction,
                reason=reason,
            )
            for role, decision, node, prediction, reason in (
                (
                    "assignment",
                    "continue",
                    "east",
                    "東口が失効券を拒否する。",
                    "東口で初回拒否を確認できる。",
                ),
                (
                    "one_off",
                    "change",
                    "roster",
                    "失効券を名簿から除く。",
                    "初回から拒否するには最新の名簿が必要。",
                ),
            )
        ],
    )
    reconnect()
    view, final, works = compare("review-reopened")
    assert (
        view["tree"] == trees["arena"]
        and view["overall_outcome"] == new["future"]["observable_result"]
    )
    assert final["status"] == "unverified" and final["states"] == changed["states"]
    assert final["history"][:-1] == changed["history"]
    for role, node, decision in (
        ("assignment", "east", "continue"),
        ("one_off", "roster", "change"),
    ):
        work, link = works[role]
        (graph,) = work["purpose_progress"]["shared_goals"]
        assert graph == final
        (condition,) = [c for c in graph["definition"]["conditions"] if c["id"] == link["node"]]
        assert link["node"] == node and link["decision"] == decision
        assert link["source_node"] == "east"
        assert link["prediction"] and link["reason"]
        assert graph["states"][node]["status"] == "unverified"
        print(
            "current", labels["arena"], view["overall_outcome"], role, condition["condition"], link
        )
