"""A placement flags missing scope but never proves a contribution."""

import json

import pytest
from conftest import (
    attach_cao_session_with_peer,
    business_purpose_contract,
    current_cao_session_attachment,
)
from test_goal_graph import choice, roster, verdict
from test_worker_business_purpose import _disposition, _turn
from test_worker_control_backend import _thread_rows
from test_worker_thread_lifecycle_core import _connect_seeded_managed_runtime

from cao_control_plane.database import Database
from cao_control_plane.errors import ConflictError, ValidationError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import ReportInput
from cao_control_plane.service import ControlPlane


@pytest.mark.parametrize("action", ["continue", "correct"])
@pytest.mark.parametrize(
    "target,changed",
    [(t, g) for t in (None, "hall", "partner") for g in ("arena", "hall")] + [("late", "arena")],
)
def test_single_placement_and_contribution(system, tmp_path, target, changed, action):
    partner = target == "partner"
    late = target == "late"
    if partner or late:
        target = "hall"
    missing = changed == "arena" and not partner
    impacted = changed == "hall" and partner
    service = system["service"]
    context = attach_cao_session_with_peer(
        service,
        current_cao_session_attachment(native_thread_id="two-products", project_digest="a" * 64),
    )
    actor = service.authenticate(context["context_token"])
    server = MCPServer(service)
    labels = {"arena": "競技場入場", "hall": "会館入場"}
    other = "arena" if changed == "hall" else "hall"
    title = "入場券の再提示を確認"
    case = f"link={target or 'none'} change={changed} partner={partner} late={late} {action}"

    def call(tool, **fields):
        return server.call_tool(actor, "cao_" + tool, fields)

    def reopen():
        nonlocal service, actor, server
        old = actor["_cao_attachment_id"]
        service = ControlPlane(Database(system["settings"]), system["settings"])
        actor = service.authenticate(context["context_token"])
        assert actor["_cao_attachment_id"] == old
        server = MCPServer(service)

    def decide(goal, rev, **fields):
        return call("decide_shared_goal", goal_id=goal, expected_revision=rev, **fields)

    def worker(goal, role):
        key = goal + role
        w = call(
            "new_worker_thread",
            project_label=labels[goal],
            working_directory=str(tmp_path / goal),
            idempotency_key="new-" + key,
        )
        assert w["project_label"] == labels[goal]
        thread = w["worker_thread_id"]
        call(
            "set_worker_purpose",
            worker_thread_id=thread,
            expected_purpose_version=0,
            contract=business_purpose_contract(),
            purpose="入場確認の信頼性を維持する。",
            reason="入口の担当者が確認結果を使う。",
            idempotency_key="purpose-" + key,
        )
        return thread

    def send(thread, key, **fields):
        return call(
            "instruct_worker_thread",
            worker_thread_id=thread,
            title=title,
            expected_purpose_version=1,
            instruction="同じ券を再提示し入場可否を調べる。",
            prediction="再提示では入場できない。",
            completion_contract="no_artifact_expected",
            idempotency_key=key,
            **fields,
        )

    def scene(outcome):
        value = roster()
        value["future"]["observable_result"] = outcome
        return value

    controls = {}
    for goal, label in labels.items():
        (tmp_path / goal).mkdir()
        thread = worker(goal, "regular")
        decide(
            goal,
            0,
            definition=scene(label + "で初回だけ入場できる"),
            bindings=[
                dict(
                    node="east",
                    worker_thread_id=thread,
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
        call(
            "project_goal_map",
            project_label=label,
            expected_revision=0,
            tree=dict(root=goal, branches=[dict(parent=goal, child=child, relation="requires")]),
        )
        controls[goal] = send(thread, goal)["task"]["work_item_id"]

    thread = worker("arena", "single")
    _, spec, _ = _thread_rows(service, thread)
    runtime = _connect_seeded_managed_runtime(service, {"runtime_id": spec["runtime_session_id"]})
    task = send(thread, "single", map_goal_id="arena")
    wid = task["task"]["work_item_id"]
    position = task["map_position"]
    assert (
        position["goal_id"] == "arena" and position["source"] == "cao" and not position["assigned"]
    )
    assert position["project_label"] == labels["arena"] and position["goal_version"] == 1
    work = service.get_work(wid, actor)
    attempt = work["current_attempt"]
    work = service.report(
        runtime,
        attempt["id"],
        ReportInput(
            kind="question",
            expected_goal_version=1,
            expected_generation=work["generation"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"],
            summary="初回の入場だけを確認しますか。",
            idempotency_key="question",
        ),
    )
    boundary = work["open_boundaries"][0]["id"]

    def matches(graph):
        return [
            c for c in graph["contributions"] if c["work_item_id"] == wid and c["goal_version"] == 1
        ]

    def get_work(key):
        return call("get_work", work_item_id=key)

    def snapshot(stage):
        maps = {g: call("project_goal_map", project_label=label) for g, label in labels.items()}
        assert position in maps["arena"]["instructions"]
        assert all(m["work_item_id"] != wid for m in maps["hall"]["instructions"])
        inventory = call("list_managed_workers")
        graphs = {g["goal_id"]: g for g in inventory["shared_goals"] if g["goal_id"] in labels}
        progress = get_work(wid)["purpose_progress"]
        actual = {g["goal_id"]: g for g in progress.get("shared_goals", [])}
        links = {g: matches(v) for g, v in graphs.items() if matches(v)}
        cues = {g: v["unresolved_work"] for g, v in graphs.items() if v["unresolved_work"]}
        assert set(actual) == set(links) | set(cues)
        assert bool(cues) == (missing and stage == "revised-read")
        if cues:
            (cue,) = cues["arena"]
            assert cue["work_item_id"] == wid and cue["goal_version"] == 1
            assert cue["project_label"] == labels["arena"] and "node" not in cue
        assert all(actual[g] == graphs[g] for g in actual)
        assert set(links) == ({target} if target else set())
        review = {
            g["goal_id"]: matches(g)
            for g in inventory.get("assignment_review", {}).get("shared_goals", [])
            if g["goal_id"] in labels
        }
        if cues:
            assert (
                next(
                    g
                    for g in inventory["assignment_review"]["shared_goals"]
                    if g["goal_id"] == "arena"
                )["unresolved_work"]
                == cues["arena"]
            )
        print(
            case,
            stage,
            json.dumps(
                dict(
                    work=wid,
                    version=1,
                    map=position["goal_id"],
                    contribution=links,
                    unresolved=cues,
                    from_work=sorted(actual),
                    review={g: len(v) for g, v in review.items()},
                    goals={g: v["status"] for g, v in graphs.items()},
                ),
                ensure_ascii=False,
            ),
        )
        return maps, graphs, actual, review

    print(case, "position", position)
    if target:
        response = decide(
            target,
            1,
            contributions=[
                dict(
                    work_item_id=wid,
                    goal_version=1,
                    source_node="east",
                    prediction="再提示を拒否する。",
                    reason="東口で再提示を一度確認する。",
                    cooperation_reason="競技場班が会館専用の券を代理検査。競技場の入場規則は対象外。"
                    if partner
                    else None,
                )
            ],
        )
        assert matches(response)[0]["origin"] == "one_off"
    saved = snapshot("saved")
    reopen()
    before = snapshot("read")
    assert before == saved
    unaffected = get_work(controls[other])
    revised = decide(
        changed,
        before[1][changed]["revision"],
        definition=scene(labels[changed] + "で失効券を初回から拒否する"),
        direction=dict(
            kind="agreement", facts=["失効券が通った。"], reason="初回から拒否すると合意。"
        ),
    )
    affected = {r["work_item_id"] for r in revised["history"][-1]["affected_work"]}
    assert controls[changed] in affected and controls[other] not in affected
    assert (wid in affected) == impacted
    reopen()
    maps, graphs, actual, review = snapshot("revised-read")
    assert graphs[changed] == revised and maps[changed]["tree"] is None
    assert graphs[changed]["status"] == "unverified"
    assert graphs[other] == before[1][other] and graphs[other]["status"] == "met"
    assert maps[other] == before[0][other] and get_work(controls[other]) == unaffected
    assert changed in review and bool(review[changed]) == bool(target == changed)
    if target:
        row = matches(actual[target])[0]
        assert row["work_project"] == labels["arena"] and row["goal_project"] == labels["hall"]
        assert row["decision"] == (
            "pending" if impacted else "linked" if partner else "unconfirmed"
        )

    def counts():
        return tuple(
            service.db.fetchone(sql, (key,))[0]
            for sql, key in [
                ("SELECT count(*) FROM messages WHERE work_item_id=? AND kind='instruction'", wid),
                ("SELECT count(*) FROM boundary_dispositions WHERE boundary_id=?", boundary),
            ]
        )

    assert counts() == (0, 0)
    turn = _turn(service, actor, work)
    request = _disposition(work, turn, kind=action).model_dump(mode="json", exclude_unset=True)
    try:
        result = call(
            "dispose_boundary",
            work_item_id=wid,
            boundary_id=boundary,
            instruction="従来どおり初回入場だけを確認する。",
            **request,
        )["kind"]
    except ConflictError as error:
        result = error.details.get("reason_code")
    committed = counts()
    reopen()
    assert counts() == committed
    assert get_work(controls[other]) == unaffected
    print(
        case,
        "affected=",
        wid in affected,
        "other map, evidence and regular work unchanged;",
        result,
        "(instruction,disposition) (0,0) ->",
        committed,
        "reopened",
        counts(),
    )
    if not (missing or impacted):
        assert result == action and committed == (1, 1)
        return
    assert result == "shared_reassessment_required" and committed == (0, 0)
    key = dict(work_item_id=wid, goal_version=1, source_node="east")
    if missing and target:
        review = dict(
            **key,
            decision="continue",
            node="east",
            prediction="会館の重複入場を拒否。",
            reason="会館東口の検査を続ける。",
        )
        with pytest.raises(ValidationError, match="cooperation"):
            decide(target, graphs[target]["revision"], reassessments=[review])
        assert counts() == (0, 0)
        if late:
            review["cooperation_reason"] = (
                "競技場班の担当は会館の代理検査だけ。競技場の改訂は影響しない。"
            )
            confirmed = decide(target, graphs[target]["revision"], reassessments=[review])
            assert matches(confirmed)[0]["resolved_placements"] == {"arena": revised["revision"]}
            reopen()
            assert not next(
                g for g in call("list_managed_workers")["shared_goals"] if g["goal_id"] == changed
            )["unresolved_work"]
            assert get_work(wid)["purpose_progress"]["shared_goals"] == [confirmed]
            pending = decide(
                target,
                confirmed["revision"],
                definition=scene("会館でも失効券を初回から拒否する"),
                direction=dict(
                    kind="agreement",
                    facts=["会館の失効券が通った。"],
                    reason="会館でも初回から拒否すると合意。",
                ),
            )
            reopen()
            assert get_work(wid)["purpose_progress"]["shared_goals"] == [pending]
            assert matches(pending)[0]["decision"] == "pending"
            with pytest.raises(ConflictError) as exc:
                call(
                    "dispose_boundary",
                    work_item_id=wid,
                    boundary_id=boundary,
                    instruction="従来の会館の確認。",
                    **request,
                )
            assert exc.value.details["reason_code"] == "shared_reassessment_required"
            reopen()
            assert counts() == (0, 0)
            review.update(
                prediction="会館の失効券を初回から拒否。", reason="会館の新合意の東口検証。"
            )
            confirmed = decide(target, pending["revision"], reassessments=[review])
            reopen()
            remaining = next(
                g for g in call("list_managed_workers")["shared_goals"] if g["goal_id"] == changed
            )["unresolved_work"]
            print(
                case,
                "B pending only (0,0); after repeat B review A unresolved",
                remaining,
                "resolved",
                matches(confirmed)[0]["resolved_placements"],
                "counts",
                counts(),
            )
            assert not remaining
            assert matches(confirmed)[0]["resolved_placements"] == {"arena": revised["revision"]}
            assert get_work(wid)["purpose_progress"]["shared_goals"] == [confirmed]
            assert counts() == (0, 0)
            assert (
                call(
                    "dispose_boundary",
                    work_item_id=wid,
                    boundary_id=boundary,
                    instruction="会館の失効券を東口で初回から拒否することを確認。",
                    **request,
                )["kind"]
                == action
            )
            reopen()
            assert counts() == (1, 1)
            print(case, "confirmed", matches(confirmed), "reopened (0,0) ->", counts())
            return
    rev = revised["revision"]
    if missing:
        if target:
            withdrawn = decide(
                target,
                graphs[target]["revision"],
                reassessments=[dict(**key, decision="withdraw", reason="同名の会館条件を誤指定。")],
            )
            assert matches(withdrawn)[0]["decision"] == "withdraw"
            assert withdrawn["revision"] == graphs[target]["revision"] + 1
            assert withdrawn["status"] == "met"
            assert withdrawn["states"] == graphs[target]["states"]
            assert withdrawn["observed_use"] == graphs[target]["observed_use"]
        linked = decide(
            changed,
            rev,
            contributions=[
                dict(
                    **key,
                    prediction="初回でも失効券を拒否。",
                    reason="競技場の東口で旧券が通った。",
                )
            ],
        )
        rev += 1
        assert matches(linked)[0]["decision"] == "pending"
        reopen()
        with pytest.raises(ConflictError) as exc:
            call(
                "dispose_boundary",
                work_item_id=wid,
                boundary_id=boundary,
                instruction="初回だけ確認。",
                **request,
            )
        assert exc.value.details["reason_code"] == "shared_reassessment_required"
        assert counts() == (0, 0)
    reviewed = decide(
        changed,
        rev,
        reassessments=[
            dict(
                **key,
                decision="continue",
                node="east",
                prediction="失効券を拒否。",
                reason="合意した初回の失効確認に東口の検査が必要。",
            )
        ],
    )
    assert not reviewed["unresolved_work"]
    reopen()
    read = {g["goal_id"]: g for g in get_work(wid)["purpose_progress"]["shared_goals"]}
    assert read[changed] == reviewed and matches(reviewed)[0]["decision"] == "continue"
    if missing and target:
        assert read[target] == withdrawn
    assert counts() == (0, 0)
    assert (
        call(
            "dispose_boundary",
            work_item_id=wid,
            boundary_id=boundary,
            instruction="東口で失効券の初回拒否を確認。",
            **request,
        )["kind"]
        == action
    )
    assert counts() == (1, 1)
    reopen()
    assert counts() == (1, 1)
    expected_map = maps[other]
    if missing and target:
        # The goal stays met, so both goal revision fields advance, not the tree.
        (prior,) = [g for g in expected_map["goals"] if g["goal_id"] == target]
        assert prior["revision"] == expected_map["last_met"][target] == graphs[target]["revision"]
        expected_map = {
            **expected_map,
            "goals": [
                {**g, "revision": withdrawn["revision"]} if g["goal_id"] == target else g
                for g in expected_map["goals"]
            ],
            "last_met": {**expected_map["last_met"], target: withdrawn["revision"]},
        }
        print(
            case,
            "withdraw",
            maps[other]["last_met"],
            "->",
            expected_map["last_met"],
            "states unchanged",
        )
    reopened_map = call("project_goal_map", project_label=labels[other])
    assert reopened_map == expected_map
    print(case, "reopened", reopened_map["revision"], reopened_map["goals"], counts())
    print(case, "reviewed", changed, matches(reviewed), "reopened (0,0) ->", counts())
