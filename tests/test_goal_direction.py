"""Anonymous, independent products using the same admission workflow."""

import json

import pytest
from test_goal_graph import choice, roster, verdict
from test_purpose_continuation import _card_notice, _handle
from test_worker_business_purpose import _purpose, _worker
from test_worker_thread_lifecycle_core import _seed_managed_thread

from cao_control_plane.database import Database
from cao_control_plane.errors import ValidationError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.purpose_continuation import assignment_priority_tx
from cao_control_plane.service import ControlPlane


def test_direction(system):
    service, actor, first = _worker(system)
    server = MCPServer(service)

    def call(name, **values):
        return server.call_tool(actor, "cao_" + name, values)

    def decide(revision, **values):
        return call("decide_shared_goal", goal_id="doors", expected_revision=revision, **values)

    def read():
        return {g["goal_id"]: g for g in call("list_managed_workers")["shared_goals"]}

    nodes = ["east", "west", "atomic", "roster", "speed"]
    workers = [first] + [
        _seed_managed_thread(system, actor, ordinal=i, with_purpose=False)
        for i in range(9201, 9207)
    ]
    for worker in workers:
        _purpose(service, actor, worker)

    def product(goal, members):
        call(
            "decide_shared_goal",
            goal_id=goal,
            expected_revision=0,
            definition=roster(),
            bindings=[
                dict(
                    node=k,
                    worker_thread_id=w["thread_id"],
                    purpose_version=1,
                    criterion_id="reliability",
                    role="verify",
                )
                for k, w in members
            ],
            judgments=[verdict(k) for k in nodes],
            allocations=[choice(k, "today") for k in nodes],
            observed_use="Attendee presented a pass twice at busy entrances. Only first entry succeeded.",
        )

    product("doors", zip(nodes, workers[:5], strict=True))
    product("theatre", [("east", workers[5])])
    ids = [
        call(
            "instruct_worker_thread",
            worker_thread_id=w["thread_id"],
            expected_purpose_version=1,
            instruction="Check the admission safeguard.",
            prediction="Repeated passes will be blocked.",
            completion_contract="no_artifact_expected",
            idempotency_key="single" + str(i),
        )["task"]["work_item_id"]
        for i, w in enumerate(workers)
    ]
    _handle(server, actor, _card_notice(system, actor, first["thread_id"], "wait"))
    service.db.execute(
        """INSERT INTO effect_grants(id,principal_id,kind,target_pattern,action_pattern,created_at)
           VALUES('grant_test',?,'local','sample','read',CURRENT_TIMESTAMP)""",
        (actor["id"],),
    )
    service.db.execute(
        """INSERT INTO effect_operations(id,principal_id,kind,target,action,status,
           cleanup_work_item_id,created_at,updated_at) VALUES('eff_test',?,'external','opaque',
           'sample','unknown',?,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)""",
        (actor["id"], ids[0]),
    )

    def fences():
        with service.db.transaction() as db:
            hint = assignment_priority_tx(db, first["thread_id"], 1, {actor["_cao_attachment_id"]})
        return (
            [tuple(r) for r in service.db.fetchall("SELECT * FROM effect_grants ORDER BY id")],
            [tuple(r) for r in service.db.fetchall("SELECT * FROM effect_operations ORDER BY id")],
            [
                tuple(r)
                for r in service.db.fetchall(
                    "SELECT id,state,goal_version,generation,paused_boundary_id FROM work_items ORDER BY id"
                )
            ],
            hint["last_card_direction"],
        )

    before = fences()
    assert before[-1] == "wait"
    old = read()
    changed = roster()
    changed["future"]["observable_result"] = "Both entries fail for a revoked pass."

    def ref(i):
        return dict(work_item_id=ids[i], goal_version=1, source_node=nodes[i] if i < 5 else "east")

    def links(goal):
        return {r["work_item_id"]: r for r in goal["contributions"]}

    def work(i):
        return call("get_work", work_item_id=ids[i])

    one = dict(**ref(6), prediction="A revoked pass is refused.", reason="Test revocation once.")
    linked = decide(1, contributions=[one])
    assert len(links(linked)) == 6
    assert links(linked)[ids[0]]["prediction"] == "Repeated passes will be blocked."
    assert work(6)["purpose_progress"]["shared_goals"][0]["goal_id"] == "doors"
    with pytest.raises(ValidationError):
        decide(2, contributions=[{**one, "goal_version": 2}])
    with pytest.raises(ValidationError):
        decide(2, definition=changed)
    facts = ["An operator saw revoked passes accepted."]
    proposal = dict(
        kind="proposal",
        proposed_future=changed["future"],
        facts=facts,
        reason="Check whether revocation is the actual need.",
    )
    with pytest.raises(ValidationError):
        decide(2, direction=proposal, definition=changed)
    with pytest.raises(ValidationError):
        decide(2, direction=proposal, judgments=[verdict("east", "unmet")])
    proposed = decide(2, direction=proposal)
    assert proposed["definition"] == old["doors"]["definition"]
    assert proposed["contributions"] == linked["contributions"]
    assert proposed["status"] == "met"
    method = decide(
        3,
        direction=dict(
            kind="method",
            method="Use a printed list.",
            affected=["east"],
            facts=facts,
            reason="Test without the network.",
        ),
    )
    assert method["states"] == proposed["states"]
    assert method["observed_use"] == proposed["observed_use"]
    assert links(method)[ids[0]]["decision"] == "pending"
    assert links(method)[ids[1]]["decision"] == "assigned"
    print("proposal kept scene; method kept observations and use; east pending")
    agreement = dict(
        kind="agreement",
        facts=facts,
        reason="Owner confirmed revocation.",
        retain={"speed": "The same independent latency measurement applies."},
    )
    with pytest.raises(ValidationError):
        decide(4, definition=changed, direction={**agreement, "retain": {"east": "Keep"}})
    updated = decide(4, definition=changed, direction=agreement)
    assert updated["status"] == "unverified" and "observed_use" not in updated
    assert updated["states"]["speed"] == old["doors"]["states"]["speed"]
    assert updated["states"]["east"]["recheck"]
    assert updated["states"]["east"]["observation"] == old["doors"]["states"]["east"]["observation"]
    assert {r["decision"] for r in updated["contributions"]} == {"pending"}
    assert len(updated["history"][-1]["affected_work"]) == 6
    print(
        "agreement",
        updated["status"],
        "east",
        updated["states"]["east"]["status"],
        "speed",
        updated["states"]["speed"]["status"],
        "pending",
        len(updated["contributions"]),
    )
    with pytest.raises(ValidationError):
        decide(5, observed_use=old["doors"]["observed_use"])
    with pytest.raises(ValidationError):
        decide(5, judgments=[verdict("roster")])
    reviews = [
        dict(
            **ref(0),
            decision="continue",
            node="east",
            prediction="East blocks revoked passes.",
            reason="The reader already checks revocation.",
        ),
        dict(
            **ref(1),
            decision="change",
            node="roster",
            prediction="Remove revoked entries.",
            reason="West needs a current list.",
        ),
        dict(**ref(2), decision="unnecessary", reason="Repeat timing is no longer a requirement."),
    ]
    with pytest.raises(ValidationError):
        decide(5, reassessments=[{**reviews[0], **ref(5)}])
    with pytest.raises(ValidationError):
        decide(5, reassessments=[{**reviews[0], "node": "west"}])
    reviewed = decide(5, reassessments=reviews)
    assert reviewed["status"] == "unverified"
    service = ControlPlane(Database(system["settings"]), system["settings"])
    server = MCPServer(service)
    assert fences() == before
    print("wait, grant, unknown effect and all work states preserved")
    after = read()
    assert after["theatre"] == old["theatre"]
    assert after["doors"] == reviewed
    history = reviewed["history"]
    assert history[3]["before"]["future"] == roster()["future"]
    assert history[3]["after"]["future"] == changed["future"]
    assert history[3]["direction"]["reason"] == agreement["reason"]
    assert history[1]["direction"]["facts"] == facts
    assert history[2]["current_method"] == method["method"]
    assert reviewed["method"] == "Use a printed list."
    print(
        json.dumps(
            {
                "agreement": history[3],
                "readback": reviewed["contributions"],
                "new_scene": reviewed["definition"]["future"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    assert [links(reviewed)[i]["decision"] for i in ids[:5]] == [
        "continue",
        "change",
        "unnecessary",
        "pending",
        "pending",
    ]
    assignment = work(1)["purpose_progress"]["assigned_goals"][0]
    assert assignment["roles"][0]["node"] == "west"
    assert assignment["current_contributions"][0]["node"] == "roster"
    assert links(work(6)["purpose_progress"]["shared_goals"][0])[ids[6]]["decision"] == "pending"
    print(
        "reopened: history and theatre identical; west -> roster; continue/change/unnecessary/pending"
    )

    new = decide(
        6,
        judgments=[
            dict(verdict(k), evidence="Revocation run measured " + k)
            for k in ("roster", "east", "west", "atomic")
        ],
    )
    assert new["status"] == "verify_outcome"
    assert new["history"][3]["prior_observations"]["east"]["evidence"] == "Observed east met"
    with pytest.raises(ValidationError):
        decide(7, observed_use=old["doors"]["observed_use"])
    with pytest.raises(ValidationError):
        decide(7, judgments=[verdict("east")])
    print("fresh checks still require new use; replay of old use and verdict rejected")
    verified = decide(
        7,
        observed_use="Attendee presented a revoked pass twice at busy entrances. Both entries failed.",
    )
    assert verified["status"] == "met"
    assert links(verified)[ids[2]]["decision"] == "unnecessary"
    assert read()["theatre"] == old["theatre"]
    print("new observations plus new use", verified["status"])


def test_one_off_revision_requires_review(system):
    from test_worker_business_purpose import _reported
    from test_worker_thread_lifecycle_core import _attached

    from cao_control_plane.errors import ConflictError

    service, actor, _, _, work = _reported(system, kind="question")
    server = MCPServer(service)

    def decide(owner, rev, **values):
        return server.call_tool(
            owner, "cao_decide_shared_goal", dict(goal_id="doors", expected_revision=rev, **values)
        )

    other = _attached(system, suffix="b")
    for owner in (actor, other):
        decide(owner, 0, definition=roster())
    key = dict(work_item_id=work["id"], goal_version=1, source_node="east")
    one = dict(**key, prediction="East passes.", reason="Admission check.")
    with pytest.raises(ValidationError):
        decide(other, 1, contributions=[one])
    decide(actor, 1, contributions=[one])
    changed = roster()
    changed["future"]["beneficiary"] = "Season ticket holder"
    decide(
        actor,
        2,
        definition=changed,
        direction=dict(kind="agreement", facts=["Season tickets failed."], reason="Cover holders."),
    )

    def revise():
        return server.call_tool(
            actor,
            "cao_revise_task",
            dict(
                work_item_id=work["id"],
                expected_version=1,
                expected_purpose_version=1,
                instruction="Test admission with a season pass.",
                maturity="exploring",
                prediction="East admits holders.",
                reason="Test the revised outcome.",
                idempotency_key="holder-check",
            ),
        )

    with pytest.raises(ConflictError, match="previous contribution"):
        revise()
    decide(actor, 3, reassessments=[dict(**key, decision="unnecessary", reason="No entry needed.")])
    with pytest.raises(ConflictError, match="previous contribution"):
        revise()
    decide(
        actor,
        4,
        reassessments=[
            dict(
                **key,
                decision="change",
                reason="Use a season pass.",
                prediction="East admits holders.",
                node="east",
            )
        ],
    )
    assert revise()["goal_version"] == 2
    print(
        "foreign link rejected; revision blocked while pending and unnecessary; change allowed v2"
    )
    assert decide(other, 1)["contributions"] == []


@pytest.mark.parametrize("action", ["continue", "correct"])
@pytest.mark.parametrize("decision", ["pending", "unnecessary", "continue", "change", "unrelated"])
def test_same_version_boundary(system, decision, action):
    from test_worker_business_purpose import _disposition, _instruction, _reported, _turn

    from cao_control_plane.errors import ConflictError

    service, actor, _, _, work = _reported(system, kind="question")
    server = MCPServer(service)
    boundary = work["open_boundaries"][0]["id"]
    work_id = work["id"]
    linked_id = work_id
    if decision == "unrelated":
        other = _seed_managed_thread(system, actor, ordinal=9521, with_purpose=False)
        _purpose(service, actor, other)
        linked_id = _instruction(service, actor, other, "Measure service availability separately.")[
            "id"
        ]

    def decide(rev, **values):
        return server.call_tool(
            actor, "cao_decide_shared_goal", dict(goal_id="doors", expected_revision=rev, **values)
        )

    key = dict(work_item_id=linked_id, goal_version=1, source_node="east")
    decide(0, definition=roster())
    decide(1, contributions=[dict(**key, reason="Single check.", prediction="East admits once.")])
    changed = roster()
    changed["future"]["observable_result"] = "Both entries fail for a revoked pass."
    decide(
        2,
        definition=changed,
        direction=dict(
            kind="agreement",
            facts=["Revoked passes admitted."],
            reason="Owner confirmed revocation.",
        ),
    )

    def review(rev, verdict):
        fields = (
            {}
            if verdict == "unnecessary"
            else dict(
                node="roster" if verdict == "change" else "east",
                prediction="Revoked passes are refused.",
            )
        )
        return decide(
            rev,
            reassessments=[
                dict(**key, decision=verdict, reason="Reviewed against revocation.", **fields)
            ],
        )

    if decision not in {"pending", "unrelated"}:
        review(3, decision)
    turn = _turn(service, actor, work)
    request = _disposition(work, turn, kind=action).model_dump(mode="json", exclude_unset=True)
    request.update(
        work_item_id=work_id,
        boundary_id=boundary,
        instruction="Check first entry only."
        if decision in {"pending", "unnecessary"}
        else "Measure the current admission result.",
    )

    def snapshot():
        graph = server.call_tool(actor, "cao_list_managed_workers", {})["shared_goals"][0]
        (link,) = graph["contributions"]
        assert link["work_item_id"] == linked_id
        assert link["decision"] == ("pending" if decision == "unrelated" else decision)
        version, generation, state = service.db.fetchone(
            "SELECT goal_version,generation,state FROM work_items WHERE id=?", (work_id,)
        )
        assert version == 1
        messages = service.db.fetchall(
            "SELECT goal_version,payload_json->>'action' FROM messages "
            "WHERE work_item_id=? AND kind='instruction' ORDER BY sequence",
            (work_id,),
        )
        return (
            [(r[0], r[1]) for r in messages],
            generation,
            state,
            service.db.fetchone(
                "SELECT count(*) FROM boundary_dispositions WHERE boundary_id=?", (boundary,)
            )[0],
        )

    before = snapshot()
    assert before[0] == [] and before[-1] == 0
    try:
        result = server.call_tool(actor, "cao_dispose_boundary", request)
        outcome = result["kind"]
    except ConflictError as exc:
        outcome = exc.details.get("reason_code")
    after = snapshot()
    service = ControlPlane(Database(system["settings"]), system["settings"])
    server = MCPServer(service)
    reopened = snapshot()
    print(
        f"v1 {decision} {action}: {outcome}; instructions {len(before[0])}->{len(after[0])}"
        f" reopened={len(reopened[0])} dispositions={reopened[-1]}"
    )
    assert after == reopened
    if decision in {"pending", "unnecessary"}:
        assert outcome == "shared_reassessment_required"
        assert before == reopened
        blocked = decision
        decision = "continue" if blocked == "pending" else "change"
        review(3 if blocked == "pending" else 4, decision)
        request["instruction"] = (
            "Check revoked passes at East."
            if decision == "continue"
            else "Refresh the revocation roster."
        )
        assert snapshot() == before
        print(f"reviewed {blocked} -> {decision} {action}: instructions still 0")
        assert server.call_tool(actor, "cao_dispose_boundary", request)["kind"] == action
    else:
        assert outcome == action
    assert server.call_tool(actor, "cao_dispose_boundary", request)["kind"] == action
    final = snapshot()
    assert final[0] == [(1, action)] and final[-1] == 1
    service = ControlPlane(Database(system["settings"]), system["settings"])
    server = MCPServer(service)
    assert snapshot() == final
    print(f"explicit {action} plus replay: reopened instructions=1 dispositions=1")
