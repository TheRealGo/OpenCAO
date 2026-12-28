"""Disposable project, real SQLite, CAO MCP and enrolled fixture runtimes."""

import pytest
from conftest import business_purpose_contract
from test_futura import _review
from test_purpose_continuation import _card_notice, _handle
from test_worker_business_purpose import _disposition, _purpose, _turn, _worker
from test_worker_thread_lifecycle_core import (
    _attached,
    _connect_seeded_managed_runtime,
    _seed_managed_thread,
)

from cao_control_plane.database import Database
from cao_control_plane.errors import (
    AuthorizationError,
    ConflictError,
    NotFoundError,
    ValidationError,
)
from cao_control_plane.goal_graph import GoalUpdate, evaluate
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import CheckpointNextInput, ReportInput
from cao_control_plane.service import ControlPlane


def node(key, *inputs, rule="observe", **fields):
    return dict(
        id=key,
        condition=key + " works",
        required_evidence=key + " measurement",
        inputs=list(inputs),
        rule=rule,
        reason="Depends on the listed checks.",
        **fields,
    )


def verdict(key, status="met", result=None):
    return dict(
        node=key, verdict=status, evidence=f"Observed {key} {status}", result_id=result or key
    )


def choice(key, priority):
    return dict(
        node=key,
        loss_impact="Admission unsafe without this safeguard.",
        priority=priority,
        constraints="One tester today only.",
        reason="The roster can be repaired tomorrow.",
        predicted_impact="Both entrances will block.",
        untried=["Replace all readers."],
    )


def roster():
    return dict(
        root="entry",
        future=dict(
            beneficiary="Attendee",
            situation="At two busy entrances",
            action="Present the same pass twice",
            observable_result="Only the first entry succeeds.",
        ),
        conditions=[
            node("roster"),
            node("backup"),
            node("west_source", "roster", "backup", rule="any"),
            node("east", "roster"),
            node("west", "west_source"),
            node("atomic"),
            node("speed"),
            node("entry", "east", "west", "atomic", rule="all"),
        ],
        influences=[
            dict(
                source="speed",
                target="entry",
                effect=effect,
                reason="Consider throughput and contention.",
            )
            for effect in ("improves", "degrades", "conflicts", "enables")
        ],
    )


def test_witness_change_and_expiry():
    def apply(old, **patch):
        return evaluate(
            old, GoalUpdate(goal_id="doors", expected_revision=old.get("revision", 0), **patch)
        )

    original = apply(
        {},
        definition=roster(),
        judgments=[verdict(k) for k in ("roster", "east", "west", "atomic")],
    )
    assert original["status"] == "verify_outcome"
    failed = apply(original, judgments=[verdict("roster", "unmet")])
    assert failed["states"]["east"]["recheck"] and failed["states"]["west"]["recheck"]
    assert failed["states"]["atomic"] == original["states"]["atomic"]
    repaired = apply(failed, judgments=[verdict("backup")])
    assert repaired["states"]["west"]["status"] == "unverified"
    active = apply(repaired, judgments=[verdict("west")])
    assert active["states"]["west"]["status"] == "met"
    expired = apply(active, judgments=[verdict("backup", "unmet")])
    assert expired["states"]["west"]["recheck"]
    revised = roster()
    revised["conditions"][0]["condition"] = "Roster uses a new key"
    assert apply(original, definition=revised)["states"]["east"]["recheck"]
    with pytest.raises(ValidationError):
        apply(expired, observed_use="Pretend the repaired system works")
    revised["conditions"][0]["inputs"] = ["entry"]
    with pytest.raises(ValidationError):
        apply(original, definition=revised)


def test_power_generation_unique_output_and_mandatory_safety():
    definition = dict(
        root="supply",
        future=business_purpose_contract()["future"],
        conditions=[
            node("solar"),
            node("mirror"),
            node("wind"),
            node("cutoff"),
            node("power", "solar", "mirror", "wind", rule="sum", threshold=2),
            node("supply", "power", "cutoff", rule="all"),
        ],
    )

    def apply(old, *values):
        return evaluate(
            old,
            GoalUpdate(
                goal_id="grid",
                expected_revision=old.get("revision", 0),
                definition=definition,
                judgments=list(values),
            ),
        )

    first = apply({}, verdict("solar"), verdict("mirror", result="solar"))
    assert first["states"]["power"]["total"] == 1 and first["status"] == "unverified"
    second = apply(first, verdict("wind"), verdict("cutoff", "unmet"))
    assert second["states"]["power"]["status"] == "met" and second["status"] == "unmet"
    assert apply(second, verdict("cutoff"))["status"] == "verify_outcome"


def test_empty_inventory_keeps_project_goals_but_defers_review_for_queued_reports(system, monkeypatch):
    service = system["service"]
    actor = _attached(system)
    server = MCPServer(service)
    goal = server.call_tool(
        actor, "cao_decide_shared_goal", dict(goal_id="doors", expected_revision=0, definition=roster())
    )
    monkeypatch.setattr("cao_control_plane.purpose_continuation.reports_pending_tx", lambda *_: True)
    deferred = service.list_managed_workers(actor, after_report=True)
    assert deferred == [] and deferred.shared_goals == []
    snapshot = server.call_tool(actor, "cao_list_managed_workers", {})
    assert snapshot["workers"] == []
    assert snapshot["shared_goals"] == [goal]
    assert snapshot["assignment_review"]["shared_goals"] == [{**goal, "candidates": []}]


def test_project_boundaries(system):
    service, actor, ids = _worker(system)
    _purpose(service, actor, ids)
    server = MCPServer(service)
    create = dict(goal_id="doors", expected_revision=0, definition=roster())
    server.call_tool(actor, "cao_decide_shared_goal", create)
    with pytest.raises(ConflictError):
        server.call_tool(actor, "cao_decide_shared_goal", create)
    other = _attached(system, suffix="b")
    result = server.call_tool(other, "cao_decide_shared_goal", create)
    assert result["revision"] == 1
    with pytest.raises((NotFoundError, AuthorizationError, ConflictError)):
        server.call_tool(
            other,
            "cao_decide_shared_goal",
            dict(
                goal_id="doors",
                expected_revision=1,
                bindings=[
                    dict(
                        node="east",
                        worker_thread_id=ids["thread_id"],
                        purpose_version=1,
                        criterion_id="reliability",
                        role="verify",
                    )
                ],
            ),
        )
    with pytest.raises(AuthorizationError):
        service.decide_shared_goal(system["worker"], GoalUpdate(**create))


@pytest.mark.parametrize("memora", [False, True])
def test_shared_decision_path(system, monkeypatch, memora):
    if memora:
        pytest.importorskip("chromadb")
    service, actor, first = _worker(system)
    server = MCPServer(service)
    workers = [first] + [
        _seed_managed_thread(system, actor, ordinal=i, with_purpose=False)
        for i in range(9201, 9205)
    ]

    def call(name, **kwargs):
        return server.call_tool(actor, "cao_" + name, kwargs)

    def decide(rev, **kwargs):
        return call("decide_shared_goal", goal_id="doors", expected_revision=rev, **kwargs)

    decide(
        0,
        definition=roster(),
        judgments=[verdict(k) for k in ("roster", "backup", "east", "west")],
        allocations=[choice("atomic", "today"), choice("roster", "tomorrow"), choice("west", "today")],
    )
    for index, (ids, key) in enumerate(
        zip(workers, ["roster", "east", "west", "atomic", "atomic"], strict=True)
    ):
        contract = business_purpose_contract()
        contract["criteria"][0]["condition"] = key + " supports admission"
        result = call(
            "set_worker_purpose",
            worker_thread_id=ids["thread_id"],
            purpose="Maintain " + key,
            reason="Admission requires separate checks.",
            contract=contract,
            idempotency_key="set" + str(index),
            shared_goal=dict(
                goal_id="doors",
                expected_revision=index + 1,
                links=[
                    dict(
                        node=key,
                        criterion_id="reliability",
                        role="produce" if index == 0 else "verify",
                    )
                ],
            ),
        )
        graph = result["shared_goals"][0]
        assert graph["revision"] == index + 2
    call(
        "decide_shared_goal",
        goal_id="other",
        expected_revision=0,
        definition=roster(),
        bindings=[graph["bindings"][1]],
    )
    assert len(graph["dependencies"]) == 2
    print("purpose", graph["revision"], "dependencies", len(graph["dependencies"]))

    def send(index):
        sent = call(
            "instruct_worker_thread",
            worker_thread_id=workers[index]["thread_id"],
            instruction="Check the assigned admission safeguard " + str(index),
            expected_purpose_version=1,
            prediction="West remains accessible." if index == 2 else "Both entrances will block.",
            completion_contract="no_artifact_expected",
            idempotency_key="dispatch" + str(index),
        )
        assert sent["shared_goals"][0]["goal_id"] == "doors"
        return service.get_work(sent["task"]["work_item_id"], actor)

    runtime = _connect_seeded_managed_runtime(service, first)
    west_runtime = _connect_seeded_managed_runtime(service, workers[2])
    west = send(2)
    report_work = send(0)
    assert report_work["purpose_progress"]["assigned_goals"][0]["revision"] == 6
    graph = decide(6, judgments=[verdict("roster", "unmet")])
    assert graph["states"]["west"]["status"] == "met"
    assert graph["states"]["east"]["recheck"]
    assert {b["node"] for b in graph["affected_bindings"]} == {"east"}
    assert graph["reconsider"] == ["roster"]
    assert graph["impact"]["roster"] == ["east", "entry", "west", "west_source"]
    attempt = report_work["current_attempt"]
    work = service.report(
        runtime,
        attempt["id"],
        ReportInput(
            kind="completion_claim",
            expected_goal_version=report_work["goal_version"],
            expected_generation=report_work["generation"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"],
            summary="West used a backup. East blocked on roster errors.",
            idempotency_key="result",
        ),
    )
    service = ControlPlane(Database(system["settings"]), system["settings"])
    server = MCPServer(service)
    notice = service.get_inbox(actor)["items"][0]["id"]
    item = call("get_inbox", message_id=notice)["items"][0]["futura"]
    assert item["assigned_goals"][0]["revision"] == 6 and item["shared_goals"][0]["revision"] == 7
    print(
        "report before/after",
        item["assigned_goals"][0]["revision"],
        item["shared_goals"][0]["revision"],
    )
    turn = _turn(service, actor, work)
    lesson = dict(
        primary_abstraction="Inspect shared dependencies for a local fallback",
        cue_anchors=["shared dependencies", "local fallback"],
        value="One entrance continued on a backup. Verify fallback validity per dependent before predicting outages.",
    )
    if memora:
        seed_memora(service, actor, monkeypatch)
    review = _review(
        work,
        prediction_check=dict(
            verdict="missed",
            outcome="proxy_only",
            observed="West used a backup. East blocked on roster errors.",
            lesson=lesson,
        ),
    )
    reviewed = call("review", **review.model_dump(exclude_unset=True, exclude_none=True))
    comparison = next(
        e for e in reviewed["reviews"][0]["evidence"] if e["kind"] == "prediction_check"
    )
    assert comparison["verdict"] == "missed"
    assert reviewed["assigned_goals"][0]["changed_conditions"] == ["roster"]
    assert reviewed["shared_goals"][0]["unobserved_options"] == ["Replace all readers."] * 3
    if memora:
        check_transfer(call, system, actor, lesson, comparison["memory_decision"], monkeypatch)
    disposition = _disposition(work, turn).model_copy(
        update={
            "next_action": CheckpointNextInput(
                kind="continue",
                reason="Check the repair.",
                evidence="East still blocked.",
                criterion_assessments=[
                    dict(criterion_id="reliability", verdict="unmet", evidence="Roster errors.")
                ],
                next_instruction=dict(
                    worker_thread_id=first["thread_id"],
                    expected_purpose_version=1,
                    prediction="The correction clears East.",
                    instruction="Check the roster repair.",
                    idempotency_key="repair",
                ),
            )
        }
    )
    # A fresh allocation is required after the premise of the original one failed.
    with pytest.raises(ConflictError, match="allocation"):
        service.dispose_boundary(actor, work["open_boundaries"][0]["id"], disposition)
    decide(7, allocations=[choice("roster", "repair now")])
    service.dispose_boundary(actor, work["open_boundaries"][0]["id"], disposition)
    hold = _card_notice(system, actor, workers[4]["thread_id"], "wait")
    _handle(server, actor, notice)
    attempt = west["current_attempt"]
    west = service.report(
        west_runtime,
        attempt["id"],
        ReportInput(
            kind="completion_claim",
            expected_goal_version=west["goal_version"],
            expected_generation=west["generation"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"],
            summary="West remains accessible via the backup.",
            idempotency_key="west-result",
        ),
    )
    notice = next(
        m["id"] for m in service.get_inbox(actor)["items"] if m["work_item_id"] == west["id"]
    )
    detail = call("get_inbox", message_id=notice)["items"][0]["futura"]
    assert detail["assigned_goals"][0]["roles"][0]["node"] == "west"
    assert detail["shared_goals"][0]["status"] == "unmet"
    turn = service.acquire_reasoner_turn(
        actor,
        west["id"],
        boundary_id=west["open_boundaries"][0]["id"],
        expected_generation=west["generation"],
        idempotency_key="west-turn",
    )
    review = _review(
        west,
        idempotency_key="west-review",
        prediction_check=dict(
            verdict="matched",
            outcome="direct_success",
            observed="West remains accessible via the backup.",
        ),
    )
    call("review", **review.model_dump(exclude_unset=True, exclude_none=True))
    disposition = _disposition(west, turn).model_copy(
        update={
            "next_action": CheckpointNextInput(
                kind="achieved",
                reason="West is open.",
                evidence="The backup works.",
                criterion_assessments=[
                    dict(
                        criterion_id="reliability",
                        verdict="met",
                        evidence="West admitted an attendee.",
                    )
                ],
            )
        }
    )
    service.dispose_boundary(actor, west["open_boundaries"][0]["id"], disposition)
    assert "assignment_review" not in _handle(server, actor, hold)
    final = _handle(server, actor, notice)["assignment_review"]
    goals = {g["goal_id"]: g for g in final["shared_goals"]}
    assert goals["doors"]["status"] == "unmet" and goals["other"]["status"] == "unverified"
    assert workers[3]["thread_id"] in {c["worker_thread_id"] for c in final["candidates"]}
    print("Two reports, West achieved, shared goal unmet")
    assert goals["doors"]["gaps"] == ["roster", "atomic"]
    assert workers[4]["thread_id"] not in {c["worker_thread_id"] for c in final["candidates"]}
    assert send(3)["purpose_progress"]["assigned_goals"][0]["allocations"][0]["priority"] == "today"
    print("final gaps", goals["doors"]["gaps"], "held excluded, dispatched atomic")
    graph = decide(8, judgments=[verdict("backup", "unmet"), verdict("atomic")])
    assert graph["states"]["west"]["recheck"] and graph["status"] == "unmet"
    bindings = graph["bindings"]
    bindings[0]["worker_thread_id"] = workers[1]["thread_id"]
    switched = decide(9, bindings=bindings)
    assert switched["states"] == graph["states"]
    old = call("get_work", work_item_id=work["id"])["purpose_progress"]
    assert old["assigned_goals"][0]["roles"][0]["worker_thread_id"] == first["thread_id"]
    assert old["shared_goals"][0]["bindings"][0]["worker_thread_id"] == workers[1]["thread_id"]
    fixed = decide(10, judgments=[verdict(k) for k in ("roster", "east", "west")])
    assert fixed["status"] == "verify_outcome"
    done = decide(
        11,
        observed_use="Attendee presented a pass twice at busy entrances. Only first entry succeeded.",
    )
    assert done["status"] == "met" and done["states"]["speed"]["status"] == "unverified"
    tied = decide(
        12,
        allocations=[
            {**choice(k, "parallel"), "constraints": "Second tester available."}
            for k in ("roster", "atomic", "west")
        ],
    )
    assert tied["status"] == "met" and {a["priority"] for a in tied["allocations"].values()} == {
        "parallel"
    }
    assert (
        decide(13, counterevidence="Second entry succeeded in repeat trial.")["status"] == "unmet"
    )
    print("expiry, reassignment, direct use", graph["status"], fixed["status"], done["status"])


def seed_memora(service, actor, monkeypatch):
    from array import array

    from cao_control_plane import planning_recall
    from cao_control_plane.memora_activation import EpisodeLesson, _insert

    with service.db.transaction() as db:
        for c, title in zip(
            "ab",
            ["Check fallback per route", "Verify local fallback before forecasting"],
            strict=True,
        ):
            _insert(
                db,
                actor["id"],
                actor["_cao_attachment_id"],
                actor["_cao_project_digest"],
                c * 64,
                "mem_ep_" + c * 32,
                EpisodeLesson(
                    primary_abstraction=title,
                    cue_anchors=["local fallback"],
                    value="Verify fallback validity for each dependent.",
                    sources=[c * 64],
                ),
            )
    key = service.settings.state_dir / planning_recall.KEY
    key.write_text("synthetic")
    key.chmod(0o600)

    def vectors(_, texts):
        return [
            array(
                "f",
                [float("fallback" in t), float("fallback" not in t)]
                + [0.0] * (planning_recall.DIMENSIONS - 2),
            ).tobytes()
            for t in texts
        ]

    monkeypatch.setattr(planning_recall, "_fetch", vectors)


def check_transfer(call, system, actor, lesson, decision, monkeypatch):
    from cao_control_plane.futura import Rehearsal
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    assert decision["status"] == "decision_required" and not decision["saved"]
    first, other = decision["similar_memories"]
    for m in (first, other):
        assert (
            call("read_memory", memory_id=m["memory_id"], expected_revision=m["revision"])[
                "content"
            ]
            == "Verify fallback validity for each dependent."
        )
    merged = call(
        "remember_memory",
        scope="project",
        memory_id=first["memory_id"],
        expected_revision=1,
        merge_from={other["memory_id"]: 1},
        idempotency_key="consolidate",
        **lesson,
    )
    assert merged["revision"] == 2
    infer = CodexInstructionReviewer.infer

    def judge(self, prompt, inputs, schema):
        plan = infer(self, prompt, inputs, schema)
        if schema is Rehearsal and inputs["lessons"]:
            assert inputs["lessons"] == [lesson["primary_abstraction"]]
            plan.steps[0].test = "Test local fallback for each generator."
            plan.lesson_checks[0].criterion_id = plan.steps[0].criterion_id
            plan.lesson_checks[0].test_excerpt = "local fallback"
            plan.lesson_checks[
                0
            ].reason = "Different generators can have different reserve supplies."
        return plan

    monkeypatch.setattr(CodexInstructionReviewer, "infer", judge)
    for i, text in enumerate(
        ["Check local fallback for shared dependencies in a power grid.", "Catalogue paintings."]
    ):
        ids = _seed_managed_thread(system, actor, ordinal=9500 + i, with_purpose=False)
        contract = business_purpose_contract()
        contract.update(outcome=text)
        result = call(
            "set_worker_purpose",
            worker_thread_id=ids["thread_id"],
            purpose=text,
            contract=contract,
            reason="New project objective.",
            idempotency_key="transfer" + str(i),
        )
        assert "shared_goals" not in result
        if i == 0:
            assert result["lessons"][0]["revision"] == 2
            assert "local fallback" in result["rehearsal"][0]["test"]
        else:
            assert not result.get("lessons")
    print("Memora 2 comparisons, merged revision 2, power rehearsal adapted, art excluded")


@pytest.mark.parametrize("defect", ["proxy", "missing", "fabricated", "bypassed", "entry"])
def test_direct_use_needs_verifiable_coverage(system, monkeypatch, defect):
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    service, actor, _ = _worker(system)
    server = MCPServer(service)
    create = dict(
        goal_id="doors",
        expected_revision=0,
        definition=roster(),
        judgments=[verdict(k) for k in ("roster", "east", "west", "atomic")],
    )
    infer = CodexInstructionReviewer.infer

    def invalid(self, prompt, inputs, schema):
        route = inputs["shared_route"]
        assert route["east"]["inputs"] == ["roster"]
        assert route["west_source"]["rule"] == "any"
        assert route["west_source"]["inputs"] == ["roster"]
        assert "speed" not in route and "backup" not in route
        comparison = infer(self, prompt, inputs, schema)
        if defect == "proxy":
            comparison.demonstrated = False
        elif defect == "missing":
            comparison.coverage.pop()
        elif defect == "bypassed":
            comparison.bypassed = "The test prefilled the expected decision."
        elif defect == "entry":
            comparison.entry_quote = "The attendee approached the first gate."
        else:
            comparison.quote = "This is absent from the observation."
        return comparison

    monkeypatch.setattr(CodexInstructionReviewer, "infer", invalid)
    with pytest.raises(ValidationError, match="Shared outcome") as error:
        server.call_tool(
            actor, "cao_decide_shared_goal", {**create, "observed_use": "Replay passed."}
        )
    if defect in {"entry", "fabricated", "missing"}:
        assert "Test-controlled result" not in error.value.details["missing_check"]
    assert server.call_tool(actor, "cao_decide_shared_goal", create)["status"] == "verify_outcome"


@pytest.mark.parametrize("unobserved, can_finish", [("backup", True), ("roster", False)])
def test_final_observation_uses_the_goal_dependency_rules(system, monkeypatch, unobserved, can_finish):
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    service = system["service"]
    actor = _attached(system)
    server = MCPServer(service)
    infer = CodexInstructionReviewer.infer

    def compare(self, prompt, inputs, schema):
        comparison = infer(self, prompt, inputs, schema)
        for c in comparison.coverage:
            if c.criterion_id == unobserved:
                c.status, c.quote = "missing", ""
        return comparison

    monkeypatch.setattr(CodexInstructionReviewer, "infer", compare)
    request = dict(
        goal_id="entry", expected_revision=0, definition=roster(),
        judgments=[verdict(k) for k in ("roster", "backup", "east", "west", "atomic")],
        observed_use="The attendee presented the same pass at both gates. Only the first entry succeeded.",
    )
    if can_finish:
        assert server.call_tool(actor, "cao_decide_shared_goal", request)["status"] == "met"
    else:
        with pytest.raises(ValidationError, match="Shared outcome"):
            server.call_tool(actor, "cao_decide_shared_goal", request)


def test_later_alternative_does_not_inherit_an_earlier_measurement():
    initial = evaluate(
        {},
        GoalUpdate(
            goal_id="doors",
            expected_revision=0,
            definition=roster(),
            judgments=[verdict(k) for k in ("roster", "west")],
        ),
    )
    overlap = evaluate(
        initial, GoalUpdate(goal_id="doors", expected_revision=1, judgments=[verdict("backup")])
    )
    assert overlap["states"]["west"]["status"] == "met"
    changed = evaluate(
        overlap,
        GoalUpdate(goal_id="doors", expected_revision=2, judgments=[verdict("roster", "unmet")]),
    )
    assert changed["states"]["west"]["recheck"]


def test_shared_assignment_version_fences(system):
    service, actor, ids = _worker(system)
    server = MCPServer(service)
    _purpose(service, actor, ids)
    binding = dict(
        worker_thread_id=ids["thread_id"],
        purpose_version=1,
        criterion_id="reliability",
        node="east",
        role="use",
    )
    create = dict(goal_id="doors", expected_revision=0, definition=roster(), bindings=[binding])
    server.call_tool(actor, "cao_decide_shared_goal", create)
    _purpose(service, actor, ids, version=1, text="Independent maintenance.")
    current = server.call_tool(actor, "cao_list_managed_workers", {})["workers"][0]
    assert "shared_goals" not in current["purpose_progress"]
    with pytest.raises(ConflictError):
        server.call_tool(actor, "cao_decide_shared_goal", {**create, "expected_revision": 1})
    assert "cao_decide_shared_goal" not in {t["name"] for t in server.tools_for(system["worker"])}


@pytest.mark.parametrize(
    "observed, start, result, accepted",
    [
        ("予備試験は未実施。東口だけが開いた。", "東口だけが開いた", "予備試験", False),
        ("予備試験は未実施、東口だけが開いた。", "東口だけが開いた", "予備試験", False),
        ("予備試験は未実施、東口だけが開いた。", "東口だけが開いた", "東口だけが開いた", True),
        ("予備試験は未実施\uff0c東口だけが開いた。", "予備試験", "東口だけが開いた", False),
        ("両方で提示した、予備試験は未実施、東口だけが開いた。", "両方で提示した", "東口だけが開いた", True),
        ("両方で提示した、予備試験は未実施、東口だけが開いた。", "両方で提示した", "予備試験", False),
        ("予備試験は未実施、再試験は未実行、東口だけが開いた。", "東口だけが開いた", "再試験", False),
        ("予備試験は未実施、再試験は未実行、東口だけが開いた。", "東口だけが開いた", "東口だけが開いた", True),
        ("両方で提示した。東口だけが開いた。予備試験は未実施。", "両方で提示した", "東口だけが開いた", True),
        ("両方で提示した。東口だけが開いたが、予備試験は未実施。", "両方で提示した", "東口だけが開いた", True),
        ("両方で提示した。東口だけが開いたが、予備試験は未実施。", "両方で提示した", "予備試験", False),
        ("両方で提示した。予備試験は、今回は未実施。", "両方で提示した", "予備試験", False),
        ("両方で提示した。予備試験は、未実施。", "両方で提示した", "予備試験", False),
        ("実地での提示は未実行。", "実地での提示は未実行。", "実地での提示は未実行。", False),
        ("実地での提示は未実行。", "実地での提示", "提示", False),
        ("提示は未実施。東口だけが開いた。", "提示", "東口だけが開いた。", False),
        ("両方で提示した。再入場試験は未実行。", "両方で提示した。", "再入場試験", False),
        ("実地試験は実施していません。", "実地試験", "実施", False),
        ("試験は未実施です。", "試験", "未実施", False),
        ("東口で提示した。\n再試験は未実行\n記録あり。", "東口で提示した。", "再試験", False),
        ("予備試験は未実行。両方で提示した。東口だけが開いた。", "両方で提示した。", "両方で提示した。東口だけが開いた。", True),
        ("The trial was not run.", "The trial", "not run", False),
        ("提示は未実行。東口だけが開いた。", "提示は未実行。東口だけが開いた。", "東口だけが開いた。", False),
        ("予備試験は未実施。両方で提示した。東口だけが開いた。", "両方で提示した。", "東口だけが開いた。", True),
        ("両方で提示して東口だけが開いた。", "両方で提示して東口だけが開いた。", "両方で提示して東口だけが開いた。", True),
    ],
)
def test_shared_use_checks_cited_statements_even_when_comparison_affirms(
    system, monkeypatch, observed, start, result, accepted,
):
    from cao_control_plane.instruction_review import CodexInstructionReviewer

    server = MCPServer(system["service"])
    actor = _attached(system)
    infer = CodexInstructionReviewer.infer
    calls = []

    def affirm(self, prompt, inputs, schema):
        calls.append(inputs["observed"])
        comparison = infer(self, prompt, inputs, schema)
        comparison.entry_quote, comparison.quote = start, result
        for item in comparison.coverage:
            item.quote = f"Observed {item.criterion_id} met"
        assert comparison.demonstrated and comparison.bypassed is None
        return comparison

    monkeypatch.setattr(CodexInstructionReviewer, "infer", affirm)
    tool = "cao_decide_shared_goal"
    create = dict(goal_id="doors", expected_revision=0, definition=roster(),
                  judgments=[verdict(k) for k in ("roster", "east", "west", "atomic")])
    request = {**create, "observed_use": observed}
    if accepted:
        assert server.call_tool(actor, tool, request)["status"] == "met"
    else:
        with pytest.raises(ValidationError) as error:
            server.call_tool(actor, tool, request)
        assert "non-execution" in error.value.details["missing_check"]
        assert server.call_tool(actor, tool, create)["status"] == "verify_outcome"
    assert calls == [observed]


def test_shared_cancel_observation_preserves_zero_count():
    from cao_control_plane import futura, goal_graph

    observed = "送信を取り消した。監査ログでは送信件数は0件、外部送信は未実行。"
    passages = goal_graph._use_passages(observed)
    assert futura._literal("送信を取り消した", *passages)
    assert futura._literal("送信件数は0件", *passages)
    assert not futura._literal("外部送信", *passages)
    assert not futura._literal("送信件数は1件", *passages)
