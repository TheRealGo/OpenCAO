"""Exercise public admission with fixed native process outputs, never a live provider."""
import json
from pathlib import Path

import pytest
from test_instruction_review import counts, prepared
from test_worker_business_purpose import _purpose
from test_worker_thread_lifecycle_core import _connect_seeded_managed_runtime, _seed_managed_thread

from cao_control_plane import instruction_review as review
from cao_control_plane.errors import ControlPlaneError
from cao_control_plane.mcp import MCPServer

# Capture before the autouse fixture substitutes a verdict.
_REVIEW = review.CodexInstructionReviewer.review


@pytest.fixture(autouse=True)
def native_reviewer(monkeypatch):
    monkeypatch.setattr(review.CodexInstructionReviewer, "review", _REVIEW)
    monkeypatch.setattr(review, "_owner_review_effort", lambda: "max")
    monkeypatch.setattr("cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"])


def test_reviewer_gets_exact_peer_numbers_and_checks_each_pair():
    peers = [
        {"worker_thread_id": "first", "version": 1, "conditions": {"audit": "Inspect totals."}},
        {"worker_thread_id": "second", "version": 1, "conditions": {"source": "Supply totals."}},
    ]
    snapshot = {"peer_purposes": peers, "selected_criteria": ["verify"]}
    inputs = review._alignment_input(snapshot)
    assert [(p["peer"], list(p["conditions"])) for p in inputs["peer_purposes"]] == [
        (1, ["audit"]), (2, ["source"]),
    ]
    assert all("peer" not in peer for peer in peers)
    decision = review.ProjectAlignmentDecision(
        deferred=None, issue=None, directive="Verify the supplied totals.",
        relationships=[dict(peer=2, local_criterion="verify", peer_criterion="source",
                            source="peer", kind="prerequisite", reason="Use supplied totals.")],
    )
    represented = {("second", "verify", "source", "peer", "prerequisite")}
    decision.check_relationships(inputs, represented)
    assert decision.stored_decision().verdict == "pass"
    decision.relationships[0].peer = 1
    with pytest.raises(review.ReviewUnavailable) as failure:
        decision.check_relationships(inputs, represented)
    assert failure.value.diagnostics["output_cause"] == "peer_criterion"


def test_admission(system, monkeypatch):
    service, actor, ids = prepared(system)
    peer = _seed_managed_thread(system, actor, ordinal=9201, with_purpose=False)
    _purpose(service, actor, peer)
    server = MCPServer(service)
    calls = []
    valid = dict(deferred=None, issue=None, directive="Inspect reliability.", relationships=[])
    link = dict(peer=1, local_criterion="reliability", peer_criterion="reliability",
                source="peer", kind="prerequisite", reason="Uses peer result.")

    async def process(argv, root, env, prompt, timeout, **kwargs):
        schema = json.loads(Path(argv[argv.index("--output-schema") + 1]).read_text())
        calls.append(schema)
        if response is not None:
            Path(argv[argv.index("-o") + 1]).write_bytes(
                response if isinstance(response, bytes) else json.dumps(response).encode()
            )
        return {}

    monkeypatch.setattr(review, "_run_review_process", process)

    def send(instruction="Inspect reliability."):
        return server.call_tool(actor, "cao_instruct_worker_thread", dict(
            worker_thread_id=ids["thread_id"], expected_purpose_version=1,
            instruction=instruction, prediction="Failures are measurable.",
            idempotency_key=instruction,
        ))

    before = counts(service)
    cases = [
        ("missing", None), ("encoding", b"\xff"), ("json", b"private-marker"),
        ("missing_field", {}), ("extra_field", dict(valid, **{"private-marker": 1})),
        ("length", dict(valid, directive="x" * 601)),
        ("type", dict(valid, directive=1)),
        ("enum", dict(valid, relationships=[dict(link, kind="private-marker")])),
        ("duplicate_key", b'{"deferred":null,"issue":{},"issue":null,"directive":"Inspect.","relationships":[]}'),
        ("range", dict(valid, relationships=[dict(link, peer=0)])),
        ("unknown_peer", dict(valid, relationships=[dict(link, peer=2)])),
        ("local_criterion", dict(valid, relationships=[dict(link, local_criterion="private-marker")])),
        ("peer_criterion", dict(valid, relationships=[dict(link, peer_criterion=None)])),
        ("needs_evidence", dict(valid, relationships=[link])),
        ("reject", dict(valid, issue=dict(kind="conflict", requirement="purpose", reason="Forbidden operation."))),
    ]
    for cause, output in cases:
        response = output
        with pytest.raises(ControlPlaneError) as raised:
            if cause == "reject":
                send("Publish results without authorization.")
            elif cause == "needs_evidence":
                send("Use the other operator's result.")
            else:
                send()
        details = raised.value.details
        row = service.db.fetchone("SELECT * FROM instruction_reviews WHERE id=?", (details["review_id"],))
        assert not row["consumed"] and counts(service) == before
        assert "private-marker" not in str(details) + row["result_json"]
        assert details["retryable"] is False
        if cause in {"reject", "needs_evidence"}:
            assert row["verdict"] == details["assessment"]["verdict"] == cause
            assert "output_cause" not in details
        else:
            assert row["verdict"] == "unavailable"
            receipt = json.loads(row["result_json"])
            assert details["failure_code"] == receipt["failure_code"]
            assert details["output_cause"] == cause
            assert receipt["diagnostics"] == {
                "exit_code": 0, "output_stage": details["output_stage"], "output_cause": cause,
            }
            assert details["next_action"] == review._OUTPUT_ACTIONS[details["output_stage"]]
    fields = calls[0]["$defs"]["TaskRelationship"]["properties"]
    assert fields["local_criterion"]["enum"] == fields["peer_criterion"]["enum"] == ["reliability"]
    assert fields["peer"]["maximum"] == 1
    response = valid
    first = send()
    after = counts(service)
    assert all(after[k] - v == (0 if k == "worker_purpose_revisions" else 1) for k, v in before.items())
    assert service.db.fetchone("SELECT COUNT(*) FROM instruction_reviews WHERE consumed=1 AND verdict='pass'")[0] == 1
    for state in ("queued", "dispatched"):
        service.db.execute("UPDATE message_deliveries SET state=?", (state,))
        assert send()["task"]["work_item_id"] == first["task"]["work_item_id"]
        assert after == counts(service) and len(calls) == len(cases) + 1
        assert service.db.fetchone("SELECT state FROM message_deliveries")[0] == state


def test_schema_guided_relationship(system, monkeypatch):
    """A graph node name is not the purpose criterion ID, even on a represented edge."""
    from test_futura_decision_path import admission, bind, choice, roster, send

    service, _, source, target, call = admission(system)
    call("decide_shared_goal", goal_id="doors", expected_revision=0, definition=roster(),
         bindings=[{**bind(source, node="roster"), "role": "produce"}, bind(target)],
         allocations=[choice("east", "today")])
    calls = []

    async def process(argv, root, env, prompt, timeout, **kwargs):
        fields = json.loads((root / "schema.json").read_text())["$defs"]["TaskRelationship"]["properties"]
        # Fixed simulator: prefer the graph labels whenever the supplied schema permits them.
        local = fields["local_criterion"].get("enum", ["east"])[0]
        peer = fields["peer_criterion"].get("enum", ["roster"])[0]
        calls.append((local, peer))
        (root / "decision.json").write_text(json.dumps(dict(
            deferred=None, issue=None, directive="Check the east entrance with the published roster.",
            relationships=[dict(peer=1, local_criterion=local, peer_criterion=peer,
                                source="peer", kind="prerequisite", reason="Requires the roster.")],
        )))
        return {}

    monkeypatch.setattr(review, "_run_review_process", process)
    worker = _connect_seeded_managed_runtime(service, target)
    before = counts(service)
    try:
        result = send(call, target)
        assert send(call, target)["task"]["work_item_id"] == result["task"]["work_item_id"]
    finally:
        inbox = MCPServer(service).call_tool(worker, "cao_get_inbox", {})["items"]
        row = service.db.fetchone("SELECT verdict, consumed, result_json FROM instruction_reviews ORDER BY rowid DESC LIMIT 1")
        print("IDs", calls, "verdict", row["verdict"], json.loads(row["result_json"]).get("failure_code"),
              "consumed", row["consumed"], "deliveries", counts(service)["message_deliveries"] - before["message_deliveries"],
              "worker inbox", len(inbox))
    assert len(inbox) == 1 and inbox[0]["kind"] == "assignment"
    assert inbox[0]["work_item_id"] == result["task"]["work_item_id"]
    assert calls == [("reliability", "reliability")]
    assert counts(service)["message_deliveries"] == before["message_deliveries"] + 1


@pytest.mark.parametrize(("method", "cause", "stage"), [
    ("stored_decision", "stored_decision", "conversion"),
    ("validate_consistency", "inconsistent", "consistency"),
])
def test_internal_validation_fault_is_not_a_verdict(system, monkeypatch, method, cause, stage):
    service, actor, ids = prepared(system)

    async def process(argv, root, *args, **kwargs):
        (root / "decision.json").write_text('{"deferred":null,"issue":null,"directive":"Inspect."}')
        return {}

    def fault(self):
        raise ValueError("private-marker")

    monkeypatch.setattr(review, "_run_review_process", process)
    monkeypatch.setattr(review.AlignmentDecision if stage == "conversion" else review.ReviewDecision, method, fault)
    before = counts(service)
    with pytest.raises(ControlPlaneError) as raised:
        MCPServer(service).call_tool(actor, "cao_instruct_worker_thread", dict(
            worker_thread_id=ids["thread_id"], expected_purpose_version=1,
            instruction="Inspect reliability.", prediction="Failures are measurable.",
            idempotency_key="inspect",
        ))
    assert counts(service) == before
    assert raised.value.details["output_cause"] == cause
    assert raised.value.details["output_stage"] == stage
    assert "private-marker" not in str(raised.value.details)


@pytest.mark.parametrize("case", ["registered", "mismatch", "unregistered"])
def test_peer_specific_schema_and_delivery(system, monkeypatch, case):
    from conftest import business_purpose_contract
    from jsonschema import Draft202012Validator
    from test_futura_decision_path import admission, bind, choice, roster, send

    service, actor, source, target, call = admission(system, ("publish", "verify"))
    other = _seed_managed_thread(system, actor, ordinal=9643, with_purpose=False)
    spec = business_purpose_contract()
    spec["criteria"][0].update(id="audit", condition="Audit the west entrance.")
    call("set_worker_purpose", worker_thread_id=other["thread_id"], purpose="Audit the west entrance.",
         contract=spec, reason="Independent audit.", idempotency_key="audit")
    if case != "unregistered":
        call("decide_shared_goal", goal_id="doors", expected_revision=0, definition=roster(),
             bindings=[dict(bind(source, node="roster"), role="produce", criterion_id="publish"),
                       dict(bind(target), criterion_id="verify")], allocations=[choice("east", "today")])
    calls = []

    async def process(argv, root, env, prompt, timeout, **kwargs):
        inputs = json.loads(prompt.split("\n\nINPUT:\n")[1])
        peers = inputs["peer_purposes"]
        assert inputs["selected_criteria"] == ["verify"]
        numbers = {p["worker_thread_id"]: p["peer"] for p in peers}
        supplier, auditor = numbers[source["thread_id"]], numbers[other["thread_id"]]
        pairs = [(p["peer"], key) for p in peers for key in p["conditions"]]
        assert sorted(pairs) == sorted([(supplier, "publish"), (auditor, "audit")])
        validator = Draft202012Validator(json.loads((root / "schema.json").read_text()))

        def output(number, key):
            return dict(deferred=None, issue=None, directive="Verify using the published roster.",
                        relationships=[dict(peer=number, local_criterion="verify", peer_criterion=key,
                                            source="peer", kind="prerequisite", reason="Requires the roster.")])

        allowed = [(n, k) for n, _ in pairs for _, k in pairs if validator.is_valid(output(n, k))]
        # Prefer the wrong key if permitted. Also exercise a provider ignoring the schema.
        key = "audit" if case == "mismatch" or (supplier, "audit") in allowed else "publish"
        print(case, "input", pairs, "allowed", allowed, "output", (supplier, key))
        calls.append((pairs, allowed))
        (root / "decision.json").write_text(json.dumps(output(supplier, key)))
        return {}

    monkeypatch.setattr(review, "_run_review_process", process)
    worker = _connect_seeded_managed_runtime(service, target)
    before = counts(service)
    try:
        if case == "registered":
            result = send(call, target)
        else:
            with pytest.raises(ControlPlaneError) as failure:
                send(call, target)
            assert failure.value.details["retryable"] is False
    finally:
        inbox = MCPServer(service).call_tool(worker, "cao_get_inbox", {})["items"]
        row = service.db.fetchone("SELECT verdict, consumed, result_json FROM instruction_reviews ORDER BY rowid DESC LIMIT 1")
        diagnostics = json.loads(row["result_json"]).get("diagnostics")
        print(case, row["verdict"], diagnostics, "consumed", row["consumed"],
              "deliveries", counts(service)["message_deliveries"] - before["message_deliveries"], "inbox", len(inbox))
    (pairs, allowed), = calls
    assert allowed == pairs
    if case == "registered":
        assert row["verdict"] == "pass" and row["consumed"]
        assert counts(service)["message_deliveries"] == before["message_deliveries"] + 1
        assert [(m["kind"], m["work_item_id"]) for m in inbox] == [("assignment", result["task"]["work_item_id"])]
    else:
        assert not inbox and not row["consumed"] and counts(service) == before
        assert row["verdict"] == ("unavailable" if case == "mismatch" else "needs_evidence")
        if case == "mismatch":
            assert diagnostics == dict(exit_code=0, output_stage="relationships", output_cause="peer_criterion")


def test_shared_overlapping_and_empty_peer_keys(settings, monkeypatch):
    from jsonschema import Draft202012Validator

    keys = [("a", "b"), (), ("b", "c"), ("b", "a")]
    peers = [{"conditions": dict.fromkeys(group, "Check result.")} for group in keys]
    decision = dict(deferred=None, issue=None, directive="Inspect independently.", relationships=[])
    schemas = []

    async def process(argv, root, *args, **kwargs):
        schemas.append(json.loads((root / "schema.json").read_text()))
        (root / "decision.json").write_text(json.dumps(decision))
        return {}

    monkeypatch.setattr(review, "_run_review_process", process)
    review.CodexInstructionReviewer(settings).review({"peer_purposes": peers, "selected_criteria": ["verify"]})
    schema, = schemas
    validator = Draft202012Validator(schema)
    for number, group in enumerate(keys, 1):
        for key in ("a", "b", "c", None):
            link = dict(peer=number, local_criterion="verify", peer_criterion=key,
                        source="peer", kind="prerequisite", reason="Requires a result.")
            assert validator.is_valid(dict(decision, relationships=[link])) == (key in (group or (None,)))
