"""Anonymous conversation MCP round trips against disposable SQLite."""

import json
from contextlib import closing

import pytest
from fastapi.testclient import TestClient
from test_case_policy import office as office
from test_case_policy import step
from test_persistent_memory_protocol import _attached as connect
from test_persistent_memory_protocol import _call, _success, _tool_call
from test_worker_thread_lifecycle_core import _attached, _revoke_and_reattach_cao

from cao_control_plane.api import create_app
from cao_control_plane.database import SCHEMA_VERSION, Database
from cao_control_plane.errors import AuthorizationError, ConflictError
from cao_control_plane.instruction_review import _alignment_input
from cao_control_plane.mcp import MCP_LATEST_VERSION, MCPServer, conversation_proxy_tools

WRITE = "cao_record_case_evidence"
LIST = "cao_list_managed_workers"


def entry(route, **changes):
    return {
        "category": "procedure",
        "revision": 1,
        "step": route.model_dump(mode="json"),
        "source": "turn-10",
        "responsible_role": "preparer",
        "conditions": ["after-review"],
        "restrictions": ["draft-only"],
        **changes,
    }


def approval(route, **changes):
    return entry(
        route,
        category="requester_approval",
        usage="once",
        responsible_role="supervisor",
        source="turn-11",
        restrictions=["no-forwarding"],
        **changes,
    )


def call(case, args, name=WRITE):
    return _success(_call(case, name, args))


def read(case, key="alpha"):
    return call(case, {"case_id": key}, LIST)["case_decision"]


def test_record_reconnect_and_decide(office, system):
    o, service, actor, _ = office
    case = dict(service=service, actor=actor)
    assert WRITE in {t["name"] for t in conversation_proxy_tools()}
    route = step()
    first = entry(route)
    assert not call(case, first)["replay"]
    assert not call(case, approval(route))["replay"]
    before = read(case)
    print("pending", json.dumps(before))
    assert before["reason"] == "administrative_practice_required"
    assert "case_step" not in before
    with pytest.raises(AuthorizationError):
        o.start(route)
    renewed = dict(service=service, actor=_revoke_and_reattach_cao(system, actor, suffix="a"))
    assert read(renewed) == before
    assert _call(case, WRITE, first)["result"]["isError"]
    assert call(renewed, first)["replay"]
    revised = entry(route, revision=2, conditions=["after-review", "after-signoff"])
    assert not call(renewed, revised)["replay"]
    replay = call(renewed, first)
    assert replay["replay"] and replay["recorded_revision"] == 1
    assert replay["case_decision"]["conversation_evidence"]["procedure"]["revision"] == 2
    for invalid in [dict(revised, source="changed"), dict(revised, revision=4)]:
        assert _call(renewed, WRITE, invalid)["result"]["isError"]
    assert service.db.fetchone("SELECT COUNT(*) AS n FROM case_evidence")["n"] == 3
    o.record(route)
    assert read(renewed)["decision"] == "approval_required"
    o.grant(case="alpha", standing=False, source="verified-11")
    live = read(renewed)
    print("effective", json.dumps(live))
    assert live["decision"] == "allow" and live["authority_source"] == "verified-11"
    assert live["standing"] is False
    records = live["conversation_evidence"]
    assert records["authority"] == "none"
    assert records["procedure"]["conditions"] == revised["conditions"]
    assert records["requester_approval"]["usage"] == "once"
    assert records["requester_approval"]["matches_current_step"]
    o.resolve(o.start(route), "succeeded")
    assert read(renewed)["reason"] == "consumed"
    o.record(step(revision=2, target="review"))
    assert not read(renewed)["conversation_evidence"]["procedure"]["matches_current_step"]


def test_review_and_pause(office):
    o, service, actor, _ = office
    case = dict(service=service, actor=actor)
    route = step()
    o.record(route)
    o.grant()
    call(case, entry(route))
    o.purpose(route, prepare_only=True)
    saved = service.db.fetchone(
        "SELECT snapshot_json FROM instruction_reviews WHERE candidate_kind='purpose'"
    )
    decision = json.loads(saved["snapshot_json"])["candidate"]["case_decision"]
    assert decision["conversation_evidence"]["procedure"]["source"] == "turn-10"
    review = _alignment_input(json.loads(saved["snapshot_json"]))
    assert "conversation_evidence" not in review["supervisor_effect"]
    assert review["conversation_evidence"]["authority"] == "none"
    call(case, approval(route))
    o.instruct("prepare-one")
    instruction = service.db.fetchone(
        "SELECT snapshot_json FROM instruction_reviews WHERE candidate_kind='assignment'"
    )
    next_review = _alignment_input(json.loads(instruction["snapshot_json"]))
    assert next_review["conversation_evidence"]["requester_approval"]["usage"] == "once"
    assert next_review["worker_effect_authority"] == "none_from_case"
    print(
        "assignment review",
        next_review["worker_effect_authority"],
        next_review["conversation_evidence"],
    )
    listed = call(case, {}, LIST)["workers"][0]["case_decision"]
    assert listed["conversation_evidence"]["requester_approval"]["step"] == listed["case_step"]
    o.record(step(revision=2), paused=True)
    blocked = call(case, entry(step(revision=2), revision=2))["case_decision"]
    print("paused", json.dumps(blocked))
    assert blocked["decision"] == "stop" and blocked["administrative_practice"]["paused"]
    with pytest.raises(ConflictError):
        o.purpose(step(revision=2), version=1, prepare_only=True)
    with pytest.raises(AuthorizationError):
        o.start(step(revision=2))


def test_identity(office, system):
    o, service, actor, _ = office
    case = dict(service=service, actor=actor)
    foreign = dict(service=service, actor=_attached(system, suffix="b"))
    call(case, entry(step()))
    assert read(case, "Alpha")["candidates"] == ["alpha"]
    assert _call(case, WRITE, entry(step("Alpha")))["result"]["isError"]
    o.record(step())
    o.record(step("ALPHA"))
    found = read(case, "Alpha")
    print("ambiguous", found, "foreign", read(foreign, "Alpha"))
    assert found == {
        "decision": "practice_mismatch",
        "reason": "ambiguous_case",
        "candidates": ["ALPHA", "alpha"],
    }
    assert _call(case, WRITE, entry(step("Alpha")))["result"]["isError"]
    assert "conversation_evidence" not in read(case, "ALPHA")
    assert read(case)["case_step"]["case_id"] == "alpha"
    for spelling in ["alpha", "ALPHA", "Alpha"]:
        assert read(foreign, spelling) == {
            "decision": "practice_mismatch",
            "reason": "unknown_case",
        }
    call(foreign, entry(step(), source="other"))
    assert read(case)["conversation_evidence"]["procedure"]["source"] == "turn-10"
    assert read(foreign)["reason"] == "administrative_practice_required"


def test_no_grant_or_bypass(office, system):
    o, service, actor, admin = office
    case = dict(service=service, actor=actor)
    for principal in (admin, system["worker"]):
        assert WRITE not in {t["name"] for t in MCPServer(service).tools_for(principal)}
    assert "cao_grant_effect" not in {t["name"] for t in MCPServer(service).tools_for(actor)}
    for bad in [
        dict(paused=False),
        dict(valid=True),
        dict(strength="allow"),
        dict(source="/private/path"),
        dict(attachment_id="other"),
        dict(category="requester_approval"),
    ]:
        assert _call(case, WRITE, entry(step(), **bad))["result"]["isError"]
    o.record(step())
    o.grant(strength="stop")
    assert call(case, approval(step()))["case_decision"]["decision"] == "stop"
    with pytest.raises(AuthorizationError):
        o.start(step())


def test_upgrade_and_approval_revision(office, system):
    o, service, actor, _ = office
    o.record(step(), paused=True)
    o.grant(case="alpha")
    with service.db.transaction() as db:
        db.execute("DROP TABLE case_evidence")
        db.execute("DELETE FROM schema_migrations WHERE version=56")
        db.execute("UPDATE metadata SET value='55' WHERE key='schema_version'")
        db.execute("PRAGMA user_version=55")
    Database(system["settings"]).initialize()
    assert service.db.fetchone("PRAGMA user_version")[0] == SCHEMA_VERSION
    case = dict(service=service, actor=actor)
    assert read(case)["reason"] == "case_paused"
    call(case, approval(step(), valid_until="2001-01-01T00:00:00Z"))
    assert read(case)["conversation_evidence"]["requester_approval"]["expired"]
    update = dict(approval(step(target="new")), revision=2, usage="withdrawn", source="turn-12")
    call(case, update)
    newest = read(case)
    assert newest["reason"] == "case_paused"
    record = newest["conversation_evidence"]["requester_approval"]
    assert record["source"] == "turn-12" and record["usage"] == "withdrawn"
    assert not record["matches_current_step"]
    print("upgraded", SCHEMA_VERSION, newest["reason"], record)


def test_authenticated_http_reopen(system):
    def invoke(app, connection, name, args):
        with closing(TestClient(app, base_url="http://localhost")) as client:
            response = client.post(
                "/mcp",
                json=_tool_call(name, args),
                headers={
                    "Authorization": f"Bearer {connection['token']}",
                    "Accept": "application/json, text/event-stream",
                    "MCP-Protocol-Version": MCP_LATEST_VERSION,
                    "Mcp-Method": "tools/call",
                    "Mcp-Name": name,
                },
            )
        assert response.status_code == 200
        return _success(response.json())["case_decision"]

    app = create_app(system["settings"])
    origin = connect(app.state.service, "first")
    invoke(app, origin, WRITE, entry(step()))
    saved = invoke(app, origin, WRITE, approval(step()))
    reopened = create_app(system["settings"])
    result = invoke(reopened, connect(reopened.state.service, "second"), LIST, {"case_id": "alpha"})
    assert result == saved
    print("POST /mcp reopened", json.dumps(result))
