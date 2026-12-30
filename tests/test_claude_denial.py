"""Managed dispatch with no update selector vs an explicitly empty selector."""

import asyncio
import json
import sys
from dataclasses import replace
from pathlib import Path

import pytest
from test_claude_update import local_transport
from test_worker_thread_lifecycle_core import _attached, _seed_managed_thread

from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import RuntimeHeartbeat
from cao_control_plane.runtime import ClaudeAdapter, Dispatcher
from cao_control_plane.service import WORKER_MCP_REQUIRED_TOOLS

CLI = r"""
import json, os, sys
from pathlib import Path
case=sys.argv[1]
args=sys.argv[2:]
request=json.loads(sys.stdin.readline())
assert "permission_denials" in request["message"]["content"]
tools=[args[i+1] for i,a in enumerate(args) if a=="--allowedTools"]
if case=="default":
    assert not tools and "--permission-mode" not in args
else:
    assert len(tools)==6 and all(t.startswith("mcp__cao_control_plane__cao_") for t in tools)
    assert args[args.index("--permission-mode")+1]=="dontAsk"
gate="--settings" in args
assert gate == ("CAO_WORK_UPDATE_SOCKET" in os.environ)
if gate:
    assert "CAO_WORK_UPDATE_HOOK" in args[args.index("--settings")+1]
Path("launch").write_text(json.dumps([gate, "--resume" in args]))
failed=case in ("integration","generic_error")
frame=dict(type="result",session_id="session",uuid="result",user_message_uuid=request["uuid"],
           subtype="error_during_execution" if failed else "success",is_error=failed,
           result="Bash permission denied (untrusted prose)")
shell={"tool_name":"Bash","tool_input":{"command":"PRIVATE_COMMAND"}}
tool={"tool_name":"mcp__PRIVATE_SERVER__update","tool_input":{"body":"PRIVATE_BODY"}}
if case=="foreign":
    print(json.dumps(dict(frame,user_message_uuid="other",permission_denials=[shell])))
if case!="generic_error":
    frame["permission_denials"]={"shell":[shell],"integration":[tool],"clean":[],
        "multiple":[shell,tool,shell],"malformed":[None,"Bash",{}],"foreign":[],
        "other":[{"tool_name":"PRIVATE_OTHER"}],"write_failure":[shell],"default":[shell]}[case]
print(json.dumps(frame))
"""


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize(
    "empty,case",
    [
        (False, "shell"),
        (False, "default"),
        (False, "integration"),
        (False, "clean"),
        (False, "generic_error"),
        (True, "shell"),
        (True, "integration"),
        (True, "clean"),
        (True, "generic_error"),
        (False, "foreign"),
        (False, "malformed"),
        (False, "multiple"),
        (False, "other"),
        (False, "write_failure"),
    ],
)
def test_denial(system, tmp_path, monkeypatch, resume, empty, case):
    local_transport(monkeypatch)
    service = system["service"]
    actor = _attached(system)
    ids = _seed_managed_thread(
        system, actor, ordinal=910, adapter="claude", native_session_id="session" if resume else ""
    )
    service.db.execute(
        "UPDATE runtime_sessions SET endpoint=? WHERE id=?",
        ("http://fixture.invalid/mcp", ids["runtime_id"]),
    )
    settings = replace(
        system["settings"],
        runtime_launch_dir=tmp_path / "transport",
        managed_claude_worker_mcp_specs=() if case == "default" else (ids["spec_id"],),
    )
    service.settings = settings
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        "cao_control_plane.runtime._default_claude_command",
        lambda: [sys.executable, "-B", "-c", CLI, case],
    )
    exchange = service.exchange_runtime_launch_ticket

    def enroll(ticket):
        value = exchange(ticket)
        worker = service.authenticate(value["token"])
        service.record_mcp_tool_discovery(
            worker, protocol_version="2025-06-18", tool_names=WORKER_MCP_REQUIRED_TOOLS
        )
        service.heartbeat_runtime(
            worker,
            value["runtime_id"],
            RuntimeHeartbeat(
                expected_enrollment_generation=worker["_enrollment_generation"], sequence=1
            ),
        )
        return value

    monkeypatch.setattr(service, "exchange_runtime_launch_ticket", enroll)
    results = []
    dispatch = ClaudeAdapter.dispatch

    async def capture(self, runtime, message):
        result = await dispatch(self, runtime, message)
        results.append(result)
        return result

    monkeypatch.setattr(ClaudeAdapter, "dispatch", capture)
    args = dict(
        worker_thread_id=ids["thread_id"],
        expected_purpose_version=1,
        instruction="Inspect permission_denials without taking any action.",
        prediction="The local diagnostic is reproducible.",
        idempotency_key="diagnostic",
    )
    if empty:
        args["metadata"] = {"claude_update": None}
    response = MCPServer(service).call_tool(actor, "cao_instruct_worker_thread", args)
    assert response["delivery_state"] == "queued"
    row = service.db.fetchone(
        "SELECT work_item_id,payload_json FROM messages WHERE kind='assignment'"
    )
    metadata = json.loads(row["payload_json"]).get("metadata", {})
    assert ("claude_update" in metadata) == empty and metadata.get("claude_update") is None
    failed_writes = []
    if case == "write_failure":
        record = service._event

        def fail(db, kind, *a, **kw):
            if kind == "claude.update_permission":
                failed_writes.append(kind)
                raise OSError("fixture")
            return record(db, kind, *a, **kw)

        monkeypatch.setattr(service, "_event", fail)
    asyncio.run(Dispatcher(service, settings).run_once())
    (result,) = results
    assert json.loads(Path("launch").read_text()) == [empty, resume]
    assert result.success == (case not in {"integration", "generic_error"})
    assert result.metadata["turn_status"] == ("completed" if result.success else "failed")
    assert service.db.fetchone("SELECT count(*) FROM effect_operations")[0] == 0
    events = [
        json.loads(r[0])
        for r in service.db.fetchall(
            "SELECT data_json FROM events WHERE aggregate_id=? AND event_type='claude.update_permission' ORDER BY sequence",
            (row["work_item_id"],),
        )
    ]
    print(
        "selector",
        "null" if empty else "omitted",
        "resume",
        resume,
        "case",
        case,
        "update_hook",
        empty,
        "turn",
        result.metadata["turn_status"],
        "events",
        events,
    )
    expected = {
        "default": ["shell"],
        "shell": ["shell"],
        "integration": ["integration"],
        "multiple": ["shell", "integration"],
        "other": ["unknown"],
    }.get(case, [])
    diagnostics = [{"stage": "provider_reported_denial", "operation": op} for op in expected]
    if empty:
        diagnostics = [
            {"stage": "armed", "operation": "unknown"},
            *diagnostics,
            {"stage": "no_request", "operation": "unknown"},
        ]
    assert events == diagnostics
    assert bool(failed_writes) == (case == "write_failure")
