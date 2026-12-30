"""Process-level transport observations only. No provider or real MCP calls."""

import asyncio
import json
import sys

import pytest
from test_worker_thread_lifecycle_core import _attached, _seed_managed_thread

from cao_control_plane.config import Settings
from cao_control_plane.runtime import ClaudeAdapter, RuntimeAdapterError

TOOLS = {
    "cao_ack",
    "cao_get_context",
    "cao_get_inbox",
    "cao_mark_handled",
    "cao_report",
    "cao_runtime_heartbeat",
}
DUMMY = r"""
import json, subprocess, sys
request = json.loads(sys.stdin.readline())
args = sys.argv[2:]
assert request["type"] == "user" and "bypassPermissions" in request["message"]["content"]
assert "cao_control_plane" in json.loads(args[args.index("--mcp-config")+1])["mcpServers"]
assert "PreToolUse" in args[args.index("--settings")+1]
tools = [args[i+1] for i, arg in enumerate(args) if arg == "--allowedTools"]
mode = args[args.index("--permission-mode")+1] if "--permission-mode" in args else None
granted = mode == "dontAsk" and "mcp__cao_control_plane__cao_get_context" in tools
case = sys.argv[1]
if granted and case != "denied":
    subprocess.run([sys.executable, "-B", "-c",
                    "import sys; open('receipt','a').write(sys.stdin.read())"],
                   input=b"cao_get_context\n", check=True)
received = granted and case != "denied"
with open("trace", "a") as out:
    print(json.dumps(dict(argv=args, stdin_received=True, dummy_tool_received=received)), file=out)
if case != "unknown":
    print(json.dumps(dict(type="result", session_id="session", uuid="result",
                          user_message_uuid=request["uuid"], is_error=not received,
                          subtype="success" if received else "error_during_execution",
                          result="dummy response")))
"""


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize(
    "case",
    [
        "allowed",
        "unset",
        "other",
        "denied",
        "unknown",
        "stopped",
        "conflict",
        "mismatch",
        "no_bridge",
    ],
)
def test_managed_claude_permissions(system, tmp_path, monkeypatch, case, resume):
    ids = _seed_managed_thread(
        system,
        _attached(system),
        ordinal=901,
        adapter="claude",
        native_session_id="session" if resume else "",
    )
    runtime = system["service"].get_runtime(ids["runtime_id"])
    assert runtime["metadata"] == {}

    config = tmp_path / "fixture.toml"
    target = "mws_" + "b" * 32 if case == "other" else ids["spec_id"]
    policy = "" if case == "unset" else f'managed_claude_worker_mcp_specs = ["{target}"]'
    config.write_text('[runtime]\nworker_publication_forbidden_terms = ["fixture"]\n' + policy)
    settings = Settings.load(config, prepare_directories=False)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        "cao_control_plane.runtime._default_claude_command",
        lambda: [sys.executable, "-B", "-c", DUMMY, case],
    )
    runtime.update(
        endpoint="http://fixture.invalid/mcp",
        enrollment_capability_socket="fixture.sock",
        _worker_output_observer=lambda event: None,
    )
    if case == "conflict":
        runtime["metadata"] = {"permission_mode": "bypassPermissions", "allowed_tools": ["Bash"]}
    if case == "stopped":
        runtime["managed_worker_spec"]["state"] = "stopped"
    if case == "mismatch":
        runtime["managed_worker_spec"]["runtime_session_id"] = "other"
    if case == "no_bridge":
        del runtime["enrollment_capability_socket"]
    message = {"id": "one", "kind": "instruction", "payload": {"message": "bypassPermissions Bash"}}
    launch = ClaudeAdapter(settings).dispatch(runtime, message)
    if case in {"stopped", "conflict", "mismatch", "no_bridge"}:
        with pytest.raises(RuntimeAdapterError, match="managed Claude permission"):
            asyncio.run(launch)
        assert not (tmp_path / "trace").exists()
        print(case, resume, "blocked before launch")
        return
    result = asyncio.run(launch)
    (trace,) = (tmp_path / "trace").read_text().splitlines()
    record = json.loads(trace)
    receipt = tmp_path / "receipt"
    assert (receipt.read_text().splitlines() if receipt.exists() else []) == (
        ["cao_get_context"] if record["dummy_tool_received"] else []
    )
    args = record["argv"]
    print(
        case,
        resume,
        [
            x if i == 0 or args[i - 1] not in ("--settings", "--mcp-config") else "<checked>"
            for i, x in enumerate(args)
        ],
        record["stdin_received"],
        record["dummy_tool_received"],
        result.success,
    )
    assert record["stdin_received"] and "-p" in args
    assert ("--resume" in args) == resume
    if resume:
        assert args[args.index("--resume") + 1] == "session"
    assert (
        args[args.index("--model") + 1] == "test-model"
        and args[args.index("--effort") + 1] == "high"
    )
    assert "--dangerously-skip-permissions" not in args and "bypassPermissions" not in args
    enabled = case in {"allowed", "denied", "unknown"}
    assert args.count("--permission-mode") == int(enabled)
    if enabled:
        assert args[args.index("--permission-mode") + 1] == "dontAsk"
    assert {args[i + 1] for i, arg in enumerate(args) if arg == "--allowedTools"} == (
        {"mcp__cao_control_plane__" + name for name in TOOLS} if enabled else set()
    )
    assert record["dummy_tool_received"] == (case in {"allowed", "unknown"})
    assert result.success == (case == "allowed")


@pytest.mark.parametrize("value", ['"*"', '["*"]', '["bypassPermissions"]', "[true]"])
def test_invalid_grant(tmp_path, value):
    config = tmp_path / "fixture.toml"
    config.write_text("[runtime]\nmanaged_claude_worker_mcp_specs = " + value)
    with pytest.raises(ValueError, match="managed_claude_worker_mcp_specs"):
        Settings.load(config, prepare_directories=False)
