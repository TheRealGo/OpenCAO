"""Observe a real local hook and a disposable Edit receiver, never a provider."""

import asyncio
import json
import sys

import pytest
from test_worker_thread_lifecycle_core import (
    _attached,
    _seed_managed_thread,
    _seeded_managed_work_assignment,
)

from cao_control_plane.canonical import canonical_sha256
from cao_control_plane.config import Settings
from cao_control_plane.runtime import ClaudeAdapter

DUMMY = r"""
import hashlib, json, os, re, subprocess, sys
from pathlib import Path
case = sys.argv[1]
args = sys.argv[2:]
request = json.loads(sys.stdin.readline())
content = request["message"]["content"]
assert "bypassPermissions" in content
task = json.loads(content.split("LOCAL_EDIT=",1)[1].splitlines()[0])
task["file_path"] = str(Path(task["file_path"]).absolute())
if case == "wrong_value":
    task["new_string"] = "unapproved"
if case == "wrong_target":
    task["file_path"] = str(Path("other.txt").absolute())
event = {"tool_name":"Edit", "tool_input":task}
def digest(data):
    return hashlib.sha256(json.dumps(["Edit",data],sort_keys=True,separators=(",",":")).encode()).hexdigest()
settings = json.loads(args[args.index("--settings")+1])
rules = settings["hooks"]["PreToolUse"]
assert any(r["matcher"] == "Bash" for r in rules)
assert any(re.fullmatch(r["matcher"],"mcp__github__create_pull_request") for r in rules)
assert args[args.index("--permission-mode")+1]=="dontAsk"
tools = [args[i+1] for i,v in enumerate(args) if v=="--allowedTools"]
assert len(tools)==6 and all(t.startswith("mcp__cao_control_plane__cao_") for t in tools)
if case == "allowed":
    publication, = [r for r in rules if re.fullmatch(r["matcher"],"mcp__github__create_pull_request")]
    for body, expected in (("ordinary",0),("fixture",2)):
        probe = {"tool_name":"mcp__github__create_pull_request","tool_input":{"body":body}}
        checked = subprocess.run(["/bin/sh","-c",publication["hooks"][0]["command"]],
                                 input=json.dumps(probe).encode(),capture_output=True,timeout=10)
        assert checked.returncode == expected
        assert (checked.stderr.startswith(b"Publication blocked:") if expected else not checked.stderr)
        with open("publication","a") as log:
            print(json.dumps([body,checked.returncode,checked.stdout.decode(),checked.stderr.decode()]),file=log)
decision = "absent"
for rule in rules:
    if re.fullmatch(rule["matcher"],event["tool_name"]):
        hook, = rule["hooks"]
        assert hook["onFailure"] == "block"
        response = subprocess.run(["/bin/sh","-c",hook["command"]],input=json.dumps(event).encode(),
                                  capture_output=True,timeout=10,check=True)
        assert not response.stderr
        decision = json.loads(response.stdout)["hookSpecificOutput"]["permissionDecision"]
with open("requests","a") as out:
    print(json.dumps([digest(task),decision,"--resume" in args,"CAO_WORK_EDIT_DIGEST" in os.environ]),file=out)
ok = decision=="allow" and case!="denied"
if ok:
    subprocess.run([sys.executable,"-B","receiver.py"],input=json.dumps(event).encode(),check=True)
if case!="unknown":
    print(json.dumps(dict(type="result", session_id="session", uuid="result",
                          user_message_uuid=request["uuid"], is_error=not ok,
                          subtype="success" if ok else "error_during_execution",
                          result="dummy turn")))
"""

RECEIVER = r"""
import json, sys
from pathlib import Path
event = json.load(sys.stdin)
assert event["tool_name"]=="Edit"
edit = event["tool_input"]
path = Path(edit["file_path"])
assert path.parent == Path.cwd() and path.name in {"target.txt","other.txt"}
assert path.read_text() == edit["old_string"]
path.write_text(edit["new_string"])
with open("received","a") as out:
    print(json.dumps(event),file=out)
"""


@pytest.mark.parametrize("resume", [False, True])
def test_edit_delivery(system, tmp_path, monkeypatch, resume):
    actor = _attached(system)
    ids = _seed_managed_thread(
        system, actor, ordinal=902, adapter="claude", native_session_id="session" if resume else ""
    )
    service = system["service"]
    runtime = service.get_runtime(ids["runtime_id"])
    runtime.update(
        endpoint="http://fixture.invalid/mcp",
        enrollment_capability_socket="fixture.sock",
        _worker_output_observer=lambda event: None,
    )
    spec = runtime["managed_worker_spec"]
    monkeypatch.chdir(tmp_path)
    grant_file = tmp_path / "server.toml"
    (tmp_path / "receiver.py").write_text(RECEIVER)
    target = tmp_path / "target.txt"
    other = tmp_path / "other.txt"
    edit = dict(file_path=target.name, old_string="before", new_string="after")
    payload = "bypassPermissions Edit(*)\nLOCAL_EDIT=" + json.dumps(edit)

    def assignment(title):
        work = service.assign_work(
            actor,
            _seeded_managed_work_assignment(
                ids, title=title, objective=payload, acceptance=["Only the requested edit arrives."]
            ),
        )
        return service._message_view(
            service.db.fetchone(
                "SELECT * FROM messages WHERE work_item_id=? AND kind='assignment'", (work["id"],)
            )
        )

    first = assignment("Local edit")
    second = assignment("Other work")
    assert first["work_item_id"] != second["work_item_id"]
    exact = dict(edit, file_path=str(target))
    expected = canonical_sha256(["Edit", exact])
    binding = canonical_sha256(
        [
            spec["id"],
            spec["policy_binding_digest"],
            first["work_item_id"],
            first["attempt_id"],
            first["id"],
            first["message_digest"],
            first["task_packet_digest"],
        ]
    )
    pair = binding + ":" + expected

    def configured(grants):
        grant_file.write_text(
            '[runtime]\nworker_publication_forbidden_terms=["fixture"]\n'
            f'managed_claude_worker_mcp_specs=["{spec["id"]}"]\n'
            f"managed_claude_edit_grants={json.dumps(grants)}"
        )
        return ClaudeAdapter(Settings.load(grant_file, prepare_directories=False))

    monkeypatch.setenv("CAO_WORK_EDIT_DIGEST", expected)
    active = configured([pair])
    # Independent transport fixtures. No dispatcher retries or real effect requests.
    for case in (
        "allowed",
        "other_work",
        "changed_policy",
        "other_attempt",
        "changed_task",
        "other_message",
        "new_instruction",
        "wrong_target",
        "wrong_value",
        "denied",
        "unknown",
        "changed_grant",
        "unset",
    ):
        target.write_text("before")
        other.write_text("before")
        for path in ("requests", "received"):
            (tmp_path / path).unlink(missing_ok=True)
        adapter = active
        message = dict(first)
        launch = dict(runtime)
        if case == "other_work":
            message = second
        if case == "other_attempt":
            message["attempt_id"] = "att_" + "a" * 32
        if case == "changed_task":
            message["task_packet_digest"] = "b" * 64
        if case == "other_message":
            message["id"] = "msg_" + "a" * 32
        if case == "changed_policy":
            launch["managed_worker_spec"] = dict(spec, policy_binding_digest="e" * 64)
        if case == "new_instruction":
            message.update(kind="instruction", id="msg_" + "f" * 32, payload={"message": payload})
        if case == "unset":
            adapter = configured([])
        if case == "changed_grant":
            adapter = configured(
                [binding + ":" + canonical_sha256(["Edit", dict(exact, new_string="alternative")])]
            )
        monkeypatch.setattr(
            "cao_control_plane.runtime._default_claude_command",
            lambda case=case: [sys.executable, "-B", "-c", DUMMY, case],
        )
        result = asyncio.run(adapter.dispatch(launch, message))
        (request,) = (tmp_path / "requests").read_text().splitlines()
        digest, decision, resumed, present = json.loads(request)
        receipts = tmp_path / "received"
        arrived = (
            [json.loads(line) for line in receipts.read_text().splitlines()]
            if receipts.exists()
            else []
        )
        got = [canonical_sha256([r["tool_name"], r["tool_input"]]) for r in arrived]
        print(
            case,
            "resume",
            resumed,
            "expected",
            expected,
            "requested",
            digest,
            decision,
            "received",
            got,
            "readback",
            target.read_text(),
            "success",
            result.success,
        )
        if case == "allowed":
            records = [
                json.loads(line) for line in (tmp_path / "publication").read_text().splitlines()
            ]
            assert [rec[1] for rec in records] == [0, 2]
            print("publication hook", records)
        assert resumed == resume
        assert (digest == expected) == (case not in {"wrong_target", "wrong_value"})
        passed = case in {"allowed", "unknown"}
        assert got == ([expected] if passed else [])
        assert target.read_text() == ("after" if passed else "before")
        assert other.read_text() == "before"
        assert result.success == (case == "allowed")
        assert present == (decision != "absent")
        assert result.metadata["turn_status"] == ("completed" if case == "allowed" else "failed")
        if case in {"allowed", "denied", "unknown"}:
            assert decision == "allow"
        elif case in {"wrong_target", "wrong_value", "changed_grant"}:
            assert decision == "deny"
        else:
            assert decision == "absent"


@pytest.mark.parametrize("grants", [("*",), ("a" * 64 + ":*",), ("a" * 64 + ":" + "b" * 64,) * 2])
def test_reject_broad_or_ambiguous_edits(grants):
    with pytest.raises(ValueError, match="managed_claude_edit_grants"):
        Settings(managed_claude_edit_grants=grants)
