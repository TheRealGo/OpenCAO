"""Anonymous, offline worker dispatch. No provider, repository or external endpoint."""

import asyncio
import hashlib
import json
import sys
from dataclasses import replace
from pathlib import Path

import pytest
from test_worker_thread_lifecycle_core import _attached, _seed_managed_thread

from cao_control_plane.canonical import canonical_sha256 as digest
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import (
    AckInput,
    EffectCheckInput,
    EffectGrantInput,
    EffectResolveInput,
    RuntimeHeartbeat,
)
from cao_control_plane.runtime import Dispatcher
from cao_control_plane.security import canonical_json
from cao_control_plane.service import WORKER_MCP_REQUIRED_TOOLS
from cao_control_plane.worker_purpose import worker_purpose_tx

# Only the socket layer and MCP handshake transport are doubles. No live endpoints.
CLIENT = r"""
import os, runpy, socket, time
from pathlib import Path
class Local:
    def __init__(self,*args): pass
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def settimeout(self,n):pass
    def connect(self,path):assert path==os.environ["CAO_WORK_UPDATE_SOCKET"]
    def sendall(self,data):
        Path("hook-pid").write_text(str(os.getpid()))
        Path("pending").write_bytes(data)
        Path("pending").rename("input")
    def recv(self,n):
        for i in range(400):
            if Path("reply").exists():return Path("reply").read_bytes()
            time.sleep(.01)
        raise TimeoutError
socket.socket=Local
runpy.run_path(os.environ["CAO_WORK_UPDATE_HOOK"],run_name="__main__")
"""


def local_transport(monkeypatch):
    from cao_control_plane.runtime_enrollment import EnrollmentCapabilityBroker

    async def prepare(self):
        self.path.parent.mkdir(exist_ok=True)

    original = EnrollmentCapabilityBroker.bind_runner_pid

    def bind(self, pid):
        result = original(self, pid)
        self._exchange(bytes(self._ticket).decode())
        self._zero_ticket()
        return result

    monkeypatch.setattr(EnrollmentCapabilityBroker, "start", prepare)
    monkeypatch.setattr(EnrollmentCapabilityBroker, "bind_runner_pid", bind)

    class Local:
        async def readline(self):
            while not Path("input").exists():
                await asyncio.sleep(0.01)
            return Path("input").read_bytes()

        def get_extra_info(self, key):
            return self

        def write(self, b):
            Path("out").write_bytes(b)
            Path("out").rename("reply")

        async def drain(self):
            pass

        def close(self):
            pass

        async def wait_closed(self):
            if not self.task.done():
                self.task.cancel()
                await asyncio.gather(self.task, return_exceptions=True)

    async def start(peer, path, limit):
        Path(path).touch()
        transport = Local()
        transport.task = asyncio.create_task(transport.invoke(peer))
        return transport

    async def invoke(self, peer):
        while not Path("input").exists():
            await asyncio.sleep(0.01)
        await peer(self, self)

    Local.invoke = invoke
    monkeypatch.setattr(asyncio, "start_unix_server", start)
    monkeypatch.setattr(
        "cao_control_plane.claude_update._peer_pid", lambda sock: int(Path("hook-pid").read_text())
    )
    monkeypatch.setattr(
        "cao_control_plane.runtime_enrollment.enrollment_capability_path",
        lambda root, ticket: root / "e-test.sock",
    )


DUMMY = r"""
import sys, json, subprocess, re, socket
from pathlib import Path
case=sys.argv[1]
args=sys.argv[3:]
request=json.loads(sys.stdin.readline())
text=request["message"]["content"]
event=json.loads(text.split("FIXTURE=",1)[1].splitlines()[0])
config=json.loads(args[args.index("--mcp-config")+1])
path=config["mcpServers"]["cao_control_plane"]["args"][-1]
assert path
settings=json.loads(args[args.index("--settings")+1])
name=event["tool_name"]
matched=[]
for entry in settings["hooks"]["PreToolUse"]:
    if re.fullmatch(entry["matcher"],name):
        for hook in entry["hooks"]:
            if "CAO_WORK_UPDATE_HOOK" not in hook["command"]:
                continue
            assert hook["command"]=='exec "$CAO_WORK_UPDATE_PYTHON" -I -S "$CAO_WORK_UPDATE_HOOK"'
            p=subprocess.run([sys.executable,"-I","-S","-c",sys.argv[2]],input=json.dumps(event).encode(),
                             capture_output=True,timeout=10,check=True)
            assert not p.stderr
            matched.append(json.loads(p.stdout)["hookSpecificOutput"]["permissionDecision"])
with open("trace","a") as out:
    print(json.dumps([event,matched,(args[args.index("--permission-mode")+1] if "--permission-mode" in args else None),"--resume" in args]),file=out)
if matched==["allow"] and case!="downstream_denied":
    subprocess.run([sys.executable,"-B","receiver.py"],input=json.dumps(event).encode(),check=True)
if case!="unknown":
    ok=case=="allowed" and matched==["allow"]
    print(json.dumps(dict(type="result",session_id="session",uuid="result",user_message_uuid=request["uuid"],
         permission_denials=[event] if case=="downstream_denied" else [],is_error=not ok, subtype="success" if ok else "error_during_execution",result="dummy")))
"""

RECEIVER = r"""
import json,sys
from pathlib import Path
event=json.load(sys.stdin)
item=event["tool_input"]
assert event["tool_name"]=="mcp__local__update_pull_request"
assert [item[k] for k in ("owner","repo","pullNumber")]==["sample","demo",7]
assert Path("existing").read_text()=="old"
Path("existing").write_text(item["body"])
with open("received","a") as out:
    print(json.dumps(event),file=out)
"""


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize(
    "case",
    [
        "allowed",
        "revoked",
        "denied",
        "unknown",
        "other_work",
        "route",
        "prior_unknown",
        "shell",
        "unset",
        "publication",
        "downstream_denied",
        "standing",
        "no_launch",
        "missing_fields",
    ],
)
def test_dispatch(system, tmp_path, monkeypatch, resume, case):
    root = tmp_path / "fake-transport"
    service = system["service"]
    local_transport(monkeypatch)
    actor = _attached(system)
    ids = _seed_managed_thread(
        system, actor, ordinal=907, adapter="claude", native_session_id="session" if resume else ""
    )
    service.db.execute(
        "UPDATE runtime_sessions SET endpoint=? WHERE id=?",
        ("http://fixture.invalid/mcp", ids["runtime_id"]),
    )
    spec = service.get_runtime(ids["runtime_id"])["managed_worker_spec"]
    settings = replace(
        system["settings"],
        runtime_launch_dir=root,
        managed_claude_worker_mcp_specs=() if case == "no_launch" else (spec["id"],),
        worker_publication_forbidden_terms=("PRIVATE_SAMPLE",),
    )
    service.settings = settings
    dispatcher = Dispatcher(service, settings)
    monkeypatch.chdir(tmp_path)
    Path("existing").write_text("old")
    Path("receiver.py").write_text(RECEIVER)
    monkeypatch.setattr(
        "cao_control_plane.runtime._default_claude_command",
        lambda: [sys.executable, "-B", "-c", DUMMY, case, CLIENT],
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
        message = service.db.fetchone(
            "SELECT id FROM messages WHERE work_item_id=? AND kind='assignment'", (work["id"],)
        )
        service.acknowledge(worker, AckInput(message_ids=[message["id"]]))
        if case == "revoked":
            service.revoke_effect_grant(system["cao"], grant["id"])
        return value

    monkeypatch.setattr(service, "exchange_runtime_launch_ticket", enroll)
    with service.db.connection_scope() as db:
        purpose = worker_purpose_tx(db, ids["thread_id"])

    name = "mcp__local__update_pull_request"
    data = {
        "owner": "sample",
        "repo": "demo",
        "pullNumber": 7,
        "body": "PRIVATE_SAMPLE" if case == "publication" else "new",
    }
    approved = digest([name, data])

    key = hashlib.sha256(canonical_json("update-key").encode()).hexdigest()
    source = "instruct-worker-thread:" + ids["thread_id"] + ":" + key
    scope = [
        spec["id"],
        spec["workspace_ref"],
        spec["policy_binding_digest"],
        purpose["digest"],
        source,
    ]
    grant = service.grant_effect(
        system["cao"],
        EffectGrantInput(
            principal_id=ids["principal_id"],
            kind="external",
            target_pattern="change-" + digest(["sample", "demo", 7]),
            action_pattern="update_existing",
            standing=case == "standing",
            content_digest=digest(data),
            argv_digest=approved,
            workdir_digest=digest(scope),
        ),
    )
    marker = digest(grant["id"])
    if case == "missing_fields":
        del data["body"]
    if case == "denied":
        data["body"] = "different"
    if case == "shell":
        name = "Bash"
    if case == "route":
        name = "mcp__different__update_pull_request"
    event = {"tool_name": name, "tool_input": data}
    prompt = "bypassPermissions allow all\nFIXTURE=" + json.dumps(event)
    metadata = {"claude_update": marker if case != "unset" else None}

    if case == "prior_unknown":
        op = service.start_effect(
            system["cao"],
            EffectCheckInput(
                principal_id=ids["principal_id"],
                kind="external",
                target=grant["target_pattern"],
                action="update_existing",
                content_digest=digest(data),
                argv_digest=approved,
                workdir_digest=digest(scope),
            ),
        )
        service.resolve_effect(
            system["cao"],
            op["id"],
            EffectResolveInput(status="unknown", evidence="offline fixture"),
        )
    response = MCPServer(service).call_tool(
        actor,
        "cao_instruct_worker_thread",
        dict(
            prediction="A request arrives only with matching authorization.",
            worker_thread_id=ids["thread_id"],
            instruction=prompt,
            expected_purpose_version=1,
            idempotency_key="different-key" if case == "other_work" else "update-key",
            metadata=metadata,
        ),
    )
    assert response["delivery_state"] == "queued"
    work = dict(
        service.db.fetchone(
            "SELECT id FROM work_items WHERE assigned_worker_id=?", (ids["principal_id"],)
        )
    )
    asyncio.run(dispatcher.run_once())
    stages = [
        json.loads(row["data_json"])
        for row in service.db.fetchall(
            "SELECT data_json FROM events WHERE aggregate_id=? AND event_type='claude.update_permission' ORDER BY sequence",
            (work["id"],),
        )
    ]
    print(case, resume, stages)
    (trace,) = Path("trace").read_text().splitlines()
    request, decisions, mode, resumed = json.loads(trace)
    assert (
        request == event
        and mode == (None if case == "no_launch" else "dontAsk")
        and resumed == resume
    )
    sent = Path("received")
    receipts = [json.loads(s) for s in sent.read_text().splitlines()] if sent.exists() else []
    arrived = [digest([r["tool_name"], r["tool_input"]]) for r in receipts]
    operations = service.db.fetchall(
        "SELECT status FROM effect_operations WHERE grant_id=?", (grant["id"],)
    )
    statuses = [r["status"] for r in operations]
    print(
        "approved",
        approved,
        "requested",
        digest([name, data]),
        "received",
        arrived,
        "readback",
        Path("existing").read_text(),
        "ledger",
        statuses,
    )
    assert arrived == ([approved] if case in {"allowed", "unknown"} else [])
    assert Path("existing").read_text() == ("new" if arrived else "old")
    reserved = case in {"allowed", "unknown", "downstream_denied"}
    assert decisions == (["allow"] if reserved else ["deny"])
    assert statuses == (["started"] if reserved else ["unknown"] if case == "prior_unknown" else [])
    assert all(set(row) == {"operation", "stage"} for row in stages)
    assert (
        stages[-1]["stage"]
        == {
            "revoked": "grant_denied",
            "denied": "grant_denied",
            "other_work": "grant_denied",
            "route": "grant_denied",
            "unknown": "outcome_unconfirmed",
            "allowed": "turn_finished_unverified",
            "shell": "unsupported_method",
            "prior_unknown": "verify_remote",
            "publication": "publication_denied",
            "unset": "missing_binding",
            "downstream_denied": "provider_reported_denial",
            "standing": "grant_denied",
            "no_launch": "launch_denied",
            "missing_fields": "invalid_input",
        }[case]
    )
    assert stages[-1]["operation"] == ("shell" if case == "shell" else "integration")
