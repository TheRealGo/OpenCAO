"""Real local dispatch and supervision with synthetic stdio, enrollment transport and wake queue."""

import asyncio
import json
import time
from dataclasses import replace
from pathlib import Path

import pytest
from test_cao_notification_delivery_lane import _report
from test_cao_session_wake import _Registry
from test_worker_thread_lifecycle_core import (
    _attached,
    _seed_managed_thread,
    _seeded_managed_work_assignment,
)

from cao_control_plane import runtime_enrollment
from cao_control_plane.database import utc_now
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import RuntimeDispatchResult, RuntimeHeartbeat
from cao_control_plane.runtime import (
    CodexAppServerAdapter,
    Dispatcher,
    _managed_codex_mcp_server_name,
    render_message,
)
from cao_control_plane.service import WORKER_MCP_REQUIRED_TOOLS


class Peer:
    pid = 1
    stderr = None
    returncode = 0

    def __init__(self, adapter):
        self.adapter = adapter
        self.stdout = asyncio.StreamReader()
        self.stdin = self

    def feed(self, v):
        self.stdout.feed_data((json.dumps(v) + "\n").encode())

    def write(self, value):
        v = json.loads(value)
        if "id" not in v:
            return
        method = v["method"]
        a = self.adapter
        a.calls.append(method)
        result = {}
        if method == "thread/start":
            self.feed(
                {
                    "method": "mcpServer/startupStatus/updated",
                    "params": {
                        "threadId": "anon",
                        "name": a.server,
                        "status": "failed" if a.mode == "failed" else "starting",
                    },
                }
            )
            self.feed(
                {
                    "method": "mcpServer/startupStatus/updated",
                    "params": {"threadId": "different", "name": a.server, "status": "ready"},
                }
            )
            result = {"thread": {"id": "anon"}}
        elif method == "mcpServerStatus/list":
            assert v["params"]["threadId"] == "anon" and v["params"]["serverName"] == a.server
            if a.mode == "pending":
                return
            result = {
                "data": [
                    {
                        "name": "other" if a.mode == "wrong" else a.server,
                        "runtimeStatus": None if a.mode == "cached" else "connected",
                        "toolsError": None,
                        "tools": {
                            n: {"name": n, "inputSchema": {"type": "object"}}
                            for n in (
                                WORKER_MCP_REQUIRED_TOOLS[:1]
                                if a.mode == "partial"
                                else WORKER_MCP_REQUIRED_TOOLS
                            )
                        }
                        if a.mode != "empty"
                        else {},
                    }
                ]
            }
        elif method == "turn/start":
            result = {"turn": {"id": "trial", "status": "inProgress"}}
        self.feed({"id": v["id"], "result": result})
        if method == "thread/start" and a.mode == "ready":
            self.feed(
                {
                    "method": "mcpServer/startupStatus/updated",
                    "params": {"threadId": "anon", "name": a.server, "status": "ready"},
                }
            )
        if method == "turn/start":
            self.feed(
                {
                    "method": "turn/completed",
                    "params": {"threadId": "anon", "turn": {"id": "trial", "status": "completed"}},
                }
            )

    async def drain(self):
        pass


class Adapter(CodexAppServerAdapter):
    def __init__(self, settings, service, mode):
        super().__init__(settings)
        self.plane = service
        self.calls = []
        self.wakes = []
        self.mode = mode

    async def dispatch(self, runtime, message):
        if runtime.get("cao_attachment"):
            self.wakes.append((message["id"], render_message(message).splitlines()[0]))
            return RuntimeDispatchResult(
                success=True,
                native_session_id=runtime["native_session_id"],
                state="ready",
                metadata={"delivery_method": "thread_queue", "delivery_acceptance": "queued"},
            )
        broker = runtime["_enrollment_capability_broker"]
        exchanged = broker._exchange(bytes(broker._ticket).decode())
        worker = self.plane.authenticate(exchanged["token"])
        self.plane.record_mcp_tool_discovery(
            worker, protocol_version="2025-06-18", tool_names=WORKER_MCP_REQUIRED_TOOLS
        )
        if self.mode != "silent":
            self.plane.heartbeat_runtime(
                worker,
                runtime["id"],
                RuntimeHeartbeat(
                    expected_enrollment_generation=worker["_enrollment_generation"], sequence=1
                ),
            )
        self.server = _managed_codex_mcp_server_name(runtime)
        runtime = dict(
            runtime,
            endpoint="http://127.0.0.1:8768/mcp",
            metadata={"command": ["fixture-codex", "app-server", "--stdio"]},
        )
        return await super().dispatch(runtime, message)


def setup_case(system, monkeypatch, mode):
    plane = system["service"]
    actor = _attached(system, suffix="b")
    ids = _seed_managed_thread(system, actor, ordinal=3721, native_session_id="")
    work = plane.assign_work(
        actor,
        _seeded_managed_work_assignment(
            ids,
            title="Startup check",
            objective="Inspect one local state.",
            acceptance=["One verified receipt."],
            idempotency_key="fixture",
        ),
    )
    settings = replace(system["settings"], runtime_mcp_startup_timeout_seconds=0.15)
    adapter = Adapter(settings, plane, mode)

    async def noop(self):
        pass

    async def spawn(*args, **kwargs):
        assert args[0] == "fixture-codex"
        return Peer(adapter)

    monkeypatch.setattr(
        runtime_enrollment, "_effective_socket_root", lambda *_: Path.cwd() / ".z" / "s"
    )
    monkeypatch.setattr(runtime_enrollment.EnrollmentCapabilityBroker, "start", noop)
    monkeypatch.setattr(runtime_enrollment.EnrollmentCapabilityBroker, "close", noop)
    monkeypatch.setattr(
        runtime_enrollment.EnrollmentCapabilityBroker, "bind_runner_pid", lambda *_: None
    )
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    dispatcher = Dispatcher(plane, settings, registry=_Registry(adapter))
    return plane, actor, work, dispatcher, adapter, ids


@pytest.mark.parametrize(
    "mode",
    [
        "empty",
        "unknown",
        "connected",
        "wrong",
        "partial",
        "pending",
        "cached",
        "silent",
        "failed",
        "ready",
    ],
)
def test_startup(system, monkeypatch, mode):
    plane, actor, work, d, a, ids = setup_case(
        system, monkeypatch, "empty" if mode == "unknown" else mode
    )
    server = MCPServer(plane)
    args = {"work_item_id": work["id"]}
    wid = work["id"]
    db = plane.db

    def count(table):
        return db.fetchone(f"SELECT count(*) FROM {table} WHERE work_item_id=?", (wid,))[0]

    def delivery(mid):
        return tuple(
            db.fetchone("SELECT state,attempts FROM message_deliveries WHERE message_id=?", (mid,))
        )

    start = time.monotonic()

    def event(label, *data):
        print(round((time.monotonic() - start) * 1000), "ms", label, *data)

    claim = d._claim_delivery()
    asyncio.run(d._process_delivery(claim))
    current = server.call_tool(actor, "cao_get_work", args)
    receipt = current["current_attempt"]["assignment_delivery"]
    event(
        "A settled",
        a.calls,
        {
            k: receipt.get(k)
            for k in (
                "heartbeat_observed",
                "worker_report_observed",
                "failure_code",
                "assignment_delivery_boundary",
                "safe_to_redeliver",
                "recovery_action",
                "mcp_startup_status",
                "mcp_startup_probe_status",
                "mcp_startup_probe_catalog",
            )
        },
    )
    assert receipt["heartbeat_observed"] == (mode != "silent")
    assert not receipt["worker_report_observed"]
    assert a.calls.count("mcpServerStatus/list") <= 1
    [boundary] = current["open_boundaries"]
    if mode in ("wrong", "partial", "pending", "cached", "silent", "failed", "ready"):
        assert a.calls.count("turn/start") == int(mode == "ready")
        if mode != "ready":
            assert receipt["failure_code"] == (
                "mcp_startup_failed" if mode == "failed" else "mcp_startup_timeout"
            )
        return
    [saved] = db.fetchall(
        "SELECT m.id,d.state FROM messages m JOIN message_deliveries d ON m.id=d.message_id WHERE m.work_item_id=? AND m.kind!='assignment'",
        (wid,),
    )
    assert saved["state"] == "queued"
    event("A saved in outbox", saved["state"])
    notice = d._claim_delivery()
    assert notice["message_id"] == saved["id"]
    mid = notice["message_id"]
    original = delivery(claim["message_id"])
    event("A notification leased", delivery(mid), boundary["kind"], "assignment", original)
    other = _report(system, actor, "other", kind="question")["report_receipt"]["message_id"]
    assert d._claim_delivery() is None
    event("B report saved during A lease", delivery(other))
    asyncio.run(d._process_delivery(notice))
    assert delivery(mid) == ("delivered", 0)
    event("A queue accepted", a.wakes[0][1])
    second = d._claim_delivery()
    assert second["message_id"] == other
    asyncio.run(d._process_delivery(second))

    def read_ack(message_id):
        [item] = server.call_tool(actor, "cao_get_inbox", {"message_id": message_id})["items"]
        assert item["id"] == message_id
        server.call_tool(actor, "cao_ack", {"message_ids": [message_id]})
        return item["kind"]

    assert read_ack(other) == "question"
    assert count("reasoner_turns") == 0
    assert [x[0] for x in a.wakes] == [mid, other]
    plane.reconcile_cao_supervision_obligations()
    plane.recover_expired_reasoner_turns()
    assert d._claim_delivery() is None
    event("B ACK, A turns=0", delivery(other), delivery(mid))
    assert delivery(other) == ("acknowledged", 0)
    assert delivery(mid) == ("delivered", 0)
    assert original == delivery(claim["message_id"])
    if mode == "connected":
        assert boundary["kind"] == "worker_output"
        assert receipt["assignment_delivery_boundary"] == "completed"
        assert a.calls.count("turn/start") == 1
        return
    assert receipt["failure_code"] == "mcp_startup_timeout"
    assert receipt["assignment_delivery_boundary"] == "not_submitted"
    assert (
        not receipt["safe_to_redeliver"] and receipt["recovery_action"] == "system_reconciliation"
    )
    assert boundary["kind"] == "failure"
    assert read_ack(mid) == "system"
    if mode == "unknown":
        db.execute(
            """INSERT INTO effect_operations(id,principal_id,kind,target,action,status,
        cleanup_work_item_id,created_at,updated_at) VALUES
        ('eff_pending',?,'external','sample','sample','unknown',?,?,?)""",
            (ids["principal_id"], wid, utc_now(), utc_now()),
        )
    target = dict(**args, boundary_id=boundary["id"], expected_generation=current["generation"])
    turn = server.call_tool(
        actor, "cao_acquire_reasoner_turn", dict(**target, idempotency_key="review")
    )
    event("A acquired", count("reasoner_turns"))
    decision = server.call_tool(
        actor,
        "cao_dispose_boundary",
        dict(
            **target,
            turn_id=turn["id"],
            lease_token=turn["lease_token"],
            expected_purpose_version=current["worker_purpose"]["version"],
            kind="continue",
            reason="Confirmed input not submitted.",
            instruction="Check existing results first. Complete only verified unmet conditions.",
        ),
    )
    rows = [
        tuple(r)
        for r in db.fetchall(
            "SELECT m.kind,d.state,d.attempts FROM messages m JOIN message_deliveries d ON d.message_id=m.id WHERE m.work_item_id=? ORDER BY m.sequence",
            (wid,),
        )
    ]
    event("A saved", decision["kind"], rows)
    assert decision["kind"] == ("wait_system" if mode == "unknown" else "continue")
    assert count("reasoner_turns") == 1
    assert delivery(claim["message_id"]) == original
    assert "turn/start" not in a.calls
    assert (
        db.fetchone(
            "SELECT count(*) FROM boundary_dispositions WHERE boundary_id=? AND id=?",
            (boundary["id"], decision["id"]),
        )[0]
        == 1
    )
    assert original == ("dead", 1)
    assert len(rows) == 3 and rows[0] == ("assignment", "dead", 1)
    assert rows[-1] == ("system" if mode == "unknown" else "assignment", "queued", 0)
    if mode == "unknown":
        assert tuple(
            db.fetchone(
                "SELECT count(*),min(status) FROM effect_operations WHERE cleanup_work_item_id=?",
                (wid,),
            )
        ) == (1, "unknown")
        event("unknown preserved, one escalation queued")
