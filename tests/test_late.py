"""Fresh managed Worker, starting already observed, then enrollment without another RPC."""

import asyncio
import json

import pytest
import test_startup_reconciliation as harness

from cao_control_plane.runtime import _JsonRpcProcess

CASES = [
    "complete",
    "empty",
    "partial",
    "wrong",
    "pending",
    "cancelled",
    "early_cancel",
    "expired",
    "noheartbeat",
    "superseded",
]


@pytest.mark.parametrize("mode", CASES)
def test_late(system, monkeypatch, mode):
    events = []
    launch = None
    deadlines = []
    body = []

    def mark(event):
        events.append((event, asyncio.get_running_loop().time()))

    class Peer(harness.Peer):
        def write(self, value):
            req = json.loads(value)
            method = req.get("method")
            if method == "mcpServerStatus/list":
                mark("probe")
                if mode == "cancelled":
                    self.feed(
                        {
                            "method": "mcpServer/startupStatus/updated",
                            "params": {
                                "threadId": "anon",
                                "name": self.adapter.server,
                                "status": "cancelled",
                            },
                        }
                    )
                if mode == "superseded":
                    # Synthetic epoch change while the status reply is in flight.
                    plane.db.execute(
                        "UPDATE worker_enrollments SET generation=generation+1 WHERE runtime_session_id=?",
                        (launch["id"],),
                    )
                    mark("new-generation")
            if method == "turn/start":
                mark("input")
                body.append(req["params"]["input"][0]["text"])
            super().write(value)

        def feed(self, value):
            if mode == "expired" and "data" in value.get("result", {}):

                def late():
                    mark("expired-reply")
                    harness_peer_feed(self, value)

                asyncio.get_running_loop().call_at(deadlines[0] + 0.015, late)
                return
            super().feed(value)

    harness_peer_feed = harness.Peer.feed
    monkeypatch.setattr(harness, "Peer", Peer)

    async def dispatch(self, runtime, message):
        nonlocal launch
        launch = runtime
        if mode == "pending":
            plane.db.execute(
                """INSERT INTO effect_operations(id,principal_id,kind,target,action,status,
                cleanup_work_item_id,created_at,updated_at) VALUES
                ('eff_pending',?,'external','sample','sample','unknown',?,?,?)""",
                (ids["principal_id"], work["id"], harness.utc_now(), harness.utc_now()),
            )
        self.server = harness._managed_codex_mcp_server_name(runtime)
        configured = dict(
            runtime,
            endpoint="http://127.0.0.1:8768/mcp",
            metadata={"command": ["fixture-codex", "app-server", "--stdio"]},
        )
        return await harness.CodexAppServerAdapter.dispatch(self, configured, message)

    monkeypatch.setattr(harness.Adapter, "dispatch", dispatch)
    plane, actor, work, d, a, ids = harness.setup_case(system, monkeypatch, mode)
    original = _JsonRpcProcess.wait_for_mcp_server_ready

    async def enroll():
        await asyncio.sleep(0)
        broker = launch["_enrollment_capability_broker"]
        worker = plane.authenticate(broker._exchange(bytes(broker._ticket).decode())["token"])
        mark("authenticated")
        plane.record_mcp_tool_discovery(
            worker, protocol_version="2025-06-18", tool_names=harness.WORKER_MCP_REQUIRED_TOOLS
        )
        mark("discovered")
        if mode != "noheartbeat":
            plane.heartbeat_runtime(
                worker,
                launch["id"],
                harness.RuntimeHeartbeat(
                    expected_enrollment_generation=worker["_enrollment_generation"], sequence=1
                ),
            )
            mark("heartbeat")

    async def watch(rpc, name, timeout, **kwargs):
        assert rpc.mcp_server_states[(kwargs["thread_id"], name)] == "starting"
        assert not kwargs["fresh_worker"].current_launch_authenticated()
        mark("starting")
        deadlines.append(events[0][1] + timeout)
        if mode == "early_cancel":
            rpc.process.stdout.feed_data(
                (
                    json.dumps(
                        {
                            "method": "mcpServer/startupStatus/updated",
                            "params": {
                                "threadId": kwargs["thread_id"],
                                "name": name,
                                "status": "cancelled",
                            },
                        }
                    )
                    + "\n"
                ).encode()
            )
        task = asyncio.create_task(enroll())
        try:
            return await original(rpc, name, timeout, **kwargs)
        finally:
            mark("wait-ended")
            await task
            if mode == "expired":
                await asyncio.sleep(max(0, deadlines[0] + 0.03 - asyncio.get_running_loop().time()))

    monkeypatch.setattr(_JsonRpcProcess, "wait_for_mcp_server_ready", watch)
    claim = d._claim_delivery()
    asyncio.run(d._process_delivery(claim))
    current = harness.MCPServer(plane).call_tool(
        actor, "cao_get_work", {"work_item_id": work["id"]}
    )
    receipt = current["current_attempt"]["assignment_delivery"]
    boundaries = [b["kind"] for b in current["open_boundaries"]]
    [delivery] = plane.db.fetchall(
        "SELECT state,attempts FROM message_deliveries WHERE message_id=?", (claim["message_id"],)
    )
    notices = plane.db.fetchall(
        "SELECT d.state FROM messages m JOIN message_deliveries d ON m.id=d.message_id WHERE m.work_item_id=? AND m.kind!='assignment'",
        (work["id"],),
    )
    if mode == "pending":
        [effect] = plane.db.fetchall("SELECT id,status FROM effect_operations")
        assert tuple(effect) == ("eff_pending", "unknown")
        print("one unchanged unknown operation")
    start = events[0][1]
    stamps = dict(events)
    print(
        mode,
        [(k, round((t - start) * 1000, 1)) for k, t in events],
        "budget_ms",
        round((deadlines[0] - start) * 1000, 1),
        a.calls,
        tuple(delivery),
        boundaries,
        [n["state"] for n in notices],
        {
            k: receipt.get(k)
            for k in (
                "heartbeat_observed",
                "failure_code",
                "assignment_delivery_boundary",
                "safe_to_redeliver",
                "mcp_startup_status",
                "mcp_startup_probe_catalog",
            )
        },
        flush=True,
    )
    if "new-generation" in stamps:
        # The older generation cannot settle delivery for its successor.
        assert not body and not boundaries and not notices
        assert tuple(delivery) == ("dispatched", 0)
    else:
        assert [n["state"] for n in notices] == ["queued"]
    assert stamps["starting"] < stamps["authenticated"] <= stamps["discovered"] < deadlines[0]
    assert a.calls.count("mcpServerStatus/list") <= 1
    assert a.calls.count("turn/start") == len(body)
    if mode != "noheartbeat":
        assert stamps["discovered"] <= stamps["heartbeat"] < deadlines[0]
        if "probe" in stamps:
            assert stamps["heartbeat"] <= stamps["probe"] < deadlines[0]
    else:
        assert "probe" not in stamps
    if mode == "early_cancel":
        assert "probe" not in stamps
    if mode == "complete":
        assert len(body) == 1 and "Inspect one local state." in body[0]
        assert stamps["probe"] < stamps["input"] < deadlines[0]
        assert boundaries == ["worker_output"]
        assert receipt["assignment_delivery_boundary"] == "completed"
    elif "new-generation" not in stamps:
        assert not body and boundaries == ["failure"]
        assert receipt["assignment_delivery_boundary"] == "not_submitted"
        assert not receipt["safe_to_redeliver"]
        if mode == "expired" and "probe" in stamps:
            assert (
                stamps["wait-ended"] < stamps["expired-reply"]
                and deadlines[0] < stamps["expired-reply"]
            )
