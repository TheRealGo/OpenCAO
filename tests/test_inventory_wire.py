"""Anonymous attached MCP round trips through the HTTP adapter and stdio writer."""

import asyncio
import io
import json
import time
from contextlib import redirect_stdout

import httpx
import pytest
from test_case_policy import office as office
from test_case_policy import step
from test_worker_business_purpose import _purpose
from test_worker_thread_lifecycle_core import _attached, _seed_managed_thread

from cao_control_plane import mcp

LIMIT = 16_777_216
LIST = "cao_list_managed_workers"


async def receive(message, label):
    with redirect_stdout(io.StringIO()) as stream:
        mcp._write_stdio_message(message)
    raw = stream.getvalue().encode()

    async def read():
        reader = asyncio.StreamReader(limit=LIMIT)
        reader.feed_data(raw)
        reader.feed_eof()
        return await reader.readline()

    try:
        line = await read()
    except ValueError:
        assert len(raw) - 1 > LIMIT
        print(label, len(raw), "rejected", flush=True)
        return None
    assert line == raw
    print(label, len(raw), "received", flush=True)
    result = json.loads(line)["result"]
    assert not result["isError"]
    value = result["structuredContent"]
    assert json.loads(result["content"][0]["text"]) == value
    return value


def request(name, arguments):
    return {
        "jsonrpc": "2.0",
        "id": 7,
        "method": "tools/call",
        "params": {"name": name, "arguments": arguments},
    }


@pytest.mark.parametrize("count,width", [(3, 12), (476, 6000)])
def test_inventory_wire(office, system, count, width):
    o, service, actor, _ = office
    o.record(step())
    o.purpose(step(), prepare_only=True)
    foreign = _seed_managed_thread(system, _attached(system, suffix="b"), ordinal=9900)
    expected = {}
    for i in range(1, count):
        ids = _seed_managed_thread(system, actor, ordinal=i, with_purpose=False)
        purpose = f"担当{i} " + '資料"確認\\' * (width // 6)
        _purpose(service, actor, ids, text=purpose)
        expected[ids["thread_id"]] = purpose
    server = mcp.MCPServer(service)
    start = time.monotonic()
    rows = service.list_managed_workers(actor)
    print("generated", len(rows), "width", width, "seconds", round(time.monotonic() - start, 3))
    assert len(rows) == count
    original = [mcp._conversation_managed_worker_projection(row) for row in rows]
    assert all(w["worker_purpose"] for w in original)
    assert {
        w["worker_thread_id"]: w["worker_purpose"]["text"]
        for w in original
        if w["worker_thread_id"] in expected
    } == expected
    review = mcp._assignment_review(rows)["assignment_review"]
    assert len(review["candidates"]) == count
    case = service.case_decision(actor, "alpha")
    assert case["case_step"] == step().model_dump(mode="json")

    def daemon(req):
        body = json.loads(req.content)
        reply = server.handle_modern(actor, body)
        response = httpx.Response(200, json=reply)
        assert (
            foreign["thread_id"] not in response.text and foreign["runtime_id"] not in response.text
        )
        assert ids["runtime_id"] not in response.text and ids["enrollment_id"] not in response.text
        print(body["method"], "http", len(response.content))
        return response

    async def exchange():
        async with httpx.AsyncClient(transport=httpx.MockTransport(daemon)) as client:
            route = dict(endpoint="http://anonymous/mcp", bearer="fixture")
            probe = request("cao_start", {"thread_id": "anonymous"})
            verified = await mcp._verify_attached_cao_start(client, request=probe, **route)
            attachment = mcp.AttachedCAOConversation(
                actor["_cao_attachment_id"], "anonymous", "a" * 64, "fixture"
            )
            ready = mcp._pending_start_result(probe, attachment, verified, dashboard_url=None)
            assert (await receive(ready, "start"))["status"] == "ready"
            for args in ({}, {"case_id": "alpha"}):
                call = request(LIST, args)
                while True:
                    response = await mcp._post_proxy_request(
                        client, request=call, modern=False, **route
                    )
                    frame = mcp._proxy_jsonrpc_response(response, request=call, modern=False)
                    value = await receive(frame, str(args))
                    yield str(args), value
                    page = (value or {}).get("inventory_page", {})
                    if page:
                        assert page["worker_count"] == count == page["candidate_count"]
                        assert "worker_thread_id" in page["instructions"]
                    if not page.get("next_call"):
                        break
                    call = request(**page["next_call"])

    async def collect():
        return [item async for item in exchange()]

    received = asyncio.run(collect())
    for label in ("{}", "{'case_id': 'alpha'}"):
        pages = [value for key, value in received if key == label]
        assert pages and all(pages)
        assert [w for p in pages for w in p["workers"]] == original
        assert [c for p in pages for c in p["assignment_review"]["candidates"]] == review[
            "candidates"
        ]
        assert all(p.get("case_decision") == (case if "alpha" in label else None) for p in pages)
        assert len({w["worker_thread_id"] for p in pages for w in p["workers"]}) == count
        assert len({c["worker_thread_id"] for c in review["candidates"]}) == count
        print(
            label,
            "verified workers, purposes, candidates, case",
            count,
            case["decision"] if "alpha" in label else "omitted",
        )
        if count == 3:
            assert len(pages) == 1 and "inventory_page" not in pages[0]


def test_page_fences_and_independent_goal_order(monkeypatch):
    goals = [{"id": i, "description": "業務" * 120} for i in range(7)]
    data = {
        "workers": [{"worker_thread_id": "one"}],
        "shared_goals": goals,
        "assignment_review": {"candidates": [], "shared_goals": goals[::-1]},
    }
    monkeypatch.setattr(mcp, "_INVENTORY_BYTES", 6000)
    page = mcp._inventory_page(data, "alpha", None)
    pages = [page]
    cursor = page["inventory_page"]["next_call"]["arguments"]["cursor"]
    for changed, case in ((data, "beta"), ({**data, "workers": []}, "alpha")):
        with pytest.raises(mcp.ValidationError, match="restart"):
            mcp._inventory_page(changed, case, cursor)
    while call := page["inventory_page"]["next_call"]:
        page = mcp._inventory_page(data, **call["arguments"])
        pages.append(page)
    assert [g for p in pages for g in p["shared_goals"]] == goals
    assert [g for p in pages for g in p["assignment_review"]["shared_goals"]] == goals[::-1]
    assert [w for p in pages for w in p["workers"]] == data["workers"]


def test_single_oversize_projection():
    data = {"workers": [{"worker_thread_id": "one", "history": '書"\\' * 900000}]}
    page = mcp._inventory_page(data, None, None)
    parts = []
    while True:
        frame = {"jsonrpc": "2.0", "id": 7, "result": mcp.MCPServer._tool_result(page)}
        got = asyncio.run(receive(frame, "fragment"))
        parts.append(got["inventory_fragment"])
        info = got["inventory_page"]
        if not info["fragment_continues"]:
            assert info["next_call"] is None
            break
        page = mcp._inventory_page(data, None, **info["next_call"]["arguments"])
    assert len(parts) > 1 and json.loads("".join(parts)) == data


def test_cursor_rechecks_scope_and_case(office, system, monkeypatch):
    o, service, actor, _ = office
    o.record(step())
    o.purpose(step(), prepare_only=True)
    for ordinal in range(3):
        _seed_managed_thread(system, actor, ordinal=ordinal)
    server = mcp.MCPServer(service)
    monkeypatch.setattr(mcp, "_INVENTORY_BYTES", 60000)
    first = server.call_tool(actor, LIST, {"case_id": "alpha"})
    call = first["inventory_page"]["next_call"]
    assert server.call_tool(actor, **call)["case_decision"] == first["case_decision"]
    other = _attached(system, suffix="b")
    with pytest.raises(mcp.ValidationError):
        server.call_tool(other, **call)
    with pytest.raises(mcp.ValidationError):
        server.call_tool(actor, LIST, {"cursor": call["arguments"]["cursor"]})
    with pytest.raises(mcp._ToolInputSchemaError):
        server.call_tool(actor, LIST, {"cursor": "bogus"})
    _seed_managed_thread(system, actor, ordinal=9)
    with pytest.raises(mcp.ValidationError):
        server.call_tool(actor, **call)


def test_count_and_width_are_independent():
    thin = [{"worker_thread_id": str(i)} for i in range(513)]
    page = mcp._inventory_page({"workers": thin}, None, None)
    call = page["inventory_page"]["next_call"]
    last = mcp._inventory_page({"workers": thin}, None, **call["arguments"])
    assert last["inventory_page"]["next_call"] is None
    assert page["workers"] + last["workers"] == thin
    assert "inventory_page" not in mcp._inventory_page({"workers": thin[:476]}, None, None)
