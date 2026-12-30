"""One live SSE subscription across two real decisions and plan reviews."""

import asyncio
from contextlib import suppress
from dataclasses import replace
from json import loads

import httpx
import pytest
from test_dashboard_edge import _settings
from test_dashboard_read_model import _dashboard_app
from test_goal_graph import verdict
from test_roadmap_delivery import delivery as delivery

from cao_control_plane.dashboard import DashboardCursor
from cao_control_plane.dashboard_edge import create_dashboard_edge


class LiveASGI(httpx.ASGITransport):
    """Forward actual ASGI chunks without HTTPX buffering an infinite response."""

    streams = 0

    async def handle_async_request(self, request):
        if not request.url.path.endswith("/stream"):
            return await super().handle_async_request(request)
        self.streams += 1
        url = request.url
        scope = dict(
            type="http",
            asgi={"version": "3.0", "spec_version": "2.4"},
            http_version="1.1",
            method="GET",
            scheme=url.scheme,
            path=url.path,
            raw_path=url.path.encode(),
            query_string=url.query,
            headers=[(key.lower(), value) for key, value in request.headers.raw],
            client=self.client,
            server=(url.host, url.port),
            root_path="",
        )
        queue = asyncio.Queue()

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        async def run():
            try:
                await self.app(scope, receive, queue.put)
            finally:
                await queue.put(None)

        task = asyncio.create_task(run())

        async def chunks():
            try:
                while (msg := await queue.get()) is not None:
                    assert msg["type"] == "http.response.body"
                    if msg["body"]:
                        yield msg["body"]
                await task
            finally:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task

        start = await queue.get()
        if start is None:
            await task
            raise AssertionError("ASGI stream closed before response")
        assert start["type"] == "http.response.start"
        return httpx.Response(start["status"], headers=start["headers"], content=chunks())


async def synced(lines):
    events = []
    fields = {}
    async with asyncio.timeout(10):
        async for line in lines:
            if line.startswith(":"):
                continue
            if line:
                key, value = line.split(": ", 1)
                fields[key] = value
            elif fields:
                data = loads(fields["data"])
                assert fields["id"] == data["cursor"]
                if fields["event"] == "dashboard-synced":
                    return fields["id"], events
                assert fields["event"] == "dashboard-update"
                events.append(data["event"]["type"])
                fields.clear()
    raise AssertionError("SSE closed before sync")


@pytest.mark.asyncio
async def test_two_achievements_one_stream(delivery, system):
    call, decide, reconnect, a = delivery
    beta = call("Beta")
    plan = a["plan"]
    west = decide(
        "awest", 1, judgments=[verdict(k) for k in ("roster", "backup", "east", "west", "atomic")]
    )
    assert west["status"] == "verify_outcome"
    plan["goals"][2].update(y=10, revision=west["revision"])
    plan["tasks"][2].update(condition="speed", criterion="speed works")
    plan["tasks"].append(
        dict(plan["tasks"][2], id="use", condition="entry", criterion="entry works")
    )
    plan["edges"].append(dict(source="use", target="awest", relation="requires"))
    call(**a)
    app, token = _dashboard_app(
        dict(system, settings=replace(system["settings"], sse_heartbeat_seconds=0.2))
    )
    upstream = LiveASGI(app=app)
    edge = create_dashboard_edge(_settings([], dashboard_bearer=token, transport=upstream))
    transport = LiveASGI(app=edge)
    async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as client:
        response = await client.post("/dashboard/session", json={"secret": "b" * 32})
        assert response.status_code == 204

        async def snapshot():
            response = await client.get("/dashboard/api/snapshot")
            assert response.status_code == 200
            return response.json()

        initial = await snapshot()
        boards = {b["project_label"]: b for b in initial["operator"]["goal_maps"]}
        east_ids = {label: board["roadmap"]["nodes"][3]["owner"] for label, board in boards.items()}
        workers = {}

        def inspect(body):
            view = call()
            assert call("Beta") == beta
            operator = body["operator"]
            maps = {b["project_label"]: b for b in operator["goal_maps"]}
            assert set(maps) == {"Alpha", "Beta"}
            assert maps["Beta"] == boards["Beta"]
            assert maps["Beta"]["roadmap"] == beta["roadmap"]
            goals = {g["display_ref"]: g for g in operator["shared_goals"]}
            for label, role in (("Alpha", "produce"), ("Beta", "use")):
                node = next(
                    n for n in goals[east_ids[label]]["nodes"] if n["title"] == "roster works"
                )
                (link,) = node["links"]
                assert link == dict(worker=workers.setdefault(label, link["worker"]), role=role)
            assert workers["Alpha"] != workers["Beta"]
            board = maps["Alpha"]
            if view["plan_state"] == "review_required":
                assert (
                    view["public_input"] is None
                    and "roadmap" not in view
                    and "roadmap" not in board
                )
                print("review_required: both withhold; Beta and roles stable")
                return view
            assert view["plan_state"] == "current"
            graph = board["roadmap"]
            assert graph == view["roadmap"]
            ids = {
                n["id"]: s["id"]
                for n, s in zip(graph["nodes"], view["plan"]["input"]["nodes"], strict=True)
            }
            assert not set(ids).intersection(n["id"] for n in beta["roadmap"]["nodes"])
            current = graph["current"]
            met = {ids[i] for i in current["met"]}
            todo = {ids[i] for i in current["next"]}
            nodes = {ids[n["id"]]: n for n in graph["nodes"]}
            assert nodes["use"]["status"] == nodes["awest"]["status"] == "verify_outcome"
            assert all(nodes[k]["status"] == "met" and not nodes[k]["available"] for k in met)
            assert all(current[axis] == 0 for axis in ("x", "y", "z"))
            assert all(nodes[k][axis] == 0 for k in met for axis in ("x", "y", "z"))
            assert all(nodes[k]["x"] > 0 for k in todo)
            print(
                "points x/y/z/contribution",
                {
                    k: tuple(nodes[k][axis] for axis in ("x", "y", "z", "contribution_distance"))
                    for k in sorted(met | todo)
                },
            )
            routes = {
                (ids[e["source"]], ids[e["target"]]): e["route_state"] for e in graph["edges"]
            }
            print(
                "revision",
                view["plan"]["revision"],
                "met",
                sorted(met),
                "next",
                sorted(todo),
                "remaining",
                graph["remaining"],
                "progress",
                graph["progress"],
                "scale",
                graph["yz_scale"],
                "preview",
                {k: nodes[k]["preview"] for k in sorted(todo)},
                "routes",
                routes,
            )
            return view, met, todo, nodes, routes

        async with client.stream(
            "GET", "/dashboard/api/stream", params={"after": initial["cursor"]}
        ) as response:
            assert response.status_code == 200
            lines = response.aiter_lines()
            cursor, _ = await synced(lines)
            assert cursor == initial["cursor"]

            async def refresh(*expected):
                nonlocal cursor
                prior = DashboardCursor.decode(cursor)
                cursor, events = await synced(lines)
                latest = DashboardCursor.decode(cursor)
                assert (
                    latest.sequence > prior.sequence
                    and latest.authority_generation == prior.authority_generation
                )
                body = await snapshot()
                assert body["cursor"] == cursor
                with system["service"].db.connection_scope() as db:
                    records = [
                        tuple(row)
                        for row in db.execute(
                            "SELECT sequence,event_type,operator_scope FROM events "
                            "WHERE sequence>? AND sequence<=? ORDER BY sequence",
                            (prior.sequence, latest.sequence),
                        )
                    ]
                print(
                    "dashboard-synced",
                    prior.sequence,
                    "->",
                    latest.sequence,
                    "update frames",
                    events,
                    "commits",
                    records,
                )
                assert tuple(r[1] for r in records) == expected
                assert [r[1] for r in records if r[2] == "production"] == events
                assert transport.streams == upstream.streams == 1
                return inspect(body)

            view, met, todo, nodes, routes = inspect(initial)
            assert not met and todo == {"shared", "scan", "use"}
            for step, (key, goal, condition, target) in enumerate(
                [("shared", "aeast", "roster", "aeast"), ("scan", "awest", "speed", "awest")], 1
            ):
                prior = view
                prediction = nodes[key]["preview"]
                assert prediction is not None
                decide(goal, prior["plan"]["versions"][goal], judgments=[verdict(condition)])
                stale = await refresh("futura.decided")
                assert stale["plan_state"] == "review_required" and stale["plan"] == prior["plan"]
                revision = next(g["revision"] for g in stale["goals"] if g["goal_id"] == goal)
                next(g for g in plan["goals"] if g["id"] == goal)["revision"] = revision
                plan["basis"] = f"Confirmed {condition}. Retain the remaining gates and use check."
                call(expected_revision=stale["revision"], plan=plan)
                view, met, todo, nodes, routes = await refresh("plan.recorded", "map.recorded")
                graph = view["roadmap"]
                assert view["plan"]["revision"] == step + 1
                assert graph["remaining"] < prior["roadmap"]["remaining"]
                assert graph["progress"] == prediction
                assert met == ({"shared"} if step == 1 else {"shared", "scan"})
                assert todo == ({"aeast", "scan", "use"} if step == 1 else {"aeast", "use"})
                assert (
                    routes[key, target]
                    == routes["shared", "aeast"]
                    == routes["shared", "awest"]
                    == "from_current"
                )
                assert routes["use", "awest"] == "remaining"
                assert nodes[key]["preview"] is None
            assert nodes["use"]["preview"] is None
        assert reconnect("final_reconnect") == graph
        assert call() == view and call("Beta") == beta
        reopened = await snapshot()
        async with client.stream(
            "GET", "/dashboard/api/stream", params={"after": reopened["cursor"]}
        ) as resumed:
            assert resumed.status_code == 200
            barrier, _ = await synced(resumed.aiter_lines())
            assert barrier == reopened["cursor"]
            assert transport.streams == upstream.streams == 2
            assert inspect(reopened) == (view, met, todo, nodes, routes)
            print(
                "Fresh MCP and snapshot agree, reopened stream synced",
                DashboardCursor.decode(barrier).sequence,
            )
