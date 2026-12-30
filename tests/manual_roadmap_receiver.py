"""Explicit pytest target. Only CAODEV may opt into a loopback listener."""

import json
import os
import secrets
import socket
import threading
import time
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path

import uvicorn
from test_dashboard_edge import _settings
from test_dashboard_read_model import _dashboard_app
from test_goal_graph import verdict
from test_roadmap_continuous import LiveASGI
from test_roadmap_delivery import delivery as delivery

from cao_control_plane.dashboard import DashboardCursor
from cao_control_plane.dashboard_edge import create_dashboard_edge


def stages(delivery):
    call, decide, _, a = delivery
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
    view = call()
    yield "initial", view
    for step, (key, goal, condition) in enumerate(
        [("shared", "aeast", "roster"), ("scan", "awest", "speed")], 1
    ):
        points = dict(
            zip(
                (n["id"] for n in view["plan"]["input"]["nodes"]),
                view["roadmap"]["nodes"],
                strict=True,
            )
        )
        prediction = points[key]["preview"]
        assert prediction is not None
        decide(goal, view["plan"]["versions"][goal], judgments=[verdict(condition)])
        stale = call()
        assert stale["plan_state"] == "review_required" and stale["plan"] == view["plan"]
        assert "roadmap" not in stale and stale["public_input"] is None
        yield f"review{step}", stale
        revision = next(g["revision"] for g in stale["goals"] if g["goal_id"] == goal)
        next(g for g in plan["goals"] if g["id"] == goal)["revision"] = revision
        plan["basis"] = f"Confirmed {condition}. Retain the remaining gates and use check."
        call(expected_revision=stale["revision"], plan=plan)
        view = call()
        assert view["roadmap"]["progress"] == prediction
        yield f"saved{step}", view


def describe(stage, seq, view):
    print(stage, "event", seq, "plan", view["plan"]["revision"], view["plan_state"], flush=True)
    if "roadmap" not in view:
        return
    graph = view["roadmap"]
    names = {
        n["id"]: raw["id"]
        for n, raw in zip(graph["nodes"], view["plan"]["input"]["nodes"], strict=True)
    }
    current = graph["current"]
    assert current["x"] == current["y"] == current["z"] == 0
    met, todo = (sorted(names[k] for k in current[field]) for field in ("met", "next"))
    assert (met, todo) == {
        "initial": ([], ["scan", "shared", "use"]),
        "saved1": (["shared"], ["aeast", "scan", "use"]),
        "saved2": (["scan", "shared"], ["aeast", "use"]),
    }[stage]
    waiting = sorted(names[n["id"]] for n in graph["nodes"] if n["status"] == "verify_outcome")
    assert waiting == ["awest", "use"]
    print(
        "met",
        met,
        "next",
        todo,
        "verify_outcome",
        waiting,
        {k: graph[k] for k in ("remaining", "progress", "yz_scale")},
        "preview",
        {names[n["id"]]: n["preview"] for n in graph["nodes"] if n["available"]},
        "routes",
        [(names[e["source"]], names[e["target"]], e["route_state"]) for e in graph["edges"]],
        flush=True,
    )


class Observe:
    """Pass through unchanged. Never initiate requests or create frames."""

    def __init__(self, edge):
        self.edge = edge
        self.body = None
        self.request_sync = None
        self.sync = ""
        self.details = 0
        self.workers = {}
        self.initial_seq = None

    async def __call__(self, scope, receive, send):
        path = scope.get("path")
        if path not in ("/dashboard/api/stream", "/dashboard/api/snapshot"):
            return await self.edge(scope, receive, send)
        request_sync = self.sync
        pending = b""

        async def forward(message):
            nonlocal pending
            await send(message)
            if message["type"] != "http.response.body":
                return
            pending += message.get("body", b"")
            if path.endswith("/snapshot"):
                if not message.get("more_body"):
                    self.request_sync = request_sync
                    self.body = json.loads(pending)
                return
            while b"\n\n" in pending:
                frame, pending = pending.split(b"\n\n", 1)
                fields = dict(line.split(b": ", 1) for line in frame.splitlines() if b": " in line)
                if fields.get(b"event") == b"dashboard-synced":
                    self.sync = fields[b"id"].decode()
                elif fields.get(b"event") == b"dashboard-update":
                    self.details += 1

        await self.edge(scope, receive, forward)

    def matches(self, seq, view, beta, owners, upstream):
        body = self.body
        cursor, digest = self.edge.state.dashboard_rendered_snapshot.value()
        if not body or not cursor or not self.sync:
            print(
                "received snapshot / rendered / synced",
                bool(body),
                bool(cursor),
                bool(self.sync),
                flush=True,
            )
            return False
        print(
            "sync/snapshot/rendered",
            *[DashboardCursor.decode(c).sequence for c in (self.sync, body["cursor"], cursor)],
            "sync at GET",
            DashboardCursor.decode(self.request_sync).sequence
            if self.request_sync
            else "bootstrap",
            "details",
            self.details,
            "streams",
            upstream.streams,
            flush=True,
        )
        if not (
            self.sync == body["cursor"] == cursor
            and DashboardCursor.decode(cursor).sequence == seq
            and body["snapshot_digest"] == digest
        ):
            return False
        assert self.edge.state.dashboard_active_streams.value() == upstream.streams == 1
        assert self.details == 0
        if self.initial_seq is None:
            self.initial_seq = seq
        if seq != self.initial_seq:
            assert self.request_sync == cursor, "Snapshot GET did not follow this sync"
        op = body["operator"]
        boards = {b["project_label"]: b for b in op["goal_maps"]}
        assert set(boards) == {"Alpha", "Beta"}
        if "roadmap" in view:
            assert boards["Alpha"]["roadmap"] == view["roadmap"]
        else:
            assert "roadmap" not in boards["Alpha"]
        assert boards["Beta"]["roadmap"] == beta["roadmap"]
        goals = {g["display_ref"]: g for g in op["shared_goals"]}
        for label, role in (("Alpha", "produce"), ("Beta", "use")):
            node = next(n for n in goals[owners[label]]["nodes"] if n["title"] == "roster works")
            (link,) = node["links"]
            assert link == dict(worker=self.workers.setdefault(label, link["worker"]), role=role)
        assert len(set(self.workers.values())) == 2
        return True


def test_receiver_steps(delivery, system):
    live = os.environ.get("ROADMAP_RECEIVER") == "CAODEV"
    app, token = _dashboard_app(
        dict(system, settings=replace(system["settings"], sse_heartbeat_seconds=0.2))
    )
    upstream = LiveASGI(app=app)
    call = delivery[0]
    beta = call("Beta")
    secret = secrets.token_urlsafe(32)
    with socket.socket() if live else nullcontext() as sock:
        if live:
            sock.bind(("127.0.0.1", 0))
        origin = f"http://127.0.0.1:{sock.getsockname()[1] if live else 8000}"
        observer = Observe(
            create_dashboard_edge(
                _settings(
                    [],
                    dashboard_bearer=token,
                    transport=upstream,
                    public_origin=origin,
                    bootstrap_secrets={secret: time.time() + 600},
                )
            )
        )
        config = uvicorn.Config(
            observer,
            host="127.0.0.1",
            port=0,
            access_log=False,
            log_level="warning",
            timeout_graceful_shutdown=2,
        )
        config.load()
        server = uvicorn.Server(config)
        thread = None
        link = Path(".receiver-live.url")
        created = False
        try:
            for stage, view in stages(delivery):
                assert call("Beta") == beta
                seq = system["service"].db.fetchone("SELECT max(sequence) FROM events")[0]
                describe(stage, seq, view)
                if not live:
                    continue
                if stage == "initial":
                    owners = {
                        label: v["roadmap"]["nodes"][3]["owner"]
                        for label, v in (("Alpha", view), ("Beta", beta))
                    }
                    thread = threading.Thread(
                        target=server.run, kwargs={"sockets": [sock]}, daemon=True
                    )
                    thread.start()
                    deadline = time.monotonic() + 10
                    while not server.started:
                        assert thread.is_alive() and time.monotonic() < deadline
                        time.sleep(0.05)
                    with open(link, "x", opener=lambda p, flags: os.open(p, flags, 0o600)) as f:
                        created = True
                        f.write(origin + "/dashboard/#dashboard_bootstrap=" + secret)
                    print(
                        "CAODEV: open the one-time link from .receiver-live.url privately.",
                        flush=True,
                    )
                while True:
                    print("Confirm visible stage with", stage, "or abort", flush=True)
                    action = input().strip()
                    if action == "abort":
                        raise RuntimeError("Stopped by operator")
                    if action == "status":
                        print(
                            "ready", observer.matches(seq, view, beta, owners, upstream), flush=True
                        )
                        continue
                    if action == stage and observer.matches(seq, view, beta, owners, upstream):
                        print(stage, "matched", flush=True)
                        break
                    print("Not confirmed. No write or refresh requested.", flush=True)
            if not live:
                assert upstream.streams == 0 and observer.body is None
                print("PREP ONLY: no listener, browser or snapshot request")
        finally:
            if created:
                link.unlink(missing_ok=True)
            if thread:
                server.should_exit = True
                thread.join(timeout=8)
                assert not thread.is_alive()
