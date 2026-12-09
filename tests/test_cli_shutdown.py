from __future__ import annotations

import asyncio
import os
import socket
import sys
from contextlib import closing
from dataclasses import replace

import httpx
import pytest
import uvicorn
from enrollment_helpers import enroll_ready_worker_runtime

from cao_control_plane import cli
from cao_control_plane.models import PrincipalCreate, WorkAssignment


async def test_open_dashboard_stream_allows_dispatcher_to_stop_its_worker(system, monkeypatch):
    # The provider identifies itself over a socket and stays there until shutdown.
    provider_connections = asyncio.Queue()
    async with (
        await asyncio.start_server(
            lambda reader, writer: provider_connections.put_nowait((reader, writer)), "127.0.0.1", 0
        ) as observer,
        httpx.AsyncClient(trust_env=False) as client,
    ):
        observer_port = observer.sockets[0].getsockname()[1]
        provider = (
            "import os, socket, sys\n"
            "with socket.create_connection(('127.0.0.1', int(sys.argv[1]))) as peer:\n"
            "    peer.sendall(f'{os.getpid()}\\n'.encode())\n"
            "    peer.recv(1)\n"
        )
        service, cao = system["service"], system["cao"]
        worker = service.create_principal(
            cao, PrincipalCreate(name="shutdown-fixture", role="worker")
        )
        runtime, _, _ = enroll_ready_worker_runtime(
            service,
            cao,
            worker["principal"]["id"],
            metadata={"command": [sys.executable, "-c", provider, str(observer_port)]},
        )
        service.assign_work(
            cao,
            WorkAssignment(
                worker_id=worker["principal"]["id"],
                runtime_session_id=runtime["id"],
                title="Shutdown fixture",
                objective="Hold the provider connection",
                acceptance=["The provider exits when the Control Plane stops"],
            ),
        )
        dashboard = service.create_principal(
            cao, PrincipalCreate(name="test-dashboard", role="dashboard")
        )
        settings = replace(system["settings"], enable_dashboard=True, runtime_timeout_seconds=60)
        monkeypatch.setattr(cli, "_settings", lambda _: settings)
        # Exercise 'serve' options unchanged, with an OS-assigned listener.
        servers = []

        def run_on_test_listener(app, **options):
            servers.append(uvicorn.Server(uvicorn.Config(app, **options, log_config=None)))

        monkeypatch.setattr(cli.uvicorn, "run", run_on_test_listener)
        assert cli.main(["serve"]) == 0
        (server,) = servers
        with closing(socket.socket()) as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            url = f"http://127.0.0.1:{listener.getsockname()[1]}/api/v1/dashboard/v1/stream"
            serving = asyncio.create_task(server.serve(sockets=[listener]))
            try:
                reader, writer = await asyncio.wait_for(provider_connections.get(), 10)
                try:
                    provider_pid = int(await asyncio.wait_for(reader.readline(), 2))
                    async with client.stream(
                        "GET", url, headers={"Authorization": f"Bearer {dashboard['token']}"}
                    ) as stream:
                        assert stream.status_code == 200 and not reader.at_eof()
                        server.should_exit = True
                        await asyncio.wait_for(asyncio.shield(serving), 7)
                        assert await asyncio.wait_for(reader.read(), 1) == b""
                        with pytest.raises(ProcessLookupError):
                            os.kill(provider_pid, 0)
                finally:
                    writer.close()
                    await writer.wait_closed()
            finally:
                server.should_exit = True
                await asyncio.wait_for(serving, 10)
