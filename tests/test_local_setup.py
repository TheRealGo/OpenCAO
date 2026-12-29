from __future__ import annotations

import json
import os
import socket
import stat
import subprocess
import sys
import time
import tomllib
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from test_case_policy import office as office

from cao_control_plane.config import Settings
from cao_control_plane.local_setup import (
    local_dashboard_link,
    local_service_commands,
    setup_local,
)


def _ports() -> tuple[int, int]:
    with socket.socket() as first, socket.socket() as second:
        first.bind(("127.0.0.1", 0))
        second.bind(("127.0.0.1", 0))
        return first.getsockname()[1], second.getsockname()[1]


def test_setup_uses_private_files_absolute_mcp_command_and_preserves_existing_state(tmp_path):
    config = tmp_path / "config.toml"
    state = tmp_path / "state"
    setup_local(config_path=config, state_dir=state)
    settings = Settings.load(config)
    snippet = tomllib.loads((state / "codex-mcp.toml").read_text())
    server = snippet["mcp_servers"]["cao_control_plane"]
    assert Path(server["command"]).is_absolute()
    assert "mcp-stdio" in server["args"]
    assert str(config) in server["args"]
    assert "token" not in json.dumps(server).lower()
    assert settings.require_cao_attachment_for_work
    assert settings.enable_dashboard
    assert settings.runtime_launch_dir == state / "runtime-launches"
    private_files = [config, state / "codex-mcp.toml", state / "dashboard-credentials.json"]
    before = {path: path.read_bytes() for path in private_files}
    assert all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in private_files)
    with pytest.raises(ValueError, match="already exists"):
        setup_local(config_path=config, state_dir=state)
    assert before == {path: path.read_bytes() for path in private_files}
    commands = local_service_commands(settings, config)
    bearer = json.loads((state / "dashboard-credentials.json").read_text())["dashboard_bearer"]
    assert bearer not in json.dumps(commands)


def test_setup_rejects_unsafe_directory_and_port_conflict_without_creating_state(tmp_path):
    parent = tmp_path / "shared"
    parent.mkdir()
    # A restrictive umask would otherwise turn the unsafe fixture into a private directory.
    parent.chmod(0o755)
    assert stat.S_IMODE(parent.stat().st_mode) == 0o755
    with pytest.raises(ValueError, match="owner-only"):
        setup_local(config_path=parent / "config.toml", state_dir=tmp_path / "state")
    assert not (tmp_path / "state").exists()
    with pytest.raises(ValueError, match="distinct"):
        setup_local(config_path=tmp_path / "config.toml", state_dir=tmp_path / "state", port=8769)
    assert not (tmp_path / "state").exists()


@pytest.mark.parametrize("config_source", ["argument", "environment"])
def test_documented_local_launcher_serves_authenticated_dashboard_and_stops_both(
    tmp_path, config_source
):
    cp_port, edge_port = _ports()
    config = tmp_path / "config.toml"
    setup_local(
        config_path=config, state_dir=tmp_path / "state", port=cp_port, dashboard_port=edge_port
    )
    settings = Settings.load(config)
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("CAO_", "CODEX_THREAD"))
    }
    command = [sys.executable, "-m", "cao_control_plane.cli"]
    if config_source == "environment":
        environment["CAO_A2A_CONFIG"] = str(config)
    else:
        command.extend(["--config", str(config)])
    command.append("run-local")
    with (tmp_path / "launcher.log").open("w") as log:
        process = subprocess.Popen(
            command,
            env=environment,
            stdout=log,
            stderr=log,
        )
        try:
            edge = f"http://127.0.0.1:{edge_port}"
            with httpx.Client(timeout=1, trust_env=False) as client:
                deadline = time.monotonic() + 20
                while True:
                    assert process.poll() is None, "local launcher exited"
                    try:
                        # Server startup is independent of an installed native Desktop host.
                        health = client.get(f"http://127.0.0.1:{cp_port}/health")
                        page = client.get(edge + "/dashboard/")
                        if health.status_code == page.status_code == 200:
                            break
                    except httpx.HTTPError:
                        pass
                    assert time.monotonic() < deadline, "local startup timed out"
                    time.sleep(0.05)
                assert client.get(edge + "/dashboard/api/snapshot").status_code == 401
                link = local_dashboard_link(settings)
                secret = parse_qs(urlparse(link).fragment)["dashboard_bootstrap"][0]
                assert (
                    client.post(edge + "/dashboard/session", json={"secret": secret}).status_code
                    == 204
                )
                assert client.get(edge + "/dashboard/api/snapshot").status_code == 200
                assert client.get(edge + "/dashboard/api/history").status_code == 200
                assert (
                    client.post(edge + "/dashboard/session", json={"secret": secret}).status_code
                    == 401
                )
        finally:
            process.terminate()
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        assert process.returncode == 0
        for port in (cp_port, edge_port):
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", port))


async def test_empty_home_cli_hooks_and_dashboard_without_network(tmp_path):
    """Exercise installed entry points and both applications without TCP listeners."""
    import shlex

    from cao_control_plane.api import create_app
    from cao_control_plane.dashboard_edge import DashboardEdgeSettings, create_dashboard_edge
    from cao_control_plane.supervisor_shell import project_control_config

    home = tmp_path / "new operator"
    home.mkdir()
    env = {"HOME": str(home), "PATH": os.defpath}

    def cli(module, *args):
        return subprocess.check_output(
            [sys.executable, "-m", f"cao_control_plane.{module}", *args],
            env=env, text=True,
        )

    receipt = json.loads(cli("cli", "setup"))
    config = home / ".config/cao-a2a/config.toml"
    state = home / ".local/state/cao-a2a"
    assert receipt["config_file"] == str(config)
    assert receipt["state_directory"] == str(state)
    project = Path(__file__).resolve().parents[1]
    binding = (state / "codex-mcp.toml").read_text()
    example = tomllib.loads((project / ".codex/config.example.toml").read_text())
    assert tomllib.loads(binding)["features"] == example["features"] == {
        "mcp_connection_sharing": False
    }
    (home / ".codex").mkdir()
    (home / ".codex/config.toml").write_text(binding)
    assert project_control_config(home) == config
    shell = json.loads((project / ".codex/hooks.json").read_text())["hooks"]
    assert set(shell) == {"PreToolUse", "UserPromptSubmit", "Stop"}
    for name in ("UserPromptSubmit", "Stop"):
        (case_group,) = shell[name]
        (case_handler,) = case_group["hooks"]
        assert "cao_control_plane.case_intake" in case_handler["command"]
        assert "cao_control_plane.adaptation" not in case_handler["command"]
    (bash,) = shell["PreToolUse"]
    assert bash["matcher"] == "^Bash$"
    event = dict(hook_event_name="PreToolUse", tool_name="Bash", session_id="unattached",
                 cwd=str(home), tool_input={"command": "git status"})
    assert json.loads(subprocess.check_output(
        [sys.executable, "-I", "-m", "cao_control_plane.cli", "supervisor-shell",
         "--project-root", str(home)], env=env, input=json.dumps(event), text=True,
    )) == {}
    args = ("--control-plane-config", str(config), "hooks-config")
    generated = json.loads(cli("adaptation", *args))["hooks"]
    assert set(generated) == {"UserPromptSubmit", "Stop"}
    assert json.loads(cli("adaptation", *args))["hooks"] == generated
    assert not (home / ".codex/hooks.json").exists()
    for name, groups in generated.items():
        (group,) = groups
        (handler,) = group["hooks"]
        command = shlex.split(handler["command"])
        assert str(config) in command
        assert "cao_control_plane.adaptation" in command
        assert "cao_control_plane.case_intake" not in command
        event = dict(hook_event_name=name, session_id="unattached", turn_id="first")
        assert json.loads(subprocess.check_output(
            command, env=env, input=json.dumps(event), text=True
        )) == {}
    assert not (home / ".codex/skills").exists()

    settings = Settings.load(config)
    app = create_app(settings)
    edge = create_dashboard_edge(DashboardEdgeSettings(
        **json.loads((state / "dashboard-credentials.json").read_text()),
        bootstrap_record_dir=settings.dashboard_bootstrap_record_dir,
        session_record_dir=settings.dashboard_session_record_dir,
        transport=httpx.ASGITransport(app=app),
    ))
    await app.state.dispatcher.start()
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url=settings.public_base_url
        ) as client:
            assert (await client.get("/ready")).status_code == 200
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=edge), base_url=settings.dashboard_edge_base_url
        ) as client:
            assert (await client.get("/dashboard/")).status_code == 200
            assert (await client.get("/dashboard/api/snapshot")).status_code == 401
            link = cli("cli", "dashboard-link").strip()
            secret = parse_qs(urlparse(link).fragment)["dashboard_bootstrap"][0]
            for code in (204, 401):
                response = await client.post("/dashboard/session", json={"secret": secret})
                assert response.status_code == code
                assert (await client.get("/dashboard/api/snapshot")).status_code == 200
            assert (await client.get("/dashboard/api/history")).status_code == 200
    finally:
        await app.state.dispatcher.stop()


def _installed_hooks(tmp_path, state):
    """Use the shipped project commands and generated notifications on one event."""
    project = tmp_path / "project"
    env = {"HOME": str(tmp_path), "PATH": os.defpath}
    subprocess.run(["git", "init", "-q", str(project)], check=True, env=env)
    (project / ".venv").symlink_to(sys.prefix, target_is_directory=True)
    (project / ".codex").mkdir()
    config = tmp_path / "local config.toml"
    config.write_text(f"[server]\nstate_dir = {json.dumps(str(state))}\n")
    (project / ".codex/config.toml").write_text(
        f"[mcp_servers.cao_control_plane]\nargs = ['--config', {json.dumps(str(config))}]\n"
    )
    shipped = json.loads((Path(__file__).parents[1] / ".codex/hooks.json").read_text())["hooks"]
    generated = json.loads(subprocess.check_output(
        [sys.executable, "-m", "cao_control_plane.adaptation",
         "--control-plane-config", str(config), "hooks-config"],
        env=env, text=True,
    ))["hooks"]

    def invoke(name, session, turn, **fields):
        event = dict(hook_event_name=name, session_id=session, turn_id=turn, **fields)
        return tuple(json.loads(subprocess.check_output(
            ["/bin/sh", "-c", groups[name][0]["hooks"][0]["command"]],
            cwd=project, env=env, input=json.dumps(event), text=True,
        )) for groups in (shipped, generated))

    return invoke


def test_case_check_without_registration_request(office, tmp_path):
    from test_case_intake import FIRST, SESSION, proposed, transport
    from test_case_policy import step

    operator, service, _, _ = office
    operator.record(step())
    invoke = _installed_hooks(tmp_path, service.settings.state_dir)
    case, notice = invoke("UserPromptSubmit", SESSION, "agreement", prompt=FIRST)
    assert notice == {}
    check, notice = invoke("Stop", SESSION, "agreement")
    assert check["decision"] == "block" and notice == {}
    current = transport(office, proposed(case))[-1]["conversation_evidence"]
    assert current["procedure"]["conditions"] == ["after-review"]
    assert current["procedure"]["restrictions"] == ["draft-only"]
    assert current["authority"] == "none"
    assert invoke("Stop", SESSION, "agreement") == ({}, {})
    assert not (tmp_path / ".codex/skills/personal-adaptation/capsules").exists()


def test_generated_commands_block_only_verified_notification_without_skill(system, tmp_path):

    from test_purpose_continuation import _card_notice, _handle
    from test_worker_business_purpose import _purpose, _worker

    from cao_control_plane.mcp import MCPServer
    from cao_control_plane.runtime import render_message

    service, actor, ids = _worker(system)
    _purpose(service, actor, ids)
    session = service.db.fetchone(
        "SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
        (actor["_cao_attachment_id"],),
    )[0]
    both = _installed_hooks(tmp_path, service.settings.state_dir)

    def invoke(name, turn, **fields):
        case, notice = both(name, session, turn, **fields)
        assert case == {}
        return notice

    message = _card_notice(system, actor, ids["thread_id"], "high")
    service.db.execute(
        "UPDATE message_deliveries SET delivered_at=created_at WHERE message_id=?", (message,)
    )
    prompt = render_message(service._message_view(
        service.db.fetchone("SELECT * FROM messages WHERE id=?", (message,))
    ))
    assert invoke("UserPromptSubmit", "ordinary", prompt=prompt + " altered") == {}
    assert invoke("Stop", "ordinary") == {}
    assert not (tmp_path / ".codex/skills").exists()
    assert "systemMessage" not in invoke("UserPromptSubmit", "verified", prompt=prompt)
    _handle(MCPServer(service), actor, message)
    assert invoke("Stop", "verified")["decision"] == "block"
    assert not (tmp_path / ".codex/skills/personal-adaptation/capsules").exists()
