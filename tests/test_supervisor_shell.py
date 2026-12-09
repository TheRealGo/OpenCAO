from __future__ import annotations

import json
from pathlib import Path

from test_managed_worker_command_admission import (
    _attached,
    _enroll_current_runtime,
    _instruct,
    _new_thread,
    _question,
)

from cao_control_plane.mcp import MCPServer
from cao_control_plane.supervisor_shell import project_control_config, shell_decision


def test_shell_ownership_tracks_two_independent_reports(system, tmp_path):
    service = system["service"]
    supervisor = _attached(service, suffix="shell")
    session = "managed-command-admission-shell"
    first = _new_thread(service, supervisor, tmp_path, suffix="first")
    second = _new_thread(service, supervisor, tmp_path, suffix="second")
    first_worker, _ = _enroll_current_runtime(service, first)
    second_worker, _ = _enroll_current_runtime(service, second)
    first_id = _instruct(service, supervisor, first, suffix="first")["task"]["work_item_id"]
    second_id = _instruct(service, supervisor, second, suffix="second")["task"]["work_item_id"]
    first_dir = tmp_path / "managed-command-worker-first"
    second_dir = tmp_path / "managed-command-worker-second"
    subdir = first_dir / "results"
    subdir.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(first_dir, target_is_directory=True)

    def decision(cwd, command, native=session):
        result = shell_decision(
            {
                "hook_event_name": "PreToolUse",
                "tool_name": "Bash",
                "session_id": native,
                "cwd": str(cwd),
                "tool_input": {"command": command},
            },
            service.settings,
        )
        return result.get("hookSpecificOutput", {}).get("permissionDecision")

    oid = "a" * 40
    monitor = "python3 -c 'import select; select.kqueue().control(None, 1, None)'"
    for cwd, command in [
        (first_dir, monitor),
        (subdir, "observer --once-ready"),
        (alias, "git log -1"),
        (tmp_path, f"git -C {first_dir.name} status"),
        (tmp_path, f"cd {first_dir.name} && run-observer"),
        (tmp_path, f"python -c \"watchfiles.watch('{first_dir}/results')\""),
        (first_dir, f"git show {oid}\ngit status"),
    ]:
        assert decision(cwd, command) == "deny"
    for cwd, command in [
        (tmp_path, "git status"),
        (tmp_path / (first_dir.name + "-other"), "git status"),
        (tmp_path, f"ls {first_dir}-other"),
        (tmp_path, f"printf '%s' '{first_dir}'"),
        (tmp_path, f"cat > handoff.txt <<'TEXT'\nThe directory is {first_dir}\nTEXT"),
        (first_dir, f"git show --stat {oid}"),
        (first_dir, f"git cat-file -p {oid}:result.txt"),
        (first_dir, f"git diff {oid} {'b' * 40}"),
    ]:
        assert decision(cwd, command) is None
    assert decision(first_dir, monitor, "independent-maintenance") is None

    # The second Worker reports while the first still owns its next action.
    _question(service, second_worker, second_id, suffix="other")
    notice = next(
        n for n in service.get_inbox(supervisor)["items"] if n["work_item_id"] == second_id
    )
    server = MCPServer(service)
    for _ in range(2):
        exact = server.call_tool(supervisor, "cao_get_inbox", {"message_id": notice["id"]})
        assert exact["items"][0]["id"] == notice["id"]
    assert decision(second_dir, "git status") is None
    assert decision(first_dir, monitor) == "deny"
    _question(service, first_worker, first_id, suffix="first")
    assert decision(first_dir, "git status") is None


def test_project_hook_reuses_mcp_installation_and_has_portable_command(tmp_path):
    definition = Path(__file__).resolve().parents[1] / ".codex" / "hooks.json"
    (hook,) = json.loads(definition.read_text())["hooks"]["PreToolUse"]
    assert hook["matcher"] == "^Bash$"
    (handler,) = hook["hooks"]
    assert '"$root/.venv/bin/python"' in handler["command"]
    assert "--project-root" in handler["command"]
    assert "trusted_hash" not in definition.read_text()
    assert project_control_config(tmp_path) is None
    path = tmp_path / ".codex" / "config.toml"
    path.parent.mkdir()
    binding = '[mcp_servers.cao_control_plane]\nenv = { CAO_A2A_CONFIG = "alternate.toml" }\n'
    path.write_text(binding)
    assert project_control_config(tmp_path) == tmp_path / "alternate.toml"
    path.write_text(binding + 'args = ["--config", "with spaces/config.toml", "mcp-stdio"]\n')
    assert project_control_config(tmp_path) == tmp_path / "with spaces" / "config.toml"
