"""Codex PreToolUse for a supervisor waiting for a managed Worker's report."""

from __future__ import annotations

import json
import re
import shlex
import sys
import tomllib
from collections.abc import Mapping
from contextlib import closing
from pathlib import Path
from typing import Any

from .config import Settings
from .database import read_only_sqlite_connection
from .private_policy import OwnerPrivatePolicyEdge, PrivatePolicyError

_REASON = (
    "The Worker owns the next action in this directory. Read the available Worker reports "
    "in the Control Plane and handle the current report. When finished, end this turn so "
    "the next report can run. A reported Git object can be inspected by its exact object ID."
)
_OBJECT = re.compile(r"(?:[a-fA-F0-9]{40}|[a-fA-F0-9]{64})(?::[\w./-]+)?\Z")
_FILE_WATCH = re.compile(r"\b(?:kqueue|kevent|inotify\w*|fswatch|watchfiles|watchdog|watchFile)\b")


def _pinned_git_read(words: list[str]) -> bool:
    if not words or Path(words[0]).name != "git":
        return False
    args = words[1:]
    if args[:1] == ["-C"] and len(args) >= 2:
        args = args[2:]
    if not args or args[0] not in {"show", "diff", "cat-file"}:
        return False
    operation, *operands = args
    if operation == "cat-file":
        return len(operands) == 2 and operands[0] == "-p" and bool(_OBJECT.fullmatch(operands[1]))
    display_options = {
        "--stat",
        "--name-only",
        "--no-patch",
        "--oneline",
        "--no-color",
        "--no-ext-diff",
        "--no-textconv",
    }
    objects = [arg for arg in operands if arg not in display_options]
    return len(objects) == (2 if operation == "diff" else 1) and all(
        _OBJECT.fullmatch(arg) for arg in objects
    )


def _targets(command: str, words: list[str], cwd: Path, directory: Path) -> bool:
    if cwd.is_relative_to(directory):
        return True
    # A handoff written elsewhere can quote a Directory name as data. Inspect
    # embedded source for a literal target only for a filesystem watch.
    if _FILE_WATCH.search(command) and re.search(
        re.escape(str(directory)) + r"""(?=$|[/\s'"\x60);|&])""", command
    ):
        return True
    # Heredoc contents are input data; explicit command-line path operands
    # still count. Watches inside an interpreter heredoc were handled above.
    args = words
    if "<<" in command and "\n" in command:
        try:
            args = shlex.split(command.split("\n", 1)[0])
        except ValueError:
            args = []
    if args and args[0] in {"echo", "printf"} and not re.search(r"[\n;&|<>$\x60()]", command):
        return False
    for index, word in enumerate(args):
        if not word or "\x00" in word:
            continue
        if word.startswith(("/", "./", "../", "~/")) or (
            index and args[index - 1] in {"cd", "-C", "--git-dir", "--work-tree"}
        ):
            try:
                if (cwd / Path(word).expanduser()).resolve().is_relative_to(directory):
                    return True
            except (OSError, RuntimeError, ValueError):
                continue
    return False


def shell_decision(event: Mapping[str, Any], settings: Settings) -> dict[str, Any]:
    if event.get("hook_event_name") != "PreToolUse" or event.get("tool_name") != "Bash":
        return {}
    session, cwd, tool_input = event.get("session_id"), event.get("cwd"), event.get("tool_input")
    command = tool_input.get("command") if isinstance(tool_input, Mapping) else None
    if not (
        isinstance(session, str)
        and isinstance(cwd, str)
        and Path(cwd).is_absolute()
        and isinstance(command, str)
        and settings.database_path.is_file()
    ):
        return {}
    # Read the same Work ownership used by normal supervision. A hook run
    # never bootstraps state, claims a Work, handles a report or sends a wake.
    with closing(read_only_sqlite_connection(settings.database_path)) as db:
        rows = db.execute(
            "SELECT DISTINCT s.workspace_ref, s.adapter FROM cao_session_attachments a "
            "JOIN principals p ON p.id=a.principal_id "
            "JOIN work_items w ON w.supervisor_attachment_id=a.id "
            "JOIN managed_worker_threads t ON t.id=w.managed_worker_thread_id "
            "JOIN managed_worker_specs s ON s.id=t.managed_spec_id "
            "WHERE a.native_thread_id=? AND a.state='active' AND p.role='cao' "
            "AND t.state='active' AND w.attention_owner='worker' AND w.state IN ('open','active')",
            (session,),
        ).fetchall()
    if not rows:
        return {}
    # Inspect only the supervisor's own session ID. Match the raw command so
    # no additional argument, redirect or shell operation shares the exception.
    if command == "printenv CODEX_THREAD_ID":
        return {}
    try:
        words = shlex.split(command)
    except ValueError:
        words = []
    # Newlines and shell composition must never turn arbitrary code into a
    # supposedly immutable, single Git read.
    if not re.search(r"[\n\r;&|<>$\x60()]", command) and _pinned_git_read(words):
        return {}
    edge = OwnerPrivatePolicyEdge(
        settings.owner_private_policy_file or settings.owner_private_dynamic_policy_path,
        workspace_registry_file=settings.owner_private_workspace_registry_path,
    )
    working_directory = Path(cwd).resolve()
    for ref, adapter in rows:
        try:
            directory = edge.resolve_workspace(
                ref, runner="claude" if adapter == "claude" else "codex"
            )
        except PrivatePolicyError:
            continue  # An unavailable Directory does not take ownership of other directories.
        if _targets(command, words, working_directory, directory):
            return {
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "deny",
                    "permissionDecisionReason": _REASON,
                }
            }
    return {}


def project_control_config(root: Path) -> Path | None:
    """Use the supervisor project's MCP binding, or the standard CAO installation."""
    path = root / ".codex" / "config.toml"
    if not path.is_file():
        return None
    with path.open("rb") as handle:
        server = tomllib.load(handle).get("mcp_servers", {}).get("cao_control_plane", {})
    args = server.get("args", [])
    config = server.get("env", {}).get("CAO_A2A_CONFIG")
    for index, arg in enumerate(args):
        if arg == "--config" and index + 1 < len(args):
            config = args[index + 1]
        elif arg.startswith("--config="):
            config = arg.removeprefix("--config=")
    return root / Path(config).expanduser() if config else None


def run_hook(project_root: Path, config: Path | None = None) -> int:
    event = json.load(sys.stdin)
    settings = Settings.load(
        config or project_control_config(project_root), prepare_directories=False
    )
    print(json.dumps(shell_decision(event, settings)))
    return 0
