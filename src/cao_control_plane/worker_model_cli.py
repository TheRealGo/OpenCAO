"""Apply native model defaults to CLI sessions started by a managed Worker's tools."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import sys
import tomllib
from pathlib import Path


def worker_cli_environment(env: dict[str, str]) -> dict[str, str]:
    """Scope the native CLI defaults to this process tree, including shell grandchildren."""
    from .runtime import (
        RuntimeAdapterError,
        _default_claude_command,
        _default_codex_app_server_command,
    )

    search = env.get("PATH", os.defpath)
    env.pop("CLAUDE_CODE_EFFORT_LEVEL", None)
    directories = []
    for runner, resolve in (("claude", _default_claude_command), ("codex", _default_codex_app_server_command)):
        directory = Path(__file__).with_name("runtime_hooks") / f"worker-{runner}"
        if str(directory) in search.split(os.pathsep):
            continue
        binary = shutil.which(runner, path=search)
        if not binary:
            try:
                binary = resolve()[0]
            except RuntimeAdapterError:
                continue
        env[f"CAO_WORKER_{runner.upper()}_CLI"] = os.path.abspath(binary)
        directories.append(str(directory))
    if directories:
        env["CAO_WORKER_PYTHON"] = sys.executable
        env["PATH"] = os.pathsep.join([*directories, search])
    return env


async def _native_codex_selection(binary: str, model: str, effort: str) -> tuple[str, str | None]:
    from .runtime import _codex_worker_defaults, _JsonRpcProcess, _terminate_runtime_process

    process = await asyncio.create_subprocess_exec(
        binary, "app-server", "--stdio", stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL, start_new_session=True,
        limit=4 * 1024 * 1024,
    )
    rpc = _JsonRpcProcess(process, trusted_mcp_servers=frozenset())
    try:
        await rpc.request("initialize", {"clientInfo": {"name": "cao-worker-cli", "version": "1"}})
        await rpc.send({"method": "initialized", "params": {}})
        return await _codex_worker_defaults(rpc, model, effort, lambda: 10.0)
    finally:
        await _terminate_runtime_process(process)


def codex_default_args(binary: str, args: list[str]) -> list[str]:
    # Model-bearing CLI entries. Administrative commands keep their native startup.
    options = args[:args.index("--")] if "--" in args else args
    if options and (options[0] in {
        "app-server", "app-server-daemon", "mcp-server", "mcp", "login", "logout",
        "features", "completion", "debug", "sandbox", "apply", "app", "help",
    } or any(arg in {"--help", "-h", "--version", "-V", "--oss"} for arg in options)):
        return []
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False, exit_on_error=False)
    parser.add_argument("-m", "--model")
    parser.add_argument("-c", "--config", action="append", default=[])
    parser.add_argument("-p", "--profile", "--local-provider")
    try:
        flags, _ = parser.parse_known_args(options)
    except argparse.ArgumentError:
        return []
    overrides = {}
    for value in flags.config:
        key, sep, raw = value.partition("=")
        if sep and key in {"model", "model_reasoning_effort", "model_provider"}:
            try:
                overrides[key] = tomllib.loads("value=" + raw)["value"]
            except tomllib.TOMLDecodeError:
                overrides[key] = raw
    if flags.profile or "model_provider" in overrides:
        return []
    model = flags.model or overrides.get("model")
    effort = overrides.get("model_reasoning_effort")
    if model and effort:
        return []
    selected, level = asyncio.run(_native_codex_selection(binary, model or "default", effort or "default"))
    result = []
    if not model:
        result.extend(["-c", "model=" + json.dumps(selected)])
    if not effort and level:
        result.extend(["-c", "model_reasoning_effort=" + json.dumps(level)])
    return result


def main() -> None:
    args = sys.argv[1:]
    binary = os.environ["CAO_WORKER_CODEX_CLI"]
    os.execv(binary, [binary, *codex_default_args(binary, args), *args])


if __name__ == "__main__":
    main()
