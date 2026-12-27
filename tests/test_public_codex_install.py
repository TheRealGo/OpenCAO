"""Opt-in release check with a real Codex Worker and the documented local install."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from test_local_setup import _ports
from test_vendor_model_mcp_e2e import (
    LIVE_RUN_ENV,
    _create_persisted_native_cao_thread,
    _logical_control_plane_secrets,
    _require_subscription_auth,
)
from test_worker_mcp_live_e2e import _close_process, _request, _send, _structured, _tool_call

from cao_control_plane.config import Settings
from cao_control_plane.local_setup import local_dashboard_link, setup_local
from cao_control_plane.runtime import _JsonRpcDesktopSocket, codex_desktop_control_socket_path
from cao_control_plane.security import CONTROL_PLANE_SECRET_PATTERN


async def _archive_disposable_thread(thread_id: str) -> None:
    rpc = await _JsonRpcDesktopSocket.connect(
        codex_desktop_control_socket_path(), timeout=10.0
    )
    try:
        await rpc.request(
            "initialize", {"clientInfo": {"name": "cao-release-cleanup", "version": "1"}}
        )
        await rpc.send({"method": "initialized", "params": {}})
        await rpc.request("thread/archive", {"threadId": thread_id})
    finally:
        await rpc.close()


@pytest.mark.skipif(
    os.environ.get(LIVE_RUN_ENV) != "1",
    reason="real Codex subscription turns require explicit opt-in",
)
def test_fresh_install_real_codex_worker_report_review_and_dashboard(tmp_path: Path) -> None:
    """The supervisor is a deterministic MCP client; Worker inference is never mocked.

    The fixture's requester decision is authorized only for the exact no-effect
    marker below. It does not claim to test a CAO model's independent judgment.
    """
    _require_subscription_auth()
    cp_port, edge_port = _ports()
    config = tmp_path / "config.toml"
    state = tmp_path / "state"
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    setup_local(config_path=config, state_dir=state, port=cp_port, dashboard_port=edge_port)
    settings = Settings.load(config)
    native_thread = asyncio.run(_create_persisted_native_cao_thread(
        cwd=workspace,
        requester_prompt=(
            "This is a disposable installation check. Authorize one Worker to reply exactly "
            "PUBLIC_CODEX_INSTALL_OK without reading or writing files, running commands, or "
            "accessing external services. Its purpose is to establish that the installation "
            "delivers and preserves the exact response. Accept only that complete response. "
            "Do not perform the check in this turn; reply exactly READY."
        ),
    ))
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("CAO_", "CODEX_THREAD"))
    }
    environment["CODEX_THREAD_ID"] = native_thread
    captured: list[str] = []
    bridge = None
    worker_id = None
    request_id = 10

    def call(name: str, arguments: dict) -> dict:
        nonlocal request_id
        request_id += 1
        assert bridge is not None
        response = _send(bridge, _tool_call(request_id, name, arguments), captured)
        assert not response["result"].get("isError"), response
        return _structured(response)

    with (tmp_path / "launcher.log").open("w") as log:
        launcher = subprocess.Popen(
            [sys.executable, "-m", "cao_control_plane.cli", "--config", str(config), "run-local"],
            env=environment,
            cwd=workspace,
            stdout=log,
            stderr=log,
        )
        try:
            with httpx.Client(timeout=2, trust_env=False) as client:
                deadline = time.monotonic() + 30
                while True:
                    assert launcher.poll() is None, "local launcher exited"
                    try:
                        if client.get(f"http://127.0.0.1:{cp_port}/ready").status_code == 200:
                            break
                    except httpx.HTTPError:
                        pass
                    assert time.monotonic() < deadline, "local startup timed out"
                    time.sleep(0.1)
                bridge = subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "cao_control_plane.cli",
                        "--config",
                        str(config),
                        "mcp-stdio",
                    ],
                    env=environment,
                    cwd=workspace,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=log,
                    text=True,
                )
                _send(
                    bridge,
                    _request(
                        1,
                        "initialize",
                        {
                            "protocolVersion": "2026-07-28",
                            "capabilities": {},
                            "clientInfo": {"name": "cao-public-release", "version": "1"},
                        },
                    ),
                    captured,
                )
                attached = call("cao_start", {"native_thread_id": native_thread})
                assert attached["status"] in {"ready", "attached"}, attached
                assert call("cao_list_managed_workers", {})["workers"] == []
                created = call(
                    "cao_new_worker_thread",
                    {
                        "working_directory": str(workspace),
                        "runner": "codex",
                        "model": "gpt-5.6-terra",
                        "reasoning_effort": "low",
                        "idempotency_key": "public-live-new",
                    },
                )
                worker_id = created["worker_thread_id"]
                call(
                    "cao_set_worker_purpose",
                    {
                        "worker_thread_id": worker_id,
                        "purpose": "Establish that this disposable installation delivers and preserves the exact requested response.",
                        "contract": {
                            "future": {
                                "beneficiary": "A new local operator",
                                "situation": "Checking a fresh install with a disposable Codex Worker",
                                "action": "Request a fixed marker and read back the complete Worker reply.",
                                "observable_result": "The retained reply equals PUBLIC_CODEX_INSTALL_OK.",
                            },
                            "outcome": "The complete requested response is available for independent review.",
                            "scope": "One disposable no-effect installation check.",
                            "criteria": [{
                                "id": "exact_response",
                                "condition": "The entire final answer is PUBLIC_CODEX_INSTALL_OK.",
                                "evidence": "Digest-verified captured provider output.",
                            }],
                            "completion": "Independent readback matches the exact requested response.",
                            "authority": "Only return the marker; no files, commands or external services.",
                            "unmet_action": "Report the concrete failure without broadening scope.",
                        },
                        "expected_purpose_version": 0,
                        "reason": "The fixture requester authorized this installation check.",
                        "idempotency_key": "public-live-purpose",
                    },
                )
                call("cao_list_managed_workers", {})
                assigned = call(
                    "cao_instruct_worker_thread",
                    {
                        "worker_thread_id": worker_id,
                        "expected_purpose_version": 1,
                        "instruction": "Reply with exactly PUBLIC_CODEX_INSTALL_OK. Do not read or write files, run commands, or access external services.",
                        "prediction": "On this fresh install the Worker will return only PUBLIC_CODEX_INSTALL_OK and the complete response will be readable.",
                        "acceptance": ["The entire final answer is PUBLIC_CODEX_INSTALL_OK."],
                        "completion_contract": "no_artifact_expected",
                        "idempotency_key": "public-live-instruct",
                    },
                )
                work_id = assigned["task"]["work_item_id"]
                deadline = time.monotonic() + 180
                while True:
                    work = call("cao_get_work", {"work_item_id": work_id})
                    if any(
                        item["kind"] in {"completion", "worker_output"}
                        for item in work["open_boundaries"]
                    ):
                        break
                    assert not work["open_boundaries"], {
                        "state": work["state"],
                        "boundaries": work["open_boundaries"],
                    }
                    assert time.monotonic() < deadline, {
                        "state": work["state"],
                        "attempt": work["current_attempt"]["state"],
                    }
                    time.sleep(0.5)
                outputs = work["worker_outputs"]
                assert outputs, "real provider output was not captured"
                finals = []
                for output in outputs:
                    if output["capture_state"] == "empty":
                        continue
                    read = call(
                        "cao_read_worker_output",
                        {
                            "work_item_id": work_id,
                            "attempt_id": work["current_attempt"]["id"],
                            "output_id": output["id"],
                            "expected_digest": output["digest"],
                            "max_bytes": 65536,
                            "idempotency_key": f"public-live-read-{output['id']}",
                        },
                    )
                    finals.append(read["content"])
                assert any(value.strip() == "PUBLIC_CODEX_INSTALL_OK" for value in finals)
                reviewed = call(
                    "cao_review",
                    {
                        "attempt_id": work["current_attempt"]["id"],
                        "verdict": "ok",
                        "expected_purpose_version": 1,
                        "prediction_check": {
                            "verdict": "matched",
                            "outcome": "direct_success",
                            "observed": "The fresh installation retained the real Worker's complete PUBLIC_CODEX_INSTALL_OK reply, verified by digest and readback.",
                        },
                        "summary": "The complete real Worker output matches the exact fixture marker.",
                        "evidence": [{"check": "real_codex_output", "result": "pass"}],
                        "criterion_assessments": [{
                            "criterion_id": "task_1", "verdict": "met",
                            "evidence": "Complete digest-verified provider output equals PUBLIC_CODEX_INSTALL_OK.",
                        }],
                        "idempotency_key": "public-live-review",
                    },
                )
                boundary = next(
                    item
                    for item in work["open_boundaries"]
                    if item["kind"] in {"completion", "worker_output"}
                )
                turn = call(
                    "cao_acquire_reasoner_turn",
                    {
                        "work_item_id": work_id,
                        "boundary_id": boundary["id"],
                        "expected_generation": work["generation"],
                        "idempotency_key": "public-live-turn",
                    },
                )
                call(
                    "cao_dispose_boundary",
                    {
                        "boundary_id": boundary["id"],
                        "turn_id": turn["id"],
                        "lease_token": turn["lease_token"],
                        "expected_generation": work["generation"],
                        "kind": "accept",
                        "expected_purpose_version": 1,
                        "reason": "Exact fixture marker independently read and verified.",
                        "next_action": {
                            "kind": "achieved",
                            "reason": "The disposable response check is satisfied.",
                            "evidence": "Complete output matches the exact marker.",
                            "criterion_assessments": [{
                                "criterion_id": "exact_response",
                                "verdict": "met",
                                "evidence": "The digest-verified final response matches PUBLIC_CODEX_INSTALL_OK.",
                            }],
                        },
                    },
                )
                accepted = call(
                    "cao_record_requester_decision",
                    {
                        "review_id": reviewed["reviews"][-1]["id"],
                        "expected_purpose_version": 1,
                        "verdict": "accepted",
                        "summary": "Apply the fixture's preauthorized exact-marker acceptance.",
                        "evidence": [{"check": "exact_fixture_marker", "result": "pass"}],
                        "conversation_evidence_id": "public-live-fixture-acceptance",
                        "idempotency_key": "public-live-acceptance",
                    },
                )
                assert accepted["state"] == "completed", accepted
                edge = f"http://127.0.0.1:{edge_port}"
                secret = parse_qs(urlparse(local_dashboard_link(settings)).fragment)[
                    "dashboard_bootstrap"
                ][0]
                assert (
                    client.post(edge + "/dashboard/session", json={"secret": secret}).status_code
                    == 204
                )
                snapshot = client.get(edge + "/dashboard/api/snapshot")
                assert snapshot.status_code == 200
                completed = snapshot.json()["operator"]["recently_completed"]
                assert len(completed) == 1 and completed[0]["state"] == "completed"
                history = client.get(edge + "/dashboard/api/history")
                assert history.status_code == 200
                index = client.get(edge + "/dashboard/api/work-history").json()
                assert len(index["items"]) == 1
                selected = client.get(
                    edge + "/dashboard/api/work-history",
                    params={"work": index["items"][0]["history_reference"]},
                )
                assert selected.status_code == 200
                detail = selected.json()
                assert detail["work"]["latest_cao_review_decision"] == "ok"
                assert detail["work"]["requester_decision"] == "accepted"
                assert {"worker_output", "review", "requester_decision"} <= {
                    entry["kind"] for entry in detail["entries"]
                }
                assert not _logical_control_plane_secrets(settings.database_path)
                assert not CONTROL_PLANE_SECRET_PATTERN.search("".join(captured))
                print(
                    "Real Codex: attachment, New, instruction, managed output, review, acceptance and Dashboard passed."
                )
        finally:
            try:
                if worker_id and bridge and bridge.poll() is None:
                    call(
                        "cao_delete_worker_thread",
                        {"worker_thread_id": worker_id, "idempotency_key": "public-live-delete"},
                    )
                    assert call("cao_list_managed_workers", {})["workers"] == []
                if bridge and bridge.poll() is None:
                    call("cao_close_conversation", {"idempotency_key": "public-live-close"})
            finally:
                _close_process(bridge)
                _close_process(launcher)
                asyncio.run(_archive_disposable_thread(native_thread))
