import os
import subprocess
from pathlib import Path

import pytest
from pydantic import ValidationError

from cao_control_plane.config import Settings
from cao_control_plane.dashboard import _model_label
from cao_control_plane.dashboard_edge import _model_label as edge_model_label
from cao_control_plane.models import NewWorkerThreadInput
from cao_control_plane.projection import _operator_model
from cao_control_plane.service import ControlPlane
from cao_control_plane.worker_model_cli import codex_default_args, worker_cli_environment


@pytest.mark.parametrize("runner", ["claude", "codex"])
def test_managed_worker_uses_native_defaults_unless_explicit(runner):
    service = ControlPlane.__new__(ControlPlane)
    service.settings = Settings()
    for model, effort in ((None, None), ("default", "default")):
        _, selected_model, selected_effort = service._resolve_new_worker_profile(
            runner=runner, model=model, reasoning_effort=effort,
        )
        assert (selected_model, selected_effort) == ("default", "default")
    for model, effort, expected in (
        ("provider-next", None, ("provider-next", "default")),
        (None, "high", ("default", "high")),
    ):
        assert service._resolve_new_worker_profile(
            runner=runner, model=model, reasoning_effort=effort,
        )[1:] == expected


def test_unqualified_nested_claude_uses_default_on_start_and_resume(tmp_path):
    binary = tmp_path / "claude"
    binary.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
    binary.chmod(0o755)
    outside = {**os.environ, "PATH": str(tmp_path), "CLAUDE_CODE_EFFORT_LEVEL": "xhigh"}
    env = worker_cli_environment(outside.copy())
    for args in (["-p", "prompt"], ["-p", "--resume", "chat"], ["--model", "sonnet", "--effort", "high"]):
        actual = subprocess.check_output(["claude", *args], env=env, cwd=tmp_path, text=True)
        assert actual.splitlines() == ["--model", "default", *args]
    assert "CLAUDE_CODE_EFFORT_LEVEL" not in env
    assert outside["CLAUDE_CODE_EFFORT_LEVEL"] == "xhigh"
    assert subprocess.check_output(["claude", "-p"], env=outside, text=True).splitlines() == ["-p"]


def test_nested_codex_uses_catalog_and_preserves_explicit_options(monkeypatch):
    async def catalog(binary, model, effort):
        return ("runner-current" if model == "default" else model, "low" if effort == "default" else effort)

    monkeypatch.setattr("cao_control_plane.worker_model_cli._native_codex_selection", catalog)
    defaults = ['-c', 'model="runner-current"', '-c', 'model_reasoning_effort="low"']
    for args in (["exec", "prompt"], ["exec", "resume", "thread"], ["resume", "thread"]):
        assert codex_default_args("codex", args) == defaults
    assert codex_default_args("codex", ["-m", "other", "exec"]) == defaults[2:]
    assert codex_default_args("codex", ["-c", 'model_reasoning_effort="high"', "exec"]) == defaults[:2]
    for args in (["exec", "-m", "other", "-c", 'model_reasoning_effort="high"'], ["--version"], ["app-server"]):
        assert codex_default_args("codex", args) == []


@pytest.mark.parametrize("legacy", [False, True])
def test_configured_models_supply_a_default_not_an_allowlist(
    tmp_path: Path, legacy: bool
) -> None:
    config = tmp_path / "config.toml"
    model_setting = (
        'models = ["existing-default", "another-old-model"]'
        if legacy
        else 'default_model = "existing-default"'
    )
    config.write_text(
        '[runtime.managed_worker_profiles.codex]\n'
        'adapter = "codex-app-server"\n'
        f'{model_setting}\n'
        'reasoning_efforts = ["medium", "xhigh"]\n'
    )
    service = ControlPlane.__new__(ControlPlane)
    service.settings = Settings.load(config)
    _, model, effort = service._resolve_new_worker_profile(
        runner="codex", model="provider-next-release", reasoning_effort="xhigh"
    )
    assert (model, effort) == ("provider-next-release", "xhigh")
    _, model, effort = service._resolve_new_worker_profile(
        runner="codex", model=None, reasoning_effort=None
    )
    assert (model, effort) == ("existing-default", "medium")


@pytest.mark.parametrize(
    "model", ["opus[1m]", "organization/model:release", "provider.model@release"]
)
def test_provider_selectors_survive_request_and_public_projection(model: str) -> None:
    request = NewWorkerThreadInput(
        working_directory="/workspace", model=model, idempotency_key="selector"
    )
    assert request.model == model
    assert _operator_model(model) == model
    assert _model_label(model) == model
    assert edge_model_label(model) == model


@pytest.mark.parametrize(
    "model",
    [
        "", "--model=other", "/private/model", "../model", "model\nother",
        "https://host/model", "C:/private/model", "namespace/../model",
        "cao.rtc_fixture.synthetic-credential", "sk-" + "x" * 24,
    ],
)
def test_model_transport_rejects_options_paths_and_control_text(model: str) -> None:
    with pytest.raises(ValidationError):
        NewWorkerThreadInput(
            working_directory="/workspace", model=model, idempotency_key="invalid-selector"
        )
    assert _operator_model(model) is None
    assert _model_label(model) is None
    assert edge_model_label(model) is None
