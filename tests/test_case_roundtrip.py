"""Anonymous, in-process MCP and HTTP round trips. No effect is started."""

import json

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from test_case_policy import office as office

from cao_control_plane.api import create_app
from cao_control_plane.case_policy import request_for
from cao_control_plane.mcp import MCPServer, _conversation_task_projection
from cao_control_plane.models import CaseStep, Delegation, EffectCheckInput, EffectGrantInput


@pytest.fixture
def local_step(office):
    o, service, _, admin = office
    route = CaseStep(
        case_id="alpha",
        revision=1,
        kind="local",
        target="sample",
        action="inspect",
        stage="check",
        source="procedure",
        argv_digest="sha256:" + "a" * 64,
        workdir_digest="sha256:" + "b" * 64,
    )
    o.record(route)
    service.grant_effect(
        admin,
        EffectGrantInput(
            principal_id=admin["id"],
            kind=route.kind,
            target_pattern=route.target,
            action_pattern=route.action,
            argv_digest=route.argv_digest,
            workdir_digest=route.workdir_digest,
            delegation=Delegation(case_id=route.case_id, source="owner", strength="allow"),
        ),
    )
    return route


def test_case_step_roundtrip(office, local_step):
    o, service, actor, _ = office
    original = o.read()["case_step"]
    saved = o.purpose(CaseStep.model_validate(original), prepare_only=True)
    listed = MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["workers"][0]
    steps = [original, saved["case_decision"]["case_step"], listed["case_decision"]["case_step"]]
    review = service.db.fetchone(
        "SELECT verdict, snapshot_json FROM instruction_reviews WHERE candidate_kind='purpose'"
    )
    decision = json.loads(review["snapshot_json"])["candidate"]["case_decision"]
    print("stored review", review["verdict"], decision["decision"])
    assert review["verdict"] == "pass" and decision["decision"] == "allow"
    assert decision["case_step"] == original
    for name, item in zip(("case", "saved", "worker"), steps, strict=True):
        print(name, json.dumps(item["content_digest"]))
    assert [CaseStep.model_validate(item) for item in steps] == [local_step] * 3
    assert steps == [local_step.model_dump(mode="json")] * 3
    assert listed["worker_purpose"]["contract"]["case_step"] == original
    with pytest.raises(ValidationError):
        CaseStep.model_validate({**original, "content_digest": None})


def test_http_effect_roundtrip(office, system, local_step):
    _, service, _, admin = office
    client = TestClient(create_app(system["settings"]), base_url="http://localhost")
    token = system["bootstrap"]["tokens"]["cao"]["token"]

    def check(body):
        return client.post(
            "/api/v1/effects:check", json=body, headers={"Authorization": "Bearer " + token}
        )

    request = request_for(admin["id"], local_step)
    full = request.model_dump(mode="json")
    omitted = {k: v for k, v in full.items() if not k.startswith("cleanup_")}
    short, standard = check(omitted), check(full)
    print(
        "omitted",
        short.status_code,
        short.json().get("decision"),
        "full",
        standard.status_code,
        standard.json().get("decision"),
    )
    if standard.status_code == 422:
        print(standard.json()["error"])
    for fields in (
        {"cleanup_generation": 1},
        {"cleanup_execution_digest": "a" * 64},
        {"cleanup_execution_digest": None},
        {"cleanup_execution_digest": "bad"},
    ):
        assert check({**omitted, **fields}).status_code == 422
    print("invalid bindings: 4 rejected, HTTP 422")
    assert EffectCheckInput.model_validate(omitted) == request
    assert EffectCheckInput.model_validate_json(request.model_dump_json()) == request
    assert short.status_code == standard.status_code == 200
    assert standard.json() == short.json() == service.check_effect(request)
    assert standard.json()["decision"] == "allow"
    assert check({**full, "target": "other"}).json()["decision"] == "practice_mismatch"
    operations = service.db.fetchone("SELECT count(*) AS n FROM effect_operations")["n"]
    print("changed target practice_mismatch, operation count", operations)
    assert operations == 0


def test_cleanup_binding():
    base = dict(principal_id="sample", kind="local", target="item", action="remove")
    binding = dict(
        cleanup_work_item_id="work",
        cleanup_generation=1,
        cleanup_preparation_id="prep",
        cleanup_target_kind="file",
        cleanup_target_fingerprint="item",
        cleanup_execution_digest="a" * 64,
    )
    valid = EffectCheckInput(**base, **binding)
    assert EffectCheckInput.model_validate_json(valid.model_dump_json()) == valid
    for key in binding:
        with pytest.raises(ValidationError):
            EffectCheckInput.model_validate(
                {**base, **{k: v for k, v in binding.items() if k != key}}
            )
    for bad in ("", None, "A" * 64, "a" * 63, "a" * 65, "g" * 64, "sha256:" + "a" * 64, " "):
        with pytest.raises(ValidationError):
            EffectCheckInput.model_validate({**base, **binding, "cleanup_execution_digest": bad})


def test_digest_projection_redaction():
    item = {
        "case_step": {
            "content_digest": "",
            "argv_digest": "",
            "workdir_digest": "",
            "source": "https://example.invalid/private",
            "runtime_session_id": "hidden",
        }
    }
    projected = _conversation_task_projection(item)["case_step"]
    assert "runtime_session_id" not in projected
    assert "example.invalid" not in projected["source"]
    assert all(projected[key] == "" for key in ("content_digest", "argv_digest", "workdir_digest"))
