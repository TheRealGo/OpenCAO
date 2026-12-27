"""Anonymous application-boundary examples. No provider or remote command runs."""

from __future__ import annotations

import json

import pytest
from conftest import business_purpose_contract
from test_worker_business_purpose import _worker
from test_worker_thread_lifecycle_core import _seed_managed_thread

from cao_control_plane.case_policy import request_for
from cao_control_plane.errors import AuthorizationError, ConflictError, ControlPlaneError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import (
    CasePractice,
    CaseStep,
    Delegation,
    EffectGrantInput,
    EffectResolveInput,
)
from cao_control_plane.runtime import render_message


def step(case="alpha", revision=1, target="intake", action="submit", stage="first", **kwargs):
    return CaseStep(
        case_id=case,
        revision=revision,
        kind="external",
        target=target,
        action=action,
        stage=stage,
        source=f"procedure-{case}-{revision}",
        **kwargs,
    )


@pytest.fixture
def office(system):
    service, actor, ids = _worker(system)
    admin = system["cao"]
    server = MCPServer(service)

    class Office:
        def record(self, route, **fields):
            return service.record_case_practice(
                admin, CasePractice(attachment_id=actor["_cao_attachment_id"], step=route, **fields)
            )

        def grant(
            self,
            case="*",
            strength="allow",
            action="submit",
            source="owner",
            standing=True,
            digest="",
            **fields,
        ):
            return service.grant_effect(
                admin,
                EffectGrantInput(
                    principal_id=admin["id"],
                    kind="external",
                    target_pattern="*",
                    action_pattern=action,
                    content_digest=digest,
                    standing=standing,
                    delegation=Delegation(case_id=case, source=source, strength=strength, **fields),
                ),
            )["id"]

        def read(self, case="alpha"):
            value = server.call_tool(actor, "cao_list_managed_workers", {"case_id": case})[
                "case_decision"
            ]
            print(
                case,
                value["case_step"]["revision"],
                value["decision"],
                value["reason"],
                value.get("authority_source"),
                value.get("remaining"),
            )
            return value

        def purpose(self, route, version=0, worker=ids, text=None, prepare_only=False):
            return server.call_tool(
                actor,
                "cao_set_worker_purpose",
                {
                    "worker_thread_id": worker["thread_id"],
                    "expected_purpose_version": version,
                    "purpose": text
                    or "Keep the case delivery consistent with the current procedure.",
                    "reason": "The requester entrusted this case to the supervisor.",
                    "contract": {
                        **business_purpose_contract(),
                        "prepare_only": prepare_only,
                        "case_step": route.model_dump(mode="json"),
                    },
                    "idempotency_key": f"purpose-{route.source}-{route.target}-{version}",
                },
            )

        def instruct(self, key, version=1, worker=ids, **fields):
            return server.call_tool(
                actor,
                "cao_instruct_worker_thread",
                {
                    "worker_thread_id": worker["thread_id"],
                    "expected_purpose_version": version,
                    "instruction": "Prepare the current delivery for the designated recipient. Do not send.",
                    "prediction": "The supervisor can use the reviewed delivery.",
                    **fields,
                    "idempotency_key": key,
                },
            )

        def start(self, route):
            return service.start_effect(admin, request_for(admin["id"], route))["id"]

        def resolve(self, op, status):
            return service.resolve_effect(
                admin, op, EffectResolveInput(status=status, evidence="fixture")
            )

    instance = Office()
    instance.ids = ids
    return instance, service, actor, admin


def test_cases_through_mcp_and_reservation(office, system):
    o, service, actor, _admin = office
    a, b = step(), step("beta")
    o.record(a)
    o.record(b)
    o.grant()
    o.grant("beta", "ask", source="separate")
    assert o.read()["decision"] == "allow"
    assert o.read("beta")["decision"] == "approval_required"
    with pytest.raises(AuthorizationError):
        o.start(b)
    with pytest.raises(ConflictError):
        o.purpose(a.model_copy(update={"target": "reviewer"}))
    result = o.purpose(a)
    assert result["case_decision"]["authority_source"] == "owner"
    assert result["worker_purpose"]["version"] == 1
    with pytest.raises(ControlPlaneError) as conflict:
        o.instruct("wrong", metadata={"case_step": b.model_dump(mode="json")})
    assert conflict.value.details["reason_code"] == "practice_mismatch"
    o.instruct("first")
    payload = json.loads(
        service.db.fetchone("SELECT payload_json FROM messages WHERE kind='assignment'")[0]
    )
    assert "procedure-alpha-1" in render_message({"kind": "assignment", "payload": payload})
    o.resolve(o.start(a), "succeeded")
    review = step(revision=2, target="reviewer", action="review", stage="second")
    o.record(review)
    projection = MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["workers"][0]
    assert projection["case_decision"]["case_step"]["revision"] == 2
    assert projection["worker_purpose"]["contract"]["case_step"]["revision"] == 1
    with pytest.raises(ControlPlaneError) as stale:
        o.instruct("stale")
    assert stale.value.details["reason_code"] == "practice_mismatch"
    with pytest.raises(AuthorizationError):
        o.start(a)
    assert o.read()["reason"] == "no_matching_delegation"
    o.grant("alpha", action="review", source="review-only")
    assert o.purpose(review, 1)["worker_purpose"]["version"] == 2
    o.instruct("second", 2)
    o.resolve(o.start(review), "succeeded")
    for action in ("finalize", "deploy"):
        route = step(revision=3 if action == "finalize" else 4, action=action, stage=action)
        o.record(route)
        assert o.read()["decision"] == "approval_required"
        with pytest.raises(AuthorizationError):
            o.start(route)
    other = _seed_managed_thread(system, actor, ordinal=8102, with_purpose=False)
    different = step("beta", 2, target="team-b", content_digest="b" * 64)
    o.record(different)
    o.grant("beta", source="exact", standing=False, digest="b" * 64)
    assert o.read("beta")["authority_source"] == "exact"
    o.purpose(different, worker=other)
    o.instruct("beta", worker=other)
    o.resolve(o.start(different), "succeeded")
    assert o.read("beta")["reason"] == "consumed"
    with pytest.raises(AuthorizationError):
        o.start(different)


def test_conditional_spending_and_unresolved(office):
    o, service, _actor, _admin = office
    grant = o.grant("alpha", action="validate", require_valid=True, unit="credits", budget=10)

    def check(n, **fields):
        route = step(revision=n, action="validate", cost=6, unit="credits")
        o.record(route, assessment_source=f"evaluation-{n}", **fields)
        return route

    check(1)
    assert o.read()["decision"] == "evidence_required"
    check(2, valid=False)
    assert o.read()["reason"] == "invalid_assessment"
    check(3, valid=True, valid_until="2001-01-01T00:00:00Z")
    assert o.read()["decision"] == "evidence_required"
    route = check(4, valid=True)
    assert o.read()["remaining"] == o.read()["remaining"] == 10
    op = o.start(route)
    assert service.get_effect_grant(grant)["reserved"] == 6
    o.resolve(op, "unknown")
    assert o.read()["decision"] == "verify_remote"
    with pytest.raises(AuthorizationError):
        o.start(route)
    o.resolve(op, "succeeded")
    assert o.read()["remaining"] == 4
    with pytest.raises(AuthorizationError):
        o.start(route)
    assert service.get_effect_grant(grant)["reserved"] == 6


def test_no_implicit_grant_no_broad_fallback(office):
    o, service, _actor, admin = office
    a = step()
    o.record(a)
    assert o.read()["reason"] == "no_matching_delegation"
    legacy = request_for(admin["id"], a).model_copy(update={"case_step": None})
    o.grant()
    assert service.check_effect(legacy)["decision"] == "practice_mismatch"
    assert (
        service.check_effect(legacy.model_copy(update={"target": "elsewhere"}))["decision"]
        == "approval_required"
    )
    grant = o.grant("alpha")
    assert service.revoke_effect_grant(admin, grant)["revoked_at"]
    assert o.read()["reason"] == "revoked"
    o.grant("alpha", "deny")
    assert o.read()["decision"] == "outside_authority"
    o.grant("*", "stop")
    o.grant("alpha")
    assert o.read()["decision"] == "stop"
    o.record(step(revision=2), paused=True)
    assert o.read()["reason"] == "case_paused"
    with pytest.raises(AuthorizationError):
        o.start(step(revision=2))


def test_review_cannot_freeze_bad_assumption_or_race_a_stop(office, monkeypatch):
    from test_instruction_review import counts, outcome

    o, service, _actor, _admin = office
    route = step()
    o.record(route)
    o.grant()
    before = counts(service)

    def reject(snapshot):
        assert snapshot["candidate"]["case_decision"]["case_step"]["target"] == "intake"
        return outcome(
            "reject", reason="The purpose assumes direct delivery to the final recipient."
        )

    monkeypatch.setattr(service.instruction_reviewer, "review", reject)
    with pytest.raises(ConflictError, match="Independent"):
        o.purpose(route, text="Always deliver directly to the final recipient.")
    assert counts(service) == before
    monkeypatch.setattr(service.instruction_reviewer, "review", lambda _: outcome())
    o.purpose(route)
    previous = counts(service)

    def suspend(snapshot):
        assert snapshot["candidate"]["case_decision"]["authority_source"] == "owner"
        o.grant("*", "stop", source="owner-hold")
        return outcome()

    monkeypatch.setattr(service.instruction_reviewer, "review", suspend)
    with pytest.raises(ControlPlaneError) as blocked:
        o.instruct("pause-during-review")
    assert blocked.value.details["case_decision"]["reason"] == "stop"
    assert counts(service) == previous
    assert o.read()["decision"] == "stop"
    with pytest.raises(AuthorizationError):
        o.start(route)


def test_memory_and_foreign_project_have_no_authority(office, system):
    from test_supervision_memory import _actor, _remember, _work

    o, service, actor, _admin = office
    o.record(step())
    work = _work(system, actor, "experience")
    _remember(
        {**system, "actor": actor, "work": work},
        scope="project",
        value="The supervisor submitted this type of delivery in the past.",
    )
    assert o.read()["reason"] == "no_matching_delegation"
    with pytest.raises(AuthorizationError):
        o.start(step())
    other = _actor(system, "foreign", project="b" * 64)
    assert service.case_decision(other, "alpha")["reason"] == "unknown_case"
    with pytest.raises(AuthorizationError):
        service.record_case_practice(
            actor, CasePractice(attachment_id=actor["_cao_attachment_id"], step=step())
        )
    o.grant()
    with pytest.raises(ConflictError):
        o.record(step())
    with pytest.raises(AuthorizationError):
        o.start(step(target="unapproved"))
    with pytest.raises(AuthorizationError):
        o.start(step(stage="second"))
    with pytest.raises(AuthorizationError):
        o.start(step(case="unknown"))


def test_http_case_permissions_and_unknown_across_revision(system):
    from fastapi.testclient import TestClient
    from test_worker_thread_lifecycle_core import _attached

    from cao_control_plane.api import create_app

    actor = _attached(system)
    client = TestClient(create_app(system["settings"]), base_url="http://localhost")
    owner = system["cao"]["id"]

    def post(path, body, role="cao"):
        token = system["bootstrap"]["tokens"][role]["token"]
        return client.post(
            "/api/v1/effects" + path, json=body, headers={"Authorization": "Bearer " + token}
        )

    def policy(route):
        return CasePractice(attachment_id=actor["_cao_attachment_id"], step=route).model_dump(
            mode="json"
        )

    route = step()
    assert post("/practices", policy(route), "user").status_code == 403
    assert post("/practices", policy(route)).status_code == 200
    grant = post(
        "/grants",
        {
            "principal_id": owner,
            "kind": "external",
            "target_pattern": "*",
            "action_pattern": "*",
            "standing": True,
            "delegation": {"case_id": "alpha", "source": "owner", "strength": "allow"},
        },
    ).json()
    request = request_for(owner, route).model_dump(mode="json", exclude_defaults=True)
    assert post(":check", request).json()["decision"] == "allow"
    op = post(":start", request).json()
    assert (
        post(
            "/" + op["id"] + ":resolve", {"status": "unknown", "evidence": "no receipt"}
        ).status_code
        == 200
    )
    second = step(revision=2, target="reviewer", stage="second")
    assert post("/practices", policy(second)).status_code == 200
    request = request_for(owner, second).model_dump(mode="json", exclude_defaults=True)
    assert post(":check", request).json()["decision"] == "verify_remote"
    assert post(":start", request).status_code == 403
    assert (
        post(
            "/" + op["id"] + ":resolve", {"status": "succeeded", "evidence": "confirmed"}
        ).status_code
        == 200
    )
    assert post("/grants/" + grant["id"] + ":revoke", {}).status_code == 200
    assert post(":check", request).json()["reason"] == "revoked"


def test_common_budget_is_atomic_across_cases(office):
    from concurrent.futures import ThreadPoolExecutor

    o, service, _actor, _admin = office
    grant = o.grant(action="validate", budget=8, unit="credits")
    routes = [
        step(case=case, target=case, action="validate", cost=5, unit="credits")
        for case in ("alpha", "beta")
    ]
    for route in routes:
        o.record(route)
        assert o.read(route.case_id)["remaining"] == 8

    def start(route):
        try:
            o.start(route)
            return "started"
        except AuthorizationError as error:
            return error.details["reason"]

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(start, routes)) == ["insufficient_budget", "started"]
    assert service.get_effect_grant(grant)["reserved"] == 5


def test_local_preparation_while_requester_decides(office):
    o, service, _actor, _admin = office
    route = step()
    o.record(route)
    o.grant("alpha", "ask")
    result = o.purpose(route, prepare_only=True)
    assert result["case_decision"]["reason"] == "requester_decision"
    o.instruct("prepare")
    payload = json.loads(
        service.db.fetchone("SELECT payload_json FROM messages WHERE kind='assignment'")[0]
    )
    assert "ローカルでの準備のみ" in render_message({"kind": "assignment", "payload": payload})
    with pytest.raises(AuthorizationError):
        o.start(route)
    o.grant("alpha", "stop")
    with pytest.raises(ControlPlaneError):
        o.instruct("even-preparation-stopped")


def test_expiry_and_replacement_in_administrative_mcp(office, monkeypatch):
    from datetime import UTC, datetime, timedelta

    from cao_control_plane import case_policy

    o, service, _actor, admin = office
    server = MCPServer(service)
    route = step(content_digest="a" * 64)
    o.record(route)
    o.grant()
    expires = datetime.now(UTC) + timedelta(days=1)
    request = {
        "principal_id": admin["id"],
        "kind": "external",
        "target_pattern": "intake",
        "action_pattern": "submit",
        "content_digest": route.content_digest,
        "delegation": {"case_id": "alpha", "strength": "allow", "source": "individual"},
        "expires_at": expires.isoformat(),
    }
    server.call_tool(admin, "cao_grant_effect", request)
    fields = request_for(admin["id"], route).model_dump(mode="json", exclude_defaults=True)
    assert server.call_tool(admin, "cao_check_effect", fields)["authority_source"] == "individual"

    class Later(datetime):
        @classmethod
        def now(cls, tz=None):
            return expires.astimezone(tz)

    monkeypatch.setattr(case_policy, "datetime", Later)
    assert o.read()["reason"] == "expired"
    with pytest.raises(AuthorizationError):
        o.start(route)
    server.call_tool(admin, "cao_grant_effect", {**request, "expires_at": None})
    assert o.read()["decision"] == "allow"
    o.resolve(o.start(route), "succeeded")
    assert o.read()["reason"] == "consumed"
