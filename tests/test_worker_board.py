"""Isolated Worker-level completion and ordinary owner notification."""

import hashlib
import json

from test_purpose_continuation import _checkpoint, _pending

from cao_control_plane.card_requests import CardRequest, submit
from cao_control_plane.dashboard import DashboardReadModel
from cao_control_plane.dashboard_edge import _edge_snapshot
from cao_control_plane.models import PurposeNextActionInput, WorkerThreadLifecycleInput


def achieved(system, tmp_path, suffix="board"):
    service, actor, thread, work, _, _ = _checkpoint(system, tmp_path, finite=True, suffix=suffix)
    record_achievement(service, actor, work, suffix)
    path = service.settings.state_dir / "maintenance/hourly/state.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            dict(
                current_cao_thread_id="managed-command-admission-" + suffix,
                requester_thread_id="other",
                project_digest=hashlib.sha256(suffix.encode()).hexdigest(),
            )
        )
    )
    return service, actor, thread, work


def test_completed_finish(system, tmp_path):
    service, actor, thread, _ = achieved(system, tmp_path)
    model = DashboardReadModel(service)

    def read():
        return _edge_snapshot(model.snapshot())["operator"]

    op = read()
    (item,) = [w for w in op["ready"] if w.get("completed_source")]
    ref = item["completed_source"]
    history = model.work_history(work=ref)
    request = CardRequest(
        action="finish", cards=[item["card_ref"]], completion_ref=item["completion_ref"]
    )
    assert submit(service, actor["id"], request)
    assert not submit(service, actor["id"], request)
    assert read()["ready"][0]["request_status"] == "pending"
    service.finish_worker_thread(
        actor, WorkerThreadLifecycleInput(worker_thread_id=thread, idempotency_key="board-archive")
    )
    assert not read()["ready"]
    assert model.work_history(work=ref)["work"]["work_title"] == history["work"]["work_title"]


def test_unbounded(system, tmp_path):
    for i in range(21):
        service, *_ = achieved(system, tmp_path, suffix=f"person{i}")
    op = _edge_snapshot(DashboardReadModel(service).snapshot())["operator"]
    done = [w for w in op["ready"] if w.get("completed_source")]
    assert len(done) == len({w["completed_source"] for w in done}) == 21
    assert len(op["recently_completed"]) == 20


def test_other_work(system, tmp_path):
    from test_dashboard_reading import _assign

    service, actor, thread, work = achieved(system, tmp_path)

    def read():
        return _edge_snapshot(DashboardReadModel(service).snapshot())["operator"]

    (item,) = read()["ready"]
    request = CardRequest(
        action="finish", cards=[item["card_ref"]], completion_ref=item["completion_ref"]
    )
    # Simulate an older outstanding assignment tied to this same live epoch.
    other = _assign(system)["id"]
    service.db.execute(
        """UPDATE work_items SET assigned_worker_id=?, created_at=?,
        managed_worker_thread_id=?,managed_worker_thread_generation=1,supervisor_attachment_id=?
        WHERE id=?""",
        (
            work["assigned_worker_id"],
            "2000-01-01T00:00:00Z",
            thread,
            actor["_cao_attachment_id"],
            other,
        ),
    )
    for state in (
        "active",
        "suspended",
        "waiting_review",
        "waiting_supervisor",
        "waiting_user",
        "failed",
    ):
        service.db.execute("UPDATE work_items SET state=? WHERE id=?", (state, other))
        op = read()
        people = [
            (key, w)
            for key in (
                "ready",
                "working",
                "user_confirmation",
                "cao_processing",
                "stopped_or_failed",
            )
            for w in op[key]
            if w.get("display_ref") == item["display_ref"]
        ]
        ((category, person),) = people
        assert category != "ready" and not person.get("completed_source")
        assert person["card_ref"] == item["card_ref"]  # latest Work alone would still match
        if state == "waiting_user":
            assert category == "user_confirmation"
        assert not submit(service, actor["id"], request)


def test_unknown_delivery(system, tmp_path):
    service, _, _, work = achieved(system, tmp_path)
    service.db.execute(
        "UPDATE message_deliveries SET state='dispatched' WHERE message_id IN (SELECT id FROM messages WHERE work_item_id=?)",
        (work["id"],),
    )
    op = _edge_snapshot(DashboardReadModel(service).snapshot())["operator"]
    assert (
        not op["ready"]
        and op["stopped_or_failed"][0]["attention_reason"] == "system-reconciliation"
    )


def test_reassignment(system, tmp_path):
    from conftest import business_purpose_contract

    from cao_control_plane.models import InstructWorkerThreadInput, SetWorkerPurposeInput

    service, actor, thread, _ = achieved(system, tmp_path)

    def read():
        return _edge_snapshot(DashboardReadModel(service).snapshot())["operator"]

    (item,) = read()["ready"]
    request = CardRequest(
        action="finish", cards=[item["card_ref"]], completion_ref=item["completion_ref"]
    )
    service.set_worker_purpose(
        actor,
        SetWorkerPurposeInput(
            worker_thread_id=thread,
            purpose="Investigate a new distinct responsibility.",
            contract=business_purpose_contract(),
            expected_purpose_version=2,
            reason="The requester explicitly assigned a different responsibility.",
            idempotency_key="changed",
        ),
    )
    assert not read()["ready"][0].get("completed_source")
    service.instruct_worker_thread(
        actor,
        InstructWorkerThreadInput(
            prediction="Check a separate outcome after the first task.",
            worker_thread_id=thread,
            expected_purpose_version=3,
            instruction="Verify another separate task for this worker.",
            completion_contract="no_artifact_expected",
            idempotency_key="second",
        ),
    )
    assert not read()["ready"]
    assert not submit(service, actor["id"], request)


def test_owner_board(system, tmp_path, monkeypatch):
    import subprocess
    from dataclasses import replace
    from pathlib import Path
    from types import SimpleNamespace

    import httpx
    from fastapi.testclient import TestClient
    from test_dashboard_edge import _settings
    from test_dashboard_read_model import _dashboard_app

    from cao_control_plane import cloudflare_access, dashboard_credentials
    from cao_control_plane.dashboard_edge import create_dashboard_edge

    service, actor, thread, _ = achieved(system, tmp_path)
    settings = system["settings"]
    system["settings"] = replace(
        settings, dashboard_credentials_file=settings.state_dir / "fixture.json"
    )
    app, token = _dashboard_app(system)

    class Validator:
        async def authorized(self, assertion):
            return assertion == "fixture"

    access = cloudflare_access.CloudflareAccessSettings(
        "cao-team.cloudflareaccess.com", "a" * 64, "owner@example.test"
    )
    monkeypatch.setattr(
        dashboard_credentials,
        "load_dashboard_credentials",
        lambda path: SimpleNamespace(cloudflare_access=access),
    )
    monkeypatch.setattr(
        cloudflare_access, "CloudflareAccessJWTValidator", lambda settings: Validator()
    )
    origin = "https://cao.example.test"
    edge = create_dashboard_edge(
        _settings(
            [],
            public_origin=origin,
            dashboard_bearer=token,
            cloudflare_access=access,
            cloudflare_access_validator=Validator(),
            transport=httpx.ASGITransport(app=app),
        )
    )
    headers = {"origin": origin, "cf-access-jwt-assertion": "fixture"}
    with TestClient(edge, base_url=origin) as client:
        url = "/dashboard/api/requests"
        assert client.post(url, json={}).status_code == 403
        assert (
            client.post(
                url, json={}, headers={**headers, "origin": "https://other.test"}
            ).status_code
            == 403
        )

        def read():
            return client.get("/dashboard/api/snapshot", headers=headers).json()

        snap = read()
        (item,) = snap["operator"]["ready"]
        history_url = "/dashboard/api/work-history?work=" + item["completed_source"]
        history = client.get(history_url, headers=headers).json()
        assert history["work"]["work_title"]
        tests = Path(__file__).parent
        with subprocess.Popen(
            [
                "node",
                str(tests / "dashboard_sync.mjs"),
                str(tests.parent / "src/cao_control_plane/static/dashboard.js"),
                "--sequence",
                "person",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        ) as proc:
            try:
                assert json.loads(proc.stdout.readline()) == {"read": True}
                print(json.dumps(snap), file=proc.stdin, flush=True)
                data = json.loads(proc.stdout.readline())["request"]
                assert data == dict(
                    action="finish",
                    cards=[item["card_ref"]],
                    completion_ref=item["completion_ref"],
                    comment="",
                )
                assert client.post(url, json=data).status_code == 403
                assert (
                    client.post(
                        url, json={**data, "completion_ref": "0" * 64}, headers=headers
                    ).status_code
                    == 409
                )
                assert client.post(url, json=data, headers=headers).status_code == 202
                assert client.post(url, json=data, headers=headers).status_code == 409
                (msg,) = [
                    m["payload"]
                    for m in service.get_inbox(actor)["items"]
                    if m["payload"].get("action") == "dashboard_request"
                ]
                assert msg["worker_thread_id"] == thread and msg["request"] == "finish"
                assert "残務" in msg["handling"]
                pending = read()
                assert (
                    pending["operator"]["ready"][0]["completed_source"] == item["completed_source"]
                )
                assert pending["operator"]["ready"][0]["request_status"] == "pending"
                print(json.dumps(pending), file=proc.stdin, flush=True)
                assert proc.wait(timeout=15) == 0
            finally:
                if proc.poll() is None:
                    proc.kill()
        service.finish_worker_thread(
            actor, WorkerThreadLifecycleInput(worker_thread_id=thread, idempotency_key="archive")
        )
        after = read()["operator"]
        assert not any(
            after[k]
            for k in (
                "ready",
                "working",
                "stopped_or_failed",
                "user_confirmation",
                "cao_processing",
            )
        )
        assert (
            client.get(history_url, headers=headers).json()["work"]["work_title"]
            == history["work"]["work_title"]
        )


def test_reviewed_checkpoint_is_not_purpose_achievement(system, tmp_path):
    service, _, _, work, _, _ = _checkpoint(system, tmp_path, finite=True, suffix="undecided")
    assert _pending(service, work)
    op = _edge_snapshot(DashboardReadModel(service).snapshot())["operator"]
    assert op["recently_completed"] and not op["ready"]
    assert op["cao_processing"][0]["purpose_supervision_state"] == "pending"


def test_uncertain_effect_fences_prior_confirmation(system, tmp_path):
    service, actor, _, work = achieved(system, tmp_path)
    model = DashboardReadModel(service)
    (item,) = _edge_snapshot(model.snapshot())["operator"]["ready"]
    request = CardRequest(
        action="finish", cards=[item["card_ref"]], completion_ref=item["completion_ref"]
    )
    service.db.execute(
        """INSERT INTO effect_operations
           (id,principal_id,kind,target,action,status,created_at,updated_at)
           VALUES ('fixture',?,'local','fixture','anonymous','unknown',?,?)""",
        (work["assigned_worker_id"], work["created_at"], work["created_at"]),
    )
    op = _edge_snapshot(model.snapshot())["operator"]
    assert (
        not op["ready"]
        and op["stopped_or_failed"][0]["attention_reason"] == "system-reconciliation"
    )
    assert not submit(service, actor["id"], request)


def record_achievement(service, actor, work, suffix):
    continuation = _pending(service, work)
    purpose = service.get_work(work["id"])["worker_purpose"]
    service.record_purpose_next_action(
        actor,
        PurposeNextActionInput(
            continuation_id=continuation["id"],
            expected_generation=1,
            expected_purpose_version=2,
            kind="achieved",
            reason="The entrusted outcome is verified.",
            evidence="All fixed conditions have direct verification.",
            idempotency_key="achieved-" + suffix,
            criterion_assessments=[
                {
                    "criterion_id": item["id"],
                    "evidence": "Direct verified result for this condition.",
                }
                for item in purpose["contract"]["criteria"]
            ],
        ),
    )


def test_handed_over_wait_outlives_achievement(system, tmp_path):
    from test_purpose_continuation import (
        _accept_successor,
        _same_project_conversation,
        _scheduled_observation,
    )

    from cao_control_plane import purpose_continuation
    from cao_control_plane.models import CloseCAOConversationInput, InstructWorkerThreadInput

    actors = []
    service, first, worker, _, _, wait = _scheduled_observation(
        system, tmp_path, finite=True, worker_out=actors
    )
    second = _same_project_conversation(service, first)
    service.close_cao_conversation(
        first, CloseCAOConversationInput(idempotency_key="schedule-close")
    )
    purpose_continuation.handoff_observations(
        service, system["cao"], first["_cao_attachment_id"], second["_cao_attachment_id"]
    )
    assigned = service.instruct_worker_thread(
        second,
        InstructWorkerThreadInput(
            prediction="An independent verification result will be available.",
            worker_thread_id=worker,
            expected_purpose_version=2,
            instruction="Verify a separate outcome before the scheduled observation.",
            completion_contract="no_artifact_expected",
            idempotency_key="another",
        ),
    )
    other = _accept_successor(service, second, actors[0], assigned, purpose_version=2)
    record_achievement(service, second, other, "another")
    op = _edge_snapshot(DashboardReadModel(service).snapshot())["operator"]
    (person,) = op["ready"]
    assert person["purpose_supervision_state"] == "achieved"
    assert person["purpose_resume_at"] == wait.resume_at
    assert not person.get("completed_source") and not person.get("completion_ref")


def test_input_goes_to_confirmation(system, tmp_path):
    service, actor, _, work, _, _ = _checkpoint(system, tmp_path)
    service.record_purpose_next_action(
        actor,
        PurposeNextActionInput(
            continuation_id=_pending(service, work)["id"],
            expected_generation=1,
            expected_purpose_version=1,
            kind="wait_user",
            requester_input_kind="budget",
            resume_condition="Provide the exact approved budget.",
            reason="Verification needs a resource beyond the existing budget.",
            evidence="The supplied budget is exhausted.",
            idempotency_key="input",
        ),
    )
    op = _edge_snapshot(DashboardReadModel(service).snapshot())["operator"]
    assert (
        not op["ready"] and op["user_confirmation"][0]["attention_reason"] == "user-action-required"
    )
