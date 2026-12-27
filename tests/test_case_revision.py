"""Business case corrections through the existing review, checkpoint and effect paths."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from test_case_policy import office as office
from test_case_policy import step
from test_worker_business_purpose import _instruction, _turn
from test_worker_thread_lifecycle_core import _connect_seeded_managed_runtime

from cao_control_plane import purpose_continuation
from cao_control_plane.case_policy import request_for
from cao_control_plane.errors import AuthorizationError, ControlPlaneError
from cao_control_plane.instruction_review import CodexInstructionReviewer, ReviewOutcome
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import BoundaryDispositionInput, ReportInput, ReviewInput

_REAL_REVIEW = CodexInstructionReviewer.review


@pytest.mark.parametrize("timed", [True, False])
def test_recipient_correction_preserves_checkpoint_and_due_time(office, monkeypatch, timed):
    o, service, actor, admin = office
    a = step()
    o.record(a)
    o.grant()
    purpose = o.purpose(a)["worker_purpose"]
    ids = o.ids
    worker = _connect_seeded_managed_runtime(service, ids)
    work = _instruction(
        service,
        actor,
        ids,
        "Verify the local file checksum without sending.",
        completion_contract="no_artifact_expected",
    )
    attempt = work["current_attempt"]
    reported = service.report(
        worker,
        attempt["id"],
        ReportInput(
            kind="completion_claim",
            expected_goal_version=work["goal_version"],
            expected_generation=work["generation"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"],
            summary="The two local file checksums match.",
            idempotency_key="file-check",
        ),
    )
    service.review(
        actor,
        ReviewInput(
            prediction_check={
                "verdict": "matched",
                "outcome": "direct_success",
                "observed": "The two local checksums match.",
            },
            attempt_id=attempt["id"],
            expected_purpose_version=1,
            verdict="ok",
            summary="File check verified.",
            criterion_assessments=[
                {"criterion_id": "task_instruction", "verdict": "met", "evidence": "Local match."}
            ],
            idempotency_key="file-review",
        ),
    )
    turn = _turn(service, actor, reported)
    tomorrow = (datetime.now(UTC) + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    action = {
        "kind": "wait_until",
        "reason": "Independent daily check.",
        "evidence": "Checksums match.",
        "resume_at": tomorrow,
        "resume_condition": "Read the next daily local sample.",
        "criterion_assessments": [
            {"criterion_id": "reliability", "verdict": "met", "evidence": "File checksums match."}
        ],
    }
    if not timed:
        action.pop("resume_at")
        action.update(
            kind="wait_user",
            requester_input_kind="business_direction",
            resume_condition="Which destination should receive the draft?",
        )
    service.dispose_boundary(
        actor,
        reported["open_boundaries"][0]["id"],
        BoundaryDispositionInput(
            turn_id=turn["id"],
            lease_token=turn["lease_token"],
            expected_generation=reported["generation"],
            expected_purpose_version=1,
            kind="accept",
            reason="Verified file match.",
            next_action=action,
        ),
    )

    def read():
        row = MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["workers"][0]
        verdict = row["purpose_progress"]["criteria"]["reliability"]
        pending = service.get_work(work["id"])["purpose_continuations"][0]
        print(
            "purpose",
            row["worker_purpose"]["version"],
            verdict["verdict"],
            pending["state"],
            pending.get("resume_at"),
        )
        return verdict, pending

    original, first = read()
    assert original["verdict"] == "met"
    if timed:
        assert first["resume_at"] == tomorrow
    for revision in (2, 3):
        corrected = step(revision=revision, target=f"revised-{revision}")
        o.record(corrected)
        with pytest.raises(AuthorizationError):
            o.start(a)
        revised = o.purpose(corrected, version=revision - 1)["worker_purpose"]
        assert revised["contract"]["criteria"] == purpose["contract"]["criteria"]
        verdict, pending = read()
        assert verdict == original
        if not timed:
            assert pending["state"] == "pending"
            different = step(case="second-case", target="another")
            o.record(different)
            o.purpose(different, version=revision)
            assert read()[0]["verdict"] == "unverified"
            return
        assert pending["state"] == "waiting" and pending["resume_at"] == tomorrow
        assert pending["source_review_id"] == first["source_review_id"]
        assert pending["resume_condition"] == first["resume_condition"]
        assert service.reconcile_cao_supervision_obligations() == 0
        assert service.check_effect(request_for(admin["id"], corrected))["decision"] == "allow"
        a = corrected
    monkeypatch.setattr(purpose_continuation, "utc_now", lambda: "2101-01-01T00:00:00Z")
    assert service.reconcile_cao_supervision_obligations() == 1
    print(
        "due notification once, no early wake; original evidence, review, resume condition retained"
    )
    assert service.reconcile_cao_supervision_obligations() == 0


def test_foreign_unknown_does_not_mask_stop_or_authorize_duplicate(office):
    o, service, _actor, _admin = office
    a = step(content_digest="a" * 64)
    b = step("beta", content_digest="b" * 64)
    o.record(a)
    o.record(b)
    o.grant()
    op = o.start(a)
    o.resolve(op, "unknown")
    o.grant("beta", "stop", source="beta-hold")
    stopped = o.read("beta")
    assert stopped["decision"] == "stop" and stopped["authority_source"] == "beta-hold"
    with pytest.raises(AuthorizationError):
        o.start(b)
    for case, digest in (("other", "c" * 64), ("same", "sha256:" + "a" * 64), ("absent", "")):
        route = step(case, content_digest=digest)
        o.record(route)
        if case == "other":
            assert o.read(case)["decision"] == "allow"
            o.resolve(o.start(route), "succeeded")
        else:
            assert o.read(case)["decision"] == "verify_remote"
            with pytest.raises(AuthorizationError):
                o.start(route)
    assert o.read()["decision"] == "verify_remote"
    assert service.get_effect_operation(op)["status"] == "unknown"


@pytest.mark.parametrize("prepare_only", [True, False])
def test_review_separates_supervisor_submission_from_worker_draft(
    office, monkeypatch, prepare_only
):
    o, service, actor, _admin = office
    route = step()
    o.record(route)
    o.grant()
    seen = []

    def inference(prompt, inputs, schema, **kwargs):
        candidate = inputs["candidate"]
        role = inputs.get("supervisor_effect", {}).get("effect_actor")
        print(
            "review",
            candidate["kind"],
            "effect owner",
            role,
            "worker effect",
            inputs.get("worker_effect_authority"),
        )
        assert role == "supervisor" and inputs["worker_effect_authority"] == "none_from_case"
        assert inputs["supervisor_effect"]["decision"] == "allow"
        assert "case_step" not in inputs["supervisor_effect"]
        assert inputs["case_procedure"] == route.model_dump(mode="json")
        assert "case_decision" not in candidate
        assert "case_step" not in inputs["purpose"]["contract"]
        assert "case_step" not in candidate.get("contract", {})
        assert "supervisor_effect" in prompt
        seen.append(candidate["kind"])
        submit = candidate.get("message", {}).get("objective") == "Submit the draft yourself."
        issue = (
            {
                "kind": "conflict",
                "requirement": "purpose",
                "reason": "Worker submission exceeds draft preparation.",
            }
            if submit
            else None
        )
        verdict = schema(
            case_use={"preparation_target": None, "next_recipient": None, "stage_order": "preserved"},
            deferred=None,
            issue=issue,
            directive="Submit directly." if submit else "Prepare the local draft.",
        )
        return ReviewOutcome(verdict.stored_decision(), "fixture", 1)

    reviewer = service.instruction_reviewer
    monkeypatch.setattr(reviewer, "review", _REAL_REVIEW.__get__(reviewer))
    monkeypatch.setattr(reviewer, "_run", inference)
    o.purpose(
        route,
        text="Only the supervisor submits. The Worker prepares the draft locally.",
        prepare_only=prepare_only,
    )
    worker = _connect_seeded_managed_runtime(service, o.ids)
    o.instruct("draft")
    message = next(m for m in service.get_inbox(worker)["items"] if m["kind"] == "assignment")
    assert (
        message["payload"]["worker_purpose"]["contract"].get("prepare_only", False) is prepare_only
    )
    assert "Do not send." in message["payload"]["objective"]
    principal = o.ids["principal_id"]
    worker_request = request_for(principal, route)
    assert service.check_effect(worker_request)["decision"] != "allow"
    with pytest.raises(AuthorizationError):
        service.start_effect(worker, worker_request)
    with pytest.raises(ControlPlaneError, match="Independent review"):
        o.instruct("send", instruction="Submit the draft yourself.")
    print(
        "draft in Worker inbox; Worker reservation denied; direct submission rejected; prepare_only",
        prepare_only,
    )
    assert seen == ["purpose", "assignment", "assignment"]
    assert service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0] == 1
    assert service.db.fetchone("SELECT count(*) FROM effect_operations")[0] == 0
    assert (
        MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["workers"][0][
            "case_decision"
        ]["effect_actor"]
        == "supervisor"
    )
