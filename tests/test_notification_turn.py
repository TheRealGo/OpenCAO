"""Scripted supervisor choices, actual MCP calls and durable deliveries."""
import pytest
from test_managed_worker_command_admission import _attached, _enroll_current_runtime, _new_thread
from test_purpose_continuation import _handle
from test_submission_review import _claim

from cao_control_plane.errors import ConflictError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import InstructWorkerThreadInput


@pytest.mark.parametrize("early", [True, False])
def test_verification_yields_to_an_independent_report(system, tmp_path, early):
    service = system["service"]
    actor = _attached(service, suffix="turn")
    server = MCPServer(service)

    def call(tool, **args):
        return server.call_tool(actor, "cao_" + tool, args)

    def assign(name):
        thread = _new_thread(service, actor, tmp_path, suffix=name)
        worker, _ = _enroll_current_runtime(service, thread)
        task = service.instruct_worker_thread(actor, InstructWorkerThreadInput(
            worker_thread_id=thread, expected_purpose_version=1, idempotency_key=name,
            instruction=f"Measure {name} under load.", prediction="The measurement is reproducible.",
            completion_contract="no_artifact_expected",
        ))["task"]
        return worker, service.get_work(task["work_item_id"])

    def report(pair, key, summary):
        return _claim(service, *pair, key, summary)["report_receipt"]["message_id"]

    def read(message):
        [item] = call("get_inbox", message_id=message)["items"]
        assert item["id"] == message and not item["acknowledged"]
        assert item["payload"]["submission_review"]["verdict"] == "ready"
        return item["processing_instructions"]

    def decide(pair, message, gap=False):
        work = call("get_work", work_item_id=pair[1]["id"])
        assert work["worker_purpose"] == pair[1]["worker_purpose"]
        attempt = work["current_attempt"]
        for field in ("id", "goal_version", "task_packet_digest", "goal_packet_digest"):
            assert attempt[field] == pair[1]["current_attempt"][field]
        scope = dict(work_item_id=work["id"], boundary_id=work["open_boundaries"][0]["id"],
                     expected_generation=work["generation"])
        turn = call("acquire_reasoner_turn", **scope, idempotency_key="turn-" + message)
        evidence = "Only idle data supplied." if gap else "Measured 12 ms under load."
        lesson = None
        if work["reviews"]:
            lesson = dict(primary_abstraction="Measurement conditions", cue_anchors=["load test"],
                          value="Idle evidence was mistaken for load data. Check the load before submission.")
        call("review", attempt_id=attempt["id"], expected_purpose_version=1,
             verdict="needs_work" if gap else "ok", summary=evidence, idempotency_key="review-" + message,
             prediction_check=dict(verdict="unverified" if gap else "matched",
                                   outcome="not_tested" if gap else "direct_success", observed=evidence, lesson=lesson),
             criterion_assessments=[dict(criterion_id="task_instruction", evidence=evidence,
                                         verdict="unmet" if gap else "met")])
        action = dict(kind="correct", instruction="Supply only the missing load measurement.") if gap else dict(
            kind="accept", next_action=dict(
                kind="continue", reason="Check recovery separately.", evidence=evidence,
                criterion_assessments=[dict(criterion_id="reliability", verdict="unverified", evidence=evidence)],
                next_instruction=dict(worker_thread_id=work["worker_purpose"]["worker_thread_id"],
                                      expected_purpose_version=1, instruction="Measure recovery after load.",
                                      prediction="Recovery completes.", idempotency_key="next-" + message)))
        request = dict(**scope, **action, turn_id=turn["id"], lease_token=turn["lease_token"],
                       expected_purpose_version=1, reason=evidence)
        result = call("dispose_boundary", **request)
        assert call("dispose_boundary", **request) == result
        assert result["kind"] == action["kind"]
        return _handle(server, actor, message)

    a, b = assign("alpha"), assign("beta")
    first = report(a, "idle", "Passed under load, but the only reading is 12 ms at idle.")
    if early:
        second = report(b, "beta-load", "Measured 12 ms under load.")
    instructions = read(first)
    if not early:
        second = report(b, "beta-load", "Measured 12 ms under load.")
    assert ("Another notification is pending" in instructions) == early
    assert "Yield without waiting" in instructions and second not in instructions
    assert "assignment_review" not in decide(a, first, gap=True)
    [correction] = service.get_inbox(a[0])["items"]
    assert correction["kind"] == "instruction"
    server.call_tool(a[0], "cao_ack", {"message_ids": [correction["id"]]})
    assert "without repeating long tests" in read(second)
    decide(b, second)
    pending = service.get_work(a[1]["id"])
    assert pending["state"] == "active"
    assert [r["verdict"] for r in pending["reviews"]] == ["needs_work"]
    assert service.get_work(b[1]["id"])["purpose_continuations"][0]["state"] == "assigned"

    def finish_check():
        server.call_tool(a[0], "cao_mark_handled", dict(message_id=correction["id"], evidence="Measured under load."))

    if not early:
        finish_check()
    last = report(a, "alpha-load", "Measured 12 ms under load.")
    assert "Another notification is pending" not in read(last)
    if early:
        with pytest.raises(ConflictError, match="unsettled Worker commands"):
            decide(a, last)
        finish_check()
    decide(a, last)
    final = service.get_work(a[1]["id"])
    assert sorted(r["verdict"] for r in final["reviews"]) == ["needs_work", "ok"]
    assert final["purpose_continuations"][0]["state"] == "assigned"
