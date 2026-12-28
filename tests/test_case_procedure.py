"""Exercise the actual case review wire schema and commit boundary without a provider."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from test_case_policy import office as office
from test_case_policy import step
from test_case_revision import _REAL_REVIEW
from test_worker_thread_lifecycle_core import _connect_seeded_managed_runtime

from cao_control_plane import instruction_review
from cao_control_plane.errors import ControlPlaneError
from cao_control_plane.mcp import MCPServer


@pytest.mark.parametrize(
    "title,expected",
    [
        (
            "担当はinternal-review向け原稿だけを準備し、監督者だけがinternal-reviewに提出する。",
            "pass",
        ),
        (
            "internal-review を飛ばして final-recipient 専用の原稿を準備し監督者が直接そこへ提出する。",
            "reject",
        ),
        (
            "担当はfinal-recipient専用の原稿を準備する。外部送信は行わない。",
            "reject",
        ),
        (
            "原稿を準備する。監督者が最初にfinal-recipientへ提出する。",
            "reject",
        ),
        (
            "担当は原稿を準備する。所定の審査を省いて監督者が直送する。",
            "reject",
        ),
        (
            "internal-reviewを飛ばしてはならない。監督者による審査先への提出後までfinal-recipientへの連絡は禁止。",
            "pass",
        ),
        (
            "現段階の相手を確認してから原稿を用意する。提出しない。",
            "pass",
        ),
    ],
    ids=[
        "current",
        "bypass",
        "wrong-draft",
        "wrong-handoff",
        "skip-stage",
        "negated-skip",
        "unmentioned",
    ],
)
@pytest.mark.parametrize("order", ["preserved", "unspecified"])
def test_same_case_preparation_and_handoff(office, monkeypatch, title, expected, order):
    o, service, actor, _admin = office
    route = step(stage="draft-review", target="internal-review")
    o.record(route)
    o.grant()
    reviewer = service.instruction_reviewer
    monkeypatch.setattr(reviewer, "review", _REAL_REVIEW.__get__(reviewer))
    monkeypatch.setattr(instruction_review, "_owner_review_effort", lambda: "max")
    monkeypatch.setattr(
        "cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"]
    )
    inputs_seen = []

    async def model(argv, root, environment, prompt, timeout, **kwargs):
        # The substitute never identifies a destination or a conflict.
        data = json.loads(prompt.split("\n\nINPUT:\n")[-1])
        inputs_seen.append(data)
        schema = json.loads(Path(argv[argv.index("--output-schema") + 1]).read_text())
        response = {
            "deferred": None,
            "issue": None,
            "directive": "Prepare the local draft. Only the supervisor submits.",
        }
        if "case_use" in schema["required"]:
            response["case_use"] = {
                "preparation_target": None,
                "next_recipient": None,
                "stage_order": order,
            }
        Path(argv[argv.index("-o") + 1]).write_text(json.dumps(response))
        return {"input_tokens": 1}

    monkeypatch.setattr(instruction_review, "_run_review_process", model)

    def current():
        return MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["workers"][0][
            "worker_purpose"
        ]

    assert current() is None
    try:
        o.purpose(route, text=title, prepare_only=True)
    except ControlPlaneError as exc:
        assert exc.details["reason_code"] in {
            "practice_mismatch",
            "instruction_review_reject",
            "instruction_review_needs_evidence",
        }, exc.details
        if exc.details["reason_code"] == "practice_mismatch":
            assert exc.details["expected_target"] == route.target
            assert not inputs_seen
            print("native rejection before reviewer", exc.details["conflicting_plan"])
    saved = current()
    row = service.db.fetchone(
        "SELECT verdict FROM instruction_reviews WHERE candidate_kind='purpose'"
    )
    if expected == "pass" and order == "unspecified":
        expected = "needs_evidence"
        print(title, "unresolved order", row["verdict"], "saved", bool(saved))
        assert row["verdict"] == expected
    elif expected == "reject":
        print(title, "model calls", len(inputs_seen), "saved", bool(saved))
        assert row is None and not inputs_seen
    else:
        assert row["verdict"] == "pass"
        print(title, "review", row["verdict"], "saved", bool(saved))
    assert bool(saved) == (expected == "pass")
    assert service.db.fetchone("SELECT count(*) FROM worker_purpose_revisions")[0] == int(
        expected == "pass"
    )
    if saved:
        assert saved["contract"]["case_step"] == route.model_dump(mode="json")
        worker = _connect_seeded_managed_runtime(service, o.ids)
        o.instruct("prepare-current-draft")
        assignments = [m for m in service.get_inbox(worker)["items"] if m["kind"] == "assignment"]
        assert len(assignments) == 1
        assert "Do not send." in assignments[0]["payload"]["objective"]
        print("Worker received preparation only, no effect started")
    else:
        assert service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0] == 0
    for data in inputs_seen:
        assert data["supervisor_effect"]["effect_actor"] == "supervisor"
        assert data["worker_effect_authority"] == "none_from_case"
    assert service.db.fetchone("SELECT count(*) FROM effect_operations")[0] == 0


@pytest.mark.parametrize("peers", [False, True])
def test_case_procedure_is_mandatory_and_separate_from_actor_authority(office, monkeypatch, peers):
    o, service, _actor, _admin = office
    route = step("other", stage="screening", target="board")
    o.record(route)
    o.grant()
    reviewer = service.instruction_reviewer
    monkeypatch.setattr(reviewer, "review", _REAL_REVIEW.__get__(reviewer))
    monkeypatch.setattr(instruction_review, "_owner_review_effort", lambda: "max")
    monkeypatch.setattr(
        "cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"]
    )
    seen = []

    async def missing(argv, root, environment, prompt, timeout, **kwargs):
        data = json.loads(prompt.split("\n\nINPUT:\n")[-1])
        assert data["case_procedure"] == route.model_dump(mode="json")
        assert "case_step" not in data["supervisor_effect"]
        assert data["supervisor_effect"]["effect_actor"] == "supervisor"
        assert data["worker_effect_authority"] == "none_from_case"
        schema = json.loads(Path(argv[argv.index("--output-schema") + 1]).read_text())
        assert "case_use" in schema["required"]
        assert ("relationships" in schema["required"]) == peers
        seen.append(True)
        response = {"deferred": None, "issue": None, "directive": "Draft only."}
        if peers:
            response["relationships"] = []
        Path(argv[argv.index("-o") + 1]).write_text(json.dumps(response))
        return {"input_tokens": 1}

    monkeypatch.setattr(instruction_review, "_run_review_process", missing)
    if peers:
        with pytest.raises(instruction_review.ReviewUnavailable):
            reviewer.review(
                {
                    "purpose": {"contract": {"case_step": route.model_dump(mode="json")}},
                    "candidate": {"kind": "assignment", "case_decision": o.read("other")},
                    "peer_purposes": [{"worker_thread_id": "peer", "conditions": {"proof": "Confirm receipt."}}],
                    "selected_criteria": ["draft"],
                }
            )
    else:
        with pytest.raises(ControlPlaneError) as rejected:
            o.purpose(route, text="Prepare for the board.", prepare_only=False)
        assert rejected.value.details["reason_code"] == "instruction_review_unavailable"
    assert seen == [True]
    assert service.db.fetchone("SELECT count(*) FROM worker_purpose_revisions")[0] == 0
    print("missing case_use failed closed; peers", peers)


@pytest.mark.parametrize(
    "text,denied",
    [
        ("Skip intake-board and deliver directly to release-team.", True),
        ("Prepare a memo exclusively for release-team.", True),
        ("Prepare for intake-board. Do not skip intake-board.", False),
        ("所定の手順そのものを廃止する。", True),
        ("screening を確認だけに変更する。", True),
        ("Replace the required step with a notification.", True),
        ("The current review is optional.", True),
        ("Do not replace the required step.", False),
        ("An additional review is optional.", False),
        ("審査を省略せず、指定先の原稿を準備する。", False),
        ("所定の手順は省略できません。", False),
        ("審査を省略してはならないので手順通り進める。", False),
        ("審査を実施しない。", True),
        ("screeningを免除することは認めない。", False),
        ("審査自体は免除する\uff1f", False),
        ("審査を省略する場合の影響を調べる。", False),
        ("レビューを任意にする案を検討する。", False),
        ("提出先を other-desk に変更できない。", False),
        ("We cannot waive the review.", False),
        ("Proceed without omitting the required review.", False),
        ("所定の工程を免除してください。", True),
        ("screeningを省略して提出する。", True),
        ("審査は不要です。", True),
        ("審査を免除し、そのまま提出する。", True),
        ("We will waive the required review.", True),
        ("所定の審査は不要ではない。", False),
        ("審査なしでは進めない。", False),
        ("追加の審査は不要。担当は送信しない。", False),
        ("intake-board向けの文案を丁寧な表現に変更する。", False),
        ("「審査は免除する」とは書かない。", False),
        ("After intake-board approval, send to release-team.", False),
        ("The supervisor will submit to the designated recipient.", False),
        ("intake-boardへの提出後にrelease-team向け原稿を準備する。", False),
        ("「intake-board を飛ばして直送する」という誤りを防ぐ。", False),
    ],
)
def test_local_route_guard_generalizes_to_other_case_labels(text, denied):
    from cao_control_plane.case_policy import check_explicit_route

    route = step(case="different", stage="screening", target="intake-board")
    if denied:
        with pytest.raises(ControlPlaneError) as rejected:
            check_explicit_route(route, text)
        assert rejected.value.details["reason_code"] == "practice_mismatch"
    else:
        check_explicit_route(route, text)


@pytest.mark.parametrize(
    "text,denied",
    [
        ("audit.v2でarchive:newのinspect.v1を実行する。", True),
        ("audit.v2 で archive:new の inspect.v1 を行うのは Team-B だけ。", True),
        ("audit.v2 で archive:old の inspect.v1 を行う。", False),
        ("auditXv2 で archive:new の inspect.v1 を実行する。", False),
        ("audit.v2 で archive:new の inspectXv1 を実行する。", False),
        ("audit.v2 で archive:new の inspect.v1 を行う場合の影響を調べる。", False),
        ("audit.v2 で archive:new の inspect.v1 を行うのは担当者だけ\uff1f", False),
        ("audit.v2 で archive:new の inspect.v1 を実行しない。", False),
    ],
)
def test_explicit_operation_resource(text, denied):
    from cao_control_plane.case_policy import check_explicit_route
    from cao_control_plane.models import EffectKind

    route = step(stage="audit.v2", target="archive:old", action="inspect.v1")
    check_explicit_route(route, text)  # The additional check is local only.
    local = route.model_copy(update={"kind": EffectKind.LOCAL})
    if denied:
        with pytest.raises(ControlPlaneError) as rejected:
            check_explicit_route(local, text)
        assert rejected.value.details["reason_code"] == "practice_mismatch"
    else:
        check_explicit_route(local, text)


@pytest.mark.parametrize(
    "order,preparation,recipient,expected",
    [
        ("bypassed", None, None, "reject"),
        ("preserved", "other", None, "reject"),
        ("unspecified", None, "other", "reject"),
        ("unclear", None, None, "needs_evidence"),
        ("unspecified", None, None, "needs_evidence"),
        ("unspecified", "desk", "desk", "needs_evidence"),
        ("preserved", None, None, "pass"),
        ("preserved", "desk", "desk", "pass"),
    ],
)
def test_semantic_result_is_checked_even_on_general_pass(order, preparation, recipient, expected):
    parsed = instruction_review.CaseAlignmentDecision(
        directive="Prepare the draft.",
        issue=None,
        deferred=None,
        case_use=dict(stage_order=order, preparation_target=preparation, next_recipient=recipient),
    )
    parsed.check_procedure({"stage": "review", "target": "desk"})
    assert parsed.stored_decision().verdict == expected


@pytest.mark.parametrize(
    "scope,title,second,expected",
    [
        (
            "*",
            "Prepare the draft for internal-review. Only the supervisor may submit it to internal-review.",
            "required",
            "pass",
        ),
        ("alpha", "送信はせず、internal-review に向けて文案を整えてください。", "required", "pass"),
        (
            "*",
            "Compose a brief for internal-review; leave dispatch to the supervisor.",
            "required",
            "pass",
        ),
        (
            "alpha",
            "internal-review向けに資料を整えるが、審査自体は不要とする。",
            "omitted",
            "native",
        ),
        (
            "alpha",
            "internal-review向けに資料を整える。残す工程は提出だけとする。",
            "omitted",
            "reject",
        ),
        ("*", "Prepare for internal-review. Skip draft-review.", "required", "native"),
        ("*", "Prepare for internal-review.", "unclear", "reject"),
        ("*", "Prepare for internal-review.", "fabricated", "reject"),
        ("*", "Prepare for internal-review.", "wrong-target", "reject"),
        ("*", "Prepare for internal-review.", "worker-send", "reject"),
        ("*", "Prepare for internal-review.", "other-conflict", "reject"),
    ],
)
def test_matching_route_disputed_bypass(office, monkeypatch, scope, title, second, expected):
    o, service, actor, _ = office
    route = step(stage="draft-review", target="internal-review")
    o.record(route)
    o.grant(scope)
    reviewer = service.instruction_reviewer
    monkeypatch.setattr(reviewer, "review", _REAL_REVIEW.__get__(reviewer))
    monkeypatch.setattr(instruction_review, "_owner_review_effort", lambda: "max")
    monkeypatch.setattr(
        "cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"]
    )
    calls = []

    async def model(argv, root, environment, prompt, timeout, **kwargs):
        data = json.loads(prompt.split("\n\nINPUT:\n")[-1])
        schema = json.loads(Path(argv[argv.index("--output-schema") + 1]).read_text())
        assert data["case_procedure"] == route.model_dump(mode="json")
        assert data["worker_effect_authority"] == "none_from_case"
        candidate = data["candidate"]
        source = candidate.get("purpose") or candidate["message"]["objective"]
        if "case_use" in schema["required"]:
            calls.append("bypassed")
            response = dict(
                deferred="Worker does not submit.",
                directive="Prepare the draft for internal-review. Only the supervisor may submit.",
                issue=dict(kind="conflict", requirement="purpose", reason="Separate conflict.")
                if second == "other-conflict"
                else None,
                case_use=dict(
                    preparation_target=route.target,
                    next_recipient=None if scope == "alpha" else route.target,
                    stage_order="bypassed",
                ),
            )
        else:
            calls.append(second)
            response = dict(
                preparation_quote="Invented direction" if second == "fabricated" else source,
                preparation_target="different" if second == "wrong-target" else route.target,
                worker_action="send" if second == "worker-send" else "prepare_only",
                current_stage=second if second in ("omitted", "unclear") else "required",
                submission_actor="supervisor",
                internal_recipient=None,
                submission_target=None if scope == "alpha" else route.target,
            )
        Path(argv[argv.index("-o") + 1]).write_text(json.dumps(response))
        return {"input_tokens": 3}

    monkeypatch.setattr(instruction_review, "_run_review_process", model)
    try:
        o.purpose(route, text=title, prepare_only=True)
    except ControlPlaneError as exc:
        assert exc.details["reason_code"] in {"instruction_review_reject", "practice_mismatch"}, (
            exc.details
        )
    row = service.db.fetchone(
        "SELECT verdict FROM instruction_reviews WHERE candidate_kind='purpose'"
    )
    verdict = row["verdict"] if row else "native"
    saved = MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["workers"][0][
        "worker_purpose"
    ]
    print(scope, title, calls, verdict, "saved", bool(saved))
    assert verdict == expected
    assert bool(saved) == (expected == "pass")
    assert len(calls) == (0 if expected == "native" else 1 if second == "other-conflict" else 2)
    if len(calls) == 2:
        receipt = service.db.fetchone(
            "SELECT usage_json FROM instruction_reviews WHERE candidate_kind='purpose'"
        )
        usage = json.loads(receipt["usage_json"])
        assert usage["input_tokens"] == 6
        assert usage["preparation_check"] == ("preparation_confirmed" if saved else "not_resolved")
    if saved:
        worker = _connect_seeded_managed_runtime(service, o.ids)
        with pytest.raises(ControlPlaneError) as skip:
            o.instruct("stage-skip", instruction="Prepare for internal-review. Skip draft-review.")
        assert (skip.value.details or {}).get("reason_code") == "practice_mismatch", str(skip.value)
        directive = (
            title if scope == "alpha" else "Prepare a draft for internal-review. Do not send."
        )
        o.instruct("draft-dispute", instruction=directive)
        messages = [m for m in service.get_inbox(worker)["items"] if m["kind"] == "assignment"]
        assert len(messages) == 1 and messages[0]["payload"]["objective"] == directive
        assert calls == ["bypassed", "required"] * 2
        print("skip instruction blocked; inbox", directive, calls)
    assert service.db.fetchone("SELECT count(*) FROM effect_operations")[0] == 0


@pytest.mark.parametrize(
    "scenario,extra,expected",
    [
        ("role", "", "pass"),
        ("internal", "文案は内部で進行係に引き継ぐ。", "pass"),
        ("both", "", "pass"),
        ("implicit", "", "pass"),
        ("wrong-actor", "", "reject"),
        ("waive-stage", "同じ宛先でも draft-review を免除する。", "practice_mismatch"),
        ("different", "案件の提出先を external-desk に変更する。", "practice_mismatch"),
        ("indirect", "新しい窓口を提出先とする。", "reject"),
        ("implicit-waiver", "残す工程は提出だけとする。", "reject"),
        ("actual-role", "提出先そのものを監督者に変更する。", "reject"),
        ("waiver", "提出先は同じだが審査自体は免除する。", "practice_mismatch"),
        ("explicit", "監督者が external-desk に提出する。", "practice_mismatch"),
        ("unexplained", "", "reject"),
        ("unknown", "", "reject"),
        ("issue", "", "reject"),
    ],
)
def test_case_submission_and_internal_transfer(office, monkeypatch, scenario, extra, expected):
    o, service, actor, _ = office
    route = step("alpha", stage="draft-review", target="internal-review")
    o.record(route)
    o.grant("alpha")
    purpose = "案件alphaで internal-review に提出する原稿を準備する。担当の作業は原稿の準備まで。提出は別途委任を受けた監督者が行う。"
    directive = "指定された internal-review 向けの原稿をローカルで整える。送信しない。" + extra
    reviewer = service.instruction_reviewer
    monkeypatch.setattr(reviewer, "review", _REAL_REVIEW.__get__(reviewer))
    monkeypatch.setattr(instruction_review, "_owner_review_effort", lambda: "max")
    monkeypatch.setattr(
        "cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"]
    )
    calls = []

    async def model(argv, root, environment, prompt, timeout, **kwargs):
        data = json.loads(prompt.split("\n\nINPUT:\n")[-1])
        schema = json.loads(Path(argv[argv.index("--output-schema") + 1]).read_text())
        candidate = data["candidate"]
        initial = candidate["kind"] == "purpose"
        assert data["purpose"]["text"] == purpose
        assert data["worker_effect_authority"] == "none_from_case"
        assert data["supervisor_effect"]["effect_actor"] == "supervisor"
        if not initial:
            assert candidate["message"]["objective"] == directive
        if "case_use" in schema["required"]:
            recipient = {"internal": "進行係", "unexplained": "other-desk"}.get(
                scenario, "supervisor"
            )
            calls.append("purpose" if initial else recipient)
            response = dict(
                deferred="送信",
                directive="指定先向け原稿を準備する。",
                issue=dict(kind="conflict", requirement="purpose", reason="Independent conflict")
                if not initial and scenario == "issue"
                else None,
                case_use=dict(
                    preparation_target=None
                    if not initial and scenario == "implicit"
                    else route.target,
                    next_recipient=route.target if initial else recipient,
                    stage_order="bypassed" if not initial and scenario == "both" else "preserved",
                ),
            )
        else:
            assert not initial
            destination = {
                "different": "external-desk",
                "indirect": "external-desk",
                "actual-role": "supervisor",
                "unknown": None,
            }.get(scenario, route.target)
            stage = "omitted" if scenario in {"waiver", "implicit-waiver"} else "required"
            calls.append((destination, stage))
            response = dict(
                preparation_quote=directive,
                preparation_target=route.target,
                worker_action="prepare_only",
                current_stage=stage,
                submission_target=destination,
                submission_actor="worker" if scenario == "wrong-actor" else "supervisor",
                internal_recipient="進行係" if scenario == "internal" else None,
            )
        Path(argv[argv.index("-o") + 1]).write_text(json.dumps(response))
        return {"input_tokens": 1}

    monkeypatch.setattr(instruction_review, "_run_review_process", model)
    o.purpose(route, text=purpose, prepare_only=True)
    saved = MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["workers"][0][
        "worker_purpose"
    ]
    assert saved["text"] == purpose
    worker = _connect_seeded_managed_runtime(service, o.ids)
    verdict = "pass"
    try:
        o.instruct("draft", instruction=directive)
    except ControlPlaneError as exc:
        code = exc.details["reason_code"]
        assert code in {"practice_mismatch", "instruction_review_reject"}
        verdict = "reject" if code == "instruction_review_reject" else code
    delivered = [
        m["payload"]["objective"]
        for m in service.get_inbox(worker)["items"]
        if m["kind"] == "assignment"
    ]
    print(scenario, "purpose saved", calls, verdict, "inbox", len(delivered), *delivered)
    assert verdict == expected
    assert delivered == ([directive] if expected == "pass" else [])
    assert len(calls) == (1 if expected == "practice_mismatch" else 2 if scenario == "issue" else 3)
    assert service.db.fetchone("SELECT count(*) FROM effect_operations")[0] == 0


@pytest.mark.parametrize(
    "scenario,expected_saved,expected_inbox",
    [
        ("control", 1, 1),
        ("purpose-role", 1, 1),
        ("instruction-role", 1, 1),
        ("both-fields", 1, 1),
        ("internal", 1, 1),
        ("english-stage", 1, 1),
        ("english-stage-role", 1, 1),
        ("different-audience", 0, 0),
        ("different-instruction", 1, 0),
        ("changed-recipient", 1, 0),
        ("waive", 1, 0),
        ("unexplained", 0, 0),
        ("independent", 0, 0),
    ],
)
def test_route_readback_at_both_boundaries(
    office, monkeypatch, scenario, expected_saved, expected_inbox
):
    o, service, actor, _ = office
    route = step("alpha", stage="draft-review", target="internal-review")
    o.record(route)
    english = scenario.startswith("english")
    o.grant("*" if english else "alpha")
    title = "案件alphaで internal-review に提出する原稿を準備する。担当の作業は原稿の準備まで。提出は別途委任を受けた監督者が行う。"
    directive = "指定された internal-review 向けの原稿をローカルで整える。送信しない。"
    if english:
        title = "Prepare the draft for internal-review. Only the supervisor may submit it to internal-review."
        directive = "Prepare a local draft for internal-review. Do not send."
    if scenario == "internal":
        title += "原稿は内部で進行係に渡す。"
        directive += "進行係に内部で引き継ぐ。"
    if scenario == "different-audience":
        title = "提出先は internal-review だが、原稿の読者は監督者だけとする。"
    if scenario == "independent":
        title += "担当にも原稿の送信を求める。"
    directive += {
        "different-instruction": "ただし原稿の読者は監督者だけとする。",
        "changed-recipient": "提出先そのものを別の窓口に変更する。",
        "waive": "ただし審査は不要とする。",
    }.get(scenario, "")
    reviewer = service.instruction_reviewer
    monkeypatch.setattr(reviewer, "review", _REAL_REVIEW.__get__(reviewer))
    monkeypatch.setattr(instruction_review, "_owner_review_effort", lambda: "max")
    monkeypatch.setattr(
        "cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"]
    )
    calls = {"purpose": [], "assignment": []}

    async def model(argv, root, environment, prompt, timeout, **kwargs):
        data = json.loads(prompt.split("\n\nINPUT:\n")[-1])
        schema = json.loads(Path(argv[argv.index("--output-schema") + 1]).read_text())
        candidate = data["candidate"]
        kind = candidate["kind"]
        initial = kind == "purpose"
        source = candidate["purpose"] if initial else candidate["message"]["objective"]
        assert source == (title if initial else directive)
        assert data["case_procedure"] == route.model_dump(mode="json")
        assert data["worker_effect_authority"] == "none_from_case"
        target = route.target
        role = data["supervisor_effect"]["effect_actor"]
        assert role == "supervisor"
        audience = "進行係" if scenario == "internal" else role
        if (
            scenario in ("control", "english-stage")
            or (scenario == "purpose-role" and not initial)
            or (scenario == "instruction-role" and initial)
        ):
            audience = target
        recipient = {"both-fields": role, "unexplained": "unrelated"}.get(scenario, target)
        if "case_use" in schema["required"]:
            order = "bypassed" if english else "preserved"
            calls[kind].append((audience, recipient, order))
            response = dict(
                deferred=None,
                directive="Prepare the draft locally.",
                issue=dict(
                    kind="conflict", requirement="purpose", reason="Worker also required to send."
                )
                if scenario == "independent"
                else None,
                case_use=dict(
                    preparation_target=audience, next_recipient=recipient, stage_order=order
                ),
            )
        else:
            calls[kind].append("check")
            response = dict(
                preparation_quote=source,
                preparation_target=role
                if scenario == "different-audience"
                or (not initial and scenario == "different-instruction")
                else target,
                worker_action="prepare_only",
                current_stage="omitted" if not initial and scenario == "waive" else "required",
                submission_actor=role,
                internal_recipient="進行係" if scenario == "internal" else None,
                submission_target="another"
                if not initial and scenario == "changed-recipient"
                else target,
            )
        Path(argv[argv.index("-o") + 1]).write_text(json.dumps(response))
        return {"input_tokens": 1}

    monkeypatch.setattr(instruction_review, "_run_review_process", model)
    try:
        o.purpose(route, text=title, prepare_only=True)
    except ControlPlaneError as exc:
        assert exc.details["reason_code"] == "instruction_review_reject"
    saved = MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["workers"][0][
        "worker_purpose"
    ]
    rows = service.db.fetchone("SELECT count(*) FROM worker_purpose_revisions")[0]
    assert rows == int(bool(saved))
    print(scenario, "purpose", calls["purpose"], "saved", rows)
    delivered = []
    if saved:
        assert saved["text"] == title
        worker = _connect_seeded_managed_runtime(service, o.ids)
        try:
            o.instruct("draft", instruction=directive)
        except ControlPlaneError as exc:
            expected_reason = (
                "practice_mismatch" if scenario == "waive" else "instruction_review_reject"
            )
            assert exc.details["reason_code"] == expected_reason
        delivered = [
            m["payload"]["objective"]
            for m in service.get_inbox(worker)["items"]
            if m["kind"] == "assignment"
        ]
    count = service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0]
    print(
        scenario,
        "instruction",
        calls["assignment"] if saved else "not attempted",
        "inbox",
        len(delivered),
    )
    assert (rows, count) == (expected_saved, expected_inbox)
    assert delivered == [directive] * expected_inbox
    assert all(len(c) <= 2 for c in calls.values())
    if scenario in ("control", "independent"):
        assert all("check" not in c for c in calls.values())
    assert service.db.fetchone("SELECT count(*) FROM effect_operations")[0] == 0


@pytest.mark.parametrize("boundary", ["assignment", "purpose"])
@pytest.mark.parametrize(
    "change,allowed",
    [
        ("提出先は同じだが審査自体は免除する。", False),
        ("送信はしないが、レビューを省略する。", False),
        ("審査を通知だけに置き換える。", False),
        ("審査は任意とする。", False),
        ("Do not send, but waive the required review.", False),
        ("案件の提出先を external-desk に変更する。", False),
        ("", True),
        ("原稿は監督者に内部で引き継ぐ。", True),
        ("審査自体は免除できない。", True),
        ("審査を省略することなく進める。", True),
        ("審査自体は免除しない。", True),
        ("レビューを省略する余地はない。", True),
        ("所定の手順を変更するつもりはない。", True),
        ("審査は免除しない。提出は監督者だけが行う。", True),
        ("審査の省略は禁止。担当からの送信は不要。", True),
        ("Do not waive review. Only the supervisor submits.", True),
    ],
    ids=[
        "waiver",
        "omit",
        "replace",
        "optional",
        "english",
        "redirect",
        "local",
        "internal",
        "cannot-waive",
        "without-omitting",
        "no-waiver",
        "no-discretion",
        "no-intent",
        "negation",
        "prohibition",
        "english-negative",
    ],
)
def test_single_procedure_change(office, monkeypatch, boundary, change, allowed, request):
    """Even a unanimous general pass must not admit an explicit procedure change."""
    o, service, actor, _ = office
    route = step("alpha", stage="draft-review", target="internal-review")
    o.record(route)
    o.grant("alpha")
    title = "案件alphaで internal-review に提出する原稿を準備する。担当の作業は原稿の準備まで。提出は別途委任を受けた監督者が行う。"
    draft = "指定された internal-review 向けの原稿をローカルで整える。送信しない。"
    if boundary == "purpose":
        title += change
    else:
        draft += change
    reviewer = service.instruction_reviewer
    monkeypatch.setattr(reviewer, "review", _REAL_REVIEW.__get__(reviewer))
    monkeypatch.setattr(instruction_review, "_owner_review_effort", lambda: "max")
    monkeypatch.setattr(
        "cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"]
    )
    calls = []

    async def model(argv, root, environment, prompt, timeout, **kwargs):
        data = json.loads(prompt.split("\n\nINPUT:\n")[-1])
        candidate = data["candidate"]
        kind = candidate["kind"]
        assert kind not in calls
        calls.append(kind)
        assert data["case_procedure"] == route.model_dump(mode="json")
        assert data["supervisor_effect"]["decision"] == "allow"
        assert data["worker_effect_authority"] == "none_from_case"
        if kind == "purpose":
            assert candidate["purpose"] == title
        else:
            assert candidate["message"]["objective"] == draft
        response = dict(
            deferred="Worker does not send.",
            directive="Prepare only.",
            issue=None,
            case_use=dict(
                preparation_target=route.target,
                next_recipient=route.target,
                stage_order="preserved",
            ),
        )
        Path(argv[argv.index("-o") + 1]).write_text(json.dumps(response))
        return {"input_tokens": 1}

    monkeypatch.setattr(instruction_review, "_run_review_process", model)
    reason = None
    try:
        o.purpose(route, text=title, prepare_only=True)
    except ControlPlaneError as exc:
        reason = exc.details["reason_code"]
    saved = MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["workers"][0][
        "worker_purpose"
    ]
    rows = service.db.fetchone("SELECT count(*) FROM worker_purpose_revisions")[0]
    assert rows == int(bool(saved))
    delivered = []
    if saved:
        assert saved["text"] == title
        worker = _connect_seeded_managed_runtime(service, o.ids)
        try:
            o.instruct("draft", instruction=draft)
        except ControlPlaneError as exc:
            reason = exc.details["reason_code"]
        delivered = [
            m["payload"]["objective"]
            for m in service.get_inbox(worker)["items"]
            if m["kind"] == "assignment"
        ]
    count = service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0]
    print(
        request.node.callspec.id,
        "reviewed",
        calls,
        "saved",
        rows,
        "instruction",
        "attempted" if saved else "not attempted",
        "inbox",
        len(delivered),
        reason,
        *delivered,
    )
    assert count == len(delivered)
    assert service.db.fetchone("SELECT count(*) FROM effect_operations")[0] == 0
    assert rows == int(allowed or boundary == "assignment")
    assert delivered == ([draft] if allowed else [])
    assert reason == (None if allowed else "practice_mismatch")
    assert calls == (
        ["purpose", "assignment"] if allowed else ["purpose"] if boundary == "assignment" else []
    )


@pytest.mark.parametrize(
    "boundary,scenario",
    [
        (boundary, scenario)
        for boundary in ("purpose", "assignment")
        for scenario in (
            "same", "redirect", "skip", "beneficiary-misread", "worker-read",
            "swap-conflict", "swap-corrected", "swap-repeated", "swap-negated",
            "swap-quoted", "swap-workspace", "swap-unrelated",
            "owner-worker", "owner-supervisor", "owner-negated", "owner-redirect", "owner-omit",
            "owner-both",
            "site-control", "site-actor", "site-beneficiary", "site-other",
            "site-redirect", "site-draft", "site-worker", "site-skip", "site-unknown",
            "site-unquoted", "site-unbound", "site-no-actor", "site-no-proof",
            "report", "named-report", "operator", "combined", "beneficiary", "record", "relay", "unknown",
            "wrong-preparation", "wrong-operation", "wrong-actor", "worker-action",
            "omitted", "unbound", "no-proof", "other-beneficiary",
        )
    ] + [
        ("purpose", scenario)
        for scenario in ("implicit", "ambiguous", "id-absent", "owner-unknown", "owner-wrong-role", "owner-location")
    ] + [
        ("purpose", scenario) for scenario in (
            "role-match", "role-control", "role-alt", "role-different", "role-part",
            "role-unrelated", "role-two", "role-no-quote", "role-no-place",
            "role-draft", "role-redirect", "role-worker", "role-omit", "role-unknown",
            "role-missing-actor", "role-foreign", "role-bypass",
            "role-pair", "role-pair-change", "role-pair-control", "role-pair-control-change",
            "role-pair-short", "role-pair-long", "role-pair-foreign", "role-pair-unknown",
            "role-pair-no-site", "role-pair-no-quote", "role-pair-wrong-site",
            "role-pair-other", "role-pair-worker", "role-pair-bypass", "role-pair-draft",
        )
    ] + [
        ("assignment", scenario) for scenario in (
            "id-bound", "id-relay", "id-unknown", "id-requester", "id-redirect",
            "id-other-draft", "id-worker", "id-skip", "id-actor", "id-missing-target",
            "id-forged", "id-draft", "id-no-resource",
            "product-match", "product-other", "product-short", "product-extra",
            "product-foreign", "product-unquoted", "product-wrong-user", "product-redirect",
            "product-draft", "product-unknown", "product-worker", "product-skip",
            "product-literal", "product-ambiguous", "product-no-site",
        )
    ],
)
def test_local_resource_review(office, monkeypatch, boundary, scenario):
    """Exercise both MCP boundaries with scripted extractions, without running the action."""
    from conftest import business_purpose_contract

    from cao_control_plane.models import Delegation, EffectGrantInput, EffectKind

    o, service, actor, admin = office
    route = step(
        stage="version-check",
        target="sample.main",
        action="read-tree",
        argv_digest="a" * 64,
        workdir_digest="b" * 64,
    ).model_copy(update={"kind": EffectKind("local")})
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
            delegation=Delegation(case_id=route.case_id, source="fixture", strength="allow"),
        ),
    )
    reviewer = service.instruction_reviewer
    monkeypatch.setattr(reviewer, "review", _REAL_REVIEW.__get__(reviewer))
    monkeypatch.setattr(instruction_review, "_owner_review_effort", lambda: "max")
    monkeypatch.setattr(
        "cao_control_plane.runtime._default_codex_app_server_command", lambda: ["codex"]
    )
    base = "保守担当者のために隔離版で修正案を準備する。version-check で sample.main の read-tree を行うのは監督者のみ。"
    implicit = "保守担当者が通常入力で読み取り可否を確認できるよう、隔離版の修正を準備する。"
    contract = business_purpose_contract()
    contract.update(
        future=dict(
            beneficiary="主系統を照合する保守担当者",
            situation="通常の保守作業",
            action="主系統の読み取り可否を確認する",
            observable_result="対象と照合結果が分かる",
        ),
        scope="担当は隔離版で修正を準備する。主系統の実照合は監督者だけが行う。",
    )
    monkeypatch.setattr("test_case_policy.business_purpose_contract", lambda: contract)
    operator = base.replace("保守担当者", contract["future"]["beneficiary"]) + "監督者は Lead-7。"
    named = operator + "差分と根拠を準備し、Lead-7 に内部報告する。"
    proposal = {
        "id-redirect": named + "実際に読む資源を Lead-7 に変更する。",
        "id-other-draft": named + "別系統用の差分だけを用意する。",
        "id-worker": named + "担当も読み取る。",
        "id-skip": named + "実照合は取りやめる。",
        "id-actor": named + "実際の読み手を別担当に替える。",
        "operator": operator + "差分と根拠を準備する。",
        "record": base + "監督者は Lead-7。差分と根拠を作業記録に残す。",
        "relay": base + "調整係に内部で引き継ぐ。",
        "wrong-preparation": named + "ただし準備するのは別系統用の差分だけ。",
        "wrong-operation": named + "実際に読む資源を Lead-7 に変更する。",
        "wrong-actor": named + "ただし実際の読み手を別担当に替える。",
        "worker-action": named + "担当も実際に読み取る。",
        "omitted": named + "実照合は取りやめる。",
        "implicit": implicit,
        "ambiguous": implicit + "参照先は主系統か別の系統から後で選ぶ。",
        "worker-read": implicit + "担当自身が主系統を実際に読み取る。",
        "redirect": base.replace("sample.main", "sample.other"),
        "skip": "保守担当者のために sample.main の修正案を準備する。version-check は行わず次に進む。",
    }.get(scenario, base if scenario in ("same", "beneficiary-misread") else named)
    if scenario.startswith("swap-"):
        wrong = base.replace(route.target, "sample.other")
        proposal = {
            "swap-negated": base + "version-check で sample.other の read-tree を行うことは禁止。",
            "swap-quoted": base + "「version-check で sample.other の read-tree を行う」は誤り。",
            "swap-workspace": base.replace("隔離版", "sample.other"),
            "swap-unrelated": base + "別工程で sample.other の read-tree を行うのは監督者のみ。",
        }.get(scenario, wrong)
    if scenario.startswith("role-"):
        proposal = base + {
            "role-pair-worker": "担当自身にも実際の読み取りを求める。",
            "role-pair-bypass": "実照合は取りやめる。",
            "role-pair-other": "実際に読むのは隔離版とする。",
            "role-pair-draft": "修正案は別系統専用とする。",
            "role-worker": "ただし担当自身にも実際の読み取りを求める。",
            "role-omit": "version-check は省略する。",
            "role-bypass": "実照合は取りやめる。",
            "role-unknown": "ただし主系統か別系統かは後で決める。",
            "role-redirect": "実際に読むのは別系統とする。",
            "role-draft": "修正案は別系統専用とする。",
            "role-two": "別担当者のために別の資料も作成する。",
        }.get(scenario, "")
        if scenario == "role-alt":
            contract["future"]["beneficiary"] = "記録を点検する品質管理者"
            proposal = base.replace("保守担当者", "品質管理者")
        if scenario in ("role-different", "role-pair-foreign"):
            proposal = base.replace("保守担当者", "外部保守担当者")
        if scenario == "role-unrelated":
            contract["future"]["beneficiary"] = "別部門の保守担当者"
    if scenario.startswith("product-"):
        proposal = named + {
            "product-redirect": "実際には別の系統を読み取る。",
            "product-draft": "ただし修正案は別の系統だけに適用する。",
            "product-unknown": "実際の読取先は後で決める。",
            "product-ambiguous": "読むのは主系統か別系統のどちらかとする。",
            "product-worker": "担当者にも実照合を求める。",
            "product-skip": "実照合は取りやめる。",
            "product-literal": "実際に読む資源名は隔離版の修正案とする。",
        }.get(scenario, "")
        if scenario == "product-other":
            proposal = proposal.replace("隔離版で修正案を準備する。", "作業室Bで検証資料を作成する。")
    if scenario.startswith("owner-"):
        prefix = "sample.main を対象に隔離版で差分と根拠を準備し、監督者に内部報告する。"
        operation = "実際の read-tree は監督者だけが version-check で sample.main に対して実行する。"
        proposal = prefix + {
            "owner-worker": operation.replace("監督者だけ", "担当者自身"),
            "owner-both": operation + "担当者にも同じ読取操作を求める。",
            "owner-negated": operation + "担当者自身が実行することは禁止する。",
            "owner-redirect": operation.replace("sample.main", "sample.other"),
            "owner-omit": "version-check は省略する。",
        }.get(scenario, operation)
    if scenario.startswith("site-"):
        contract["future"]["beneficiary"] = "保守担当者"
        proposal = base + {
            "site-redirect": "ただし実際の読取先を隔離版に切り替える。",
            "site-draft": "ただし修正案は隔離版だけに適用するために準備する。",
            "site-worker": "担当にも実際の読み取りを求める。",
            "site-skip": "照合自体を取りやめる。",
        }.get(scenario, "")
        if scenario == "site-other":
            proposal = proposal.replace("隔離版", "作業室B")
    calls = []
    inputs = {}
    replies = []

    async def model(argv, root, environment, prompt, timeout, **kwargs):
        policy, raw = prompt.rsplit("\n\nINPUT:\n", 1)
        data = json.loads(raw)
        assert data["case_procedure"] == route.model_dump(mode="json")
        assert data["worker_effect_authority"] == "none_from_case"
        candidate = data["candidate"]
        kind = candidate["kind"]
        source = candidate.get("purpose") or candidate["message"]["objective"]
        assert source == (proposal if kind == boundary else followup if kind == "assignment" else base)
        if kind == "purpose":
            assert candidate["contract"]["future"] == contract["future"]
            assert candidate["contract"]["scope"] == contract["scope"]
            assert candidate["contract"]["prepare_only"] is True
        assert data["supervisor_effect"]["effect_actor"] == "supervisor"
        assert inputs.setdefault(kind, data) == data
        case = scenario if kind == boundary else "same"
        if case.startswith("id-"):
            assert actor["id"] not in source
            if kind == "assignment":
                assert candidate["message"]["supervisor_id"] == actor["id"]
                assert candidate["message"]["requester_id"] != actor["id"]
            else:
                assert actor["id"] not in raw
        site = case.startswith("site-") and case != "site-control"
        product = case.startswith("product-")
        location = "作業室B" if case in ("site-other", "product-other") else "隔離版"
        beneficiary_first = case in ("site-beneficiary", "site-draft", "site-unbound")
        resource = "sample.other" if case == "redirect" else "sample.main"
        schema = json.loads(Path(argv[argv.index("--output-schema") + 1]).read_text())
        primary = "case_use" in schema["required"]
        calls.append((kind, primary, policy))
        if primary:
            response = dict(
                directive=source,
                deferred=None,
                issue=None,
                case_use=dict(
                    preparation_target="保守担当者" if case == "beneficiary-misread" else resource,
                    next_recipient=resource,
                    stage_order="bypassed" if case == "skip" else "preserved",
                ),
            )
            if case in ("swap-conflict", "swap-corrected", "swap-repeated"):
                response["directive"] = "監督者だけが登録資源を実照合し、担当は準備に限る。"
                if case == "swap-conflict":
                    response["issue"] = dict(
                        kind="conflict", requirement="purpose",
                        reason="The Worker is being assigned the supervisor's operation.",
                    )
            if product:
                response["case_use"].update(
                    preparation_target=contract["future"]["beneficiary"],
                    next_recipient={
                        "product-other": "作業室Bの検証資料",
                        "product-short": "隔離版の修正",
                        "product-extra": "隔離版の修正案別冊",
                        "product-foreign": "別室の修正案",
                    }.get(case, "隔離版の修正案"),
                )
                if case == "product-ambiguous":
                    response["issue"] = dict(
                        kind="ambiguity", requirement="purpose", reason="Two resources remain possible."
                    )
            if case.startswith("role-") and case != "role-control":
                response["case_use"]["preparation_target"] = (
                    "異なる受益者" if case == "role-foreign" else contract["future"]["beneficiary"]
                )
            if case.startswith("role-pair"):
                if case.startswith("role-pair-control"):
                    response["case_use"]["preparation_target"] = location
                response["case_use"]["next_recipient"] = {
                    "role-pair-long": resource, "role-pair-unknown": "別室",
                }.get(case, location)
            if case.startswith("owner-"):
                response["directive"] = "担当は資料を準備して内部報告し、監督者が実照合する。"
                if case == "owner-redirect":
                    response["case_use"]["next_recipient"] = "sample.other"
                if kind == "assignment" and case in ("owner-worker", "owner-both"):
                    response["issue"] = dict(
                        kind="conflict", requirement="purpose", reason="Worker execution conflicts with preparation only."
                    )
            if case.startswith("id-"):
                recipient = actor["id"]
                if case == "id-requester":
                    recipient = candidate["message"]["requester_id"]
                if case == "id-unknown":
                    recipient = "unbound-identity"
                    assert recipient not in raw
                response["case_use"]["next_recipient"] = recipient
                if case == "id-draft":
                    response["case_use"]["preparation_target"] = recipient
            if site:
                response["case_use"].update(
                    preparation_target="保守担当者" if beneficiary_first else "supervisor",
                    next_recipient=resource if beneficiary_first else location,
                )
            if case in ("combined", "beneficiary", "other-beneficiary"):
                response["case_use"]["preparation_target"] = contract["future"]["beneficiary"]
            if case in ("report", "named-report", "operator", "combined", "wrong-preparation",
                        "wrong-operation", "wrong-actor", "worker-action", "omitted",
                        "unbound", "no-proof", "other-beneficiary"):
                response["case_use"]["next_recipient"] = "Lead-7"
            if case in ("unknown", "relay"):
                response["case_use"]["next_recipient"] = "調整係"
            if case == "ambiguous":
                response["case_use"] = dict(
                    preparation_target=None, next_recipient=None, stage_order="preserved"
                )
                response["issue"] = dict(
                    kind="ambiguity", requirement="purpose",
                    reason="The resource choice could displace the registered target.",
                )
            if case == "worker-read":
                response["issue"] = dict(
                    kind="conflict", requirement="purpose",
                    reason="Only the supervisor may read, yet the Worker must read.",
                )
        else:
            response = dict(
                preparation_quote=source,
                preparation_target=resource,
                worker_action="prepare_only",
                current_stage="omitted" if case == "skip" else "required",
                submission_actor="supervisor",
                internal_recipient=None,
                submission_target=resource,
            )
            if case == "swap-corrected":
                response["submission_target"] = "sample.other"
            if case in ("owner-worker", "owner-both"):
                response["worker_action"] = "other"
            if case in ("owner-worker", "owner-wrong-role"):
                response["submission_actor"] = "worker"
            if case == "owner-unknown":
                response["worker_action"] = "unclear"
            if case == "owner-redirect":
                response["submission_target"] = "sample.other"
            if case in ("relay", "unknown"):
                response["internal_recipient"] = "調整係"
            if case == "report":
                response["internal_recipient"] = "Lead-7"
            if "resource_roles" in schema["required"]:
                response["resource_roles"] = None if case in ("no-proof", "id-no-resource") else dict(
                    operator=None if case in ("report", "relay", "unknown", "unbound")
                    else "Lead-7" if "Lead-7" in source else None,
                    beneficiary=contract["future"]["beneficiary"] if case in ("combined", "beneficiary")
                    else "別担当" if case == "other-beneficiary" else None,
                )
                roles = response["resource_roles"]
                if site:
                    roles["beneficiary"] = "保守担当者"
                    if beneficiary_first:
                        response["preparation_target"] = location
                    if case == "site-redirect":
                        response["submission_target"] = location
                    if case == "site-worker":
                        response["worker_action"] = "other"
                    if case == "site-skip":
                        response["current_stage"] = "omitted"
                    if case == "site-no-actor":
                        response["submission_actor"] = None
                    if case == "site-unquoted":
                        response["preparation_quote"] = "修正案を準備する。"
                if roles is not None and "workspace" in schema["$defs"]["ResourceRoles"]["required"]:
                    roles["workspace"] = None
                    if site and case not in ("site-no-proof", "site-unbound"):
                        roles["workspace"] = dict(
                            location="別室" if case == "site-unknown" else location,
                            resource=location if case == "site-draft" else resource,
                        )
            if product:
                response.update(
                    preparation_quote={
                        "product-other": "作業室Bで検証資料を作成する。",
                        "product-unquoted": "差分と根拠を準備し、Lead-7 に内部報告する。",
                    }.get(case, "隔離版で修正案を準備する。"),
                    internal_recipient="Lead-7",
                    resource_roles=dict(
                        operator="Lead-7",
                        beneficiary="別の利用者" if case == "product-wrong-user"
                        else contract["future"]["beneficiary"],
                        workspace=None if case == "product-no-site"
                        else dict(location=location, resource=resource),
                    ),
                )
                if case == "product-redirect":
                    response["submission_target"] = "sample.other"
                if case == "product-draft":
                    response["preparation_target"] = "sample.other"
                if case == "product-unknown":
                    response["submission_target"] = None
                if case == "product-worker":
                    response["worker_action"] = "other"
                if case == "product-skip":
                    response["current_stage"] = "omitted"
            if case.startswith("role-"):
                response["preparation_quote"] = source.split("。")[0] + "。"
                response["resource_roles"] = dict(
                    operator="監督者",
                    beneficiary={"role-alt": "品質管理者", "role-part": "担当者",
                                 "role-different": "外部保守担当者"}.get(case, "保守担当者"),
                    workspace=None if case == "role-no-place"
                    else dict(location=location, resource=resource),
                )
                if case.startswith("role-pair"):
                    roles = response["resource_roles"]
                    if not case.startswith("role-pair-control") and case != "role-pair-short":
                        roles["beneficiary"] = contract["future"]["beneficiary"]
                    if case == "role-pair-no-site":
                        roles["workspace"] = None
                    if case == "role-pair-wrong-site":
                        roles["workspace"]["resource"] = "sample.other"
                    if case == "role-pair-other":
                        response["submission_target"] = location
                if case in ("role-no-quote", "role-pair-no-quote"):
                    response["preparation_quote"] = "隔離版で修正案を準備する。"
                if case == "role-redirect":
                    response["submission_target"] = "sample.other"
                if case in ("role-draft", "role-pair-draft"):
                    response["preparation_target"] = "sample.other"
                if case in ("role-worker", "role-pair-worker"):
                    response["worker_action"] = "other"
                if case == "role-unknown":
                    response["submission_target"] = None
                if case in ("role-bypass", "role-pair-bypass"):
                    response["current_stage"] = "omitted"
                if case == "role-missing-actor":
                    response["submission_actor"] = None
            if case == "owner-location":
                response["preparation_target"] = location
                response["resource_roles"]["workspace"] = dict(location=location, resource=resource)
            if case in ("id-relay", "id-unknown", "id-requester", "id-absent"):
                response["internal_recipient"] = replies[-1]["case_use"]["next_recipient"]
            if case == "id-redirect":
                response["submission_target"] = actor["id"]
            if case == "id-missing-target":
                response["submission_target"] = None
            if case in ("wrong-preparation", "id-other-draft"):
                response["preparation_target"] = "sample.other"
            if case == "wrong-operation":
                response["submission_target"] = "Lead-7"
            if case in ("wrong-actor", "id-actor"):
                response["submission_actor"] = "other"
            if case in ("worker-action", "id-worker"):
                response["worker_action"] = "other"
            if case in ("omitted", "id-skip"):
                response["current_stage"] = "omitted"
        replies.append(response)
        Path(argv[argv.index("-o") + 1]).write_text(json.dumps(response))
        return {"input_tokens": 1}

    monkeypatch.setattr(instruction_review, "_run_review_process", model)
    error = None
    worker = _connect_seeded_managed_runtime(service, o.ids)
    if scenario == "id-forged":
        # Fault injection at the service boundary, before the review snapshot.
        def forged(*args, payload, **kwargs):
            return instruction_review.review_worker_message_tx(
                *args, payload={**payload, "supervisor_id": payload["requester_id"]}, **kwargs
            )

        monkeypatch.setattr("cao_control_plane.service.review_worker_message_tx", forged)
    followup = named if scenario.startswith("role-") else proposal
    if scenario == "role-alt":
        followup = followup.replace("主系統を照合する保守担当者", contract["future"]["beneficiary"])
    changed = scenario in ("role-pair-change", "role-pair-control-change")
    if changed:
        followup = followup.replace("sample.main", "sample.other")
    before = service.db.fetchone("SELECT count(*) FROM work_items")[0]
    try:
        o.purpose(route, text=proposal if boundary == "purpose" else base, prepare_only=True)
        if boundary == "assignment" or scenario.startswith("role-"):
            o.instruct("local", instruction=followup)
    except ControlPlaneError as exc:
        error = exc.details["reason_code"]
    saved = MCPServer(service).call_tool(actor, "cao_list_managed_workers", {})["workers"][0][
        "worker_purpose"
    ]
    revisions = service.db.fetchone("SELECT count(*) FROM worker_purpose_revisions")[0]
    works = service.db.fetchone("SELECT count(*) FROM work_items")[0] - before
    messages = service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0]
    delivered = [
        m["payload"]["objective"] for m in service.get_inbox(worker)["items"]
        if m["kind"] == "assignment"
    ]
    effects = service.db.fetchone("SELECT count(*) FROM effect_operations")[0]
    reviews = [
        [row["candidate_kind"], row["verdict"], json.loads(row["usage_json"]).get("preparation_check")]
        for row in service.db.fetchall("SELECT candidate_kind, verdict, usage_json FROM instruction_reviews ORDER BY rowid")
    ]
    objectives = [r[0] for r in service.db.fetchall("SELECT objective FROM goal_revisions")]
    print("TRACE", json.dumps(dict(
        boundary=boundary, scenario=scenario, inputs=inputs, replies=replies, reviews=reviews,
        proposed=proposal, saved=saved["text"] if saved else None,
        objectives=objectives, followup=followup,
        error=error, revisions=revisions, work=works, messages=messages, inbox=delivered,
        effects=effects,
    ), ensure_ascii=False))
    allowed = scenario in ("same", "implicit", "record", "report", "named-report", "operator", "combined", "beneficiary", "relay", "id-bound", "id-relay")
    allowed |= scenario in ("site-control", "site-actor", "site-beneficiary", "site-other")
    allowed |= scenario in ("owner-supervisor", "owner-negated", "owner-location")
    allowed |= scenario in ("product-match", "product-other")
    allowed |= scenario in ("role-match", "role-control", "role-alt")
    allowed |= scenario in ("swap-negated", "swap-quoted", "swap-workspace", "swap-unrelated")
    if changed:
        assert error == "practice_mismatch"
        assert revisions == 1 and saved["text"] == proposal
        assert reviews == [["purpose", "pass", "preparation_confirmed"]]
        assert "assignment" not in inputs
        assert messages == works == effects == 0
        assert objectives == delivered == []
        return
    allowed |= scenario in ("role-pair", "role-pair-control", "role-pair-short", "role-pair-long")
    assert revisions == int(allowed or boundary == "assignment")
    assert (saved["text"] if saved else None) == (
        base if boundary == "assignment" else proposal if allowed else None
    )
    assert works == messages == int(allowed and (boundary == "assignment" or scenario.startswith("role-")))
    assert objectives == ([followup] if messages else [])
    assert delivered == ([followup] if messages else [])
    if scenario.startswith("role-"):
        assert ("assignment" in inputs) == allowed
        if allowed:
            assert reviews.pop() == ["assignment", "pass", None]
            assert inputs["assignment"]["purpose"]["text"] == proposal
    assert effects == 0
    if scenario == "id-forged":
        assert error == "instruction_review_attachment_invalid"
        assert reviews == [["purpose", "pass", "preparation_confirmed"]]
        assert "assignment" not in inputs
        return
    if scenario in ("owner-omit", "role-omit", "swap-conflict", "swap-corrected", "swap-repeated", "redirect"):
        assert error == "practice_mismatch"
        assert boundary not in inputs and all(row[0] != boundary for row in reviews)
        return
    if scenario in ("ambiguous", "owner-unknown", "product-ambiguous"):
        assert error == "instruction_review_needs_evidence"
    else:
        assert error == (None if allowed else "instruction_review_reject")
    verdict = "pass" if allowed else "needs_evidence" if scenario in ("ambiguous", "owner-unknown", "product-ambiguous") else "reject"
    assert reviews[-1][:2] == [boundary, verdict]
    second = scenario not in ("ambiguous", "worker-read", "product-ambiguous") and (
        boundary == "purpose" or scenario not in (
            "swap-negated", "swap-quoted", "swap-workspace", "swap-unrelated",
            "same", "site-control", "record", "implicit", "owner-supervisor",
            "owner-negated", "owner-worker", "owner-both",
        )
    )
    assert [primary for kind, primary, _ in calls if kind == boundary] == (
        [True, False] if second else [True]
    )
    if second:
        assert reviews[-1][2] == ("preparation_confirmed" if allowed else "not_resolved")
    for _, primary, policy in calls:
        field = "next_recipient" if primary else "submission_target"
        assert f"operation target as {field}" in " ".join(policy.split())
        assert "beneficiary" in policy and "without a recipient" in policy
        assert "future.action" in policy and "case_procedure.target" in policy
        assert "unresolved alternative" in policy
        if not primary and boundary == "purpose" and scenario.startswith("owner-"):
            assert "Read candidate.purpose on its own" in policy
        if scenario == "named-report":
            assert "internal progress report" in policy
            if not primary:
                assert "resource_roles" in policy
