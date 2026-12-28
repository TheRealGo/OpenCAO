"""Sourced business procedures and principal grants have independent lifetimes."""

from __future__ import annotations

import re
import sqlite3
from datetime import UTC, datetime
from typing import Any

from .errors import ConflictError, ValidationError
from .models import CaseEvidence, CasePractice, CaseStep, Delegation, EffectCheckInput
from .security import matches


def expired(value: str | None) -> bool:
    if value is None:
        return False
    try:
        return datetime.fromisoformat(value) <= datetime.now(UTC)
    except (TypeError, ValueError):
        return True


def attachment(db: sqlite3.Connection, identity: str) -> sqlite3.Row:
    row: sqlite3.Row | None = db.execute(
        "SELECT principal_id, project_scope_digest FROM cao_session_attachments WHERE id=? AND state='active'",
        (identity,),
    ).fetchone()
    if not row:
        raise ValidationError("A current project attachment is required")
    return row


def current(
    db: sqlite3.Connection, owner: str, case_id: str, project: str | None = None
) -> CasePractice | None:
    row = db.execute(
        "SELECT * FROM case_practices WHERE principal_id=? AND case_id=? ORDER BY revision DESC LIMIT 1",
        (owner, case_id),
    ).fetchone()
    if not row or (project is not None and project != row["project_scope"]):
        return None
    return CasePractice.model_validate_json(row["practice_json"])


def record(db: sqlite3.Connection, owner: str, practice: CasePractice) -> None:
    scope = attachment(db, practice.attachment_id)
    step = practice.step
    if scope["principal_id"] != owner:
        raise ValidationError("Case must belong to the supervising principal")
    project = scope["project_scope_digest"]
    previous = current(db, owner, step.case_id)
    if previous and not current(db, owner, step.case_id, project):
        raise ConflictError("Case identity is already in use")
    if step.revision != (previous.step.revision if previous else 0) + 1:
        raise ConflictError("Read the latest case procedure", reason_code="case_revision_conflict")
    db.execute(
        "INSERT INTO case_practices VALUES(?,?,?,?,?,?,?)",
        (
            owner,
            project,
            step.case_id,
            step.revision,
            step.target,
            step.action,
            practice.model_dump_json(),
        ),
    )


# Recognize explicit route statements without relying on the reviewer's
# extraction. Never grant permission or infer a destination from bare names.
_LABEL = r"(?<![A-Za-z0-9_.:@-])([A-Za-z0-9][A-Za-z0-9_.:@-]{0,95})"
# Require a complete directive, not a noun or verb stem inside a qualification.
_DECISION = r"(?:する|します|せよ|してください|し|とする|とします|とすること)?"
_DESTINATIONS = (
    re.compile(
        r"(?:提出先|送付先|宛先)を\s*"
        + _LABEL
        + rf"\s*(?:に|へ)(?:変更{_DECISION}|切り替え(?:る|ます|てください)?)\s*$"
    ),
    re.compile(_LABEL + r"\s*(?:専用|向け)の?\s*(?:原稿|文書|資料|案|報告|ドラフト|成果物)"),
    re.compile(_LABEL + r"\s*(?:へ|に)\s*(?:直接)?(?:提出|送付|送信|直送|納品|共有)"),
    re.compile(
        r"(?i)\b(?:submit|send|deliver|forward|route)\b[^.!?;]{0,50}?\bto\s+(?=[a-z0-9]+[-_.:@][a-z0-9])"
        + _LABEL
    ),
    re.compile(
        r"(?i)\b(?:draft|prepare|write)\b[^.!?;]{0,50}?\b(?:only|exclusively) for\s+(?=[a-z0-9]+[-_.:@][a-z0-9])"
        + _LABEL
    ),
)
_NON_CURRENT = re.compile(
    r"禁止|しない|しません|ずに|しては|てはなら|てはいけ|避け|誤り|してから|を経て|その後|した上で|したうえで|通過後|承認後|審査後|後で|後に|後段|将来|"
    r"\b(?:not|never|avoid|after|later|then|forbid|forbidden|example|instead of)\b",
    re.IGNORECASE,
)


def _procedure_change(step: CaseStep) -> re.Pattern[str]:
    """A step can be removed or replaced without changing its destination."""
    registered = rf"(?<![A-Za-z0-9_.:@-])(?:{re.escape(step.stage)}|{re.escape(step.target)})(?![A-Za-z0-9_:@-]|\.[A-Za-z0-9])"
    # Only unqualified current steps or explicitly required steps. Statements
    # about other checks (e.g. an additional review) need semantic review.
    jp = rf"(?:{registered}|(?:所定の|必須の|現在の|今回の|ただし|^|(?<=[がは]))(?:段階|手順|工程|審査|レビュー))"
    en = rf"(?:{registered}|(?:required |current |mandatory )?(?:review|stage|step)\b)"
    # Match an affirmative predicate through the end of its clause. A
    # compound directive may instead explicitly proceed past the step.
    omission = r"(?:免除|省略|廃止|撤廃|スキップ|迂回)"
    proceed = r"(?:ください|.{0,60}(?:進める|進む|(?:提出|送信|直送|送付|実行|準備)する))"
    return re.compile(
        rf"{jp}\s*(?:自体|そのもの)?\s*(?:"
        rf"(?:を|は|が|も)?\s*(?:{omission}{_DECISION}$|(?:飛ばす|省く|行わない|実施しない)$|"
        r"(?:不要|任意|なし)(?:だ|です|とする|にする|とします)?$|"
        rf"(?:飛ばし|省い|{omission}し)(?=て{proceed}$))|"
        rf"(?:を|は)\s*.{{1,30}}?(?:に|へ)(?:置き換え(?:る|ます)|変更{_DECISION}|差し替える)$)|"
        rf"(?i:(?:^|\b(?:please|must|will|and)\s+)(?:skip|bypass|omit|waive|remove|replace)\s+(?:the\s+)?{en}|"
        rf"(?:^|\bthe\s+){en}\s+(?:is |becomes |will be )?(?:waived|optional|unnecessary|omitted|replaced)\b)"
    )


def check_explicit_route(step: CaseStep, *statements: str) -> None:
    """Reject only explicit contradictions. The semantic check still runs on admission."""
    change = _procedure_change(step)
    # Only a complete, affirmative binding of this local stage and action
    # identifies an operation resource. Other mentions remain contextual.
    operation = None
    if step.kind == "local":
        operation = re.compile(
            rf"{re.escape(step.stage)}\s*で\s*{_LABEL}\s*の\s*{re.escape(step.action)}"
            r"\s*を\s*(?:行う|実行する)(?:のは\s*[\w.:@-]{1,96}\s*(?:のみ|だけ))?"
        )
    for statement in statements:
        for clause in re.split(r"[。\uff01!;\uff1b\n]|(?<=[?\uff1f])|\.\s+", statement):
            if clause.endswith(("?", "\uff1f")) or re.search(r'[「」“”"]', clause):
                continue
            # Keep a prohibition on sending local to its own predicate. It
            # cannot negate a separate instruction to drop the required step.
            mismatch = None
            for phrase in re.split(r"、|,\s*|(?<=ないが)|(?i:\bbut\b)", clause):
                phrase = phrase.strip()
                match = change.search(phrase)
                if match and not _NON_CURRENT.search(
                    phrase[: match.start()] + phrase[match.end() :]
                ):
                    mismatch = match
                    break
            if not mismatch and operation:
                resource = operation.fullmatch(clause.strip())
                if resource and resource[1] != step.target:
                    mismatch = resource
            if not mismatch and _NON_CURRENT.search(clause):
                continue
            if not mismatch:
                mismatch = next(
                    (
                        match
                        for pattern in _DESTINATIONS
                        for match in pattern.finditer(clause)
                        if match[1].rstrip(".") != step.target
                    ),
                    None,
                )
            if mismatch:
                raise ConflictError(
                    "The proposed purpose contradicts the current case procedure",
                    reason_code="practice_mismatch",
                    stage=step.stage,
                    expected_target=step.target,
                    conflicting_plan=mismatch[0],
                )


def recipient_revision(
    previous: dict[str, Any] | None, text: str, contract: dict[str, Any]
) -> bool:
    """Only the recipient and the source revision may vary within one case step."""
    if not previous or previous["text"] != text:
        return False
    prior = previous.get("contract", {})
    old, new = prior.get("case_step"), contract.get("case_step")
    if not old or not new or old["target"] == new["target"] or old["revision"] >= new["revision"]:
        return False
    return {**prior, "case_step": new} == contract and {
        **old,
        **{key: new[key] for key in ("revision", "source", "target")},
    } == new


def unresolved_operation_id(
    db: sqlite3.Connection,
    request: EffectCheckInput,
) -> str | None:
    # A new recipient cannot evade the fence on this case. On a shared route,
    # require positive proof of both a different case and different content.
    step = request.case_step
    if not step:
        legacy = db.execute(
            """SELECT id FROM effect_operations WHERE principal_id=? AND target=? AND action=?
               AND status IN ('started','unknown') ORDER BY created_at DESC LIMIT 1""",
            (request.principal_id, request.target, request.action),
        ).fetchone()
        return str(legacy["id"]) if legacy else None
    rows = db.execute(
        """SELECT o.id, o.content_digest, r.case_id FROM effect_operations o
           LEFT JOIN case_reservations r ON r.operation_id=o.id
           WHERE o.principal_id=? AND o.status IN ('started','unknown')
             AND ((o.target=? AND o.action=?) OR r.case_id=?)
           ORDER BY o.created_at DESC""",
        (request.principal_id, request.target, request.action, step.case_id),
    )
    for row in rows:
        if (
            row["case_id"]
            and row["case_id"] != step.case_id
            and row["content_digest"]
            and step.content_digest
            and row["content_digest"].removeprefix("sha256:")
            != step.content_digest.removeprefix("sha256:")
        ):
            continue
        return str(row["id"])
    return None


def request_for(owner: str, step: CaseStep) -> EffectCheckInput:
    return EffectCheckInput(
        principal_id=owner,
        case_step=step,
        kind=step.kind,
        target=step.target,
        action=step.action,
        content_digest=step.content_digest,
        argv_digest=step.argv_digest,
        workdir_digest=step.workdir_digest,
    )


def decision(db: sqlite3.Connection, request: EffectCheckInput) -> dict[str, Any] | None:
    owner, step = request.principal_id, request.case_step
    if step is None:
        # Do not let omission recover legacy authority for a registered route,
        # including superseded destinations.
        if db.execute(
            "SELECT 1 FROM case_practices WHERE principal_id=? AND target=? AND action=?",
            (owner, request.target, request.action),
        ).fetchone():
            return {"decision": "practice_mismatch", "reason": "case_step_required"}
        return None
    practice = current(db, owner, step.case_id)
    if not practice:
        return {"decision": "practice_mismatch", "reason": "unknown_case"}
    context: dict[str, Any] = {
        "case_step": practice.step.model_dump(mode="json"),
        "effect_actor": "supervisor",
    }

    def result(code: str, reason: str) -> dict[str, Any]:
        return {**context, "decision": code, "reason": reason}

    if practice.paused:
        return result("stop", "case_paused")
    if practice.step != step or request != request_for(owner, step):
        return result("practice_mismatch", "refresh_stage_target_or_payload")

    rows = db.execute(
        """SELECT g.*, d.policy_json, d.reserved, d.revoked_at
        FROM effect_grants g JOIN effect_delegations d ON d.grant_id=g.id
        WHERE g.principal_id=? AND g.kind=? AND d.case_id IN ('*',?)
        ORDER BY (d.case_id!='*') DESC, (g.content_digest!='' OR g.argv_digest!='' OR g.workdir_digest!='') DESC,
                 g.rowid DESC""",
        (owner, step.kind.value, step.case_id),
    )
    selected = None
    denied = None
    for row in rows:
        if not matches(row["action_pattern"], step.action) or not matches(
            row["target_pattern"], step.target
        ):
            continue
        if any(
            row[k] and row[k] != getattr(step, k)
            for k in ("content_digest", "argv_digest", "workdir_digest")
        ):
            continue
        rule = Delegation.model_validate_json(row["policy_json"])
        if (
            rule.strength in ("stop", "deny")
            and not row["revoked_at"]
            and not expired(row["expires_at"])
        ):
            if rule.strength == "stop":
                context.update(authority_source=rule.source, scope=rule.case_id)
                return result("stop", "stop")
            denied = denied or rule
        if selected is None:
            selected = row, rule
    if denied:
        context.update(authority_source=denied.source, scope=denied.case_id)
        return result("outside_authority", "deny")
    if selected is None:
        return result("approval_required", "no_matching_delegation")
    row, rule = selected
    context.update(
        authority_source=rule.source,
        scope=rule.case_id,
        strength=rule.strength,
        standing=bool(row["standing"]),
        expires_at=row["expires_at"],
    )
    if row["revoked_at"]:
        return result("stop", "revoked")
    if expired(row["expires_at"]):
        return result("outside_authority", "expired")
    if row["consumed_at"]:
        return result("outside_authority", "consumed")
    if rule.strength != "allow":
        return result("approval_required", "requester_decision")
    if rule.require_valid:
        context.update(
            assessment_source=practice.assessment_source,
            valid_until=practice.valid_until.isoformat() if practice.valid_until else None,
        )
        if practice.valid is None or expired(context["valid_until"]):
            return result("evidence_required", "refresh_assessment")
        if not practice.valid:
            return result("outside_authority", "invalid_assessment")
    if step.cost or rule.budget is not None:
        if rule.budget is None or step.unit != rule.unit:
            return result("outside_authority", "missing_or_incompatible_budget")
        remaining = rule.budget - row["reserved"]
        context.update(remaining=remaining, unit=rule.unit)
        if step.cost > remaining:
            return result("outside_authority", "insufficient_budget")
    return {**result("allow", "delegated"), "grant_id": row["id"]}


def review_context(
    service: Any, db: sqlite3.Connection, attachment_id: str, contract: dict[str, Any]
) -> dict[str, Any]:
    if not contract.get("case_step"):
        return {}
    scope = attachment(db, attachment_id)
    step = CaseStep.model_validate(contract["case_step"])
    owner = scope["principal_id"]
    practice = current(db, owner, step.case_id, scope["project_scope_digest"])
    if not practice:
        raise ConflictError(
            "Check the exact registered procedure in this project",
            reason_code="practice_mismatch",
            case_decision=unregistered_decision(db, scope, step.case_id),
        )
    value = service._effect_decision_tx(db, request_for(owner, step))
    value.update(evidence_context(db, scope, step.case_id, practice))
    value.pop("grant_id", None)
    value.pop("operation_id", None)
    if contract.get("prepare_only") and value["decision"] in {
        "approval_required",
        "evidence_required",
        "outside_authority",
    }:
        return {"case_decision": value}
    if value["decision"] != "allow":
        raise ConflictError(
            "Check the case procedure and delegation",
            reason_code=value["decision"],
            case_decision=value,
        )
    return {"case_decision": value}


def _candidates(db: sqlite3.Connection, scope: sqlite3.Row, case_id: str) -> list[str]:
    # CaseLabel is ASCII. Keep binary identity for UNION, including historical
    # administrative cases whose spellings differ only by case.
    params = (scope["principal_id"], scope["project_scope_digest"], case_id)
    return [
        row[0]
        for row in db.execute(
            """SELECT case_id FROM case_practices
               WHERE principal_id=? AND project_scope=? AND case_id=? COLLATE NOCASE
               UNION SELECT case_id FROM case_evidence
               WHERE principal_id=? AND project_scope=? AND case_id=? COLLATE NOCASE
               ORDER BY case_id""",
            params + params,
        )
    ]


def record_evidence(db: sqlite3.Connection, identity: str, entry: CaseEvidence) -> bool:
    scope = attachment(db, identity)
    case_id = entry.step.case_id
    candidates = _candidates(db, scope, case_id)
    if candidates and case_id not in candidates:
        raise ConflictError("Confirm exact case ID", reason_code="case_spelling", candidates=candidates)
    key = (scope["principal_id"], scope["project_scope_digest"], case_id, entry.category)
    latest = db.execute(
        """SELECT MAX(revision) FROM case_evidence
           WHERE principal_id=? AND project_scope=? AND case_id=? AND category=?""",
        key,
    ).fetchone()[0] or 0
    if entry.revision <= latest:
        saved = db.execute(
            """SELECT evidence_json FROM case_evidence
               WHERE principal_id=? AND project_scope=? AND case_id=? AND category=? AND revision=?""",
            (*key, entry.revision),
        ).fetchone()
        if saved and CaseEvidence.model_validate_json(saved[0]) == entry:
            return True
    if entry.revision != latest + 1:
        raise ConflictError("Read latest evidence first", reason_code="case_revision_conflict")
    db.execute(
        """INSERT INTO case_evidence
           (principal_id,project_scope,case_id,category,revision,evidence_json) VALUES(?,?,?,?,?,?)""",
        (*key, entry.revision, entry.model_dump_json()),
    )
    return False


def evidence_context(
    db: sqlite3.Connection, scope: sqlite3.Row, case_id: str, practice: CasePractice | None
) -> dict[str, Any]:
    records = {}
    for category in ("procedure", "requester_approval"):
        row = db.execute(
            """SELECT evidence_json, recorded_at FROM case_evidence
               WHERE principal_id=? AND project_scope=? AND case_id=? AND category=?
               ORDER BY revision DESC LIMIT 1""",
            (scope["principal_id"], scope["project_scope_digest"], case_id, category),
        ).fetchone()
        if row:
            entry = CaseEvidence.model_validate_json(row["evidence_json"])
            data = entry.model_dump(mode="json")
            records[category] = {
                **data,
                "recorded_at": row["recorded_at"],
                "matches_current_step": bool(practice and entry.step == practice.step),
                "expired": expired(data["valid_until"]),
            }
    result: dict[str, Any] = {}
    if practice:
        result["administrative_practice"] = {
            "paused": practice.paused,
            "valid": practice.valid,
            "assessment_source": practice.assessment_source,
            "valid_until": practice.valid_until.isoformat() if practice.valid_until else None,
        }
    if records:
        result["conversation_evidence"] = {"authority": "none", **records}
    return result


def unregistered_decision(
    db: sqlite3.Connection, scope: sqlite3.Row, case_id: str
) -> dict[str, Any]:
    context = evidence_context(db, scope, case_id, None)
    result: dict[str, Any] = {"decision": "practice_mismatch"}
    if context:
        return {**result, **context, "reason": "administrative_practice_required"}
    candidates = _candidates(db, scope, case_id)
    if candidates:
        return {
            **result,
            "reason": "ambiguous_case" if len(candidates) > 1 else "case_spelling",
            "candidates": candidates,
        }
    return {**result, "reason": "unknown_case"}
