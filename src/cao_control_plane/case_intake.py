"""Project conversation hooks. Only the authenticated supervisor writes evidence."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import sys
import tempfile
from collections.abc import Mapping
from contextlib import closing
from pathlib import Path
from typing import Any, Literal

from pydantic import Field

from . import case_policy
from .config import Settings
from .database import read_only_sqlite_connection
from .errors import ConflictError, ValidationError
from .models import APIModel, CaseEvidence, CaseLabel, CasePractice
from .supervisor_shell import project_control_config

# Parse whole commitments, not occurrences in quotes, discussions or examples.
# The supervisor still checks meaning against the actual requester turn.
_CASE = r"(?P<case>[A-Za-z0-9][A-Za-z0-9_.:@-]{0,95})"
_SCOPE = r"(?P<duration>今後(?:は)?|これから(?:は)?|以後|毎回|当面(?:は)?|一時的に)"
_SUBJECT = rf"(?:案件|プロジェクト)?{_CASE}(?:案件|プロジェクト)?(?:では|は|については)"
_PREFIX = re.compile(
    rf"(?:{_SUBJECT}[、, ]*{_SCOPE}|{_SCOPE.replace('duration', 'period')}[、, ]*{_SUBJECT.replace('case', 'other')})[、, ]*(?P<body>.+?)[。!]?"
)
_GATE = r"レビュー|承認|確認|検証"
_DRAFT = re.compile(
    rf"(?:(?:担当者?|ワーカー|Worker)(?:は|が|には))?"
    rf"(?:(?P<old>{_GATE})(?:の代わりに|から))?"
    rf"(?P<gate>{_GATE})(?:後に|を経てから|してから|が済んでから|の後に|後のみ)[、 ]*"
    r"(?:下書き|草案|ドラフト)(?P<only>だけ|のみ)?を?(?:作成|準備|作って)"
    r"(?:してください|する|します|させてください|ください)?"
)
_HOLD = re.compile(
    r"(?:外部(?:への|に)|社外への)?(?:送信|送付|提出|共有)(?:を|は)?"
    r"(?:禁止(?:します|する|にしてください)?|停止(?:します|する|してください)?|しない(?:でください|こと)?|しません)"
)
_GATES = {
    "レビュー": "after-review",
    "承認": "after-approval",
    "確認": "after-check",
    "検証": "after-validation",
}
CASE_GUIDANCE = (
    "Assess each requester turn in context without waiting for a request to register. "
    "For an agreed continuing case procedure or temporary "
    "restriction, resolve the exact case with cao_list_managed_workers(case_id), preserve "
    "unaffected conditions and restrictions, record procedure via cao_record_case_evidence "
    "and reread the same revision before claiming success. Never infer a grant. "
    "Do not record discussion, examples, one-off work, notifications or uncertain scope."
)


def _hash(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _context(text: str) -> dict[str, Any]:
    return {"hookSpecificOutput": {"hookEventName": "UserPromptSubmit", "additionalContext": text}}


def _save(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(mode=0o700, exist_ok=True)
    if path.parent.is_symlink() or path.parent.stat().st_mode & 0o077:
        raise ValueError("Case verification needs a private directory")
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", delete=False) as f:
        json.dump(data, f)
    os.replace(f.name, path)


def _attachment(db: sqlite3.Connection, session: str) -> sqlite3.Row | None:
    rows = db.execute(
        """SELECT a.id,a.generation,a.principal_id,a.project_scope_digest
           FROM cao_session_attachments a JOIN principals p ON p.id=a.principal_id
           WHERE a.native_thread_id=? AND a.state='active' AND p.role='cao' LIMIT 2""",
        (session,),
    ).fetchall()
    return rows[0] if len(rows) == 1 else None


def _procedure(db: sqlite3.Connection, scope: sqlite3.Row, key: str) -> CaseEvidence | None:
    row = db.execute(
        """SELECT evidence_json FROM case_evidence
           WHERE principal_id=? AND project_scope=? AND case_id=? AND category='procedure'
           ORDER BY revision DESC LIMIT 1""",
        (scope["principal_id"], scope["project_scope_digest"], key),
    ).fetchone()
    return CaseEvidence.model_validate_json(row[0]) if row else None


class CaseAssessment(APIModel):
    """The supervisor interprets the whole turn. No transcript or effect fields."""

    case_check: str = Field(pattern=r"^[a-f0-9]{64}$")
    case_id: CaseLabel
    expected_revision: int = Field(strict=True, ge=0)
    intent: Literal["procedure", "discussion", "single_task", "uncertain", "unrelated"]
    add_conditions: list[CaseLabel] = Field(default_factory=list, max_length=12)
    remove_conditions: list[CaseLabel] = Field(default_factory=list, max_length=12)
    add_restrictions: list[CaseLabel] = Field(default_factory=list, max_length=12)
    remove_restrictions: list[CaseLabel] = Field(default_factory=list, max_length=12)
    responsible_role: CaseLabel | None = None


def _merge(previous: list[str], add: list[str], remove: list[str]) -> list[str]:
    if set(add).intersection(remove):
        raise ValidationError("Conflicting procedure changes")
    return list(dict.fromkeys(x for x in previous + add if x not in remove))


def _sequence(
    key: str, token: str, proposal: CaseEvidence, old: CaseEvidence | None
) -> list[dict[str, Any]]:
    steps: list[dict[str, Any]] = []
    if proposal != old:
        steps.append(
            {
                "name": "cao_record_case_evidence",
                "arguments": proposal.model_dump(mode="json", exclude_none=True),
            }
        )
    steps.append(
        {"name": "cao_list_managed_workers", "arguments": {"case_id": key, "case_check": token}}
    )
    return steps


def assess(
    settings: Settings, actor: Mapping[str, Any], request: CaseAssessment, decision: dict[str, Any]
) -> dict[str, Any]:
    """Bind the intended snapshot before writing. A lookup alone cannot select 'unchanged'."""
    key, token = request.case_id, request.case_check
    path = settings.state_dir / "case-checks" / token
    if not path.is_file():
        raise ConflictError("No pending case assessment")
    receipt = json.loads(path.read_text())
    with closing(read_only_sqlite_connection(settings.database_path)) as db:
        db.execute("BEGIN")
        row = db.execute(
            "SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
            (actor["_cao_attachment_id"],),
        ).fetchone()
        scope = _attachment(db, row[0]) if row else None
        if (
            not scope
            or scope["id"] != actor["_cao_attachment_id"]
            or receipt.get("scope") != _hash(list(scope))
            or receipt.get("case") != key
            or "base" not in receipt
            or receipt.get("step") != _hash(decision.get("case_step"))
        ):
            raise ConflictError("No pending case assessment")
        practice = case_policy.current(
            db, scope["principal_id"], key, scope["project_scope_digest"]
        )
        old = _procedure(db, scope, key)
    if (
        _hash(old.model_dump(mode="json") if old else None) != receipt["base"]
        or (old.revision if old else 0) != request.expected_revision
        or _hash(practice.step.model_dump(mode="json") if practice else None) != receipt["step"]
    ):
        raise ConflictError("Case changed. Reconcile before proceeding.")
    edits = (
        request.add_conditions
        or request.remove_conditions
        or request.add_restrictions
        or request.remove_restrictions
        or request.responsible_role
    )
    if request.intent != "procedure":
        if edits or "digest" in receipt:
            raise ConflictError("Cannot discard a procedure assessment")
        path.unlink()
        return {"status": "not_recorded", "intent": request.intent}
    if not edits or (not old and (not practice or not request.responsible_role)):
        raise ValidationError("Describe the intended policy, including its role on first use")
    if old:
        if (practice and practice.step != old.step) or (
            old.valid_until and case_policy.expired(old.valid_until.isoformat())
        ):
            raise ConflictError("Resolve a stale procedure first")
        step = old.step
        role = request.responsible_role or old.responsible_role
    else:
        assert practice and request.responsible_role
        step = practice.step
        role = request.responsible_role
    conditions = _merge(
        old.conditions if old else [], request.add_conditions, request.remove_conditions
    )
    restrictions = _merge(
        old.restrictions if old else [], request.add_restrictions, request.remove_restrictions
    )
    if (
        old
        and role == old.responsible_role
        and set(old.conditions) == set(conditions)
        and set(old.restrictions) == set(restrictions)
    ):
        proposal = old
    else:
        proposal = CaseEvidence(
            category="procedure",
            step=step,
            revision=request.expected_revision + 1,
            source="turn-" + token[:32],
            responsible_role=role,
            conditions=conditions,
            restrictions=restrictions,
            valid_until=old.valid_until if old else None,
        )
    digest = _hash(proposal.model_dump(mode="json"))
    if receipt.get("digest", digest) != digest:
        raise ConflictError("The intended snapshot is already bound")
    _save(path, {**receipt, "digest": digest})
    return {
        "status": "read_required" if old == proposal else "write_and_read_required",
        "revision": proposal.revision,
        "steps": _sequence(key, token, proposal, old),
    }


def _plan(
    practice: CasePractice | None, old: CaseEvidence | None, match: re.Match[str], token: str
) -> CaseEvidence | None:
    if old:
        if practice and old.step != practice.step:
            return None
        if old.valid_until and case_policy.expired(old.valid_until.isoformat()):
            return None
        step = old.step
    elif practice:
        step = practice.step
    else:
        return None
    conditions = list(old.conditions) if old else []
    restrictions = list(old.restrictions) if old else []
    role = old.responsible_role if old else "preparer"
    temporary = (match["duration"] or match["period"]).startswith(("当面", "一時"))
    if draft := _DRAFT.fullmatch(match["body"]):
        if temporary or (old and role != "preparer"):
            return None
        if draft["old"]:
            remove = _GATES[draft["old"]]
            if remove in conditions:
                conditions.remove(remove)
            elif _GATES[draft["gate"]] not in conditions:
                return None
        conditions.append(_GATES[draft["gate"]])
        if draft["only"]:
            restrictions.append("draft-only")
    elif _HOLD.fullmatch(match["body"]):
        restrictions.append("no-external-send-until-lifted" if temporary else "no-external-send")
    else:
        return None
    if (
        old
        and set(conditions) == set(old.conditions)
        and set(restrictions) == set(old.restrictions)
    ):
        return old
    return CaseEvidence(
        category="procedure",
        revision=old.revision + 1 if old else 1,
        step=step,
        source="turn-" + token[:32],
        responsible_role=role,
        conditions=list(dict.fromkeys(conditions)),
        restrictions=list(dict.fromkeys(restrictions)),
        valid_until=old.valid_until if old else None,
    )


# Scan complete labels. Never match a suffix of a different ID or use a quoted
# example as the case subject. The visible text is local to this hook call.
_LABEL = r"[A-Za-z0-9_.:@-]"
_REFERENCE = re.compile(
    rf"(?<!{_LABEL})(?:(?P<before>案件|プロジェクト)[ \t]*)?{_CASE}(?!{_LABEL})"
    rf"[ \t]*(?P<after>案件|プロジェクト)?"
)
_TOPIC = re.compile(r"(?:では|は|については)[、, ]*")
_AFTER = re.compile(_SCOPE)
_BEFORE = re.compile(_SCOPE + r"[、, ]*$")
_MORE = re.compile(r"[。\uff01!?\n]\s*\S")
_QUOTES = {"「": "」", "『": "』", "“": "”", '"': '"', "`": "`", "\u2018": "\u2019", "'": "'"}


def _unquoted(text: str) -> str:
    visible = []
    closing: list[str] = []
    for line in text.splitlines():
        if line.lstrip().startswith(">"):
            continue
        for index, char in enumerate(line):
            if (
                char == "'"
                and 0 < index < len(line) - 1
                and line[index - 1].isascii()
                and line[index - 1].isalnum()
                and line[index + 1].isascii()
                and line[index + 1].isalnum()
            ):
                visible.append(" ")
                continue
            if closing and char == closing[-1]:
                closing.pop()
            elif char in _QUOTES:
                closing.append(_QUOTES[char])
            elif not closing:
                visible.append(char)
                continue
            visible.append(" ")
        visible.append("\n")
    return "".join(visible).strip()


def _candidate(visible: str) -> str | None:
    if re.search(r"[?\uff1f]$|今回だけ|一度だけ|この一回", visible):
        return None
    candidates = set()
    scoped = False
    for ref in _REFERENCE.finditer(visible):
        subject = _TOPIC.match(visible, ref.end())
        named = ref["before"] or ref["after"]
        if not named and not subject:
            continue
        continuing = subject and (
            _AFTER.match(visible, subject.end())
            or _BEFORE.search(visible, max(0, ref.start() - 32), ref.start())
        )
        if not named and not continuing:
            continue
        candidates.add(ref["case"])
        if len(candidates) > 1:
            return None
        # Count clauses following the reference only. A greeting cannot turn
        # a routine, single-clause status request into a continuing decision.
        if continuing or (not scoped and _MORE.search(visible, ref.end())):
            scoped = True
    return next(iter(candidates)) if scoped else None


def submit(settings: Settings, session: str, turn: str, prompt: str) -> dict[str, Any]:
    text = prompt.strip()
    # A subject locates a candidate, never an agreement. Keep multiline text
    # in the conversation. The hook does not serialize it into a receipt.
    if not text or len(text) > 64000:
        return {}
    visible = _unquoted(text)
    key = _candidate(visible)
    read_only = key is None
    if read_only:
        # A single named case can need its existing procedure even when
        # nothing in this turn suggests a new agreement.
        named = {
            ref["case"] for ref in _REFERENCE.finditer(visible) if ref["before"] or ref["after"]
        }
        if len(named) == 1:
            key = named.pop()
    if not key:
        return {}
    # Only an original whole-turn match may use the existing shortcut.
    # Never strip context to manufacture a complete directive.
    match = _PREFIX.fullmatch(text)
    if match and (match["case"] or match["other"]) != key:
        return {}
    token = _hash([session, turn])
    with closing(read_only_sqlite_connection(settings.database_path)) as db:
        db.execute("BEGIN")
        scope = _attachment(db, session)
        if not scope:
            return {}
        # A second known ID can be coordinated without repeating the case
        # noun. Never use it to select a destination or disclose another scope.
        others = {ref["case"].lower() for ref in _REFERENCE.finditer(visible) if ref["case"] != key}
        if others and any(
            row[0].lower() in others
            for row in db.execute(
                """SELECT case_id FROM case_practices WHERE principal_id=? AND project_scope=?
               UNION SELECT case_id FROM case_evidence WHERE principal_id=? AND project_scope=?""",
                (scope["principal_id"], scope["project_scope_digest"]) * 2,
            )
        ):
            if read_only:
                return {}
            return _context(CASE_GUIDANCE + " Clarify the case. Do not choose between references.")
        old = _procedure(db, scope, key)
        practice = case_policy.current(
            db, scope["principal_id"], key, scope["project_scope_digest"]
        )
        if read_only and not old:
            return {}
        if not old and not practice:
            return _context(
                CASE_GUIDANCE + " Confirm the exact case and current route before proceeding."
            )
        try:
            proposal = old if read_only else (_plan(practice, old, match, token) if match else None)
        except ValueError:
            return _context(
                CASE_GUIDANCE + " Existing limits prevent a safe revision. Report unresolved."
            )
        path = settings.state_dir / "case-checks" / token
        practice_digest = _hash(practice.step.model_dump(mode="json") if practice else None)
        if not proposal:
            expected_review = {
                "scope": _hash(list(scope)),
                "case": key,
                "step": practice_digest,
                "base": _hash(old.model_dump(mode="json") if old else None),
            }
            if not path.exists():
                _save(path, expected_review)
            return _context(
                CASE_GUIDANCE + f" Candidate only: case_id={key} case_check={token}. "
                "Read cao_list_managed_workers(case_id) first. Assess the complete conversation, "
                "including timing, scope and release conditions, with cao_assess_case_turn. "
                "For discussion, single tasks, unrelated or unclear input classify only. "
                "For settled procedures specify only the intended changes using stable labels. "
                "Use the same labels for repeats. Follow the returned steps and check the exact readback."
            )
        body = proposal.model_dump(mode="json")
        expected = {
            "scope": _hash(list(scope)),
            "case": key,
            "digest": _hash(body),
            "read_only": read_only,
            "step": practice_digest,
        }
        if not path.exists():
            _save(path, expected)
        elif json.loads(path.read_text()).get("digest") != expected["digest"]:
            return _context(CASE_GUIDANCE + " Conflicting input for this turn. Report unresolved.")
        if read_only:
            return _context(
                "Before deciding, read the current procedure and case decision. "
                "Check the step, expiry, conditions, restrictions and any stop. "
                "Do not rely on an earlier revision, record a one-off task or infer permission. "
                "If the scope is unclear, ask before acting.\n"
                + json.dumps(_sequence(key, token, proposal, old))
            )
        steps = [
            {"name": "cao_list_managed_workers", "arguments": {"case_id": key}},
            *_sequence(key, token, proposal, old),
        ]
        return _context(
            CASE_GUIDANCE + " Verify this proposed sequence against the request and live lookup. "
            "If inconsistent or unsuccessful, report unresolved. Only proceed on agreement.\n"
            + json.dumps(steps)
        )


def observe(
    settings: Settings, actor: Mapping[str, Any], token: str, decision: dict[str, Any]
) -> None:
    """Witness only a normal, authenticated exact-case read. No policy is stored here."""
    if not re.fullmatch("[a-f0-9]{64}", token):
        return
    path = settings.state_dir / "case-checks" / token
    if not path.is_file():
        return
    receipt = json.loads(path.read_text())
    evidence = decision.get("conversation_evidence", {}).get("procedure")
    if not evidence or _hash(decision.get("case_step")) != receipt["step"]:
        return
    with closing(read_only_sqlite_connection(settings.database_path)) as db:
        row = db.execute(
            "SELECT native_thread_id FROM cao_session_attachments WHERE id=?",
            (actor["_cao_attachment_id"],),
        ).fetchone()
        scope = _attachment(db, row[0]) if row else None
        if (
            not scope
            or scope["id"] != actor["_cao_attachment_id"]
            or _hash(list(scope)) != receipt["scope"]
        ):
            return
    digest = _hash({k: evidence[k] for k in CaseEvidence.model_fields})
    if digest != receipt.get("digest"):
        return
    _save(path, {**receipt, "read": True, "digest": digest})


def stop(settings: Settings, session: str, turn: str, retry: bool) -> dict[str, Any]:
    path = settings.state_dir / "case-checks" / _hash([session, turn])
    if not path.exists():
        return {}
    read_only = False
    try:
        receipt = json.loads(path.read_text())
        read_only = receipt.get("read_only", False)
        with closing(read_only_sqlite_connection(settings.database_path)) as db:
            db.execute("BEGIN")
            scope = _attachment(db, session)
            if scope and _hash(list(scope)) == receipt["scope"] and receipt.get("read"):
                latest = _procedure(db, scope, receipt["case"])
                practice = case_policy.current(
                    db, scope["principal_id"], receipt["case"], scope["project_scope_digest"]
                )
                if (
                    latest
                    and _hash(latest.model_dump(mode="json")) == receipt["digest"]
                    and _hash(practice.step.model_dump(mode="json") if practice else None)
                    == receipt["step"]
                ):
                    path.unlink(missing_ok=True)
                    return {}
    except (OSError, ValueError, sqlite3.Error, KeyError):
        pass
    reason = "Case procedure unverified. Do not claim success. Check the exact case, save the agreed revision and repeat the requested case_check lookup, or report the unresolved conflict."
    if read_only:
        reason = (
            "Case lookup unverified. Repeat the supplied case_check lookup before deciding. "
            "Do not write a revision or act on stale conditions. Report any unresolved conflict."
        )
    if retry:
        path.unlink(missing_ok=True)
        return {"continue": False, "stopReason": reason, "systemMessage": reason}
    return {"decision": "block", "reason": reason}


def main() -> None:
    from .adaptation import AdaptationStore, run_native_hook

    root = Path(sys.argv[1])
    result = run_native_hook(
        AdaptationStore(root), json.load(sys.stdin), project_control_config(root), project_only=True
    )
    print(json.dumps(result))


if __name__ == "__main__":
    main()
