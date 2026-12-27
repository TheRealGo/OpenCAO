"""Read-only purpose cards. Presentation notes never enter supervision or Work."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, Field, ValidationError

from .canonical import canonical_sha256
from .dashboard_history import full_operator_text
from .worker_purpose import CONTRIBUTION_KEY


def _clean(value: str) -> str:
    return full_operator_text(value) or ""


Text = Annotated[str, AfterValidator(_clean)]


class _Task(BaseModel):
    title: Text
    reason: Text = ""


class _Condition(BaseModel):
    condition: Text
    required: Text
    verdict: Literal["met", "unmet", "unverified"]
    evidence: Text = ""
    tasks: Sequence[_Task]


class _Card(BaseModel):
    purpose: Text
    outcome: Text
    conditions: Sequence[_Condition] = Field(min_length=1, max_length=16)
    next_decision: Text = ""


def public_card(value: object) -> dict[str, Any]:
    """Both response boundaries rebuild the allowlist, including nested text."""
    if value is None:
        return {}
    try:
        return {"purpose_card": _Card.model_validate(value).model_dump()}
    except ValidationError:
        return {}


class _NoteTask(_Task):
    work_item_id: str | None = None


class _NoteCondition(_Condition):
    criterion_id: str
    tasks: list[_NoteTask]


class CardNote(_Card):
    worker_thread_id: str
    expected_purpose_version: int = Field(strict=True, ge=1)
    decision_digest: str
    conditions: list[_NoteCondition] = Field(min_length=1, max_length=16)


def read_notes(state_dir: Path) -> dict[tuple[str, int], CardNote]:
    try:
        notes = json.loads((state_dir / "dashboard-purpose-cards.json").read_bytes())
    except (OSError, ValueError, RecursionError):
        return {}
    result = {}
    for entry in notes if isinstance(notes, list) else []:
        try:
            note = CardNote.model_validate(entry)
        except ValidationError:
            continue
        if len({c.criterion_id for c in note.conditions}) == len(note.conditions):
            result[note.worker_thread_id, note.expected_purpose_version] = note
    return result


def purpose_card_tx(
    connection: sqlite3.Connection, purpose: dict[str, Any], progress: dict[str, Any],
    notes: dict[tuple[str, int], CardNote],
) -> dict[str, Any]:
    thread, version = purpose["worker_thread_id"], purpose["version"]
    contract = purpose["contract"]
    decision = progress.get("last_decision")
    note = notes.get((thread, version))
    if note:
        card = note.model_dump()
        if note.decision_digest != canonical_sha256(progress):
            # A new CAO decision supersedes old next steps. Apply explicit assessments
            # only at matching condition IDs, never to all children of a broader goal.
            card["next_decision"] = (decision or {}).get("reason", "")
            for item in card["conditions"]:
                assessment = progress["criteria"].get(item["criterion_id"])
                if assessment and assessment.get("evidence"):
                    item.update(verdict=assessment["verdict"], evidence=assessment["evidence"])
    else:
        card = {
            "purpose": purpose["text"], "outcome": contract["outcome"],
            "next_decision": (decision or {}).get("reason", ""),
            "conditions": [{
                "criterion_id": c["id"], "condition": c["condition"], "required": c["evidence"],
                **progress["criteria"][c["id"]], "tasks": [],
            } for c in contract["criteria"]],
        }
    conditions = {c["criterion_id"]: c for c in card["conditions"]}
    # Earlier assignments without explicit links can only appear via CAO notes.
    for row in connection.execute(
        """SELECT g.work_item_id,g.title,g.objective,g.metadata_json
           FROM work_purpose_bindings b
           JOIN work_items w ON w.id=b.work_item_id AND w.goal_version=b.goal_version
           JOIN goal_revisions g ON g.work_item_id=b.work_item_id AND g.version=b.goal_version
           WHERE b.worker_thread_id=? AND b.purpose_version=?
             AND w.managed_worker_thread_id=? AND w.operator_scope='production'
           ORDER BY g.rowid""", (thread, version, thread),
    ):
        try:
            metadata = json.loads(row["metadata_json"])
        except (TypeError, ValueError):
            continue
        link = metadata.get(CONTRIBUTION_KEY) if isinstance(metadata, dict) else None
        if not isinstance(link, dict) or not isinstance(link.get("criterion_ids"), list):
            continue
        for key in link["criterion_ids"]:
            if not isinstance(key, str) or key not in conditions:
                continue
            tasks = conditions[key]["tasks"]
            if not any(t.get("work_item_id") == row["work_item_id"] for t in tasks):
                tasks.append({"title": row["title"] or row["objective"],
                              "reason": full_operator_text(link.get("reason")) or ""})
    return public_card(card)
