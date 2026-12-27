"""Publish a new, independently built Memora set at an owner-selected boundary."""

from __future__ import annotations

import hashlib
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any

from pydantic import Field, TypeAdapter

from . import memora_index, planning_recall
from .database import utc_now
from .errors import AuthorizationError, ConflictError, ValidationError
from .models import PlanningLesson, PrincipalRole
from .security import canonical_json
from .supervision_memory import _normalize, _scope_tx, _visible_rows_tx, require_memory_safe_payload

if TYPE_CHECKING:
    from .service import ControlPlane


class EpisodeLesson(PlanningLesson):
    sources: list[Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]] = Field(min_length=1, max_length=64)


def _digest(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode()).hexdigest()


def activate(
    service: ControlPlane, actor: dict[str, Any], *, source: Path, project_digest: str,
    attachment_id: str, before: str, expected: str | None = None,
) -> dict[str, Any]:
    """Preview and commit against the identical project, evidence and revision set."""
    if any(actor.get(k) for k in ("_cao_conversation_credential_id", "_cao_runtime_credential_id",
                                   "_cao_attachment_bootstrap_credential_id", "_cao_attachment_id")):
        raise AuthorizationError("Publishing requires owner-local authority")
    service._require_role(actor, PrincipalRole.CAO)
    scoped = dict(actor, _cao_attachment_id=attachment_id, _cao_project_digest=project_digest)
    with service.db.connection_scope() as connection:
        principal, _, _ = _scope_tx(connection, scoped)
    cutoff = datetime.strptime(before, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
    if cutoff > datetime.now(UTC) or not planning_recall._private_file(source) or source.stat().st_size > 8_000_000:
        raise ValidationError("Expected a private local Memora publication and past cutoff")
    items = TypeAdapter(list[EpisodeLesson]).validate_json(source.read_bytes())
    if not items or len({_normalize(row.primary_abstraction) for row in items}) != len(items):
        raise ValidationError("Empty or duplicate Memora publication")
    for row in items:
        if len({_normalize(c) for c in row.cue_anchors}) != len(row.cue_anchors):
            raise ValidationError("Duplicate Memora anchors")
        row.cue_anchors.sort(key=_normalize)
        require_memory_safe_payload([row.primary_abstraction, row.cue_anchors, row.value])
    source_digest = _digest([item.model_dump() for item in items])
    entries = {
        "mem_ep_" + _digest([principal, project_digest, source_digest, i])[:32]: row
        for i, row in enumerate(items)
    }
    # The builder must have completed and read back the new index before activation.
    keys = {planning_recall._identity(" ".join([r.primary_abstraction, *r.cue_anchors])) for r in items}
    if memora_index.missing(service.settings.state_dir, keys):
        raise ConflictError("Memora vector publication incomplete")
    with service.db.transaction(immediate=expected is not None) as connection:
        current = [r for r in _visible_rows_tx(connection, scoped, active_only=False)
                   if r["scope"] == "project" and r["lifecycle_state"] == "active"]
        if any(r["id"].startswith("mem_ep_") for r in current):
            raise ConflictError("Memora has already been activated")
        retire = {r["id"]: r["current_revision"] for r in current if r["updated_at"] < before}
        # Keep the entire lineage if a concurrent change involved a merge.
        for src, dst in connection.execute("SELECT source_id,target_id FROM supervision_memory_merges"):
            if (src in retire) != (dst in retire):
                raise ConflictError("A consolidation straddles the publication boundary")
        token = _digest([attachment_id, project_digest, source_digest, before,
                         [(r["id"], r["current_revision"], r["merged_into"]) for r in current]])
        summary = {"new": len(items), "retiring": len(retire), "kept": len(current) - len(retire), "digest": token}
        if expected is None:
            return summary
        if expected != token:
            raise ConflictError("Memora publication has changed")
        for memory_id, item in entries.items():
            _insert(connection, principal, attachment_id, project_digest, source_digest, memory_id, item)
            service._event(connection, "supervision_memory.from_episode", "supervision_memory",
                           memory_id, principal, {"episodes": item.sources, "publication": token})
        # The ledger is append-only. Remove prior entries from every read and update
        # path without mutating historical review receipts, including on retention.
        for memory_id, revision in retire.items():
            service._event(connection, "supervision_memory.retired", "supervision_memory",
                           memory_id, principal, {"revision": revision, "publication": token})
        visible = {r["id"] for r in _visible_rows_tx(connection, scoped, active_only=False)}
        if not entries.keys() <= visible or retire.keys() & visible:
            raise ConflictError("Inconsistent memory selection")
        return {**summary, "applied": True}


def _insert(connection: sqlite3.Connection, principal: str, attachment: str, project: str,
            digest: str, key: str, item: EpisodeLesson) -> None:
    # Use the existing provenance-bearing import format. Never invent a source Work.
    now = utc_now()
    connection.execute(
        """INSERT INTO supervision_memories
        (id,owner_principal_id,origin_attachment_id,project_digest,scope,kind,lifecycle_state,
         origin_source_digest,origin_id_digest,current_revision,created_at,updated_at)
        VALUES(?,?,?,?,'project','legacy','active',?,?,1,?,?)""",
        (key, principal, attachment, project, digest, _digest([item.sources, item.primary_abstraction]), now, now),
    )
    connection.execute(
        """INSERT INTO supervision_memory_revisions
        (memory_id,revision,primary_abstraction,value,value_digest,created_attachment_id,created_by,created_at)
        VALUES(?,1,?,?,?,?,?,?)""",
        (key, item.primary_abstraction, item.value, hashlib.sha256(item.value.encode()).hexdigest(),
         attachment, principal, now),
    )
    for cue in item.cue_anchors:
        connection.execute(
            """INSERT INTO supervision_memory_cues(memory_id,normalized_cue,cue_text,introduced_revision,created_at)
            VALUES(?,?,?,1,?)""", (key, _normalize(cue), cue, now),
        )
