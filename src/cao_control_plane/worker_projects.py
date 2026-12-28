"""Public labels and private placement references for opt-in Codex New."""

import re
import sqlite3
from collections.abc import Iterable
from pathlib import Path

from .errors import ValidationError
from .private_policy import OwnerPrivatePolicyEdge


def public_project_label(value: object) -> str | None:
    # The dashboard projection can itself import this reader.
    from .projection import sanitize_operator_text

    if (
        isinstance(value, str)
        and re.fullmatch(r"[\w][\w .()-]{0,79}", value)
        and not re.search(r"(?i)\b(?:[a-z]+_|cao-dynamic-)?[a-f0-9]{32,}\b", value)
        and sanitize_operator_text(value) == value
    ):
        return value
    return None


def project_labels_tx(
    connection: sqlite3.Connection, worker_thread_ids: Iterable[str]
) -> dict[str, str]:
    """Project only requested memberships, including on a pre-feature read-only DB."""
    ids = list(dict.fromkeys(worker_thread_ids))
    if (
        not ids
        or not connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='worker_project_members'"
        ).fetchone()
    ):
        return {}
    result = {}
    for start in range(0, len(ids), 500):
        batch = ids[start : start + 500]
        marks = ",".join("?" for _ in batch)
        rows = connection.execute(
            f"""SELECT m.thread_id, p.label FROM worker_project_members m
                JOIN worker_project_roots p ON p.id=m.project_id
                WHERE m.thread_id IN ({marks})""",
            batch,
        )
        for thread_id, label in rows:
            if safe := public_project_label(label):
                result[thread_id] = safe
    return result


def project_root_tx(
    connection: sqlite3.Connection,
    attachment_id: str,
    label: str,
    directory: Path | None,
    edge: OwnerPrivatePolicyEdge,
) -> tuple[int, str]:
    """Called after authentication and retry lookup under the New writer lock."""
    if public_project_label(label) is None:
        raise ValidationError("invalid public project label", reason_code="invalid_project_label")
    principal, scope = connection.execute(
        "SELECT principal_id, project_scope_digest FROM cao_session_attachments WHERE id=?",
        (attachment_id,),
    ).fetchone()
    if not scope:
        raise ValidationError("project scope unavailable", reason_code="project_scope_unavailable")
    row = connection.execute(
        "SELECT id, workspace_ref FROM worker_project_roots WHERE principal_id=? AND scope=? AND label=?",
        (principal, scope, label),
    ).fetchone()
    if row is None:
        if directory is None:
            raise ValidationError(
                "first project registration requires a Directory",
                reason_code="project_directory_required",
            )
        ref = edge.register_workspace(directory, runner="codex")
    else:
        ref = row[1]
    # Never fall back to static aliases, another runner, or a replacement Directory.
    if not edge.workspace_ref_is_dynamic(ref):
        raise ValidationError(
            "project Directory unavailable", reason_code="worker_directory_unavailable"
        )
    resolved = edge.resolve_workspace(ref, runner="codex")
    if directory is not None and not edge.matches_workspace_target(directory, resolved):
        raise ValidationError(
            "project Directory conflicts", reason_code="project_directory_conflict"
        )
    if row is not None:
        return row[0], ref
    cursor = connection.execute(
        "INSERT INTO worker_project_roots(principal_id,scope,label,workspace_ref) VALUES (?,?,?,?)",
        (principal, scope, label, ref),
    )
    assert cursor.lastrowid is not None
    return cursor.lastrowid, ref
