"""Owner-only visibility of a single settled attempt in the Worker board."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ConfigDict

from .canonical import canonical_sha256
from .card_requests import request_target
from .dashboard_projects import Ref

if TYPE_CHECKING:
    from .service import ControlPlane


class DismissCompletion(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    action: Literal["dismiss_completion"]
    history_reference: Ref
    dismiss_ref: Ref


def _key(work: dict[str, Any]) -> str:
    return canonical_sha256(["completion", work["id"], work["current_attempt_id"]])


def visibility_tx(
    connection: sqlite3.Connection, state_dir: Path, items: list[dict[str, Any]]
) -> None:
    # Only annotate the fixed window. Never refill it from older history.
    candidates = {
        w["id"]: w
        for w in items
        if w["current_attempt_state"] == "completed" and w["state"] in {"completed", "waiting_user"}
    }
    if not candidates:
        return
    target = request_target(connection, state_dir)
    keys = {wid: _key(w) for wid, w in candidates.items()}
    slots = ",".join("?" for _ in keys)
    hidden = {
        r[0]
        for r in connection.execute(
            f"""SELECT aggregate_id FROM events WHERE aggregate_type='completion_visibility'
            AND event_type='completion.dismissed' AND aggregate_id IN ({slots})""",
            tuple(keys.values()),
        )
    }
    for row in connection.execute(
        f"""SELECT w.id, a.principal_id, a.project_scope_digest, a.project_digest
            FROM work_items w LEFT JOIN cao_session_attachments a ON a.id=w.supervisor_attachment_id
            WHERE w.id IN ({slots})""",
        tuple(keys),
    ):
        wid = row["id"]
        if keys[wid] in hidden:
            candidates[wid]["completion_hidden"] = True
        elif (
            target
            and target["project_scope_digest"]
            and all(
                row[k] == target[k]
                for k in ("principal_id", "project_digest", "project_scope_digest")
            )
        ):
            w = candidates[wid]
            w["completion_token"] = canonical_sha256(
                [
                    target["id"],
                    keys[wid],
                    w["assigned_worker_id"],
                    w["generation"],
                    w["goal_version"],
                ]
            )


def dismiss(service: ControlPlane, sender: str, request: DismissCompletion) -> bool:
    from .dashboard import build_operator_view
    from .dashboard_history import history_reference
    from .projection import operator_snapshot_tx

    with service.db.transaction() as connection:
        snapshot, _ = operator_snapshot_tx(service.db, connection)
        # Recheck scope, content and membership under the same lock as the event.
        if not any(
            item["history_reference"] == request.history_reference
            and item.get("dismiss_ref") == request.dismiss_ref
            for item in build_operator_view(snapshot)["recently_completed"]
        ):
            return False
        work = next(
            w
            for w in snapshot["work_items"]
            if history_reference("work", w["id"]) == request.history_reference
        )
        service._event(
            connection,
            "completion.dismissed",
            "completion_visibility",
            _key(work),
            sender,
            {},
            operator_scope="production",
        )
        return True
