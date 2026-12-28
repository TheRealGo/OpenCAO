"""Owner requests are ordinary attachment-scoped notices, never Worker commands."""

import hashlib
import json
import sqlite3
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, ConfigDict, Field

from .config import Settings
from .models import MessageKind

if TYPE_CHECKING:
    from .service import ControlPlane

ACTIONS = {
    "start": "着手。中断中なら再開。既に進行中なら重複指示しない",
    "wait": "実行を中断せず、この担当の次の通知を処理した時点で後続指示を控えて待機。既に待機なら維持",
    "finish": "対象WorkerをFinish。Deleteは禁止",
    "comment": "コメントを確認",
    "high": "優先順位を上げる",
    "normal": "優先順位を通常に戻す",
    "low": "優先順位を下げる",
}


class CardRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    cards: list[str] = Field(min_length=1, max_length=50)
    action: Literal["start", "wait", "finish", "comment", "high", "normal", "low"]
    comment: str = Field(default="", max_length=500)
    goal_finish_ref: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")


def inventory(
    connection: sqlite3.Connection,
    settings: Settings,
) -> dict[str, tuple[dict[str, str], sqlite3.Row, sqlite3.Row, sqlite3.Row | None]]:
    if (settings.state_dir / "dashboard-requests.disabled").exists():
        return {}
    try:
        route = json.loads((settings.state_dir / "maintenance/hourly/state.json").read_bytes())
        thread, project = route["current_cao_thread_id"], route["project_digest"]
        if not isinstance(thread, str) or not isinstance(project, str):
            return {}
        if thread == route["requester_thread_id"]:
            return {}
    except (OSError, ValueError, KeyError, TypeError):
        return {}
    targets = connection.execute(
        "SELECT id,principal_id FROM cao_session_attachments WHERE native_thread_id=? "
        "AND project_digest=? AND state='active'",
        (thread, project),
    ).fetchall()
    if len(targets) != 1:
        return {}
    target = targets[0]
    result = {}
    for row in connection.execute(
        """
        SELECT t.id,t.generation,s.principal_id,
        (SELECT max(version) FROM worker_purpose_revisions WHERE worker_thread_id=t.id) AS purpose
        FROM managed_worker_threads t JOIN managed_worker_specs s ON s.id=t.managed_spec_id
        JOIN principals p ON p.id=s.principal_id
        JOIN cao_session_attachments a ON a.id=s.attachment_id
        WHERE t.state='active' AND p.operator_scope='production' AND a.project_digest=?
    """,
        (project,),
    ):
        cause = "card:" + row["id"]
        last = connection.execute(
            """
            SELECT m.id,json_extract(m.payload_json,'$.request') AS request,d.state,d.handled_at
            FROM messages m JOIN message_deliveries d ON d.message_id=m.id
            WHERE m.causation_id=? AND m.kind='system' ORDER BY m.sequence DESC LIMIT 1
        """,
            (cause,),
        ).fetchone()
        work = connection.execute(
            "SELECT id,goal_version,state FROM work_items WHERE assigned_worker_id=? "
            "ORDER BY created_at DESC,id DESC LIMIT 1",
            (row["principal_id"],),
        ).fetchone()
        version = [target["id"], list(row), list(work or ()), list(last or ())]
        ref = hashlib.sha256(json.dumps(version).encode()).hexdigest()
        status = ""
        if last:
            status = (
                "handled"
                if last["handled_at"]
                else (
                    "unconfirmed"
                    if last["state"] in ("dead", "closed", "superseded")
                    else "pending"
                )
            )
        result[row["principal_id"]] = (
            {
                "card_ref": ref,
                "request_status": status,
                "card_action": last["request"] if last else "",
            },
            target,
            row,
            work,
        )
    return result


def submit(service: "ControlPlane", sender: str, request: CardRequest) -> bool:
    if len(set(request.cards)) != len(request.cards) or (
        request.action == "comment" and not request.comment.strip()
    ):
        return False
    with service.db.transaction() as connection:
        current = {v[0]["card_ref"]: v for v in inventory(connection, service.settings).values()}
        if not all(
            ref in current and current[ref][0]["request_status"] != "pending"
            for ref in request.cards
        ):
            return False
        if "goal_finish_ref" in request.model_fields_set:
            from .dashboard_projects import matches_goal_finish_tx

            if request.action != "finish" or not request.goal_finish_ref:
                return False
            selected = {current[ref][2]["id"] for ref in request.cards}
            if not matches_goal_finish_tx(connection, request.goal_finish_ref, selected):
                return False
        for ref in request.cards:
            card, target, row, work = current[ref]
            service._message(
                connection,
                sender_id=sender,
                recipient_id=target["principal_id"],
                recipient_cao_attachment_id=target["id"],
                kind=MessageKind.SYSTEM,
                causation_id="card:" + row["id"],
                idempotency_key="card:" + ref,
                payload={
                    "action": "dashboard_request",
                    "target_attachment": target["id"],
                    "card_ref": ref,
                    "request": request.action,
                    "intent": ACTIONS[request.action],
                    "comment": request.comment,
                    "worker_thread_id": row["id"],
                    "generation": row["generation"],
                    "purpose_version": row["purpose"],
                    "observed_work": list(work or ()),
                    "previous_request": card["card_action"],
                    "handling": "現目的・世代・最新依頼を照合。競合時は古い操作を実行しない。待機予約は次の報告まで保持。外部作用の追加許可なし。",
                },
            )
    return True
