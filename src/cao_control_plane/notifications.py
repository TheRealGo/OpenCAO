"""Compact presentation of durable supervisor notifications.

Presentation is sealed with the Message so labels cannot change an already
queued input. Reports, output text and processing authority stay in their
existing records; this module only formats the lookup invitation.
"""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Mapping
from typing import Any

from .projection import sanitize_operator_text

_REPORTS = {
    "completion_claim": ("完了申告", "報告を確認し、受理または継続を判断してください。"),
    "question": ("質問", "質問を確認し、回答または次の対応を決めてください。"),
    "blocker": ("停止要因", "停止要因を確認し、次の対応を決めてください。"),
    "progress": ("進捗報告", "報告を確認してください。"),
    "artifact": ("成果物報告", "成果物の報告を確認してください。"),
}
_ACTIONS = {
    "worker_output": ("回答を自動回収(未検証)", "回答を確認し、受理または継続を判断してください。"),
    "purpose_observation_due": ("引継ぎ済みの確認時刻です", "記録された条件と現在の状況を確認してください。"),
    "assignment_review": ("未達の目的に次の判断が必要です", "管理一覧から未達を確認し、次の指示か保留の根拠を記録してください。"),
    "purpose_continuation": ("次の目的判断待ち", "受理済みの結果を踏まえ、目的への次の対応を決めてください。"),
    "worker_start_unconfirmed": ("実行開始を確認できません", "実行状況を確認し、必要な対応を行ってください。"),
    "worker_start_diagnosed": ("実行状況の診断結果", "診断を確認し、必要な対応を行ってください。"),
    "dashboard_request": ("本人からのカード操作", "受信箱の対象と依頼内容を確認してください。"),
    "cao_command_result_available": ("操作結果を取得しました", "保存された操作結果を確認してください。"),
    "requester_escalation": ("依頼者への相談", "会話を確認し、依頼者にまだ伝えていない質問や再開条件を伝えてください。"),
}


_TECHNICAL_HOLDS = {
    "technical_hold": "技術的な再開条件を確認",
    "runtime_unavailable": "起動時に実行環境を利用できず",
    "runtime_unavailable_activity": "実行環境を利用できず・記録の照合待ち",
    "runtime_unavailable_saved_final": "回答保存済み・実行結果の確定待ち",
    "runtime_dispatch_failed": "実行依頼の処理に失敗",
    "worker_inactive_timeout": "担当の活動確認が期限切れ",
    "runtime_provider_rate_limited": "提供元の利用制限を検出",
}


def is_supervisor_notification(kind: str, payload: Mapping[str, Any]) -> bool:
    return kind in _REPORTS or (
        kind == "system" and (bool(payload.get("boundary_id")) or payload.get("action") in _ACTIONS)
    )


def presentation_tx(
    connection: sqlite3.Connection, *, work_id: str | None, goal_version: int | None,
) -> dict[str, str]:
    row = connection.execute(
        "SELECT p.operator_label, g.title FROM work_items w "
        "JOIN principals p ON p.id=w.assigned_worker_id "
        "JOIN goal_revisions g ON g.work_item_id=w.id AND g.version=? WHERE w.id=?",
        (goal_version, work_id),
    ).fetchone()
    return {
        "worker_label": (sanitize_operator_text(row["operator_label"], limit=80) or "Worker")
        if row is not None else "CAOシステム",
        "task_title": (sanitize_operator_text(row["title"], limit=100) or "作業の報告")
        if row is not None else "操作結果の通知",
    }


def render_notification(message: Mapping[str, Any], payload: Mapping[str, Any]) -> str:
    presentation = payload["notification_presentation"]
    kind = str(message.get("kind", "system"))
    action = str(payload.get("action") or "")
    status, request = _REPORTS.get(kind, _ACTIONS.get(action, (
        "CAOの対応が必要", "状況を確認し、次の対応を決めてください。",
    )))
    origin = presentation.get("recovery_origin")
    if presentation.get("notice_kind") == "recovery_ready":
        status = "状況変化・再判断待ち"
        request = "元の停止理由と新しい根拠を照合し、続行の可否を判断してください。未報告の影響と変化だけを伝えてください。"
    elif origin == "supervision_recovery_incomplete":
        status = "監督判断が未完了"
        request = "元の報告と判断記録を確認し、未報告の影響と再開条件の変化だけを伝えてください。"
    elif origin == "worker_command_outcome_unsettled":
        status = "実行状況が未確定・追加指示は未送信"
        request = "元の配送と実行記録を確認し、結果不明の操作を再送せず、未報告の影響と変化だけを伝えてください。"
    elif presentation.get("notice_kind") == "reported_blocker":
        status, request = "待機条件を記録", "報告された理由と再開条件を確認し、必要な変化を伝えてください。"
    elif isinstance(origin, str) and origin in _TECHNICAL_HOLDS:
        status = _TECHNICAL_HOLDS[origin]
        request = "記録された原因と対応の実施状況を確認し、本人にまだ伝えていない影響や変化だけを伝えてください。"
    elif action == "requester_escalation" and payload.get("disposition") == "wait_system":
        status, request = "CAOが復旧対応中", "復旧を進め、停止原因・影響・再開条件のうち、本人にまだ伝えていない内容や変化を伝えてください。"
    elif presentation.get("notice_kind") == "work_pause":
        status, request = "作業保留", "保留の範囲と再開条件を伝え、未達の目的で進められる次の作業を判断してください。"
    elif message.get("recovery_action") or action == "recover_terminal_worker_attempt":
        status, request = "実行の復旧判断待ち", "保存された状況と復旧手順を確認し、対応してください。"
    label = sanitize_operator_text(presentation.get("worker_label"), limit=80) or "Worker"
    title = sanitize_operator_text(presentation.get("task_title"), limit=100) or "作業の報告"
    return "\n".join((
        f"{label} | {status}",
        f"作業: {title}",
        f"CAOへ: {request}",
        f'報告と処理手順: cao_get_inbox(message_id="{message["id"]}") を読んでください。',
    ))


_INBOX_LINE = r'報告と処理手順: cao_get_inbox\(message_id="(msg_[a-zA-Z0-9]+)"\) を読んでください。'


def notification_message_id(prompt: str) -> str | None:
    match = re.search(rf'(?m)^(?:Delivery message ID: (msg_[a-zA-Z0-9]+)|{_INBOX_LINE})$', prompt)
    return next((value for value in match.groups() if value), None) if match else None


def notification_condition_text(text: str) -> str:
    """Compare only the facts in a verified notification, never the delivery lookup."""
    return re.sub(rf"(?m)^(?:(?:Delivery|Report) message ID:.*|{_INBOX_LINE})(?:\n|$)", "", text)
