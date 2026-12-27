"""Numerical usage for one authorized Work history. Never copy a native transcript."""

from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from pathlib import Path
from typing import Any
from uuid import UUID

Counts = dict[str, int]


def counts() -> Counts:
    return dict(calls=0, unmeasured=0, input_tokens=0, output_tokens=0, total_tokens=0)


def add(result: Counts, measurement: Any) -> None:
    result["calls"] += 1
    if not isinstance(measurement, dict) or not all(
        type(measurement.get(k)) is int and measurement[k] >= 0
        for k in ("input_tokens", "output_tokens")
    ):
        result["unmeasured"] += 1
        return
    for key in ("input_tokens", "output_tokens"):
        result[key] += measurement[key]
        result["total_tokens"] += measurement[key]


def combine(*parts: Counts) -> Counts:
    return {key: sum(part[key] for part in parts) for key in counts()}


def _worker(db: sqlite3.Connection, work_id: str) -> Counts:
    result = counts()
    # Drive the lookup from the Work's streams, then use the aggregate index.
    rows = db.execute(
        """SELECT s.id, s.terminal_output_id, e.data_json
             FROM worker_output_streams s
             LEFT JOIN events e ON e.aggregate_type='attempt' AND e.aggregate_id=s.attempt_id
                AND e.event_type='worker_output.captured'
                AND (e.data_json->>'$.output_id'=s.terminal_output_id OR
                    (e.data_json->>'$.kind'='message' AND json_type(e.data_json,'$.token_usage') IS NOT NULL
                     AND EXISTS (SELECT 1 FROM worker_output_receipts r
                                 WHERE r.id=e.data_json->>'$.output_id' AND r.stream_id=s.id)))
            WHERE s.work_item_id=?""",
        (work_id,),
    )
    streams, ended = set(), set()
    for stream, terminal, raw in rows:
        streams.add(stream)
        if raw:
            event = json.loads(raw)
            if terminal and event["output_id"] == terminal:
                ended.add(stream)
            add(result, event.get("token_usage"))
    for _ in streams - ended:
        add(result, None)
    # A structured completion can exist even without provider capture.
    for _ in db.execute(
        """SELECT a.id FROM attempts a
           WHERE a.work_item_id=? AND a.completion_claim_json <> '{}'
             AND NOT EXISTS (SELECT 1 FROM worker_output_streams s WHERE s.attempt_id=a.id)""",
        (work_id,),
    ):
        add(result, None)
    return result


def _mapping(obj: Any) -> dict[str, Any]:
    return obj if isinstance(obj, dict) else {}


def _supervisor_turns(
    path: Path,
    thread: str,
    work_id: str,
    links: dict[str, str],
    assignments: dict[str, str],
    accepted: str,
) -> tuple[Counts, Counts]:
    targets: dict[str, set[str]] = defaultdict(set)
    usage: dict[str, Any] = {}
    finished: set[str] = set()
    assigned = False
    final = ""
    with path.open("rb") as source:
        for line in source:
            if not any(
                marker in line
                for marker in (
                    b'"token_usage_record"',
                    b'"item_completed"',
                    b'"task_complete"',
                    b'"turn_aborted"',
                )
            ):
                continue
            record = _mapping(json.loads(line))
            data = _mapping(record.get("payload"))
            turn = data.get("turn_id")
            if not isinstance(turn, str) or not turn:
                continue
            if record.get("type") == "event_msg" and data.get("type") in (
                "task_complete",
                "turn_aborted",
            ):
                # Legacy end events omit thread_id in the selected thread's file.
                # An explicit mismatch can neither finish a turn nor end the scan.
                if data.get("thread_id", thread) != thread:
                    continue
                finished.add(turn)
                if turn == final:
                    break
                continue
            if data.get("thread_id") != thread:
                continue
            if record.get("type") == "token_usage_record":
                # Cumulative within a turn, even if it called several tools.
                usage[turn] = data.get("turn_token_usage")
                continue
            if record.get("type") != "event_msg" or data.get("type") != "item_completed":
                continue
            item = _mapping(data.get("item"))
            if item.get("type") != "McpToolCall" or item.get("server") != "cao_control_plane":
                continue
            tool = item.get("tool")
            if tool == "cao_read_work_history":
                continue
            args = _mapping(item.get("arguments"))
            result = _mapping(_mapping(item.get("result")).get("structuredContent"))
            # Acceptance can issue the next assignment atomically. Its Work
            # ID appears in the instruction receipt, not the disposition.
            task = None
            if tool == "cao_instruct_worker_thread":
                task = _mapping(result.get("task")).get("work_item_id")
            elif tool == "cao_dispose_boundary":
                instruction = _mapping(_mapping(args.get("next_action")).get("next_instruction"))
                key = instruction.get("idempotency_key")
                if isinstance(key, str) and item.get("status") == "completed":
                    task = assignments.get(key)
            if isinstance(task, str) and task:
                targets[turn].add(task)
                assigned |= task == work_id
            direct = args.get("work_item_id")
            if isinstance(direct, str) and direct:
                targets[turn].add(direct)
            ids = args.get("message_ids")
            refs = [args.get("message_id"), args.get("attempt_id"), args.get("boundary_id")]
            if isinstance(ids, list):
                refs.extend(ids)
            for ref in refs:
                if isinstance(ref, str) and ref in links:
                    targets[turn].add(links[ref])
            if tool == "cao_dispose_boundary" and accepted and result.get("id") == accepted:
                targets[turn].add(work_id)
                final = turn
    exclusive, shared = counts(), counts()
    if not assigned:
        add(exclusive, None)
    if accepted and not final:
        add(exclusive, None)
    for turn, works in targets.items():
        if work_id in works:
            add(
                shared if len(works) > 1 else exclusive,
                usage.get(turn) if turn in finished else None,
            )
    return exclusive, shared


def _cao(db: sqlite3.Connection, work_id: str) -> tuple[Counts, Counts]:
    from .session_opener import _history_root

    owner = db.execute(
        """SELECT a.id,a.native_thread_id FROM work_items w
           JOIN cao_session_attachments a ON a.id=w.supervisor_attachment_id WHERE w.id=?""",
        (work_id,),
    ).fetchone()
    missing = counts()
    add(missing, None)
    if not owner:
        return missing, counts()
    attachment, thread = owner
    try:
        if str(UUID(thread)) != thread:
            return missing, counts()
        root = _history_root("codex-app-server")
        paths = [
            path
            for base in ("sessions/*/*/*", "archived_sessions")
            for path in root.glob(f"{base}/rollout-*-{thread}.jsonl")
            if path.is_file()
            and not path.is_symlink()
            and path.resolve().is_relative_to(root.resolve())
        ]
        if len(paths) != 1:
            return missing, counts()
        links = dict(
            db.execute(
                """WITH scoped AS (SELECT id FROM work_items WHERE supervisor_attachment_id=?)
               SELECT id,work_item_id FROM messages WHERE work_item_id IN scoped
               UNION ALL SELECT id,work_item_id FROM attempts WHERE work_item_id IN scoped
               UNION ALL SELECT id,work_item_id FROM boundaries WHERE work_item_id IN scoped""",
                (attachment,),
            )
        )
        assignments = dict(
            db.execute(
                """SELECT i.idempotency_key,w.id FROM cao_session_attachments a
               JOIN idempotency_results i ON i.actor_id=a.principal_id AND i.operation='instruct_worker_thread'
               JOIN work_items w ON w.id=i.result_json->>'$.task.work_item_id'
               WHERE a.id=? AND w.supervisor_attachment_id=a.id""",
                (attachment,),
            )
        )
        accepted = db.execute(
            """SELECT d.id FROM boundary_dispositions d JOIN boundaries b ON b.id=d.boundary_id
               WHERE b.work_item_id=? AND d.kind='accept' ORDER BY d.rowid DESC LIMIT 1""",
            (work_id,),
        ).fetchone()
        return _supervisor_turns(
            paths[0], thread, work_id, links, assignments, accepted[0] if accepted else ""
        )
    except (OSError, ValueError, RecursionError):
        # Missing, rotated or incomplete native history cannot block supervision.
        return missing, counts()


def summarize(db: sqlite3.Connection, work_id: str, reviewers: Counts) -> dict[str, Counts]:
    worker = _worker(db, work_id)
    cao, shared = _cao(db, work_id)
    combined = combine(worker, cao, reviewers)
    return {
        "worker": worker,
        "cao": cao,
        "cao_shared": shared,
        "combined": combined,
        "including_shared": combine(combined, shared),
    }
