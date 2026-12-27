"""Current requester escalation, derived from existing decision and Delivery authority."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping
from typing import Any

from .purpose_continuation import predecessor_attachments_tx

# A reported blocker and a readable answer from a settled provider turn both
# establish that the Worker reached the task. An empty turn proves no answer.
REPORTED_HOLD_SQL = """(b.source_principal_id=a.worker_id AND d.recovery_blocker='' AND (
    b.kind='blocker' OR (b.kind='worker_output' AND EXISTS (
        SELECT 1 FROM worker_output_receipts terminal
        JOIN worker_output_receipts answer ON answer.attempt_id=terminal.attempt_id
            AND answer.stream_id=terminal.stream_id
        WHERE terminal.attempt_id=a.id AND terminal.boundary_id=b.id AND terminal.event_kind='turn_end'
            AND terminal.turn_status='completed' AND terminal.complete=1
            AND answer.phase IN ('final', 'unspecified') AND answer.capture_state='available'
            AND answer.complete=1 AND answer.byte_count>0
    ))
))"""
UNWATCHED_REPORTED_HOLD_SQL = f"({REPORTED_HOLD_SQL} AND COALESCE(r.adapter, '') <> 'codex-app-server')"


def system_recovery_boundary_tx(
    connection: sqlite3.Connection, work: sqlite3.Row
) -> sqlite3.Row | None:
    """Resolve a single exact current CAO-owned recovery, never a history guess."""
    if work["state"] != "waiting_supervisor" or work["attention_owner"] != "cao":
        return None
    rows = connection.execute(
        f"""
        SELECT b.*, d.reason AS recovery_reason, d.instruction AS recovery_plan,
               d.resume_condition, d.recovery_blocker, d.recovery_probe_digest, d.created_at AS waiting_since,
               d.id AS disposition_id, {REPORTED_HOLD_SQL} AS reported_hold,
               {UNWATCHED_REPORTED_HOLD_SQL} AS unwatched_report
        FROM boundaries b
        JOIN boundary_dispositions d ON d.boundary_id = b.id AND d.kind = 'wait_system'
        JOIN attempts a ON a.id = b.attempt_id AND a.work_item_id = b.work_item_id
        LEFT JOIN runtime_sessions r ON r.id = a.runtime_session_id
        JOIN reasoner_turns t ON t.id = d.reasoner_turn_id AND t.boundary_id = b.id
        LEFT JOIN boundary_supersessions s ON s.boundary_id = b.id
        WHERE b.work_item_id = ? AND b.generation = ? AND d.generation = b.generation
          AND b.goal_version = ? AND a.state = 'waiting_supervisor'
          AND a.attempt_number = (SELECT MAX(attempt_number) FROM attempts WHERE work_item_id = ?)
          AND b.goal_packet_digest = a.goal_packet_digest
          AND b.task_packet_digest = a.task_packet_digest
          AND t.state = 'completed' AND t.work_item_id = b.work_item_id
          AND t.generation = b.generation AND t.supervisor_id = ? AND d.decided_by = ?
          AND t.goal_packet_digest = b.goal_packet_digest
          AND t.task_packet_digest = b.task_packet_digest
          AND s.boundary_id IS NULL
          AND NOT EXISTS (
            SELECT 1 FROM boundaries open
            LEFT JOIN boundary_dispositions decision ON decision.boundary_id = open.id
            LEFT JOIN boundary_supersessions replaced ON replaced.boundary_id = open.id
            WHERE open.work_item_id = b.work_item_id AND open.generation = b.generation
              AND decision.id IS NULL AND replaced.boundary_id IS NULL
          )
        LIMIT 2
        """,
        (work["id"], work["generation"], work["goal_version"], work["id"],
         work["supervisor_id"], work["supervisor_id"]),
    ).fetchall()
    return rows[0] if len(rows) == 1 else None


def latest_capacity_refusal_tx(connection: sqlite3.Connection, scope: str, after: int) -> int:
    """A later refusal in the same account/model invalidates an earlier successful check."""
    row = connection.execute(
        """SELECT m.sequence FROM messages m JOIN work_items w ON w.id=m.work_item_id
           JOIN managed_worker_threads t ON t.id=w.managed_worker_thread_id
           JOIN managed_worker_specs s ON s.id=t.managed_spec_id
           WHERE m.sequence>? AND m.kind='system' AND s.provider_scope_digest=? AND json_valid(m.payload_json)
             AND json_extract(m.payload_json,'$.action')='recover_terminal_worker_attempt'
             AND json_extract(m.payload_json,'$.reason')='runtime_provider_rate_limited'
           ORDER BY m.sequence DESC LIMIT 1""", (after, scope),
    ).fetchone()
    return int(row[0]) if row else after


def _capacity_result_source_tx(
    connection: sqlite3.Connection, attachment_id: str, message: Mapping[str, Any],
) -> sqlite3.Row | None:
    payload = message["payload"]
    worker_report = message["kind"] in {"progress", "artifact", "completion_claim", "question", "blocker"}
    captured_result = (
        message["kind"] == "system" and payload.get("action") == "worker_output"
        and payload.get("turn_status") == "completed"
        and (payload.get("capture_state") == "available" or any(
            isinstance(ref, Mapping) and ref.get("complete") and ref.get("digest")
            for ref in payload.get("output_refs") or ()
        ))
    )
    if not (worker_report or captured_result):
        return None

    # Order the initiating input, not the arrival of a possibly delayed report.
    source: sqlite3.Row | None = connection.execute(
        """SELECT spec.provider_scope_digest AS scope, thread.id AS thread_id, MAX(input.sequence) AS started,
                  input.created_at AS started_at
           FROM attempts a JOIN work_items work ON work.id=a.work_item_id
           JOIN managed_worker_threads thread ON thread.id=work.managed_worker_thread_id
           JOIN managed_worker_specs spec ON spec.id=thread.managed_spec_id
           JOIN messages input ON input.attempt_id=a.id AND input.sequence < ?
           WHERE a.id=? AND work.id=? AND work.supervisor_attachment_id=?
             AND spec.provider_scope_digest<>'' AND a.worker_id=?
             AND ((? AND input.kind='assignment') OR input.id IN (SELECT value FROM json_each(?))
                  OR input.id=(SELECT source_message_id FROM worker_output_receipts WHERE id=? AND attempt_id=a.id))
           GROUP BY spec.provider_scope_digest, thread.id""",
        (message["sequence"], message["attempt_id"], message["work_item_id"], attachment_id,
         message["sender_id"], worker_report, json.dumps(payload.get("incorporated_message_ids", [])),
         payload.get("output_id") if captured_result else None),
    ).fetchone()
    return source


def capacity_waits_for_report_tx(
    connection: sqlite3.Connection, supervisor_id: str, attachment_id: str, message: Mapping[str, Any],
) -> tuple[list[str], list[str]]:
    """A current Work may be inspected. After turnover only the enduring Worker is actionable."""
    if message["delivery_state"] in {"handled", "dead", "history_only"}:
        return [], []
    source = _capacity_result_source_tx(connection, attachment_id, message)
    if source is None or latest_capacity_refusal_tx(connection, source["scope"], source["started"]) > source["started"]:
        return [], []
    candidates = connection.execute(
        """SELECT work.*, b.id AS held_boundary FROM work_items work
           JOIN managed_worker_threads thread ON thread.id=work.managed_worker_thread_id
           JOIN managed_worker_specs spec ON spec.id=thread.managed_spec_id
           JOIN boundaries b ON b.work_item_id=work.id AND b.generation=work.generation
           JOIN boundary_dispositions d ON d.boundary_id=b.id AND d.kind='wait_system'
           WHERE work.supervisor_attachment_id=? AND work.state='waiting_supervisor' AND work.attention_owner='cao'
             AND thread.id<>? AND thread.state='active' AND spec.provider_scope_digest=?
             AND json_valid(b.metadata_json) AND json_extract(b.metadata_json,'$.runtime_recovery')=1
             AND json_extract(b.metadata_json,'$.reason')='runtime_provider_rate_limited'
             AND EXISTS (
               SELECT 1 FROM messages refusal WHERE refusal.attempt_id=b.attempt_id
                 AND refusal.kind='system' AND refusal.sequence < ? AND json_valid(refusal.payload_json)
                 AND json_extract(refusal.payload_json,'$.action')='recover_terminal_worker_attempt'
                 AND json_extract(refusal.payload_json,'$.reason')='runtime_provider_rate_limited'
             )
           ORDER BY d.created_at, work.id""",
        (attachment_id, source["thread_id"], source["scope"], source["started"]),
    )
    matches = []
    for work in candidates:
        held = system_recovery_boundary_tx(connection, work)
        if held is not None and held["id"] == work["held_boundary"]:
            matches.append(str(work["id"]))
    predecessors = predecessor_attachments_tx(connection, supervisor_id, attachment_id)
    inherited = [h for h in _inherited_capacity_holds_tx(connection, predecessors)
                 if h["scope"] == source["scope"] and h["since"] < source["started"]]
    if inherited:
        refusal = latest_capacity_refusal_tx(connection, source["scope"], max(h["since"] for h in inherited))
        probe = _capacity_probe_tx(connection, source["scope"], refusal)
        if probe and probe["reason"] != "runtime_provider_capacity_available" and probe["created_at"] >= source["started_at"]:
            return matches, []
    return matches, [h["id"] for h in inherited]


def _capacity_probe_tx(connection: sqlite3.Connection, scope: str, refusal: int) -> sqlite3.Row | None:
    probe: sqlite3.Row | None = connection.execute(
        """SELECT e.created_at, json_extract(e.data_json,'$.reason_code') AS reason FROM events e
           JOIN managed_worker_threads t ON t.id=e.aggregate_id
           JOIN managed_worker_specs s ON s.id=t.managed_spec_id
           WHERE e.aggregate_type='managed_worker_thread' AND e.event_type='system_recovery.observed'
             AND s.provider_scope_digest=? AND json_extract(e.data_json,'$.probe_stage')='provider_capacity'
             AND json_extract(e.data_json,'$.capacity_refusal')=? ORDER BY e.sequence DESC LIMIT 1""",
        (scope, refusal),
    ).fetchone()
    return probe


def _available_capacity_tx(
    connection: sqlite3.Connection, scope: str, attachments: str, since: int,
) -> dict[str, str] | None:
    latest = latest_capacity_refusal_tx(connection, scope, since)
    probe = _capacity_probe_tx(connection, scope, latest)
    if probe and probe["reason"] == "runtime_provider_capacity_available":
        return {"evidence": "provider_probe", "observed_at": probe["created_at"]}
    # Handled reports are still evidence. Match the initiating input with the same
    # rule used by exact inbox lookup, so a delayed answer cannot clear a newer refusal.
    reports = connection.execute(
        """SELECT m.*, w.supervisor_attachment_id FROM messages m JOIN work_items w ON w.id=m.work_item_id
           JOIN managed_worker_threads t ON t.id=w.managed_worker_thread_id
           JOIN managed_worker_specs s ON s.id=t.managed_spec_id
           WHERE m.sequence>? AND w.supervisor_attachment_id IN (SELECT value FROM json_each(?))
             AND s.provider_scope_digest=? AND m.kind IN ('progress','artifact','completion_claim','question','blocker','system')
             AND (m.kind<>'system' OR json_extract(m.payload_json,'$.action')='worker_output')
           ORDER BY m.sequence DESC""", (latest, attachments, scope),
    )
    for row in reports:
        source = _capacity_result_source_tx(connection, row["supervisor_attachment_id"],
                                           {**dict(row), "payload": json.loads(row["payload_json"])})
        if source and source["started"] > latest and (not probe or source["started_at"] > probe["created_at"]):
            return {"evidence": "worker_result", "observed_at": row["created_at"]}
    return None


def worker_waits_for_capacity_tx(connection: sqlite3.Connection, work: sqlite3.Row) -> bool:
    """A rate-limited attempt can release this Worker's lane before it can run again."""
    refusal = connection.execute(
        """SELECT s.provider_scope_digest AS scope, m.sequence
           FROM work_items w JOIN managed_worker_threads t ON t.id=w.managed_worker_thread_id
           JOIN managed_worker_specs s ON s.id=t.managed_spec_id
           JOIN boundaries b ON b.work_item_id=w.id AND b.generation=w.generation AND b.goal_version=w.goal_version
           JOIN messages m ON m.attempt_id=b.attempt_id AND m.work_item_id=w.id AND m.kind='system'
           WHERE w.managed_worker_thread_id=? AND w.supervisor_attachment_id=?
             AND w.state='waiting_supervisor' AND w.attention_owner='cao' AND t.state='active'
             AND s.adapter='claude' AND s.provider_scope_digest<>'' AND b.kind='failure'
             AND json_valid(b.metadata_json) AND json_extract(b.metadata_json,'$.runtime_recovery')=1
             AND json_extract(b.metadata_json,'$.reason')='runtime_provider_rate_limited'
             AND json_valid(m.payload_json) AND json_extract(m.payload_json,'$.action')='recover_terminal_worker_attempt'
             AND json_extract(m.payload_json,'$.reason')='runtime_provider_rate_limited'
           ORDER BY m.sequence DESC LIMIT 1""",
        (work["managed_worker_thread_id"], work["supervisor_attachment_id"]),
    ).fetchone()
    if refusal is None:
        return False
    return _available_capacity_tx(
        connection, refusal["scope"], json.dumps([work["supervisor_attachment_id"]]), refusal["sequence"],
    ) is None


def _inherited_capacity_holds_tx(connection: sqlite3.Connection, predecessors: set[str]) -> list[sqlite3.Row]:
    if not predecessors:
        return []
    holds: list[sqlite3.Row] = connection.execute(
        """SELECT t.id, s.provider_scope_digest AS scope, MAX(refusal.sequence) AS since,
                  w.id AS work_item_id, b.id AS boundary_id, b.attempt_id, d.id AS disposition_id, d.recovery_blocker
           FROM work_items w JOIN managed_worker_threads t ON t.id=w.managed_worker_thread_id
           JOIN managed_worker_specs s ON s.id=t.managed_spec_id
           JOIN boundaries b ON b.work_item_id=w.id AND b.generation=w.generation-1 AND b.goal_version=w.goal_version
           JOIN boundary_dispositions d ON d.boundary_id=b.id AND d.generation=b.generation AND d.kind='wait_system'
           JOIN work_purpose_bindings p ON p.work_item_id=w.id AND p.goal_version=w.goal_version
           JOIN messages refusal ON refusal.attempt_id=b.attempt_id AND refusal.kind='system'
           WHERE w.supervisor_attachment_id IN (SELECT value FROM json_each(?)) AND w.state='canceled'
             AND t.state='active' AND s.provider_scope_digest<>'' AND p.worker_thread_id=t.id
             AND p.purpose_version=(SELECT MAX(version) FROM worker_purpose_revisions WHERE worker_thread_id=t.id)
             AND json_extract(b.metadata_json,'$.runtime_recovery')=1
             AND json_extract(b.metadata_json,'$.reason')='runtime_provider_rate_limited'
             AND json_extract(refusal.payload_json,'$.action')='recover_terminal_worker_attempt'
             AND json_extract(refusal.payload_json,'$.reason')='runtime_provider_rate_limited'
             AND EXISTS (SELECT 1 FROM events e WHERE e.aggregate_type='work_item' AND e.aggregate_id=w.id
                         AND e.event_type='work.canceled' AND json_extract(e.data_json,'$.reason')='cao_conversation_closed')
             AND NOT EXISTS (
                 SELECT 1 FROM work_items newer JOIN events assigned
                   ON assigned.aggregate_type='work_item' AND assigned.aggregate_id=newer.id AND assigned.event_type='work.assigned'
                 -- A sibling already queued when the provider refused this input
                 -- cannot supersede the reset check for that refusal.
                 WHERE newer.managed_worker_thread_id=t.id AND newer.id<>w.id AND assigned.sequence>(
                     SELECT sequence FROM events WHERE aggregate_type='message' AND aggregate_id=refusal.id
                       AND event_type='message.created'))
           GROUP BY t.id, s.provider_scope_digest""", (json.dumps(sorted(predecessors)),),
    ).fetchall()
    return holds


def inherited_capacity_state_tx(
    connection: sqlite3.Connection, attachment_id: str, predecessors: set[str],
) -> tuple[dict[str, dict[str, str]], dict[str, dict[str, Any]]]:
    """Return verified capacity and outstanding reset checks for formally inherited purposes."""
    holds = _inherited_capacity_holds_tx(connection, predecessors)
    attachments = json.dumps(sorted(predecessors | {attachment_id}))
    refusals: dict[str, int] = {}
    for hold in holds:
        scope = hold["scope"]
        refusals[scope] = max(refusals.get(scope, 0), hold["since"])
    evidence = {scope: _available_capacity_tx(connection, scope, attachments, since)
                for scope, since in refusals.items()}
    available = {h["id"]: receipt for h in holds if (receipt := evidence[h["scope"]]) is not None}
    # A refusal on another Worker invalidates shared success evidence, but
    # cannot consume this boundary's scheduled check.
    checks = {}
    for hold in holds:
        last = connection.execute(
            """SELECT json_extract(data_json,'$.retry_at'), json_extract(data_json,'$.capacity_refusal') FROM events
               WHERE aggregate_type='managed_worker_thread' AND aggregate_id=? AND event_type='system_recovery.observed'
                 AND json_extract(data_json,'$.boundary_id')=?
               ORDER BY sequence DESC LIMIT 1""", (hold["id"], hold["boundary_id"]),
        ).fetchone()
        if last and last[0]:
            deadline, refusal = last
            latest = latest_capacity_refusal_tx(connection, hold["scope"], hold["since"])
            if latest != refusal:
                # The newer refusal can extend the wait for the whole scope.
                # Its message sequence uniquely identifies that refusal.
                extended = connection.execute(
                    """SELECT MAX(json_extract(data_json,'$.retry_at')) FROM events
                       WHERE actor_id='' AND event_type='system_recovery.observed'
                         AND json_extract(data_json,'$.capacity_refusal')=?""", (latest,),
                ).fetchone()[0]
                deadline = max(deadline, extended or 0)
            checks[hold["id"]] = {**dict(hold), "provider_reset_at": deadline, "successor_attachment_id": attachment_id}
    return available, checks


def due_inherited_capacity_checks_tx(
    connection: sqlite3.Connection, now: float, *, recording_success: bool = False,
) -> dict[str, dict[str, Any]]:
    # Start from existing reset deadlines. Neither an open chat nor an elapsed deadline
    # grants authority to read or continue a predecessor's Work.
    recipients = connection.execute(
        """WITH RECURSIVE owners(id) AS (
               SELECT w.supervisor_attachment_id FROM events e
               JOIN boundaries b ON b.id=json_extract(e.data_json,'$.boundary_id')
               JOIN work_items w ON w.id=b.work_item_id
               WHERE e.event_type='system_recovery.observed' AND w.state='canceled'
                 AND json_extract(e.data_json,'$.retry_at') BETWEEN 1 AND ?
                 AND NOT EXISTS (SELECT 1 FROM events newer WHERE newer.aggregate_id=e.aggregate_id
                    AND newer.event_type=e.event_type AND newer.sequence>e.sequence
                    AND json_extract(newer.data_json,'$.boundary_id')=b.id)
               UNION SELECT json_extract(h.data_json,'$.to_attachment_id') FROM events h
                 JOIN owners ON owners.id=h.aggregate_id WHERE h.aggregate_type='cao_session_attachment'
                   AND h.event_type='cao.supervision_handed_over'
           ) SELECT a.id,a.principal_id FROM owners JOIN cao_session_attachments a ON a.id=owners.id
             WHERE a.state='active'""", (now,),
    )
    due = {}
    for recipient in recipients:
        predecessors = predecessor_attachments_tx(connection, recipient["principal_id"], recipient["id"])
        available, checks = inherited_capacity_state_tx(connection, recipient["id"], predecessors)
        for check in checks.values():
            # One probe can serve multiple due Workers. Its first successful
            # receipt must not discard the other recipients of that result.
            evidence = available.get(check["id"])
            if evidence and not (recording_success and evidence["evidence"] == "provider_probe"):
                continue
            if check["provider_reset_at"] <= now:
                due[check["work_item_id"]] = check
    return due


def system_recovery_tx(
    connection: sqlite3.Connection, work: sqlite3.Row
) -> dict[str, Any] | None:
    boundary = system_recovery_boundary_tx(connection, work)
    if boundary is None:
        return None
    notice = connection.execute(
        """
        SELECT m.id, delivery.state FROM messages m
        JOIN message_deliveries delivery ON delivery.message_id = m.id
        WHERE m.work_item_id = ? AND m.attempt_id = ? AND m.sender_id = ?
          AND m.kind = 'system' AND json_valid(m.payload_json)
          AND json_extract(m.payload_json, '$.action') = 'requester_escalation'
          AND json_extract(m.payload_json, '$.disposition_id') = ?
          AND json_extract(m.payload_json, '$.disposition') = 'wait_system'
          AND delivery.recipient_id = ?
          AND delivery.recipient_attachment_id IS ?
        ORDER BY m.sequence DESC LIMIT 1
        """,
        (work["id"], boundary["attempt_id"], work["supervisor_id"],
         boundary["disposition_id"], work["supervisor_id"], work["supervisor_attachment_id"]),
    ).fetchone()
    observed = connection.execute(
        "SELECT e.data_json FROM events e JOIN boundaries b ON b.id=json_extract(e.data_json,'$.boundary_id') "
        "WHERE e.event_type = 'system_recovery.observed' AND b.work_item_id = ? "
        "AND b.attempt_id = ? ORDER BY e.sequence DESC LIMIT 1", (work["id"], boundary["attempt_id"]),
    ).fetchone()
    diagnostic = json.loads(observed["data_json"]) if observed and not boundary["unwatched_report"] else {}
    if boundary["unwatched_report"]:
        watch_kind = "none"
    elif boundary["reported_hold"]:
        watch_kind = "input_correlation"
    elif diagnostic.get("probe_stage") == "claude_receipt":
        watch_kind = "runtime_admission"
    elif diagnostic.get("probe_stage") == "provider_capacity":
        watch_kind = "provider_capacity_reset" if diagnostic.get("retry_at") else "provider_capacity_checked"
    else:
        watch_kind = "runtime_admission_and_diagnostics" if boundary["recovery_blocker"] else "runtime_diagnostics"
    return {
        "boundary_id": str(boundary["id"]),
        "owner": "cao", "requester_action_required": False,
        "reason": str(boundary["recovery_reason"]),
        "recovery_plan": str(boundary["recovery_plan"]),
        "resume_condition": str(boundary["resume_condition"]),
        "waiting_since": str(boundary["waiting_since"]),
        "message_id": str(notice["id"]) if notice else "",
        "notification_state": str(notice["state"]) if notice else "unavailable",
        "watch_kind": watch_kind,
        **({"provider_reset_at": diagnostic["retry_at"]} if diagnostic.get("retry_at") else {}),
        "admission_blocker": str(boundary["recovery_blocker"]),
        "diagnostic_state": diagnostic.get("state", "" if boundary["unwatched_report"] else "pending"),
        "diagnostic_code": diagnostic.get("reason_code", ""),
    }


def requester_escalation_tx(
    connection: sqlite3.Connection, work: sqlite3.Row
) -> dict[str, Any] | None:
    if work["state"] == "user_needed":
        pointer, kind = work["user_needed_boundary_id"], "wait_user"
    elif work["state"] == "suspended":
        pointer, kind = work["paused_boundary_id"], "pause"
    else:
        return None
    if not pointer:
        return None
    return escalation_notice_tx(connection, work["id"], pointer, kind)


def escalation_notice_tx(
    connection: sqlite3.Connection, work_id: str, pointer: str, kind: str,
) -> dict[str, Any] | None:
    """Look up the exact notice, including its delivery state, without reviving the Work."""
    row = connection.execute(
        """
        SELECT d.boundary_id, d.reason, d.instruction, d.resume_condition, d.requester_input_kind,
               d.created_at, m.id AS message_id, delivery.state AS notification_state
        FROM boundary_dispositions d
        JOIN boundaries b ON b.id = d.boundary_id
        JOIN work_items w ON w.id = b.work_item_id
        LEFT JOIN messages m
          ON m.sender_id = d.decided_by AND m.work_item_id = w.id
         AND m.attempt_id = b.attempt_id AND m.kind = 'system'
         AND json_valid(m.payload_json)
         AND json_extract(m.payload_json, '$.action') = 'requester_escalation'
         AND json_extract(m.payload_json, '$.disposition_id') = d.id
        LEFT JOIN message_deliveries delivery
          ON delivery.message_id = m.id AND delivery.recipient_id = w.supervisor_id
         AND delivery.recipient_attachment_id IS w.supervisor_attachment_id
        WHERE b.id = ? AND b.work_item_id = ? AND d.kind = ?
        ORDER BY m.sequence DESC LIMIT 1
        """,
        (pointer, work_id, kind),
    ).fetchone()
    if row is None:
        return None
    return {
        "boundary_id": str(row["boundary_id"]),
        "message_id": str(row["message_id"] or ""),
        "reason": str(row["reason"]),
        "decision": str(row["instruction"]),
        "resume_condition": str(row["resume_condition"]),
        "requested_at": str(row["created_at"]),
        "notification_state": str(row["notification_state"] or "unavailable"),
        **({"requester_input_kind": str(row["requester_input_kind"])}
           if row["requester_input_kind"] else {}),
    }


def requester_escalation_delivery_tx(
    connection: sqlite3.Connection, message_id: str
) -> sqlite3.Row | None:
    """Return only the latest notice for a still-current escalation and live owner."""
    row = connection.execute(
        """
        SELECT message.*, delivery.recipient_id, delivery.generation,
               delivery.state AS delivery_state, delivery.recipient_attachment_id,
               attachment.native_thread_id, attachment.generation AS attachment_generation,
               attachment.runtime_session_id, attachment.lease_expires_at,
               json_extract(message.payload_json, '$.source_boundary_id') AS boundary_id
        FROM messages message
        JOIN message_deliveries delivery ON delivery.message_id = message.id
        JOIN work_items work ON work.id = message.work_item_id
        JOIN cao_session_attachments attachment
          ON attachment.id = delivery.recipient_attachment_id
         AND attachment.id = work.supervisor_attachment_id
         AND attachment.principal_id = delivery.recipient_id
        JOIN runtime_sessions runtime ON runtime.id = attachment.runtime_session_id
         AND runtime.principal_id = attachment.principal_id
         AND runtime.native_session_id = attachment.native_thread_id
        WHERE message.id = ? AND message.kind = 'system'
          AND json_valid(message.payload_json)
          AND json_extract(message.payload_json, '$.action') = 'requester_escalation'
          AND work.supervisor_id = delivery.recipient_id
          AND attachment.state = 'active' AND runtime.adapter = 'codex-app-server'
          AND runtime.state NOT IN ('stopped', 'failed', 'missing')
        """,
        (message_id,),
    ).fetchone()
    if row is None:
        return None
    work = connection.execute(
        "SELECT * FROM work_items WHERE id = ?", (row["work_item_id"],)
    ).fetchone()
    assert work is not None
    current = (
        system_recovery_tx(connection, work)
        if json.loads(str(row["payload_json"])).get("disposition") == "wait_system"
        else requester_escalation_tx(connection, work)
    )
    return row if current and current["message_id"] == message_id else None
