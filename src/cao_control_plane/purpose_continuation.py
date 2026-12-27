"""Keep the next purpose decision durable after an accepted task checkpoint.

The existing event ledger owns the obligation and decisions. Messages and
Deliveries remain replaceable wake transport, never business completion.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

from . import futura
from .canonical import canonical_sha256
from .connection_contract import cao_automatic_wake_ready_tx
from .database import utc_now
from .errors import (
    AuthorizationError,
    ConflictError,
    ControlPlaneError,
    NotFoundError,
    ValidationError,
)
from .models import MessageKind, PrincipalRole, PurposeNextActionInput
from .worker_purpose import (
    CONTRIBUTION_KEY,
    confirm_worker_purpose_tx,
    work_purpose_tx,
    worker_purpose_tx,
)

if TYPE_CHECKING:
    from .service import ControlPlane

_REQUIRED = "worker.purpose_continuation_required"
_DECIDED = "worker.purpose_next_action_recorded"
_RECOVERY = "cao.purpose_continuation_recovery_attempted"
_RECOVERY_WAIT = "cao.purpose_continuation_recovery_waiting"
_RECOVERY_OBSERVED = "cao.purpose_continuation_source_observed"
_SUPERVISION_HANDOFF = "cao.supervision_handed_over"


def predecessor_attachments_tx(
    connection: sqlite3.Connection, supervisor_id: str, attachment_id: str,
) -> set[str]:
    """Only full owner-confirmed handoffs join a successor to previous CAO attachments."""
    rows = connection.execute(
        """WITH RECURSIVE predecessors(id) AS (
               VALUES (?)
               UNION
               SELECT h.aggregate_id FROM events h JOIN predecessors p
                 ON json_extract(h.data_json,'$.to_attachment_id') = p.id
               WHERE h.actor_id=? AND h.event_type=? AND h.aggregate_type='cao_session_attachment'
           ) SELECT id FROM predecessors WHERE id<>?""",
        (attachment_id, supervisor_id, _SUPERVISION_HANDOFF, attachment_id),
    )
    return {str(row[0]) for row in rows}


def recovery_condition_tx(
    service: ControlPlane, connection: sqlite3.Connection, value: dict[str, Any], *,
    source_digest: str | None = None, source_status: str | None = None,
) -> dict[str, str]:
    """Only changed inputs/policy can make the same Next decision productive.

    Delivery IDs, native turn IDs, timestamps, review wording, assistant output
    and repeated rejected proposals are deliberately absent from this identity.
    """
    from .instruction_review import REVIEW_POLICY_DIGEST, requester_condition_digest

    row = connection.execute(
        "SELECT snapshot_json,snapshot_digest FROM instruction_reviews WHERE attachment_id=? "
        "AND json_type(snapshot_json, '$.requester_context')='array' ORDER BY rowid DESC LIMIT 1",
        (value["attachment_id"],),
    ).fetchone()
    retained: list[dict[str, Any]] = []
    if row is not None:
        snapshot = json.loads(row["snapshot_json"])
        if canonical_sha256(snapshot) != row["snapshot_digest"]:
            raise ConflictError("Requester source integrity is invalid", reason_code="instruction_review_source_integrity_invalid")
        retained = snapshot["requester_context"]
    artifacts = connection.execute(
        "SELECT DISTINCT artifact.digest FROM artifacts AS artifact JOIN work_items AS work "
        "ON work.id=artifact.work_item_id WHERE work.managed_worker_thread_id=? "
        "ORDER BY artifact.digest",
        (value["worker_thread_id"],),
    ).fetchall()
    diagnosis = connection.execute(
        "SELECT data_json FROM events WHERE aggregate_type='managed_worker_thread' AND aggregate_id=? "
        "AND event_type='system_recovery.observed' ORDER BY sequence DESC LIMIT 1",
        (value["worker_thread_id"],),
    ).fetchone()
    diagnostic = json.loads(diagnosis["data_json"]) if diagnosis else {}
    latest_source = connection.execute(
        "SELECT data_json FROM events WHERE event_type='cao.requester_source_observed' "
        "AND aggregate_id=? ORDER BY sequence DESC LIMIT 1", (value["attachment_id"],),
    ).fetchone()
    if latest_source is not None and source_digest is None:
        observed_source = json.loads(latest_source["data_json"])
        source_digest = observed_source["source_condition_digest"]
        source_status = observed_source["source_status"]
    capability = connection.execute(
        "SELECT data_json FROM events WHERE event_type='cao.native_capability_observed' "
        "AND aggregate_id=? ORDER BY sequence DESC LIMIT 1", (value["attachment_id"],),
    ).fetchone()
    condition = {
        "native_capability_digest": json.loads(capability["data_json"])["digest"] if capability else "",
        "purpose_version": str(value["purpose_version"]),
        "review_policy_digest": REVIEW_POLICY_DIGEST,
        "executable_release_digest": service._purpose_recovery_release_id,
        "source_condition_digest": source_digest if source_digest is not None else requester_condition_digest(retained),
        "source_status": source_status or ("available" if retained else "unavailable"),
        # Content registration is changed evidence to inspect, never acceptance
        # or effect permission. Repeated registration of the same bytes is not.
        "artifact_content_digest": canonical_sha256([row["digest"] for row in artifacts]),
        "runtime_diagnostic_digest": str(diagnostic.get("fingerprint", "")),
    }
    return {**condition, "condition_digest": canonical_sha256(condition)}


def _recover_wake_tx(
    service: ControlPlane, connection: sqlite3.Connection, value: dict[str, Any],
    condition: dict[str, str],
) -> int:
    latest = connection.execute(
        "SELECT data_json,sequence FROM events WHERE event_type=? AND aggregate_type='purpose_continuation' "
        "AND aggregate_id=? AND json_extract(data_json, '$.continuation_generation')=? ORDER BY sequence DESC LIMIT 1",
        (_RECOVERY, value["id"], value["generation"]),
    ).fetchone()
    if latest is not None and json.loads(latest["data_json"])["condition_digest"] == condition["condition_digest"]:
        waiting = connection.execute(
            "SELECT 1 FROM events WHERE event_type=? AND aggregate_id=? "
            "AND json_extract(data_json, '$.continuation_generation')=? "
            "AND json_extract(data_json, '$.recovery_attempt_sequence')=? LIMIT 1",
            (_RECOVERY_WAIT, value["id"], value["generation"], latest["sequence"]),
        ).fetchone()
        if waiting is None:
            service._event(connection, _RECOVERY_WAIT, "purpose_continuation", value["id"], "", {
                **condition, "continuation_generation": value["generation"],
                "recovery_attempt_sequence": latest["sequence"],
                "owner": "control_plane", "reason_code": "purpose_next_condition_unchanged",
                "recovery_action": "observe_native_source_or_policy_change",
            })
        return 0
    service._event(connection, _RECOVERY, "purpose_continuation", value["id"], "", {
        **condition, "continuation_generation": value["generation"],
    })
    service._message(
        connection, sender_id=value["supervisor_id"], recipient_id=value["supervisor_id"],
        kind=MessageKind.SYSTEM,
        payload={"action": "purpose_continuation", "purpose_continuation_id": value["id"],
                 "continuation_generation": value["generation"], "worker_thread_id": value["worker_thread_id"],
                 "purpose_version": value["purpose_version"], "recovery_condition_digest": condition["condition_digest"]},
        work_item_id=value["source_work_item_id"], attempt_id=value["source_attempt_id"],
        goal_version=value["source_goal_version"],
        idempotency_key=f"purpose-condition:{value['id']}:{value['generation']}:{latest['sequence'] if latest else 0}:{condition['condition_digest']}",
    )
    return 1


def pending_recovery_probes(service: ControlPlane) -> list[dict[str, Any]]:
    """Machine source repair runs outside transactions, without model wakeups."""
    rows = service.db.fetchall(
        "SELECT DISTINCT event.aggregate_id, attachment.native_thread_id FROM events AS event "
        "JOIN events AS required ON required.aggregate_id=event.aggregate_id AND required.event_type=? "
        "JOIN cao_session_attachments AS attachment ON attachment.id=json_extract(required.data_json, '$.attachment_id') "
        "WHERE event.event_type=? AND attachment.state='active' ORDER BY event.aggregate_id",
        (_REQUIRED, _RECOVERY_WAIT),
    )
    result = []
    with service.db.transaction() as connection:
        for row in rows:
            value = get_tx(connection, row["aggregate_id"])
            if (value["state"] == "pending"
                    and value.get("technical_recovery", {}).get("status") == "waiting_dependency_change"):
                result.append({"continuation_id": value["id"], "generation": value["generation"],
                               "native_thread_id": row["native_thread_id"]})
    return result


def record_recovery_probe(
    service: ControlPlane, candidate: dict[str, Any], *, source_digest: str, source_status: str,
) -> int:
    with service.db.transaction() as connection:
        value = get_tx(connection, candidate["continuation_id"])
        if value["state"] != "pending" or value["generation"] != candidate["generation"]:
            return 0
        observed = {"source_status": source_status, "source_condition_digest": source_digest,
                    "continuation_generation": value["generation"]}
        prior = connection.execute(
            "SELECT data_json FROM events WHERE event_type=? AND aggregate_id=? ORDER BY sequence DESC LIMIT 1",
            (_RECOVERY_OBSERVED, value["id"]),
        ).fetchone()
        if prior is None or json.loads(prior["data_json"]) != observed:
            service._event(connection, _RECOVERY_OBSERVED, "purpose_continuation", value["id"], "", observed)
        if source_status != "available":
            return 0
        if not cao_automatic_wake_ready_tx(connection, value["attachment_id"]):
            return 0
        # An admitted or unknown wake is never replaced by a background probe.
        active = connection.execute(
            "SELECT 1 FROM messages AS message JOIN message_deliveries AS delivery ON delivery.message_id=message.id "
            "WHERE json_extract(message.payload_json, '$.purpose_continuation_id')=? "
            "AND json_extract(message.payload_json, '$.continuation_generation')=? "
            "AND delivery.state NOT IN ('handled','dead') LIMIT 1",
            (value["id"], value["generation"]),
        ).fetchone()
        if active:
            return 0
        condition = recovery_condition_tx(service, connection, value, source_digest=source_digest, source_status=source_status)
        return _recover_wake_tx(service, connection, value, condition)


def inventory_sequences_tx(connection: sqlite3.Connection) -> dict[str, list[int]] | None:
    """Narrow repeated ledger reads to candidates in this list's SQLite snapshot."""
    sequences: dict[str, list[int]] = {}
    for row in connection.execute(
        """SELECT sequence, json_valid(data_json) AS valid,
                  CASE WHEN json_valid(data_json) THEN json_extract(data_json,'$.worker_thread_id') END AS thread,
                  CASE WHEN json_valid(data_json) THEN json_extract(data_json,'$.next_purpose_digest') END AS successor
           FROM events WHERE aggregate_type='purpose_continuation' AND event_type IN (?,?)""",
        (_REQUIRED, _DECIDED),
    ):
        if not row["valid"]:
            return None  # Keep the original readers' handling of malformed historical evidence.
        for key in (row["thread"], row["successor"]):
            if isinstance(key, str) and key:
                sequences.setdefault(key, []).append(row["sequence"])
    return sequences


def _ledger_source(sequences: list[int] | None) -> tuple[str, tuple[str, ...]]:
    if sequences is None:
        return "events", ()
    # Use the sequence primary key. Otherwise SQLite can prefer scanning the
    # aggregate-type index for every Worker, even with a short candidate list.
    return (
        "(SELECT * FROM events NOT INDEXED WHERE sequence IN (SELECT value FROM json_each(?)))",
        (json.dumps(sequences),),
    )


def _latest_purpose_state_tx(
    connection: sqlite3.Connection, thread_id: str, version: int, *, sequences: list[int] | None = None,
) -> sqlite3.Row | None:
    source, params = _ledger_source(sequences)
    row: sqlite3.Row | None = connection.execute(
        f"SELECT * FROM {source} WHERE aggregate_type='purpose_continuation' AND event_type=? "
        "AND json_extract(data_json, '$.worker_thread_id')=? "
        "AND json_extract(data_json, '$.purpose_version')=? "
        "AND json_extract(data_json, '$.kind') IN ('pause', 'resume', 'achieved', 'reconsider') ORDER BY sequence DESC LIMIT 1",
        (*params, _DECIDED, thread_id, version),
    ).fetchone()
    return row


def require_assignable_tx(connection: sqlite3.Connection, thread_id: str) -> None:
    purpose = worker_purpose_tx(connection, thread_id)
    if purpose is not None:
        pause = _latest_purpose_state_tx(connection, thread_id, int(purpose["version"]))
        if pause is not None and json.loads(pause["data_json"])["kind"] == "pause":
            raise ConflictError(
                "The requester explicitly paused this purpose; record requester-directed resumption first. "
                "When its authorized condition is met, use the resume_decision on cao_list_managed_workers.",
                reason_code="worker_purpose_paused",
            )
        if pause is not None and json.loads(pause["data_json"])["kind"] == "achieved":
            raise ConflictError(
                "This fixed purpose is achieved; record a requester-directed new purpose before assigning more Work",
                reason_code="worker_purpose_achieved",
            )


def get_tx(connection: sqlite3.Connection, continuation_id: str) -> dict[str, Any]:
    row = connection.execute(
        "SELECT * FROM events WHERE aggregate_type = 'purpose_continuation' "
        "AND aggregate_id = ? AND event_type = ? ORDER BY sequence LIMIT 1",
        (continuation_id, _REQUIRED),
    ).fetchone()
    if row is None:
        raise NotFoundError("purpose continuation", continuation_id)
    value: dict[str, Any] = json.loads(row["data_json"])
    value.update(id=continuation_id, generation=1, state="pending", created_at=row["created_at"])
    decision = connection.execute(
        "SELECT data_json FROM events WHERE aggregate_type = 'purpose_continuation' "
        "AND aggregate_id = ? AND event_type = ? ORDER BY sequence DESC LIMIT 1",
        (continuation_id, _DECIDED),
    ).fetchone()
    if decision is not None:
        value.update(json.loads(decision["data_json"]))
    if value["state"] in {"assigned", "achieved"}:
        return value
    try:
        purpose = worker_purpose_tx(connection, str(value["worker_thread_id"]))
    except ConflictError:
        value["state"] = "invalid"
        return value
    if purpose is None or purpose["version"] != value["purpose_version"]:
        value["state"] = "superseded"
    pause = _latest_purpose_state_tx(
        connection, value["worker_thread_id"], int(value["purpose_version"])
    )
    if value["state"] != "superseded" and pause is not None:
        final = json.loads(pause["data_json"])
        if final["kind"] == "achieved":
            value.update(
                state="achieved",
                purpose_achievement_id=pause["aggregate_id"],
                reason=final["reason"],
                evidence=final["evidence"],
                criterion_assessments=final["criterion_assessments"],
            )
            return value
    if (
        value["state"] != "superseded"
        and pause is not None
        and json.loads(pause["data_json"])["kind"] == "pause"
    ):
        value["state"] = "paused"
        return value
    if value["state"] == "paused" and pause is not None:
        value["state"] = "pending"
    attachment = connection.execute(
        "SELECT state FROM cao_session_attachments WHERE id = ?", (value["attachment_id"],)
    ).fetchone()
    if attachment is None or attachment["state"] != "active":
        value["state"] = "stopped"
    if value["state"] == "pending":
        recovery = connection.execute(
            "SELECT data_json FROM events WHERE aggregate_type='purpose_continuation' AND aggregate_id=? "
            "AND event_type IN (?,?) AND json_extract(data_json, '$.continuation_generation')=? "
            "ORDER BY sequence DESC LIMIT 1",
            (value["id"], _RECOVERY, _RECOVERY_WAIT, value["generation"]),
        ).fetchone()
        if recovery is not None:
            data = json.loads(recovery["data_json"])
            value["technical_recovery"] = {
                "owner": "control_plane", "condition_digest": data["condition_digest"],
                "status": "waiting_dependency_change" if "recovery_action" in data else "wake_scheduled",
                "next_action": "restore_native_source_or_correct_review_contract",
            }
    return value


def public_view(value: dict[str, Any]) -> dict[str, Any]:
    return {
        key: value[key]
        for key in (
            "id",
            "generation",
            "state",
            "worker_thread_id",
            "purpose_version",
            "source_work_item_id",
            "source_review_id",
            "created_at",
            "next_work_item_id",
            "prior_next_work_item_id",
            "purpose_achievement_id",
            "resume_at",
            "resume_condition",
            "requester_input_kind",
            "reason",
            "evidence",
            "criterion_assessments",
            "technical_recovery",
        )
        if key in value
    }


def for_work_tx(connection: sqlite3.Connection, work_id: str) -> list[dict[str, Any]]:
    rows = connection.execute(
        "SELECT aggregate_id FROM events WHERE event_type = ? "
        "AND aggregate_type = 'purpose_continuation' "
        "AND json_extract(data_json, '$.source_work_item_id') = ? ORDER BY sequence DESC",
        (_REQUIRED, work_id),
    ).fetchall()
    return [public_view(get_tx(connection, str(row["aggregate_id"]))) for row in rows]


def progress_tx(
    connection: sqlite3.Connection, purpose: dict[str, Any] | None,
    owners: set[str] | None, *, include_tasks: bool = False, include_sources: bool = False,
    inventory: dict[str, list[int]] | None = None,
) -> dict[str, Any] | None:
    """Read the existing evidence ledger. A task verdict never implies business success."""
    if not purpose or not purpose.get("contract"):
        return None
    thread, version = purpose["worker_thread_id"], purpose["version"]
    plan = futura.rehearsal_tx(connection, purpose)
    criteria: dict[str, dict[str, Any]] = {
        item["id"]: {"verdict": "unverified"} for item in purpose["contract"]["criteria"]
    }
    # A recipient correction carries the latest checked evidence, never a
    # completion verdict, prior authority, or an instruction to an old target.
    # Recheck source visibility on every read, including after handoff.
    if version > 1 and purpose["contract"].get("case_step"):
        for row in connection.execute(
            """SELECT c.key, c.value, w.supervisor_attachment_id
               FROM events e JOIN json_each(e.data_json,'$.carried_assessments') c
               JOIN work_items w ON w.id=c.value->>'work_item_id'
               WHERE e.aggregate_type='worker_thread' AND e.aggregate_id=?
                 AND e.event_type='worker.purpose_defined' AND e.data_json->>'purpose_digest'=?""",
            (thread, purpose["digest"]),
        ):
            if row["key"] in criteria and (owners is None or row["supervisor_attachment_id"] in owners):
                criteria[row["key"]] = json.loads(row["value"])
    result: dict[str, Any] = {"version": version, "criteria": criteria}
    if plan:
        result["rehearsal"] = plan
    # Only exact handoffs may contribute across Workers. Equal labels or identical
    # contracts without an explicit successor are not a link.
    ledger, params = _ledger_source(
        None if inventory is None else inventory.get(thread, []) + inventory.get(purpose["digest"], [])
    )
    decisions = connection.execute(
        f"""SELECT d.data_json, d.correlation_id, w.supervisor_attachment_id, d.sequence, d.aggregate_id,
                  rejected.review_id AS rejected_review
           FROM {ledger} d JOIN work_items w ON w.id=d.correlation_id
           LEFT JOIN events origin ON origin.aggregate_type=d.aggregate_type
             AND origin.aggregate_id=d.aggregate_id AND origin.event_type=?
           LEFT JOIN requester_decisions rejected ON rejected.review_id=origin.data_json->>'source_review_id'
             AND rejected.verdict='rejected'
           WHERE d.aggregate_type='purpose_continuation' AND d.event_type=?
             AND json_extract(d.data_json,'$.kind') IS NOT NULL
             AND ((json_extract(d.data_json,'$.worker_thread_id')=?
                   AND json_extract(d.data_json,'$.purpose_version')=?)
               OR json_extract(d.data_json,'$.next_purpose_digest')=?)
           UNION ALL
           SELECT e.data_json, r.work_item_id, w.supervisor_attachment_id, e.sequence, e.aggregate_id, NULL
           FROM events e JOIN reviews r ON r.id=e.data_json->>'failure_review_id'
           JOIN work_items w ON w.id=r.work_item_id
           WHERE e.aggregate_type='worker_thread' AND e.aggregate_id=?
             AND e.event_type='worker.purpose_rehearsed' AND e.data_json->>'purpose_digest'=?
           ORDER BY sequence""",
        (*params, _REQUIRED, _DECIDED, thread, version, purpose["digest"], thread, purpose["digest"]),
    )
    for row in decisions:
        if owners is not None and row["supervisor_attachment_id"] not in owners:
            continue
        decision = json.loads(row["data_json"])
        source = row["correlation_id"]
        if decision.get("failure_review_id"):
            # A partial result can be disproved before achievement. Preserve the
            # current hold/decision and allow later real evidence to supersede it.
            for key in decision["invalidated"]:
                if key in criteria:
                    criteria[key] = {"verdict": "unverified", "work_item_id": source,
                                     "evidence": "Direct failure requires a fresh check."}
            continue
        result.pop("learning_guidance", None)
        result["last_decision"] = {
            "work_item_id": source, "kind": decision["kind"], "reason": decision["reason"],
            "next_work_item_id": decision.get("next_work_item_id"),
        }
        for field in ("observation_sources", "outcome_sources", "outcome_finding"):
            if field in decision:
                result["last_decision"][field] = decision[field]
        if owners and not include_tasks and decision["kind"] == "wait_user":
            result["last_decision"]["resume_condition"] = decision.get("resume_condition", "")
        if decision.get("replan_required"):
            revision = _correction_plan_tx(connection, purpose, decision["counterevidence_review_id"])
            if revision is None:
                result["replan_pending"] = True
            else:
                if revision.get("lesson_review_required") and not connection.execute(
                    "SELECT 1 FROM events WHERE event_type='supervision_memory.remembered' "
                    "AND data_json->>'source_work_item_id'=? AND data_json->>'scope'='project' "
                    "AND sequence>? LIMIT 1", (source, row["sequence"]),
                ).fetchone():
                    result["learning_guidance"] = (
                        "CAO: reassess the counterexample against the requested outcome. "
                        "Author any verified reusable correction with cao_remember_memory before replanning."
                    )
                for key in revision["invalidated"]:
                    if key in criteria:
                        criteria[key] = {"verdict": "unverified", "work_item_id": source,
                                         "evidence": decision["reason"]}
        for item in decision.get("criterion_assessments", []):
            key = item["criterion_id"]
            if key in criteria:
                criteria[key] = {
                    "verdict": item.get("verdict") or ("met" if decision["kind"] == "achieved" else "unverified"),
                    "evidence": item["evidence"], "work_item_id": source,
                }
                origin = decision.get("observation_sources", {}).get(key, {})
                if origin:
                    criteria[key]["work_item_id"] = origin["work_item_id"]
                # An achieved decision has its own scoped correction/rehearsal.
                # Partial checkpoints have no such event on requester rejection.
                if row["rejected_review"] and decision["kind"] != "achieved" and criteria[key]["verdict"] == "met":
                    criteria[key] = {"verdict": "unverified", "work_item_id": source,
                                     "evidence": "Requester rejected this measurement. Verify it again."}
                    if include_sources:
                        result.setdefault("rejected_sources", {}).setdefault(row["aggregate_id"], []).append(key)
                if include_sources:
                    criteria[key]["continuation_id"] = origin.get("continuation_id", row["aggregate_id"])
    futura.project_tx(connection, purpose, result)
    if include_tasks:
        tasks = connection.execute(
            """SELECT g.work_item_id, g.version, g.metadata_json, w.supervisor_attachment_id,
                      w.goal_version, w.state, r.verdict
               FROM work_items w JOIN work_purpose_bindings b ON b.work_item_id=w.id
               JOIN goal_revisions g ON g.work_item_id=b.work_item_id AND g.version=b.goal_version
               LEFT JOIN reviews r ON r.rowid=(SELECT max(rowid) FROM reviews
                   WHERE work_item_id=g.work_item_id AND goal_version=g.version
                     AND goal_packet_digest=g.packet_digest)
               WHERE w.managed_worker_thread_id=? AND b.worker_thread_id=? AND b.purpose_version=?
               ORDER BY g.rowid DESC""",
            (thread, thread, version),
        )
        for task in tasks:
            if owners is not None and task["supervisor_attachment_id"] not in owners:
                continue
            link = json.loads(task["metadata_json"]).get(CONTRIBUTION_KEY)
            if not link:
                continue  # no guesses about assignments made before links existed
            for key in link["criterion_ids"]:
                if key in criteria:
                    criteria[key].setdefault("tasks", []).append({
                        "work_item_id": task["work_item_id"], "goal_version": task["version"],
                        "state": task["state"] if task["goal_version"] == task["version"] else "superseded",
                        "review": task["verdict"],
                    })
    return result


def reports_pending_tx(
    connection: sqlite3.Connection, principal: str, attachment: str, *, exclude_message_id: str = "",
) -> bool:
    return connection.execute(
        """SELECT 1 FROM message_deliveries
           WHERE recipient_id=? AND recipient_attachment_id=? AND message_id<>?
             AND (state IN ('queued','leased','delivered')
               OR (state='dispatched' AND lease_until>?)) LIMIT 1""",
        (principal, attachment, exclude_message_id, utc_now()),
    ).fetchone() is not None


def unassigned_tx(
    connection: sqlite3.Connection, thread: str, progress: dict[str, Any], owners: set[str],
) -> bool:
    """A predecessor's gap is visible only through a formal handoff."""
    row = connection.execute(
        """SELECT supervisor_attachment_id FROM worker_purpose_revisions
           WHERE worker_thread_id=? AND version=?
             AND NOT EXISTS (SELECT 1 FROM work_items WHERE managed_worker_thread_id=?
                             AND state IN ('open','active','waiting_review'))
             AND NOT EXISTS (SELECT 1 FROM work_items WHERE id=?
                             AND state IN ('open','active','waiting_review','waiting_supervisor'))""",
        (thread, progress["version"], thread, progress.get("last_decision", {}).get("next_work_item_id")),
    ).fetchone()
    return bool(row and row[0] in owners)


HOLD_GUIDANCE = (
    "Check hold_decision on cao_list_managed_workers. Only for an explicit requester pause or a still "
    "unanswered inherited requester question blocking all remaining work, pass its fields to "
    "cao_record_purpose_next_action with reason, evidence, resume_condition and idempotency_key. "
    "Never infer a hold from cancellation, ask twice or wait for technical recovery. "
)


EXTERNAL_WAIT_GUIDANCE = (
    "Only for an unassigned Worker without a continuation ID, when every ready condition is "
    "externally blocked now and no action is possible, quote each ready rehearsal step exactly "
    "on its own line: <last 8 Worker ID characters> 保留理由 <external_wait.blocked_by> "
    "再開条件 <prerequisite> (or Blocked by and Resume when). "
    "A possible dependency is not evidence of a current blocker. Never change a purpose to defer work. "
)


class ReportGap(NamedTuple):
    pending: list[str]
    waits: frozenset[tuple[str, str]]
    can_record_hold: bool


def ready_waits(progress: dict[str, Any]) -> frozenset[tuple[str, str]]:
    """One external dependency cannot excuse another independent, runnable step."""
    ready = progress.get("ready_conditions")
    if not ready or progress.get("replan_pending") or progress.get("needs_scene"):
        return frozenset()
    waits = {
        step["criterion_id"]: (step["external_wait"]["blocked_by"], step["prerequisite"])
        for step in progress.get("rehearsal", []) if step.get("external_wait")
    }
    if not set(ready).issubset(waits):
        return frozenset()
    return frozenset(waits[key] for key in ready)


def filter_requester_waits_tx(
    connection: sqlite3.Connection, attachment: str, thread: str, progress: dict[str, Any],
) -> bool:
    """Narrow only the last-report projection. A fresh requester turn may supply the answer."""
    from .requester_escalation import requester_escalation_tx

    ready = progress.get("ready_conditions")
    if not ready or progress.get("replan_pending") or progress.get("verify_outcome"):
        return True
    waiting: set[str] = set()
    for work in connection.execute(
        """SELECT w.*, g.metadata_json AS goal_metadata FROM work_items w
           JOIN work_purpose_bindings p ON p.work_item_id=w.id AND p.goal_version=w.goal_version
           JOIN goal_revisions g ON g.work_item_id=w.id AND g.version=w.goal_version
           JOIN boundaries b ON b.id=w.user_needed_boundary_id AND b.work_item_id=w.id
               AND b.generation=w.generation AND b.goal_packet_digest=g.packet_digest
           WHERE w.state='user_needed' AND w.attention_owner='user' AND w.supervisor_attachment_id=?
             AND w.managed_worker_thread_id=? AND p.worker_thread_id=w.managed_worker_thread_id
             AND p.purpose_version=?""", (attachment, thread, progress["version"]),
    ):
        notice = requester_escalation_tx(connection, work)
        if notice and notice["notification_state"] == "handled":
            link = json.loads(work["goal_metadata"]).get(CONTRIBUTION_KEY)
            if link:
                waiting.update(link["criterion_ids"])
    progress["ready_conditions"] = [key for key in ready if key not in waiting]
    return bool(progress["ready_conditions"])


def last_report_gaps_tx(connection: sqlite3.Connection, session: str) -> dict[str, ReportGap] | None:
    """None defers the check. Only an empty mapping confirms no outstanding gaps."""
    from .requester_escalation import inherited_capacity_state_tx

    rows = connection.execute(
        """SELECT a.id, a.principal_id FROM cao_session_attachments a JOIN principals p ON p.id=a.principal_id
           WHERE a.native_thread_id=? AND a.state='active' AND p.role='cao'""", (session,),
    ).fetchall()
    if len(rows) != 1:
        return None
    attachment, principal = rows[0]
    if reports_pending_tx(connection, principal, attachment):
        return None
    prior = predecessor_attachments_tx(connection, principal, attachment)
    owners = prior | {attachment}
    available, checking = inherited_capacity_state_tx(connection, attachment, prior)
    scheduled = inherited_observations_tx(connection, attachment)
    gaps: list[tuple[int, int, str, ReportGap]] = []
    for row in connection.execute(
        """SELECT t.id FROM managed_worker_threads t JOIN managed_worker_specs s ON t.managed_spec_id=s.id
           JOIN cao_session_attachments a ON a.id=s.attachment_id
           WHERE t.state='active' AND a.principal_id=? AND a.project_scope_digest=(
               SELECT project_scope_digest FROM cao_session_attachments WHERE id=?)
           AND NOT EXISTS (SELECT 1 FROM message_deliveries WHERE recipient_id=s.principal_id
               AND state IN ('queued','leased','dispatched','delivered','acknowledged'))
           AND NOT EXISTS (SELECT 1 FROM work_items WHERE managed_worker_thread_id=t.id
               AND state IN ('waiting_supervisor','suspended'))""", (principal, attachment),
    ):
        thread = row[0]
        if thread in scheduled or thread in checking or thread in available:
            continue
        supervisor = worker_summary_tx(connection, thread, decision_owners=owners)
        pending = []
        if supervisor["state"] == "pending":
            pending = [v["id"] for v in pending_for_worker_tx(connection, thread, attachment)
                       if v["state"] == "pending"]
            if not pending:
                continue
        elif supervisor["state"] not in {"none", "assigned", "stopped"}:
            continue
        progress = progress_tx(connection, worker_purpose_tx(connection, thread), owners)
        if not progress or not (progress["remaining"] or progress.get("verify_outcome")):
            continue
        if not unassigned_tx(connection, thread, progress, owners):
            continue
        if not pending and not filter_requester_waits_tx(connection, attachment, thread, progress):
            continue
        hint = assignment_priority_tx(connection, thread, progress["version"], owners)
        if hint.get("last_card_direction") not in {"wait", "finish"}:
            gap = ReportGap(pending, frozenset() if pending else ready_waits(progress), "hold_decision" in supervisor)
            gaps.append((*priority_key(hint), thread, gap))
    return {thread: gap for _, _, thread, gap in sorted(gaps)}


def recover_assignment_review_tx(
    service: ControlPlane, connection: sqlite3.Connection, session: str, source: str,
) -> Literal["keep", "clear", "sent"]:
    """Reopen supervision once. Only a completed check may retire a stale hint."""
    key = f"assignment-review:{source}"
    row = connection.execute(
        """SELECT a.id, a.principal_id FROM cao_session_attachments a
           JOIN message_deliveries d ON d.recipient_attachment_id=a.id AND d.recipient_id=a.principal_id
           JOIN messages m ON m.id=d.message_id
           WHERE a.state='active' AND a.native_thread_id=? AND m.id=?
             AND d.delivered_at IS NOT NULL AND d.state IN ('handled','acknowledged')
             AND coalesce(json_extract(m.payload_json,'$.action'),'')<>'assignment_review'
             AND NOT EXISTS (SELECT 1 FROM messages WHERE sender_id=a.principal_id AND idempotency_key=?)""",
        (session, source, key),
    ).fetchone()
    if not row or not cao_automatic_wake_ready_tx(connection, row[0]):
        return "keep"
    try:
        gaps = last_report_gaps_tx(connection, session)
    except sqlite3.OperationalError as error:
        # Keep this receipt for the next ordinary pass. A failed optional read
        # must not roll back unrelated supervision or authorize a wake.
        code = getattr(error, "sqlite_errorcode", None)
        if not connection.in_transaction or (
            code is not None and (code & 0xFF) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
        ):
            raise
        return "keep"
    if gaps is None:
        return "keep"
    if not gaps:
        return "clear"
    service._message(
        connection, sender_id=row[1], recipient_id=row[1], recipient_cao_attachment_id=row[0],
        kind=MessageKind.SYSTEM, causation_id=source, idempotency_key=key,
        payload={"action": "assignment_review", "reason": "supervision_action_missing"},
    )
    return "sent"


def priority_key(hint: dict[str, Any]) -> tuple[int, int]:
    return ({"high": 0, "low": 2}.get(hint.get("requested_priority", ""), 1),
            -hint.get("last_task_priority", 50))


def assignment_priority_tx(
    connection: sqlite3.Connection, thread: str, version: int, owners: set[str],
) -> dict[str, Any]:
    """Priority hints for a free Worker, never authority to assign or resume."""
    hints: dict[str, Any] = {}
    task = connection.execute(
        """SELECT w.priority, w.supervisor_attachment_id, w.state, w.created_at
           FROM work_purpose_bindings b JOIN work_items w
             ON w.id=b.work_item_id AND w.goal_version=b.goal_version
           WHERE b.worker_thread_id=? AND b.purpose_version=?
           ORDER BY w.rowid DESC LIMIT 1""", (thread, version),
    ).fetchone()
    if task and task["supervisor_attachment_id"] in owners:
        hints.update(last_task_priority=task["priority"], last_task_state=task["state"])
    # An unrelated later comment must not erase a handled priority request.
    requests = connection.execute(
        """SELECT json_extract(m.payload_json,'$.request'), d.recipient_attachment_id, m.created_at
           FROM messages m JOIN message_deliveries d ON d.message_id=m.id
           JOIN principals sender ON sender.id=m.sender_id AND sender.role='dashboard'
           WHERE m.causation_id=? AND m.kind='system' AND d.state='handled'
             AND json_extract(m.payload_json,'$.action')='dashboard_request'
             AND json_extract(m.payload_json,'$.target_attachment')=d.recipient_attachment_id
             AND json_extract(m.payload_json,'$.purpose_version')=?
           ORDER BY m.sequence DESC""", ("card:" + thread, version),
    )
    for request, owner, created in requests:
        if owner not in owners:
            continue
        if request in {"high", "normal", "low"}:
            hints.setdefault("requested_priority", request)
        elif request in {"start", "wait", "finish"} and (not task or created >= task["created_at"]):
            hints.setdefault("last_card_direction", request)
    return hints


def _inherited_hold_tx(
    connection: sqlite3.Connection, value: dict[str, Any], owners: set[str],
) -> dict[str, Any] | None:
    """An orphaned assignment or question can carry a hold, never authority over old Work."""
    if value["attachment_id"] not in owners or value.get("kind") not in {"continue", "wait_user"}:
        return None
    thread, version = value["worker_thread_id"], value["purpose_version"]
    if not connection.execute(
        """SELECT 1 FROM cao_session_attachments a JOIN managed_worker_threads t ON t.id=?
           WHERE a.id=? AND a.state='revoked' AND t.state='active'""", (thread, value["attachment_id"]),
    ).fetchone():
        return None
    # The latest decision must still describe the gap. Close is not by itself a hold.
    latest = connection.execute(
        """SELECT aggregate_id, sequence FROM events WHERE aggregate_type='purpose_continuation'
           AND event_type=? AND json_extract(data_json,'$.worker_thread_id')=?
           AND json_extract(data_json,'$.purpose_version')=? ORDER BY sequence DESC LIMIT 1""",
        (_DECIDED, thread, version),
    ).fetchone()
    if not latest or latest["aggregate_id"] != value["id"] or connection.execute(
        """SELECT 1 FROM work_items w JOIN events e ON e.aggregate_id=w.id AND e.event_type='work.assigned'
           WHERE w.managed_worker_thread_id=? AND e.sequence>? LIMIT 1""", (thread, latest["sequence"]),
    ).fetchone():
        return None
    ref = {"continuation_id": value["id"], "expected_generation": value["generation"],
           "expected_purpose_version": version}
    question = None
    if value["kind"] == "wait_user" and value["state"] == "stopped":
        question = value
    elif value["state"] == "assigned":
        from .requester_escalation import escalation_notice_tx

        # Conversation close clears the pointer and advances the Work generation once.
        # Do not inherit an earlier question that was answered, superseded or canceled separately.
        work = connection.execute(
            """SELECT w.id, b.id AS question FROM work_items w
               LEFT JOIN boundaries b ON b.work_item_id=w.id AND b.generation=w.generation-1
                 AND b.goal_version=w.goal_version
                 AND EXISTS (SELECT 1 FROM boundary_dispositions d WHERE d.boundary_id=b.id
                             AND d.generation=b.generation AND d.kind='wait_user')
                 AND NOT EXISTS (SELECT 1 FROM boundary_continuations c WHERE c.boundary_id=b.id)
                 AND NOT EXISTS (SELECT 1 FROM boundary_supersessions s WHERE s.boundary_id=b.id)
                 AND EXISTS (SELECT 1 FROM work_purpose_bindings p WHERE p.work_item_id=w.id
                             AND p.goal_version=w.goal_version AND p.worker_thread_id=w.managed_worker_thread_id
                             AND p.purpose_version=?)
                 AND EXISTS (SELECT 1 FROM events e WHERE e.aggregate_type='work_item'
                             AND e.aggregate_id=w.id AND e.event_type='work.canceled'
                             AND e.data_json->>'reason'='cao_conversation_closed')
               WHERE w.id=? AND w.managed_worker_thread_id=? AND w.supervisor_attachment_id=?
                 AND w.state='canceled'""",
            (version, value["next_work_item_id"], thread, value["attachment_id"]),
        ).fetchone()
        if not work:
            return None
        if not work["question"]:
            return dict(ref, kind="pause")
        question = escalation_notice_tx(connection, work["id"], work["question"], "wait_user")
        if not question or question["notification_state"] != "handled":
            return None
    if question:
        from .projection import sanitize_operator_text

        condition = sanitize_operator_text(question.get("resume_condition"), limit=2000)
        if condition and question.get("requester_input_kind"):
            return dict(ref, kind="wait_user", requester_input_kind=question["requester_input_kind"],
                        resume_condition=condition)
    return None


def worker_summary_tx(
    connection: sqlite3.Connection, thread_id: str, *, decision_owners: set[str] | None = None,
    sequences: list[int] | None = None,
) -> dict[str, Any]:
    try:
        purpose = worker_purpose_tx(connection, thread_id)
    except ConflictError:
        return {"state": "invalid", "count": 0, "resume_at": None}
    if purpose is not None:
        final = _latest_purpose_state_tx(connection, thread_id, int(purpose["version"]), sequences=sequences)
        if final is not None and json.loads(final["data_json"])["kind"] == "achieved":
            return {"state": "achieved", "count": 0, "resume_at": None}
    source, params = _ledger_source(sequences)
    rows = connection.execute(
        f"SELECT aggregate_id FROM {source} WHERE event_type=? "
        "AND aggregate_type='purpose_continuation' "
        "AND json_extract(data_json, '$.worker_thread_id')=? ORDER BY sequence DESC",
        (*params, _REQUIRED, thread_id),
    ).fetchall()
    values = [get_tx(connection, str(row["aggregate_id"])) for row in rows]
    values = [
        value
        for value in values
        if purpose is not None and value["purpose_version"] == purpose["version"] and value["state"] != "superseded"
    ]
    for state in ("invalid", "paused", "pending", "user_needed", "waiting"):
        matching = [value for value in values if value["state"] == state]
        if matching:
            summary: dict[str, Any] = {
                "state": state,
                "count": len(matching),
                "resume_at": min(
                    (str(value["resume_at"]) for value in matching if value.get("resume_at")),
                    default=None,
                ),
            }
            if state == "paused" and decision_owners and final is not None:
                pause = next((v for v in matching if v["id"] == final["aggregate_id"]), None)
                if pause and pause["attachment_id"] in decision_owners:
                    summary["resume_decision"] = {
                        "continuation_id": pause["id"], "expected_generation": pause["generation"],
                        "expected_purpose_version": pause["purpose_version"],
                        "resume_condition": pause.get("resume_condition", ""), "reason": pause["reason"],
                    }
            return summary
    summary = {"state": values[0]["state"] if values else "none", "count": 0, "resume_at": None}
    if decision_owners and values and (hold := _inherited_hold_tx(connection, values[0], decision_owners)):
        if hold["kind"] == "wait_user" and values[0].get("decision_attachment_id") in decision_owners and connection.execute(
            "SELECT 1 FROM cao_session_attachments WHERE id=? AND state='active'",
            (values[0]["decision_attachment_id"],),
        ).fetchone():
            summary.update(state="user_needed", count=1)
        else:
            summary["hold_decision"] = hold
    return summary


def pending_for_worker_tx(
    connection: sqlite3.Connection, thread_id: str, attachment_id: str
) -> list[dict[str, Any]]:
    rows = connection.execute(
        "SELECT aggregate_id FROM events WHERE event_type=? AND aggregate_type='purpose_continuation' "
        "AND json_extract(data_json, '$.worker_thread_id')=? "
        "AND json_extract(data_json, '$.attachment_id')=? ORDER BY sequence",
        (_REQUIRED, thread_id, attachment_id),
    ).fetchall()
    values = [get_tx(connection, str(row["aggregate_id"])) for row in rows]
    return [
        value
        for value in values
        if value["state"] in {"pending", "waiting", "user_needed", "paused"}
    ]


def retire_worker_wakes_tx(connection: sqlite3.Connection, thread_id: str) -> None:
    """Retire old direction notices without touching an unknown handoff."""
    connection.execute(
        "UPDATE message_deliveries SET state='dead', reactivation_policy='terminal', "
        "last_error='purpose_continuation_superseded', updated_at=? "
        "WHERE state='queued' AND message_id IN (SELECT id FROM messages "
        "WHERE kind='system' AND json_valid(payload_json) "
        "AND json_extract(payload_json, '$.action')='purpose_continuation' "
        "AND json_extract(payload_json, '$.worker_thread_id')=?)",
        (utc_now(), thread_id),
    )


def _wake_tx(service: ControlPlane, connection: sqlite3.Connection, value: dict[str, Any]) -> int:
    if value["state"] != "pending" or not cao_automatic_wake_ready_tx(
        connection, value["attachment_id"]
    ):
        return 0
    deliveries = connection.execute(
        "SELECT delivery.state, delivery.last_error FROM messages AS message LEFT JOIN message_deliveries AS delivery "
        "ON delivery.message_id = message.id WHERE message.kind = 'system' "
        "AND json_valid(message.payload_json) "
        "AND json_extract(message.payload_json, '$.purpose_continuation_id') = ? "
        "AND json_extract(message.payload_json, '$.continuation_generation') = ?",
        (value["id"], value["generation"]),
    ).fetchall()
    # Unknown or definitively dead transport remains evidence, never retry authority.
    if any(
        row["state"] is not None
        and row["state"] != "handled"
        and not (row["state"] == "dead" and row["last_error"] == "purpose_paused")
        for row in deliveries
    ):
        return 0
    if deliveries and all(row["state"] == "handled" for row in deliveries):
        return _recover_wake_tx(service, connection, value, recovery_condition_tx(service, connection, value))
    service._message(
        connection,
        sender_id=value["supervisor_id"],
        recipient_id=value["supervisor_id"],
        kind=MessageKind.SYSTEM,
        payload={
            "action": "purpose_continuation",
            "purpose_continuation_id": value["id"],
            "continuation_generation": value["generation"],
            "worker_thread_id": value["worker_thread_id"],
            "purpose_version": value["purpose_version"],
        },
        work_item_id=value["source_work_item_id"],
        attempt_id=value["source_attempt_id"],
        goal_version=value["source_goal_version"],
        idempotency_key=f"purpose-next:{value['id']}:{value['generation']}:{len(deliveries) + 1}",
    )
    return 1


def require_tx(
    service: ControlPlane,
    connection: sqlite3.Connection,
    work: sqlite3.Row,
    *,
    review_id: str,
    cause_id: str | None = None,
    wake: bool = True,
) -> dict[str, Any] | None:
    thread_id = str(work["managed_worker_thread_id"] or "")
    if not thread_id or not work["supervisor_attachment_id"]:
        return None
    purpose = worker_purpose_tx(connection, thread_id)
    if purpose is None:
        return None
    existing = connection.execute(
        "SELECT aggregate_id FROM events WHERE event_type = ? AND causation_id = ? LIMIT 1",
        (_REQUIRED, cause_id or review_id),
    ).fetchone()
    if existing is not None:
        return get_tx(connection, str(existing["aggregate_id"]))
    continuation_id = f"pcn_{uuid.uuid4().hex}"
    review = connection.execute(
        "SELECT attempt_id, goal_version FROM reviews WHERE id = ?", (review_id,)
    ).fetchone()
    assert review is not None
    data = {
        "worker_thread_id": thread_id,
        "purpose_version": purpose["version"],
        "attachment_id": str(work["supervisor_attachment_id"]),
        "supervisor_id": str(work["supervisor_id"]),
        "source_work_item_id": str(work["id"]),
        "source_attempt_id": str(review["attempt_id"]),
        "source_goal_version": int(review["goal_version"]),
        "source_review_id": review_id,
        "operator_scope": str(work["operator_scope"]),
    }
    service._event(
        connection,
        _REQUIRED,
        "purpose_continuation",
        continuation_id,
        str(work["supervisor_id"]),
        data,
        causation_id=cause_id or review_id,
        correlation_id=str(work["id"]),
        operator_scope=str(work["operator_scope"]),
    )
    value = get_tx(connection, continuation_id)
    if wake:
        _wake_tx(service, connection, value)
    return value


def revise_tx(
    service: ControlPlane,
    connection: sqlite3.Connection,
    work: sqlite3.Row,
    prior: dict[str, Any],
    version: int,
    *,
    same_outcome: bool,
    rerouted: bool = False,
) -> None:
    # An authority edit can resolve a requester question, but does not move
    # an independent observation. Keep its deadline without an immediate wake.
    scheduled = same_outcome and prior["state"] == "waiting" and prior.get("kind") == "wait_until"
    current = require_tx(
        service, connection, work, review_id=prior["source_review_id"],
        cause_id=f"purpose-revision:{prior['worker_thread_id']}:{version}:{prior['id']}",
        wake=not scheduled,
    )
    if scheduled and current is not None:
        _decision_tx(
            service, connection, current, "",
            {key: prior[key] for key in (
                "kind", "state", "resume_at", "resume_condition", "reason", "evidence", "criterion_assessments",
            ) if key in prior and not (rerouted and key == "criterion_assessments")},
        )


def require_current_tx(
    service: ControlPlane,
    connection: sqlite3.Connection,
    actor: dict[str, Any],
    continuation_id: str,
    generation: int,
    purpose_version: int | None,
) -> dict[str, Any]:
    value = get_tx(connection, continuation_id)
    if (
        str(actor.get("_cao_attachment_id") or "") != value["attachment_id"]
        or actor["id"] != value["supervisor_id"]
    ):
        raise AuthorizationError("purpose continuation belongs to its originating CAO conversation")
    work = service._require_authorized_work_tx(connection, actor, value["source_work_item_id"])
    service._confirm_work_purpose_tx(
        connection, str(actor["id"]), work, purpose_version, "purpose_next_action"
    )
    if value["generation"] != generation or value["state"] not in {
        "pending",
        "waiting",
        "user_needed",
        "paused",
    }:
        raise ConflictError(
            "Read the current purpose continuation before deciding",
            reason_code="purpose_continuation_state_conflict",
        )
    return value


def _decision_tx(
    service: ControlPlane,
    connection: sqlite3.Connection,
    value: dict[str, Any],
    actor_id: str,
    data: dict[str, Any],
) -> dict[str, Any]:
    service._event(
        connection,
        _DECIDED,
        "purpose_continuation",
        value["id"],
        actor_id,
        {
            **data,
            "generation": int(value["generation"]) + 1,
            "worker_thread_id": value["worker_thread_id"],
            "purpose_version": value["purpose_version"],
        },
        correlation_id=str(value["source_work_item_id"]),
        operator_scope=value["operator_scope"],
    )
    # Retire only an unclaimed wake. Accepted/unknown deliveries retain their proof.
    connection.execute(
        "UPDATE message_deliveries SET state = 'dead', reactivation_policy = 'terminal', "
        "last_error = 'purpose_continuation_decided', updated_at = ? "
        "WHERE state = 'queued' AND message_id IN (SELECT id FROM messages "
        "WHERE kind = 'system' AND json_valid(payload_json) "
        "AND json_extract(payload_json, '$.purpose_continuation_id') = ? "
        "AND json_extract(payload_json, '$.continuation_generation') = ?)",
        (utc_now(), value["id"], value["generation"]),
    )
    return public_view(get_tx(connection, value["id"]))


def reconsider_failure_tx(
    service: ControlPlane, connection: sqlite3.Connection, actor: dict[str, Any],
    purpose: dict[str, Any], scene: dict[str, str], review_id: str, observed: str,
) -> None:
    """Withdraw only the current achievement. The failing checkpoint owns the next action."""
    thread = purpose["worker_thread_id"]
    if worker_purpose_tx(connection, thread) != purpose:
        return
    latest = _latest_purpose_state_tx(connection, thread, purpose["version"])
    achieved = latest is not None and json.loads(latest["data_json"])["kind"] == "achieved"
    invalidated = futura.update_plan_tx(
        service, connection, actor, purpose, scene, correction=observed, outcome="direct_failure",
        reassess=True, failure_review_id=None if achieved else review_id,
    )
    if latest is None or not achieved:
        return
    value = get_tx(connection, latest["aggregate_id"])
    reason = "Later observation contradicts the achieved outcome. Verify the repair in actual use."
    _decision_tx(service, connection, value, actor["id"], {
        "kind": "reconsider", "state": "superseded", "counterevidence_review_id": review_id,
        "reason": reason, "evidence": reason,
        "criterion_assessments": [
            {"criterion_id": key, "verdict": "unverified", "evidence": reason} for key in invalidated
        ],
    })


def reconsider_rejection_tx(
    service: ControlPlane, connection: sqlite3.Connection, actor: dict[str, Any],
    work: sqlite3.Row, review: sqlite3.Row, correction: str, evidence_id: str,
) -> bool:
    """A rejection of the exact proof withdraws achievement, never a pause or a newer decision."""
    purpose = work_purpose_tx(connection, work["id"], review["goal_version"])
    if not purpose or purpose != worker_purpose_tx(connection, purpose["worker_thread_id"]):
        return False
    latest = _latest_purpose_state_tx(connection, purpose["worker_thread_id"], purpose["version"])
    if not latest or json.loads(latest["data_json"])["kind"] != "achieved":
        return False
    value = get_tx(connection, latest["aggregate_id"])
    proof = json.loads(latest["data_json"])
    cited = {value["source_review_id"]}
    for field in ("observation_sources", "outcome_sources"):
        cited.update(item.get("review_id") for item in proof.get(field, {}).values())
    if review["id"] not in cited or value["attachment_id"] != actor["_cao_attachment_id"]:
        return False
    # Withdraw dependent earlier measurements even if semantic replanning is offline.
    disputed = [key for key, source in proof.get("observation_sources", {}).items()
                if source.get("review_id") == review["id"] and review["id"] != value["source_review_id"]]
    reason = "Requester rejected the evidence for this outcome. Recheck intended use before claiming success."
    _decision_tx(service, connection, value, actor["id"], {
        "counterevidence_review_id": review["id"], "conversation_evidence_id": evidence_id,
        "kind": "reconsider", "state": "pending", "reason": reason, "evidence": reason,
        "replan_required": True,
        "criterion_assessments": [
            {"criterion_id": key, "verdict": "unverified", "evidence": reason} for key in disputed
        ],
        # An accepted Work has no second requester_decisions row. Keep the
        # counterexample here, never in the public view or a project memory.
        **({"counterexample": correction} if work["state"] == "completed" else {}),
    })
    return True


def _correction_plan_tx(
    connection: sqlite3.Connection, purpose: dict[str, Any], review_id: str,
) -> dict[str, Any] | None:
    row = connection.execute(
        """SELECT data_json FROM events WHERE aggregate_type='worker_thread' AND aggregate_id=?
           AND event_type='worker.purpose_rehearsed' AND data_json->>'purpose_digest'=?
           AND data_json->>'counterevidence_review_id'=? LIMIT 1""",
        (purpose["worker_thread_id"], purpose["digest"], review_id),
    ).fetchone()
    return json.loads(row[0]) if row else None


def learn_correction_tx(
    service: ControlPlane, connection: sqlite3.Connection, actor: dict[str, Any], thread: str,
    *, review_id: str | None = None,
) -> None:
    """Rehearse only after withdrawal commits. Recheck ownership and the decision after inference."""
    purpose = worker_purpose_tx(connection, thread)
    if not purpose:
        return
    row = _latest_purpose_state_tx(connection, thread, purpose["version"])
    if not row:
        return
    decision = json.loads(row["data_json"])
    if not decision.get("replan_required"):
        return
    source = decision["counterevidence_review_id"]
    if (review_id and source != review_id) or _correction_plan_tx(connection, purpose, source):
        return
    value = get_tx(connection, row["aggregate_id"])
    if value["attachment_id"] != actor.get("_cao_attachment_id") or value["state"] != "pending":
        return
    correction = decision.get("counterexample")
    if not correction:
        evidence = connection.execute(
            "SELECT summary FROM requester_decisions WHERE review_id=? AND verdict='rejected'", (source,),
        ).fetchone()
        correction = evidence[0] if evidence else decision["reason"]
    scene = futura.scene_tx(connection, purpose)
    if not scene:
        return
    plan = futura.rehearse_tx(connection, actor, purpose, scene, correction=correction[:2000], rejection=True)
    service._event(connection, "worker.purpose_rehearsed", "worker_thread", thread, actor["id"], {
        "purpose_digest": purpose["digest"], "rehearsal": plan["rehearsal"],
        "counterevidence_review_id": source, "invalidated": plan["invalidated"],
        "lesson_review_required": True,
    })


def prepare_tx(
    service: ControlPlane,
    connection: sqlite3.Connection,
    actor: dict[str, Any],
    request: PurposeNextActionInput,
    *, inherited: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    if inherited is None:
        value = require_current_tx(
            service, connection, actor, request.continuation_id, request.expected_generation,
            request.expected_purpose_version,
        )
    else:
        value = inherited
        confirm_worker_purpose_tx(connection, value["worker_thread_id"], request.expected_purpose_version)
        pause = _latest_purpose_state_tx(connection, value["worker_thread_id"], value["purpose_version"])
        if request.kind == "resume":
            if (
                value["state"] != "paused" or value["generation"] != request.expected_generation
                or pause is None or pause["aggregate_id"] != value["id"]
                or not connection.execute("SELECT 1 FROM managed_worker_threads WHERE id=? AND state='active'",
                                          (value["worker_thread_id"],)).fetchone()
            ):
                raise ConflictError("Read the current purpose pause before resuming",
                                    reason_code="purpose_continuation_state_conflict")
        else:
            owners = predecessor_attachments_tx(connection, actor["id"], actor["_cao_attachment_id"])
            owners.add(actor["_cao_attachment_id"])
            summary = worker_summary_tx(connection, value["worker_thread_id"], decision_owners=owners)
            hold = summary.get("hold_decision")
            if not hold or hold["continuation_id"] != value["id"] or hold["kind"] != request.kind:
                raise AuthorizationError("No inherited hold for this purpose decision")
            if (not request.resume_condition.strip() or request.criterion_assessments
                    or any(getattr(request, key) != expected for key, expected in hold.items())):
                raise ConflictError("Read the current hold decision and preserve the requester dependency",
                                    reason_code="purpose_continuation_state_conflict")
    if value["state"] == "paused" and request.kind != "resume":
        raise ConflictError(
            "The purpose requires requester-directed resumption",
            reason_code="worker_purpose_paused",
        )
    if request.kind == "resume" and value["state"] != "paused":
        raise ConflictError("Only an explicitly paused purpose can be resumed")
    state = {
        "continue": "assigned",
        "achieved": "achieved",
        "wait_until": "waiting",
        "wait_user": "user_needed",
        "pause": "paused",
        "resume": "pending",
    }[request.kind]
    if request.kind == "continue":
        if not request.next_work_item_id:
            raise ValidationError("continuation requires the exact committed next Work")
        next_work = service._require_authorized_work_tx(
            connection, actor, request.next_work_item_id
        )
        next_purpose = work_purpose_tx(
            connection, str(next_work["id"]), int(next_work["goal_version"])
        )
        current_next_purpose = worker_purpose_tx(
            connection, str(next_work["managed_worker_thread_id"] or "")
        )
        source_purpose = worker_purpose_tx(connection, value["worker_thread_id"])
        same_purpose = bool(
            next_purpose
            and current_next_purpose == next_purpose
            and source_purpose
            and next_purpose["text"] == source_purpose["text"]
            and next_purpose.get("contract") == source_purpose.get("contract")
            and futura.scene_tx(connection, next_purpose) == futura.scene_tx(connection, source_purpose)
        )
        next_attempt = service._latest_attempt_tx(connection, str(next_work["id"]))
        if (
            not same_purpose
            or next_work["supervisor_attachment_id"] != value["attachment_id"]
            or next_attempt is None
            or next_attempt["id"] == value["source_attempt_id"]
            or next_work["state"]
            in {"completed", "waiting_user", "canceled", "failed", "suspended"}
        ):
            raise ConflictError(
                "next Work must be an unsettled execution of this exact purpose and attachment"
            )
    elif request.next_work_item_id is not None:
        raise ValidationError("next_work_item_id is valid only for continue")
    sources = {}
    if request.kind == "achieved" or request.criterion_assessments:
        purpose = worker_purpose_tx(connection, value["worker_thread_id"])
        assert purpose is not None
        if "contract" not in purpose:
            raise ValidationError("Register the fixed contract from the existing requester direction before declaring purpose achievement")
        expected = {item["id"] for item in purpose["contract"]["criteria"]}
        if request.kind != "achieved":
            # Honor a pre-update task's sealed links for that checkpoint only.
            # Never turn old reviewer suggestions into new completion criteria.
            source = connection.execute(
                "SELECT g.metadata_json FROM goal_revisions g JOIN reviews r "
                "ON r.work_item_id=g.work_item_id AND r.goal_version=g.version WHERE r.id=?",
                (value["source_review_id"],),
            ).fetchone()
            if source:
                expected.update(json.loads(source[0]).get(CONTRIBUTION_KEY, {}).get("prerequisites", {}))
        supplied = [item.criterion_id for item in request.criterion_assessments]
        if len(supplied) != len(set(supplied)) or not set(supplied) <= expected:
            raise ValidationError("Use each current purpose criterion at most once")
        if request.kind == "achieved":
            if set(supplied) != expected or any(
                item.verdict not in {None, "met"} for item in request.criterion_assessments
            ):
                raise ValidationError(
                    "purpose achievement requires evidence for every fixed purpose criterion and linked prerequisite"
                )
            # Replay only the current condition owners, including dependency invalidations.
            progress = progress_tx(connection, purpose, {value["attachment_id"]}, include_sources=True)
            assert progress is not None
            prior: dict[str, list[str]] = progress.get("rejected_sources", {})
            for key, item in progress["criteria"].items():
                if item["verdict"] != "met" or item["work_item_id"] == value["source_work_item_id"]:
                    continue
                prior.setdefault(item["continuation_id"], []).append(key)
            sources = futura.require_observed_outcome_tx(
                service, connection, value, purpose, request.criterion_assessments,
                [(get_tx(connection, cid), keys) for cid, keys in prior.items()],
            )
        elif any(item.verdict is None for item in request.criterion_assessments):
            raise ValidationError("Partial purpose evidence requires an explicit verdict")
    resume_at: str | None = None
    if request.kind == "wait_until":
        try:
            parsed = datetime.fromisoformat(str(request.resume_at).replace("Z", "+00:00"))
            if parsed.tzinfo is None or parsed <= datetime.now(UTC):
                raise ValueError
            resume_at = parsed.astimezone(UTC).isoformat().replace("+00:00", "Z")
        except (TypeError, ValueError):
            raise ValidationError(
                "wait_until requires an explicit future time with timezone"
            ) from None
        if not request.resume_condition.strip():
            raise ValidationError("wait_until requires a concrete resume condition")
    elif request.resume_at is not None:
        raise ValidationError("resume_at is valid only for wait_until")
    if request.kind == "wait_user":
        if not request.requester_input_kind or not request.resume_condition.strip():
            raise ValidationError(
                "wait_user requires the exact missing requester input and its kind"
            )
    elif request.requester_input_kind is not None:
        raise ValidationError("requester_input_kind is valid only for wait_user")
    data = request.model_dump(
        mode="json",
        exclude={
            "continuation_id",
            "expected_generation",
            "expected_purpose_version",
            "idempotency_key",
        },
    )
    if inherited and request.kind == "wait_user" and value.get("kind") == "wait_user":
        # Echo the sanitized reference, but retain the original condition verbatim in the ledger.
        data["resume_condition"] = value["resume_condition"]
    data.update(sources)
    data.update(state=state, resume_at=resume_at)
    if request.kind == "continue" and next_purpose:
        data["next_purpose_digest"] = next_purpose["digest"]
    return value, data


def apply_tx(
    service: ControlPlane,
    connection: sqlite3.Connection,
    actor: dict[str, Any],
    value: dict[str, Any],
    data: dict[str, Any],
) -> dict[str, Any]:
    result = _decision_tx(service, connection, value, str(actor["id"]), data)
    if data["kind"] in {"pause", "achieved"}:
        connection.execute(
            "UPDATE message_deliveries SET state='dead', reactivation_policy='terminal', "
            "last_error=?, updated_at=? WHERE state='queued' "
            "AND message_id IN (SELECT id FROM messages WHERE kind='system' AND json_valid(payload_json) "
            "AND json_extract(payload_json, '$.action')='purpose_continuation' "
            "AND json_extract(payload_json, '$.worker_thread_id')=? "
            "AND json_extract(payload_json, '$.purpose_version')=?)",
            (
                "purpose_paused" if data["kind"] == "pause" else "purpose_achieved",
                utc_now(),
                value["worker_thread_id"],
                value["purpose_version"],
            ),
        )
    elif data["kind"] == "resume":
        _wake_tx(service, connection, get_tx(connection, value["id"]))
    return result


def resolve_tx(
    service: ControlPlane,
    connection: sqlite3.Connection,
    actor: dict[str, Any],
    request: PurposeNextActionInput,
) -> dict[str, Any]:
    value, data = prepare_tx(service, connection, actor, request)
    return apply_tx(service, connection, actor, value, data)


def _purpose_allows_reconsideration(connection: sqlite3.Connection, value: dict[str, Any]) -> bool:
    purpose = worker_purpose_tx(connection, value["worker_thread_id"])
    if purpose is None or purpose["version"] != value["purpose_version"]:
        return False
    final = _latest_purpose_state_tx(connection, value["worker_thread_id"], value["purpose_version"])
    return final is None or json.loads(final["data_json"])["kind"] not in {"pause", "achieved"}


def recover_missing_checkpoints_tx(service: ControlPlane, connection: sqlite3.Connection) -> int:
    """Restore one omitted purpose decision, never replay an accepted Work.

    Pre-upgrade acceptance may predate the continuation ledger altogether. A
    currently executing/owned Work already carries the purpose forward. When
    none exists, its latest accepted checkpoint needs an explicit next decision.
    """
    rows = connection.execute("""
        WITH known AS (
            SELECT DISTINCT json_extract(data_json,'$.source_work_item_id') AS work_id,
                json_extract(data_json,'$.source_review_id') AS review_id,
                json_extract(data_json,'$.purpose_version') AS version
            FROM events WHERE event_type=?
        )
        SELECT work.*, review.id AS source_review_id FROM work_items AS work
        JOIN cao_session_attachments AS attachment ON attachment.id=work.supervisor_attachment_id
        JOIN reviews AS review ON review.work_item_id=work.id AND review.verdict='ok'
        JOIN worker_purpose_revisions AS purpose ON purpose.worker_thread_id=work.managed_worker_thread_id
          AND purpose.version=(SELECT MAX(current.version) FROM worker_purpose_revisions AS current
                               WHERE current.worker_thread_id=work.managed_worker_thread_id)
        LEFT JOIN known ON known.work_id=work.id AND known.review_id=review.id AND known.version=purpose.version
        WHERE known.work_id IS NULL AND work.managed_worker_thread_id IS NOT NULL AND attachment.state='active'
          AND work.state IN ('waiting_user','completed')
          AND (purpose.supervisor_attachment_id=work.supervisor_attachment_id OR EXISTS (
              SELECT 1 FROM work_purpose_bindings AS binding
              WHERE binding.work_item_id=work.id AND binding.goal_version=work.goal_version
                AND binding.worker_thread_id=purpose.worker_thread_id
                AND binding.purpose_version=purpose.version))
          AND review.id=(SELECT latest.id FROM reviews AS latest WHERE latest.work_item_id=work.id
                         AND latest.verdict='ok' ORDER BY latest.created_at DESC,latest.rowid DESC LIMIT 1)
          AND NOT EXISTS (SELECT 1 FROM work_items AS live
              WHERE live.managed_worker_thread_id=work.managed_worker_thread_id
                AND live.supervisor_attachment_id=work.supervisor_attachment_id
                AND live.state NOT IN ('waiting_user','completed','canceled','failed'))
          AND NOT EXISTS (SELECT 1 FROM work_items AS newer
              WHERE newer.managed_worker_thread_id=work.managed_worker_thread_id
                AND newer.supervisor_attachment_id=work.supervisor_attachment_id
                AND newer.state IN ('waiting_user','completed') AND newer.rowid>work.rowid)
        ORDER BY work.rowid
    """, (_REQUIRED,)).fetchall()
    restored = 0
    for work in rows:
        connection.execute("SAVEPOINT missing_purpose_checkpoint")
        try:
            thread = str(work["managed_worker_thread_id"])
            purpose = worker_purpose_tx(connection, thread)
            if purpose is not None:
                final = _latest_purpose_state_tx(connection, thread, int(purpose["version"]))
                stopped = final is not None and json.loads(final["data_json"])["kind"] in {"pause", "achieved"}
                if not stopped and not pending_for_worker_tx(connection, thread, str(work["supervisor_attachment_id"])):
                    cause = f"retained-checkpoint:{thread}:{purpose['version']}:{work['id']}"
                    require_tx(service, connection, work, review_id=work["source_review_id"], cause_id=cause)
                    restored += 1
        except (ConflictError, ValueError, TypeError, KeyError):
            connection.execute("ROLLBACK TO missing_purpose_checkpoint")
        finally:
            connection.execute("RELEASE missing_purpose_checkpoint")
    return restored


_OBSERVATION_HANDOFF = "cao.timed_observation_handed_over"


def _current_observation_tx(
    connection: sqlite3.Connection, continuation_id: str,
    *, route: sqlite3.Row | None = None, reconfirm: bool = False,
) -> tuple[sqlite3.Row, dict[str, Any], bool, sqlite3.Row | None] | None:
    decisions = connection.execute(
        "SELECT id, actor_id, data_json FROM events WHERE aggregate_type='purpose_continuation' "
        "AND aggregate_id=? AND event_type=? ORDER BY sequence DESC LIMIT 2",
        (continuation_id, _DECIDED),
    ).fetchall()
    if not decisions:
        return None
    latest = json.loads(decisions[0]["data_json"])
    # Older schedulers recorded the due transition without a kind.
    expired = not decisions[0]["actor_id"] and latest["state"] == "pending" and latest.get("kind") in {
        None, "observation_due"
    }
    if expired and len(decisions) < 2:
        return None
    wait = decisions[1] if expired else decisions[0]
    data = json.loads(wait["data_json"])
    if data.get("kind") != "wait_until" or data["state"] != "waiting":
        return None
    worker = connection.execute(
        "SELECT state, generation FROM managed_worker_threads WHERE id=?", (data["worker_thread_id"],)
    ).fetchone()
    if not worker or worker["state"] not in {"active", "archived"}:
        return None
    if route is None:
        route = connection.execute(
            "SELECT * FROM events WHERE aggregate_type='purpose_observation' AND aggregate_id=? "
            "AND event_type=? AND causation_id=? ORDER BY sequence DESC LIMIT 1",
            (continuation_id, _OBSERVATION_HANDOFF, wait["id"]),
        ).fetchone()
    binding = json.loads(route["data_json"]) if route is not None else {}
    if worker["state"] == "archived":
        # Finish stands. Only a separately confirmed, already inherited CAO
        # notice can cross this exact Finish, never a new or deleted Worker.
        if route is None or (not reconfirm and binding.get("archived_generation") != worker["generation"]):
            return None
        data["archived_generation"] = worker["generation"]
    data["purpose_version"] = binding.get("purpose_version", data["purpose_version"])
    # The successor cannot revise the predecessor's Work. Only observations
    # still outstanding for that successor at revision time follow its version.
    revision = connection.execute(
        "SELECT data_json FROM events WHERE aggregate_type='worker_thread' AND aggregate_id=? "
        "AND event_type='worker.purpose_defined' ORDER BY sequence DESC LIMIT 1",
        (data["worker_thread_id"],),
    ).fetchone()
    if revision:
        current = json.loads(revision["data_json"])
        if continuation_id in current.get("inherited_observation_ids", ()):
            data["purpose_version"] = current["purpose_version"]
    try:
        purpose = worker_purpose_tx(connection, data["worker_thread_id"])
    except ConflictError:
        # An invalid Worker purpose cannot authorize a wake for that observation.
        return None
    if not purpose:
        return None
    if route is not None and reconfirm:
        data["purpose_version"] = purpose["version"]
    if data["purpose_version"] != purpose["version"]:
        return None
    # An inherited notice asks CAO to observe. It neither reopens an achieved
    # purpose nor authorizes new Work. A requester pause still stops the notice.
    final = _latest_purpose_state_tx(connection, data["worker_thread_id"], data["purpose_version"])
    if final is not None:
        kind = json.loads(final["data_json"])["kind"]
        if kind == "pause" or (kind == "achieved" and route is None):
            return None
    return wait, data, expired, route


def _observation_receipt_tx(connection: sqlite3.Connection, route: sqlite3.Row) -> sqlite3.Row | None:
    # A pruned Message still has its later message.created proof. Absence of its
    # Delivery is not permission to repeat an input that may have been seen.
    receipt: sqlite3.Row | None = connection.execute(
        "SELECT d.state, d.attempts, d.last_error, d.delivered_at, d.handled_at "
        "FROM events e LEFT JOIN message_deliveries d ON d.message_id=e.aggregate_id "
        "WHERE e.actor_id=? AND e.event_type='message.created' AND e.sequence>? AND e.causation_id=? LIMIT 1",
        (route["actor_id"], route["sequence"], route["id"]),
    ).fetchone()
    return receipt


def handoff_observations(
    service: ControlPlane, actor: dict[str, Any], predecessor: str, successor: str,
    *, continuation_id: str | None = None,
) -> dict[str, list[str]]:
    """Record the named successor and transfer due observations without moving source Work."""
    service._require_role(actor, PrincipalRole.CAO)
    if any(actor.get(field) for field in (
        "_cao_conversation_credential_id", "_cao_runtime_credential_id", "_cao_attachment_bootstrap_credential_id"
    )):
        raise AuthorizationError("Observation handoff requires owner-local authority")
    result: dict[str, list[str]] = {
        "transferred": [], "already_transferred": [], "already_handled": [], "needs_reconciliation": [],
    }
    with service.db.transaction() as connection:
        pair = connection.execute(
            "SELECT src.state AS prior_state, dst.state AS next_state FROM cao_session_attachments src "
            "JOIN cao_session_attachments dst ON dst.principal_id=src.principal_id "
            "AND dst.project_scope_digest=src.project_scope_digest AND src.project_scope_digest<>'' "
            "WHERE src.id=? AND dst.id=? AND src.principal_id=? AND src.id<>dst.id",
            (predecessor, successor, actor["id"]),
        ).fetchone()
        if pair is None:
            raise AuthorizationError("Observation handoff requires two exact owner attachments in one project")
        closed = connection.execute(
            "SELECT 1 FROM events WHERE aggregate_type='cao_session_attachment' AND aggregate_id=? "
            "AND event_type='cao.conversation_closed'", (predecessor,),
        ).fetchone()
        if not closed or pair["prior_state"] != "revoked" or pair["next_state"] != "active":
            raise ConflictError("Observation handoff requires a formally closed predecessor and an active successor")
        previous = connection.execute(
            "SELECT json_extract(data_json,'$.to_attachment_id') FROM events "
            "WHERE aggregate_type='cao_session_attachment' AND aggregate_id=? AND event_type=? LIMIT 1",
            (predecessor, _SUPERVISION_HANDOFF),
        ).fetchone()
        if continuation_id is None:
            if previous is None:
                service._event(connection, _SUPERVISION_HANDOFF, "cao_session_attachment", predecessor,
                               actor["id"], {"to_attachment_id": successor})
            elif previous[0] != successor:
                raise ConflictError("This formally closed conversation already has a named successor")
        candidates = connection.execute(
            "SELECT r.aggregate_id, r.data_json FROM events r WHERE r.aggregate_type='purpose_continuation' "
            "AND r.event_type=? AND (? IS NULL OR r.aggregate_id=?) AND (json_extract(r.data_json,'$.attachment_id')=? "
            "OR r.aggregate_id IN (SELECT h.aggregate_id FROM events h WHERE h.aggregate_type='purpose_observation' "
            "AND h.event_type=? AND json_extract(h.data_json,'$.to_attachment_id')=?)) ORDER BY r.sequence",
            (_REQUIRED, continuation_id, continuation_id, predecessor, _OBSERVATION_HANDOFF, predecessor),
        )
        for source in candidates:
            cid = str(source["aggregate_id"])
            observation = _current_observation_tx(
                connection, cid,
                reconfirm=continuation_id is not None and previous is not None and previous[0] == successor,
            )
            if observation is None:
                continue
            wait, data, expired, route = observation
            original = json.loads(source["data_json"])
            receipts = []
            if route:
                last = json.loads(route["data_json"])
                if (last["from_attachment_id"], last["to_attachment_id"]) == (predecessor, successor):
                    result["already_transferred"].append(cid)
                    continue
                if last["to_attachment_id"] != predecessor:
                    continue
                receipt = _observation_receipt_tx(connection, route)
                if receipt is not None:
                    receipts.append(receipt)
            elif original["attachment_id"] != predecessor:
                continue
            elif expired:
                receipts = connection.execute(
                    "SELECT d.* FROM messages m JOIN message_deliveries d ON d.message_id=m.id "
                    "WHERE m.work_item_id=? AND m.kind='system' AND json_extract(m.payload_json,'$.action')='purpose_continuation' "
                    "AND json_extract(m.payload_json,'$.purpose_continuation_id')=? "
                    "AND json_extract(m.payload_json,'$.continuation_generation')=?",
                    (original["source_work_item_id"], cid, data["generation"] + 1),
                ).fetchall()
                if not receipts and connection.execute(
                    "SELECT 1 FROM events sent WHERE sent.actor_id=? AND sent.event_type='message.created' "
                    "AND sent.sequence>(SELECT MAX(sequence) FROM events WHERE aggregate_type='purpose_continuation' "
                    "AND aggregate_id=? AND event_type=?) AND json_extract(sent.data_json,'$.kind')='system' "
                    "AND json_extract(sent.data_json,'$.work_item_id')=? LIMIT 1",
                    (actor["id"], cid, _DECIDED, original["source_work_item_id"]),
                ).fetchone():
                    # A prior notice without retained delivery details must be reconciled.
                    result["needs_reconciliation"].append(cid)
                    continue
            if any(r["handled_at"] for r in receipts):
                result["already_handled"].append(cid)
                continue
            if any(not (r["state"] == "dead" and r["attempts"] == 0 and not r["delivered_at"]
                        and r["last_error"] == "cao_conversation_closed") for r in receipts):
                result["needs_reconciliation"].append(cid)
                continue
            binding = {
                "from_attachment_id": predecessor,
                "to_attachment_id": successor,
                "purpose_version": data["purpose_version"],
            }
            if "archived_generation" in data:
                binding["archived_generation"] = data["archived_generation"]
            service._event(
                connection, _OBSERVATION_HANDOFF, "purpose_observation", cid, actor["id"],
                binding,
                causation_id=wait["id"], operator_scope=original["operator_scope"],
            )
            result["transferred"].append(cid)
        if continuation_id and not any(continuation_id in ids for ids in result.values()):
            raise ConflictError("Selected observation is not current for this predecessor")
    return result


def _outstanding_observations_tx(
    connection: sqlite3.Connection, *, recipient: str | None = None, due_at: str | None = None,
) -> Iterator[tuple[sqlite3.Row, dict[str, Any]]]:
    routes = connection.execute(
        "SELECT h.*, json_extract(h.data_json,'$.to_attachment_id') AS recipient FROM events h "
        "JOIN cao_session_attachments a ON a.id=json_extract(h.data_json,'$.to_attachment_id') AND a.state='active' "
        "JOIN events w ON w.id=h.causation_id WHERE h.aggregate_type='purpose_observation' AND h.event_type=? "
        "AND h.sequence=(SELECT MAX(l.sequence) FROM events l WHERE l.aggregate_type=h.aggregate_type "
        "AND l.aggregate_id=h.aggregate_id AND l.event_type=h.event_type AND l.causation_id=h.causation_id) "
        "AND (? IS NULL OR a.id=?) "
        "AND (? IS NULL OR julianday(json_extract(w.data_json,'$.resume_at'))<=julianday(?)) ORDER BY h.sequence",
        (_OBSERVATION_HANDOFF, recipient, recipient, due_at, due_at),
    ).fetchall()
    for route in routes:
        if _observation_receipt_tx(connection, route):
            continue
        observation = _current_observation_tx(connection, route["aggregate_id"], route=route)
        if not observation:
            continue
        wait, data, _, _ = observation
        if wait["id"] != route["causation_id"] or (
            due_at and datetime.fromisoformat(data["resume_at"]) > datetime.fromisoformat(due_at)
        ):
            continue
        yield route, data


def inherited_observations_tx(
    connection: sqlite3.Connection, attachment_id: str,
) -> dict[str, list[dict[str, str]]]:
    result: dict[str, list[dict[str, str]]] = {}
    for route, data in _outstanding_observations_tx(connection, recipient=attachment_id):
        result.setdefault(data["worker_thread_id"], []).append(
            {"observation_id": route["aggregate_id"], "resume_at": data["resume_at"]}
        )
    return result


def _wake_handed_over_observations_tx(service: ControlPlane, connection: sqlite3.Connection, limit: int) -> int:
    count = 0
    for route, data in _outstanding_observations_tx(connection, due_at=utc_now()):
        if not cao_automatic_wake_ready_tx(connection, route["recipient"]):
            continue
        service._message(
            connection, sender_id=route["actor_id"], recipient_id=route["actor_id"],
            recipient_cao_attachment_id=route["recipient"], kind=MessageKind.SYSTEM,
            payload={"action": "purpose_observation_due", "worker_thread_id": data["worker_thread_id"],
                     "purpose_version": data["purpose_version"], "resume_at": data["resume_at"],
                     "resume_condition": data["resume_condition"], "observation_id": route["aggregate_id"]},
            causation_id=route["id"], idempotency_key=f"observation-due:{route['id']}",
        )
        count += 1
        if count >= limit:
            break
    return count


def reconcile_tx(service: ControlPlane, connection: sqlite3.Connection, *, limit: int) -> int:
    # A closed owner cannot receive a wake. An assigned continuation only
    # needs reconciliation when its successor ended before acceptance.
    rows = connection.execute("""
        WITH accepted AS (
            SELECT json_extract(data_json,'$.source_work_item_id') AS work_id, MAX(sequence) AS sequence
            FROM events WHERE aggregate_type='purpose_continuation' AND event_type=?
              AND causation_id=json_extract(data_json,'$.source_review_id')
            GROUP BY work_id
        )
        SELECT required.aggregate_id, successor.id AS ended_id, successor.state AS ended_state
        FROM events AS required
        JOIN cao_session_attachments AS owner
          ON owner.id=json_extract(required.data_json,'$.attachment_id') AND owner.state='active'
        LEFT JOIN events AS decision ON decision.sequence=(
            SELECT MAX(latest.sequence) FROM events AS latest
            WHERE latest.aggregate_type=required.aggregate_type AND latest.aggregate_id=required.aggregate_id
              AND latest.event_type=?
        )
        LEFT JOIN work_items AS successor ON successor.id=json_extract(decision.data_json,'$.next_work_item_id')
          AND json_extract(decision.data_json,'$.state')='assigned' AND successor.state IN ('failed','canceled')
        LEFT JOIN accepted ON accepted.work_id=successor.id
        WHERE required.event_type=? AND required.aggregate_type='purpose_continuation'
          AND (COALESCE(json_extract(decision.data_json,'$.state'),'pending') IN ('pending','waiting','paused')
               OR (successor.id IS NOT NULL AND COALESCE(accepted.sequence,0)<=decision.sequence))
        ORDER BY required.sequence
    """, (_REQUIRED, _DECIDED, _REQUIRED)).fetchall()
    rearmed = 0
    considered = 0
    for row in rows:
        connection.execute("SAVEPOINT purpose_continuation_wake")
        try:
            value = get_tx(connection, str(row["aggregate_id"]))
            if row["ended_id"] is not None and _purpose_allows_reconsideration(connection, value):
                _decision_tx(
                    service,
                    connection,
                    value,
                    "",
                    {
                        "kind": "reconsider",
                        "state": "pending",
                        "prior_next_work_item_id": str(row["ended_id"]),
                        "reason": "The assigned successor ended before an accepted checkpoint.",
                        "evidence": f"Work {row['ended_id']} is {row['ended_state']}; prior Work, Delivery and effect evidence remains intact.",
                    },
                )
                value = get_tx(connection, value["id"])
            if value["state"] == "waiting" and datetime.fromisoformat(
                value["resume_at"].replace("Z", "+00:00")
            ) <= datetime.fromisoformat(utc_now().replace("Z", "+00:00")):
                _decision_tx(
                    service,
                    connection,
                    value,
                    "",
                    {
                        "kind": "observation_due",
                        "state": "pending",
                        "reason": "The recorded observation time is due.",
                        "evidence": value["evidence"],
                    },
                )
                value = get_tx(connection, value["id"])
            count = _wake_tx(service, connection, value) if value["state"] == "pending" else 0
        except ControlPlaneError as error:
            connection.execute("ROLLBACK TO purpose_continuation_wake")
            # One damaged source or unavailable capability must not veto another purpose.
            code = error.code
            prior = connection.execute(
                "SELECT 1 FROM events WHERE aggregate_type='purpose_continuation' "
                "AND aggregate_id=? AND event_type='cao.purpose_continuation_wake_blocked' "
                "AND json_extract(data_json, '$.code')=? LIMIT 1",
                (row["aggregate_id"], code),
            ).fetchone()
            if prior is None:
                service._event(
                    connection,
                    "cao.purpose_continuation_wake_blocked",
                    "purpose_continuation",
                    str(row["aggregate_id"]),
                    "",
                    {"code": code},
                )
            count = 0
        finally:
            connection.execute("RELEASE purpose_continuation_wake")
        rearmed += count
        considered += count
        if considered >= limit:
            break
    if rearmed < limit:
        rearmed += _wake_handed_over_observations_tx(service, connection, limit - rearmed)
    return rearmed


def notification_tx(connection: sqlite3.Connection, message_id: str) -> sqlite3.Row | None:
    row: sqlite3.Row | None = connection.execute(
        "SELECT message.*, NULL AS boundary_id, delivery.recipient_id, delivery.recipient_attachment_id, "
        "delivery.generation AS delivery_generation, delivery.state AS delivery_state, "
        "delivery.generation AS generation, "
        "attachment.native_thread_id, attachment.generation AS attachment_generation, "
        "attachment.lease_expires_at FROM messages AS message "
        "JOIN message_deliveries AS delivery ON delivery.message_id = message.id "
        "JOIN work_items AS work ON work.id = message.work_item_id "
        "JOIN cao_session_attachments AS attachment ON attachment.id = delivery.recipient_attachment_id "
        "AND attachment.id = work.supervisor_attachment_id AND attachment.principal_id = delivery.recipient_id "
        "JOIN runtime_sessions AS runtime ON runtime.id = attachment.runtime_session_id "
        "AND runtime.principal_id = attachment.principal_id "
        "AND runtime.native_session_id = attachment.native_thread_id AND runtime.adapter = 'codex-app-server' "
        "AND runtime.state NOT IN ('stopped', 'failed', 'missing') "
        "WHERE message.id = ? AND work.supervisor_id = delivery.recipient_id "
        "AND message.kind = 'system' AND attachment.state = 'active' "
        "AND json_valid(message.payload_json) "
        "AND json_extract(message.payload_json, '$.action') = 'purpose_continuation'",
        (message_id,),
    ).fetchone()
    if row is not None:
        payload = json.loads(row["payload_json"])
        value = get_tx(connection, payload["purpose_continuation_id"])
        if (
            value["state"] != "pending"
            or value["generation"] != payload["continuation_generation"]
            or value["attachment_id"] != row["recipient_attachment_id"]
        ):
            return None
    return row


def recover_notification_tx(
    service: ControlPlane,
    connection: sqlite3.Connection,
    *,
    message_id: str,
    delivery_generation: int,
) -> str:
    row = notification_tx(connection, message_id)
    if (
        row is None
        or row["delivery_generation"] != delivery_generation
        or row["delivery_state"] not in {"delivered", "acknowledged"}
    ):
        return "not_required"
    payload = json.loads(row["payload_json"])
    value = get_tx(connection, payload["purpose_continuation_id"])
    if value["state"] != "pending" or value["generation"] != payload["continuation_generation"]:
        return "not_required"
    # Called only after the shared exact persisted-terminal-turn proof is corroborated.
    connection.execute(
        "UPDATE message_deliveries SET state = 'dead', reactivation_policy = 'terminal', "
        "last_error = 'purpose_continuation_turn_incomplete', updated_at = ? "
        "WHERE message_id = ? AND generation = ? AND state IN ('delivered', 'acknowledged')",
        (utc_now(), message_id, delivery_generation),
    )
    return "scheduled" if _recover_wake_tx(
        service, connection, value, recovery_condition_tx(service, connection, value)
    ) else "not_required"


def reactivate_tx(
    service: ControlPlane, connection: sqlite3.Connection, *, attachment_id: str, runtime_id: str
) -> int:
    """Replace only typed retryable wake transport on an authentic connection change."""
    candidates = connection.execute(
        "SELECT message.id FROM messages AS message JOIN message_deliveries AS delivery "
        "ON delivery.message_id = message.id WHERE delivery.recipient_attachment_id = ? "
        "AND delivery.state = 'dead' AND delivery.reactivation_policy = 'retryable' "
        "AND message.kind = 'system' AND json_valid(message.payload_json) "
        "AND json_extract(message.payload_json, '$.action') = 'purpose_continuation'",
        (attachment_id,),
    ).fetchall()
    count = 0
    for candidate in candidates:
        current = notification_tx(connection, str(candidate["id"]))
        if current is None:
            continue
        updated = connection.execute(
            "UPDATE message_deliveries SET state='queued', generation=generation+1, attempts=0, "
            "next_attempt_at=?, runtime_session_id=?, lease_until=NULL, owner_token='', last_error='', "
            "reactivation_policy='terminal', updated_at=? WHERE message_id=? AND generation=? "
            "AND state='dead' AND reactivation_policy='retryable'",
            (utc_now(), runtime_id, utc_now(), candidate["id"], current["delivery_generation"]),
        ).rowcount
        if updated:
            service._event(
                connection,
                "cao.purpose_continuation_wake_reactivated",
                "message",
                str(candidate["id"]),
                str(current["recipient_id"]),
                {"delivery_generation": int(current["delivery_generation"]) + 1},
            )
            count += 1
    return count
