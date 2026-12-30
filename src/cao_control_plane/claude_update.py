"""Process-scoped permission check for an existing Worker-owned external grant."""

from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
import sys
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .canonical import canonical_sha256
from .database import utc_now
from .models import EffectCheckInput, EffectKind
from .publication_guard import PublicationRejected, _check
from .runtime_enrollment import _is_bound_process, _peer_pid
from .worker_purpose import work_purpose_tx, worker_purpose_tx

if TYPE_CHECKING:
    from .runtime_enrollment import EnrollmentCapabilityBroker
    from .service import ControlPlane


class UpdateGate:
    def __init__(
        self,
        service: ControlPlane,
        runtime: Mapping[str, Any],
        message: Mapping[str, Any],
        delivery: Mapping[str, Any],
        owner: str,
    ) -> None:
        self.service = service
        self.message = message
        self.runtime = runtime
        self.delivery = delivery
        self.owner = owner
        self.broker: EnrollmentCapabilityBroker = runtime["_enrollment_capability_broker"]
        self.path = self.broker.path.with_name("u-" + self.broker.path.name[2:])
        self.live = False
        self.seen = False
        self.reserved = False

    def observe_turn(self, denied: str, completed: bool) -> None:
        if denied:
            self.record("provider_reported_denial", denied)
        elif self.reserved:
            self.record(
                "turn_finished_unverified" if completed else "outcome_unconfirmed", "integration"
            )

    def record(self, stage: str, operation: str) -> None:
        with self.service.db.transaction() as db:
            self.service._event(
                db,
                "claude.update_permission",
                "work_item",
                self.message["work_item_id"],
                self.runtime["principal_id"],
                {"stage": stage, "operation": operation},
            )

    def inject(self, settings: dict[str, Any], env: dict[str, str]) -> None:
        env.update(
            CAO_WORK_UPDATE_SOCKET=str(self.path),
            CAO_WORK_UPDATE_PYTHON=sys.executable,
            CAO_WORK_UPDATE_HOOK=str(Path(__file__).with_name("claude_update_hook.py")),
        )
        settings.setdefault("hooks", {}).setdefault("PreToolUse", []).append(
            {
                "matcher": r"^(Bash|mcp__(?!cao_control_plane__).*|WebFetch)$",
                "hooks": [
                    {
                        "type": "command",
                        "timeout": 8,
                        "onFailure": "block",
                        "command": 'exec "$CAO_WORK_UPDATE_PYTHON" -I -S "$CAO_WORK_UPDATE_HOOK"',
                    }
                ],
            }
        )

    @asynccontextmanager
    async def listen(self) -> AsyncIterator[None]:
        if os.path.lexists(self.path):
            raise ValueError("update gate unavailable")
        try:
            server = await asyncio.start_unix_server(self.peer, path=str(self.path), limit=65536)
        except OSError:
            self.record("transport_unavailable", "unknown")
            raise
        try:
            os.chmod(self.path, 0o600)
            self.live = True
            self.record("armed", "unknown")
            yield
        finally:
            self.live = False
            server.close()
            await server.wait_closed()
            self.path.unlink(missing_ok=True)
            if not self.seen:
                self.record("no_request", "unknown")

    async def peer(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        operation = "unknown"
        try:
            raw = await asyncio.wait_for(reader.readline(), timeout=3)
            root = self.broker._root
            if (
                not self.live
                or not root
                or not _is_bound_process(_peer_pid(writer.get_extra_info("socket")), root)
            ):
                return
            self.seen = True
            name, data = json.loads(raw)
            operation = (
                "shell"
                if name == "Bash"
                else "integration"
                if str(name).startswith("mcp__")
                else "unknown"
            )
            stage = self.check(name, data)
            self.record(stage, operation)
            writer.write(b"1" if stage == "reserved" else b"0")
            await writer.drain()
        except Exception:
            if self.live:
                with suppress(Exception):
                    self.record("check_failed", operation)
        finally:
            writer.close()

    def check(self, name: object, data: object) -> str:
        if (
            self.runtime["managed_worker_spec"]["id"]
            not in self.service.settings.managed_claude_worker_mcp_specs
        ):
            return "launch_denied"
        reference = self.message["payload"]["metadata"]["claude_update"]
        if not isinstance(reference, str) or not re.fullmatch("[a-f0-9]{64}", reference):
            return "missing_binding"
        if not isinstance(name, str) or not re.fullmatch(
            r"mcp__[A-Za-z0-9-]+__update_pull_request", name
        ):
            return "unsupported_method"
        if (
            not isinstance(data, dict)
            or set(data) != {"owner", "repo", "pullNumber", "body"}
            or type(data["pullNumber"]) is not int
            or data["pullNumber"] <= 0
            or not all(isinstance(data[k], str) and data[k] for k in ("owner", "repo", "body"))
        ):
            return "invalid_input"
        try:
            _check(
                json.dumps(data, ensure_ascii=False),
                self.service.settings.worker_publication_forbidden_terms,
            )
        except PublicationRejected:
            return "publication_denied"
        spec = self.runtime["managed_worker_spec"]
        purpose = self.message["payload"].get("worker_purpose", {})
        receipt = self.service.db.fetchone(
            """
            SELECT src.source_id FROM goal_revisions g
            JOIN submitted_intents i ON g.source_intent_id=i.id
            JOIN source_receipts src ON src.id=i.source_receipt_id
            WHERE g.work_item_id=? AND g.version=1 AND src.source_principal_id=g.supervisor_id
        """,
            (self.message["work_item_id"],),
        )
        if not receipt or not receipt["source_id"].startswith(
            "instruct-worker-thread:" + purpose.get("worker_thread_id", "") + ":"
        ):
            return "work_denied"
        scope = [
            spec["id"],
            spec["workspace_ref"],
            spec["policy_binding_digest"],
            purpose.get("digest"),
            receipt["source_id"],
        ]
        request = EffectCheckInput(
            principal_id=self.runtime["principal_id"],
            kind=EffectKind.EXTERNAL,
            target="change-" + canonical_sha256([data[k] for k in ("owner", "repo", "pullNumber")]),
            action="update_existing",
            content_digest=canonical_sha256(data),
            argv_digest=canonical_sha256([name, data]),
            workdir_digest=canonical_sha256(scope),
        )

        def verify(db: sqlite3.Connection, decision: dict[str, Any]) -> None:
            if not self.bound(db, reference, request):
                raise PermissionError("work")
            if decision.get("decision") == "verify_remote":
                raise PermissionError("unresolved")
            grant = db.execute(
                "SELECT * FROM effect_grants WHERE id=?", (decision.get("grant_id"),)
            ).fetchone()
            if (
                not grant
                or grant["standing"]
                or canonical_sha256(grant["id"]) != reference
                or grant["target_pattern"] != request.target
                or grant["action_pattern"] != request.action
                or any(
                    grant[k] != getattr(request, k)
                    for k in ("content_digest", "argv_digest", "workdir_digest")
                )
            ):
                raise PermissionError("authority")

        try:
            self.service._start_effect(request.principal_id, request, verify)
        except PermissionError as error:
            return {
                "work": "work_denied",
                "unresolved": "verify_remote",
                "authority": "grant_denied",
            }.get(str(error), "check_failed")
        self.reserved = True
        return "reserved"

    def bound(
        self, db: sqlite3.Connection, reference: str, request: EffectCheckInput
    ) -> bool:
        m = self.message
        row = db.execute(
            """
            SELECT w.*,g.packet_json FROM work_items w JOIN attempts a ON a.work_item_id=w.id
            JOIN goal_revisions g ON g.work_item_id=w.id AND g.version=w.goal_version
            JOIN messages m ON m.attempt_id=a.id
            JOIN message_deliveries d ON d.message_id=m.id AND d.recipient_id=a.worker_id
            JOIN managed_worker_threads t ON t.id=w.managed_worker_thread_id
            JOIN managed_worker_specs s ON s.id=t.managed_spec_id
            JOIN worker_enrollments e ON e.runtime_session_id=a.runtime_session_id
            JOIN cao_session_attachments c ON c.id=w.supervisor_attachment_id
            JOIN runtime_credentials cred ON cred.enrollment_id=e.id AND cred.generation=e.generation
                AND cred.principal_id=a.worker_id AND cred.state='active'
            JOIN runtime_sessions r ON r.id=e.runtime_session_id AND r.principal_id=a.worker_id
            JOIN worker_output_streams stream ON stream.source_message_id=m.id
                AND stream.delivery_generation=d.generation AND stream.runtime_session_id=s.runtime_session_id
                AND stream.enrollment_generation=e.generation AND stream.work_generation=w.generation
                AND stream.settled_at='' AND stream.terminal_output_id=''
            WHERE w.id=? AND a.id=? AND m.id=? AND m.kind='assignment'
            AND w.goal_version=1 AND a.attempt_number=1 AND w.generation=1
            AND w.state='active' AND w.attention_owner='worker' AND w.paused_boundary_id IS NULL
            AND w.assigned_worker_id=a.worker_id AND s.principal_id=a.worker_id
            AND a.state IN ('assigned','accepted','working') AND c.state='active'
            AND m.task_packet_digest=a.task_packet_digest AND g.packet_digest=a.goal_packet_digest
            AND s.state='enabled' AND t.state='active' AND s.policy_binding_digest=?
            AND s.runtime_session_id=a.runtime_session_id AND s.principal_id=?
            AND d.runtime_session_id=? AND stream.owner_token_digest=? AND d.generation=?
            AND ((d.state='dispatched' AND d.lease_until>?) OR d.state IN ('acknowledged','handled','delivered'))
            AND c.principal_id=w.supervisor_id AND w.supervisor_id=m.sender_id
            AND e.managed=1 AND e.state='ready' AND e.lease_expires_at>?
            AND cred.expires_at>? AND c.lease_expires_at>? AND s.id=? AND s.adapter='claude'
            AND r.state NOT IN ('failed','missing','stopped')
            """,
            (
                m["work_item_id"],
                m["attempt_id"],
                m["id"],
                self.runtime["managed_worker_spec"]["policy_binding_digest"],
                request.principal_id,
                self.runtime["id"],
                canonical_sha256(self.owner),
                self.delivery["generation"],
                utc_now(),
                utc_now(),
                utc_now(),
                utc_now(),
                self.runtime["managed_worker_spec"]["id"],
            ),
        ).fetchone()
        if not row:
            return False
        purpose = work_purpose_tx(db, row["id"], 1)
        packet = json.loads(row["packet_json"])
        if (
            not purpose
            or purpose != worker_purpose_tx(db, row["managed_worker_thread_id"])
            or purpose != m["payload"].get("worker_purpose")
            or not purpose.get("contract")
            or purpose["contract"].get("case_step")
            or purpose["contract"].get("prepare_only")
            or packet.get("managed_task_policy")
            or packet["metadata"].get("claude_update") != reference
        ):
            return False
        # Never substitute a Worker grant for a registered supervisor route.
        return (
            db.execute(
                "SELECT 1 FROM case_practices WHERE principal_id=? AND target=?",
                (row["supervisor_id"], request.target),
            ).fetchone()
            is None
        )
