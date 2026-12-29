"""On-demand personal rules and supervision hooks for verified CAO reports.

Personal preferences live in the local skill. Only explicit commands handle
preferences and prior feedback receipts. Native hooks track supervision.
"""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import hashlib
import json
import os
import re
import shlex
import sqlite3
import sys
import tempfile
from collections.abc import Iterator, Mapping
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NamedTuple, cast

from .errors import ControlPlaneError
from .supervision_memory import lexical_score

_ID = re.compile(r"[a-z0-9][a-z0-9-]{1,63}\Z")
_HEADER = re.compile(r"\A---\n(.*?)\n---\n", re.DOTALL)
_SCOPES = ("global", "cao", "project", "task")
_MAX_SOURCE = 64000


def default_root() -> Path:
    return Path.home() / ".codex" / "skills" / "personal-adaptation"


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _line(value: str, field: str) -> str:
    value = " ".join(value.split())
    if not value or len(value) > 16000:
        raise ValueError(f"invalid {field}")
    return value


def _identity(value: Any) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 256
        or any(ord(char) < 32 for char in value)
    ):
        raise ValueError("native feedback identity is unavailable")
    return value


def read_capsule(path: Path) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 128000:
        raise ValueError("invalid capsule file")
    text = path.read_text(encoding="utf-8")
    header = _HEADER.match(text)
    if not header:
        raise ValueError("invalid capsule metadata")
    metadata: dict[str, Any] = {"triggers": []}
    for line in header.group(1).splitlines():
        if line.startswith("- "):
            metadata["triggers"].append(line[2:])
        elif ":" in line:
            key, value = line.split(":", 1)
            if key != "triggers":
                metadata[key] = value.strip()
    capsule_id = str(metadata.get("id", ""))
    if not _ID.fullmatch(capsule_id) or capsule_id != path.stem:
        raise ValueError("invalid capsule identity")
    if metadata.get("scope") not in _SCOPES:
        raise ValueError("invalid capsule scope")
    body = text[header.end() :]
    title = re.search(r"(?m)^# (.+)$", body)
    rule = re.search(r"(?s)## Rule\s*\n(.*?)\n## Verification\s*\n(.+)", body)
    if title is None or rule is None:
        raise ValueError("invalid capsule body")
    return {
        **metadata,
        "title": title.group(1),
        "rule": rule.group(1).strip(),
        "verification": rule.group(2).strip(),
        "digest": _digest(text),
    }


class AdaptationStore:
    def __init__(self, root: Path):
        self.root = root
        self.capsules = root / "capsules"

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        self.root.mkdir(parents=True, exist_ok=True)
        state = self.root / ".capture"
        if state.is_symlink():
            raise ValueError("capture directory must not be a symlink")
        state.mkdir(mode=0o700, exist_ok=True)
        os.chmod(state, 0o700)
        lock_path, db_path = state / "lock", state / "receipts.sqlite3"
        if lock_path.is_symlink() or db_path.is_symlink():
            raise ValueError("capture files must not be symlinks")
        lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        with os.fdopen(lock_fd, "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            db_fd = os.open(db_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            os.close(db_fd)
            os.chmod(db_path, 0o600)
            connection = sqlite3.connect(db_path)
            connection.row_factory = sqlite3.Row
            try:
                connection.execute("PRAGMA foreign_keys=ON")
                connection.execute("PRAGMA secure_delete=ON")
                connection.executescript("""
                    CREATE TABLE IF NOT EXISTS feedback (
                        id TEXT PRIMARY KEY, session_id TEXT NOT NULL, turn_id TEXT NOT NULL,
                        source_digest TEXT NOT NULL, source_text TEXT NOT NULL,
                        source_truncated INTEGER NOT NULL, created_at TEXT NOT NULL,
                        state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','resolved')),
                        outcome TEXT, reason TEXT, resolved_at TEXT,
                        UNIQUE(session_id, turn_id, source_digest)
                    );
                    CREATE TABLE IF NOT EXISTS captures (
                        feedback_id TEXT NOT NULL REFERENCES feedback(id),
                        capsule_id TEXT NOT NULL, content_digest TEXT NOT NULL,
                        recorded_at TEXT NOT NULL,
                        PRIMARY KEY(feedback_id, capsule_id)
                    );
                    CREATE TABLE IF NOT EXISTS continuations (
                        session_id TEXT NOT NULL, turn_id TEXT NOT NULL,
                        prompt_digest TEXT NOT NULL,
                        PRIMARY KEY(session_id, turn_id)
                    );
                    CREATE TABLE IF NOT EXISTS pending_notifications (
                        session_id TEXT NOT NULL, turn_id TEXT NOT NULL,
                        message_id TEXT NOT NULL, fingerprint TEXT NOT NULL,
                        PRIMARY KEY(session_id, turn_id)
                    );
                    CREATE TABLE IF NOT EXISTS notification_turns (
                        session_id TEXT NOT NULL, turn_id TEXT NOT NULL,
                        PRIMARY KEY(session_id, turn_id)
                    );
                    CREATE TABLE IF NOT EXISTS native_inputs (
                        session_id TEXT NOT NULL, turn_id TEXT NOT NULL,
                        state TEXT NOT NULL CHECK(state IN ('pending','complete')),
                        PRIMARY KEY(session_id, turn_id)
                    );
                """)
                connection.execute("BEGIN IMMEDIATE")
                columns = {c[1] for c in connection.execute("PRAGMA table_info(notification_turns)")}
                if "stalled" not in columns:
                    connection.execute("ALTER TABLE notification_turns ADD COLUMN stalled INTEGER NOT NULL DEFAULT 0")
                if "message_id" not in columns:
                    connection.execute("ALTER TABLE notification_turns ADD COLUMN message_id TEXT")
                if "stop_attempts" not in columns:
                    connection.execute("ALTER TABLE notification_turns ADD COLUMN stop_attempts INTEGER NOT NULL DEFAULT 0")
                yield connection
                connection.commit()
            except BaseException:
                connection.rollback()
                raise
            finally:
                connection.close()

    def intake(self, session: str, turn: str, prompt: str) -> str | None:
        session, turn = _identity(session), _identity(turn)
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("feedback prompt is unavailable")
        digest = _digest(prompt)
        feedback_id = "fb_" + _digest(json.dumps([session, turn, digest]))[:32]
        with self.transaction() as connection:
            # Exclude continuation prompts from legacy input recovery.
            if connection.execute(
                "SELECT 1 FROM continuations WHERE session_id=? AND prompt_digest=?",
                (session, digest),
            ).fetchone():
                return None
            connection.execute(
                "INSERT OR IGNORE INTO feedback(id,session_id,turn_id,source_digest,source_text,"
                "source_truncated,created_at) VALUES(?,?,?,?,?,?,?)",
                (
                    feedback_id,
                    session,
                    turn,
                    digest,
                    prompt[:_MAX_SOURCE],
                    int(len(prompt) > _MAX_SOURCE),
                    _now(),
                ),
            )
        return feedback_id

    def pending(self, session: str, *, include_source: bool = False) -> list[dict[str, Any]]:
        with self.transaction() as connection:
            rows = connection.execute(
                "SELECT * FROM feedback WHERE session_id=? AND state='pending' ORDER BY rowid",
                (_identity(session),),
            ).fetchall()
        fields = ["id", "turn_id", "source_digest", "source_truncated"]
        if include_source:
            fields.append("source_text")
        return [{field: row[field] for field in fields} for row in rows]

    def pending_native(self, session: str) -> list[str]:
        with self.transaction() as connection:
            return [
                str(row[0])
                for row in connection.execute(
                    "SELECT turn_id FROM native_inputs WHERE session_id=? AND state='pending' ORDER BY rowid",
                    (_identity(session),),
                )
            ]

    def record(
        self,
        *,
        capsule_id: str,
        scope: str,
        title: str,
        triggers: list[str],
        rule: str,
        verification: str,
        replace: bool = False,
        feedback_id: str | None = None,
        session: str | None = None,
        expected_digest: str | None = None,
    ) -> dict[str, Any]:
        if not _ID.fullmatch(capsule_id) or scope not in _SCOPES or not triggers:
            raise ValueError("invalid capsule identity, scope or triggers")
        title, rule, verification = (
            _line(title, "title"),
            _line(rule, "rule"),
            _line(verification, "verification"),
        )
        triggers = [_line(value, "trigger") for value in triggers]
        with self.transaction() as connection:
            if feedback_id:
                self._pending_feedback(connection, feedback_id, session)
            if self.capsules.is_symlink():
                raise ValueError("capsule directory must not be a symlink")
            self.capsules.mkdir(mode=0o700, exist_ok=True)
            path = self.capsules / f"{capsule_id}.md"
            existing = read_capsule(path) if path.exists() or path.is_symlink() else None
            if existing and not replace:
                raise ValueError("capsule already exists; read and update it with --replace")
            if expected_digest and (not existing or existing["digest"] != expected_digest):
                raise ValueError("capsule changed; read its current value before updating")
            if existing:
                triggers = list(dict.fromkeys([*existing["triggers"], *triggers]))
            # Exact duplicate rules are a concrete merge target, never another file.
            for other in self.capsules.glob("*.md"):
                if other == path:
                    continue
                try:
                    capsule = read_capsule(other)
                except (ValueError, OSError, UnicodeError):
                    continue
                if (
                    capsule.get("status") == "active"
                    and capsule["scope"] == scope
                    and (
                        capsule["rule"].casefold() == rule.casefold()
                        or capsule["title"].casefold() == title.casefold()
                    )
                ):
                    raise ValueError(f"merge existing capsule: {capsule['id']}")
            today = datetime.now(UTC).date().isoformat()
            created = existing.get("created", today) if existing else today
            text = (
                f"---\nid: {capsule_id}\nstatus: active\nscope: {scope}\ncreated: {created}\n"
                f"updated: {today}\ntriggers:\n"
                + "\n".join(f"- {value}" for value in triggers)
                + f"\n---\n\n# {title}\n\n## Rule\n\n{rule}\n\n## Verification\n\n{verification}\n"
            )
            self._atomic_write(path, text)
            saved = read_capsule(path)
            if saved["digest"] != _digest(text):
                raise ValueError("capsule write verification failed")
            if feedback_id:
                connection.execute(
                    "INSERT INTO captures VALUES(?,?,?,?) ON CONFLICT(feedback_id,capsule_id) "
                    "DO UPDATE SET content_digest=excluded.content_digest,recorded_at=excluded.recorded_at",
                    (feedback_id, capsule_id, saved["digest"], _now()),
                )
        return {"id": capsule_id, "digest": saved["digest"], "feedback_id": feedback_id}

    @staticmethod
    def _atomic_write(path: Path, text: str) -> None:
        fd, temporary = tempfile.mkstemp(prefix=".capsule-", dir=path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(text)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
            directory = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            Path(temporary).unlink(missing_ok=True)

    @staticmethod
    def _pending_feedback(
        connection: sqlite3.Connection,
        feedback_id: str,
        session: str | None,
    ) -> sqlite3.Row:
        row = connection.execute(
            "SELECT * FROM feedback WHERE id=? AND session_id=?",
            (feedback_id, _identity(session)),
        ).fetchone()
        if row is None or row["state"] != "pending":
            raise ValueError("feedback is not pending in this native session")
        return cast(sqlite3.Row, row)

    def resolve(self, feedback_id: str, session: str, outcome: str, reason: str) -> dict[str, Any]:
        if outcome not in {"captured", "no_rule"}:
            raise ValueError("invalid feedback outcome")
        reason = _line(reason, "reason")
        with self.transaction() as connection:
            self._pending_feedback(connection, feedback_id, session)
            captures = connection.execute(
                "SELECT capsule_id,content_digest FROM captures WHERE feedback_id=?", (feedback_id,)
            ).fetchall()
            if outcome == "captured":
                if not captures:
                    raise ValueError("no verified capsule capture for this feedback")
                for capture in captures:
                    capsule = read_capsule(self.capsules / f"{capture['capsule_id']}.md")
                    if (
                        capsule.get("status") != "active"
                        or capsule["digest"] != capture["content_digest"]
                    ):
                        raise ValueError("captured capsule changed before feedback resolution")
            elif captures:
                raise ValueError("feedback has captured rules; use captured outcome")
            connection.execute(
                "UPDATE feedback SET state='resolved',outcome=?,reason=?,resolved_at=?,source_text='' WHERE id=?",
                (outcome, reason, _now(), feedback_id),
            )
        return {
            "feedback_id": feedback_id,
            "outcome": outcome,
            "capsule_ids": [row["capsule_id"] for row in captures],
        }

    def recall(
        self, query: str, *, scopes: tuple[str, ...] = ("global", "cao"), limit: int = 5
    ) -> dict[str, Any]:
        matches: list[tuple[float, dict[str, Any]]] = []
        invalid = 0
        if self.capsules.is_symlink():
            raise ValueError("capsule directory must not be a symlink")
        for path in self.capsules.glob("*.md"):
            try:
                capsule = read_capsule(path)
            except (ValueError, OSError, UnicodeError):
                invalid += 1
                continue
            if capsule.get("status") != "active" or capsule["scope"] not in scopes:
                continue
            # Reuse Memora-inspired retrieval: rule/value is never an index.
            score = max(
                lexical_score(query, capsule["title"]),
                *[lexical_score(query, cue) for cue in capsule["triggers"]],
                0.0,
            )
            if score > 0:
                matches.append((score, capsule))
        matches.sort(key=lambda item: (-item[0], item[1]["id"]))
        return {
            "capsules": [value for _, value in matches[:limit]],
            "total": len(matches),
            "invalid_capsules": invalid,
        }


class _PendingNotification(NamedTuple):
    message_id: str
    fingerprint: str


class _Delivery(NamedTuple):
    text: str
    fingerprint: str
    confirmed: bool


def _notification_delivery(
    db: sqlite3.Connection, session: str, message_id: str,
) -> _Delivery | None:
    from .runtime import render_message

    row = db.execute(
        "SELECT m.*, b.recovery_action, d.delivered_at, d.recipient_attachment_id AS target, "
        "d.generation AS delivery_generation, a.generation AS attachment_generation "
        "FROM messages m JOIN message_deliveries d ON d.message_id=m.id "
        "JOIN cao_session_attachments a ON a.id=d.recipient_attachment_id "
        "JOIN principals p ON p.id=a.principal_id "
        "LEFT JOIN boundaries b ON b.id=json_extract(m.payload_json,'$.boundary_id') "
        "WHERE m.id=? AND a.native_thread_id=? AND a.state='active' AND p.role='cao' "
        "AND (d.delivered_at IS NOT NULL OR d.state='dispatched')",
        (message_id, session),
    ).fetchone()
    if row is None:
        return None
    value = dict(row)
    value["payload"] = json.loads(value.pop("payload_json"))
    text = render_message(value)
    identity = [row["target"], row["attachment_generation"], row["delivery_generation"], text]
    return _Delivery(text, _digest(json.dumps(identity)), row["delivered_at"] is not None)


def cao_hook_source(
    event: Mapping[str, Any], config: Path | None, *, project_only: bool = False,
) -> str | _PendingNotification:
    """Read the canonical owner-local attachment; never inject rules into Workers.

    This does not authenticate a model command, resume a runtime, or write the
    Control Plane. An absent or unavailable attachment cannot become authority.
    """
    from .config import Settings
    from .notifications import notification_message_id

    session = _identity(event.get("session_id"))
    settings = Settings.load(config, prepare_directories=False) if project_only else Settings.load(config)
    with closing(
        sqlite3.connect(settings.database_path.as_uri() + "?mode=ro", uri=True,
                        timeout=1 if event.get("hook_event_name") == "Stop" else 5)
    ) as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only=ON")
        attachment = connection.execute(
            "SELECT a.id FROM cao_session_attachments a JOIN principals p ON p.id=a.principal_id "
            "WHERE a.native_thread_id=? AND a.state='active' AND p.role='cao'",
            (session,),
        ).fetchone()
        if attachment is None:
            return "unattached"
        if event.get("hook_event_name") == "UserPromptSubmit":
            # A locator in text is only a lookup hint. The complete canonical
            # message and exact attachment Delivery must match for supervision.
            prompt = event.get("prompt")
            if isinstance(prompt, str):
                message_id = notification_message_id(prompt)
                if message_id:
                    delivery = _notification_delivery(connection, session, message_id)
                    if delivery and delivery.text == prompt:
                        if delivery.confirmed:
                            return "notification"
                        return _PendingNotification(message_id, delivery.fingerprint)
    return "requester"


def cao_hook_allowed(event: Mapping[str, Any], config: Path | None) -> bool:
    return cao_hook_source(event, config) == "requester"


def notification_recall_query(event: Mapping[str, Any], config: Path | None) -> str:
    """Recall for automatic judgments without classifying Worker output as feedback."""
    from .config import Settings
    from .notifications import notification_message_id

    query = "CAO Workerの報告を検証して判断する review evidence"
    message_id = notification_message_id(str(event.get("prompt", "")))
    if message_id is None:
        return query
    settings = Settings.load(config)
    with closing(
        sqlite3.connect(settings.database_path.as_uri() + "?mode=ro", uri=True)
    ) as connection:
        connection.execute("PRAGMA query_only=ON")
        row = connection.execute(
            "SELECT g.title,g.objective,json_extract(m.payload_json,'$.summary') "
            "FROM cao_session_attachments a "
            "JOIN message_deliveries d ON d.recipient_attachment_id=a.id "
            "JOIN messages m ON m.id=d.message_id "
            "JOIN work_items w ON w.id=m.work_item_id AND w.supervisor_attachment_id=a.id "
            "JOIN goal_revisions g ON g.work_item_id=w.id AND g.version=w.goal_version "
            "WHERE a.native_thread_id=? AND a.state='active' AND m.id=?",
            (_identity(event.get("session_id")), message_id),
        ).fetchone()
        if row is not None:
            query = " ".join((str(row[2] or "")[:900], str(row[0]), str(row[1]), query)).strip()
    return query[:2000]


async def recover_initial_input(event: Mapping[str, Any], config: Path | None) -> list[str]:
    """Read an exact retained turn only on explicit recovery of a legacy receipt."""
    from .config import Settings
    from .runtime import _CODEX_DESKTOP_CONTROL_SOCKET, _JsonRpcDesktopSocket

    settings = Settings.load(config)
    session, turn = _identity(event.get("session_id")), _identity(event.get("turn_id"))
    rpc = await _JsonRpcDesktopSocket.connect(_CODEX_DESKTOP_CONTROL_SOCKET, timeout=3.0)
    try:
        await rpc.request(
            "initialize",
            {
                "clientInfo": {"name": "cao-adaptation", "version": settings.server_version},
                "capabilities": {"experimentalApi": True},
            },
            timeout=3.0,
        )
        await rpc.send({"method": "initialized", "params": {}})
        cursor = None
        seen: set[str] = set()
        prompts: list[str] = []
        saw_turn_item = False
        while True:
            params = {"threadId": session, "turnId": turn, "limit": 50, "sortDirection": "asc"}
            if cursor is not None:
                params["cursor"] = cursor
            _, page = await rpc.request("thread/items/list", params, timeout=3.0)
            items = page.get("data")
            if not isinstance(items, list):
                raise ValueError("native input is unavailable")
            for entry in items:
                if not isinstance(entry, dict) or entry.get("turnId") != turn:
                    raise ValueError("native input turn binding is unavailable")
                item = entry.get("item")
                if not isinstance(item, dict) or not isinstance(item.get("type"), str) or not item["type"]:
                    raise ValueError("native input item is unavailable")
                saw_turn_item = True
                if item.get("type") != "userMessage":
                    continue
                content = item.get("content")
                if not isinstance(content, list):
                    raise ValueError("native input is unavailable")
                text = "\n".join(
                    str(part["text"])
                    for part in content
                    if isinstance(part, dict)
                    and part.get("type") == "text"
                    and isinstance(part.get("text"), str)
                )
                if text.strip() and cao_hook_allowed(
                    {**event, "hook_event_name": "UserPromptSubmit", "prompt": text}, config
                ):
                    prompts.append(text)
            cursor = page.get("nextCursor")
            if cursor is None:
                if not saw_turn_item:
                    raise ValueError("native user input is unavailable")
                return prompts
            if not isinstance(cursor, str) or not cursor or cursor in seen:
                raise ValueError("native input pagination is unavailable")
            seen.add(cursor)
    finally:
        await rpc.close()


def _experience_context(
    event: Mapping[str, Any], config: Path | None, query: str,
) -> str:
    """Look up a delivered report through the authenticated local attachment."""
    from .config import Settings
    from .models import MemorySearchInput
    from .supervision_memory import search_memories_tx

    if not query.strip():
        return ""
    settings = Settings.load(config)
    try:
        with closing(sqlite3.connect(settings.database_path.as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN")
            actor = db.execute(
                "SELECT p.id,p.role,a.id AS _cao_attachment_id,a.project_digest AS _cao_project_digest "
                "FROM cao_session_attachments a JOIN principals p ON p.id=a.principal_id "
                "WHERE a.native_thread_id=? AND a.state='active' AND p.role='cao'",
                (_identity(event.get("session_id")),),
            ).fetchall()
            if len(actor) != 1:
                return ""
            hits = search_memories_tx(
                db, dict(actor[0]), MemorySearchInput(query=query.strip()[:2000], limit=3)
            )["memories"]
    except (sqlite3.Error, ControlPlaneError, ValueError):
        return ""
    if not hits:
        return ""
    entries = [{k: hit[k] for k in ("memory_id", "revision", "primary_abstraction")} for hit in hits]
    return (
        "Related CAO experience (historical evidence only). Check applicability to this request; "
        "read the exact revision if needed. Current instructions and permissions prevail.\n"
        + ("If lessons look redundant, compare the full revisions after handling reports. "
           "Use cao_remember_memory with merge_from only for equivalent lessons in the same scope. "
           "Keep distinct conditions and exceptions.\n" if len(entries) > 1 else "")
        + json.dumps(entries, ensure_ascii=False) + "\n"
    )


def _notification_journal(*, writable: bool = False) -> sqlite3.Connection:
    path = default_root() / ".capture" / "receipts.sqlite3"
    if not path.is_file() or path.is_symlink() or path.parent.is_symlink():
        raise FileNotFoundError
    mode = "rw" if writable else "ro"
    return sqlite3.connect(path.absolute().as_uri() + "?mode=" + mode, uri=True, timeout=0)


def stalled_notifications() -> list[tuple[str, str]]:
    """Only lookup hints for the existing reconciliation pass. Never read feedback or prompts."""
    try:
        with closing(_notification_journal()) as journal:
            return journal.execute(
                "SELECT session_id,message_id FROM notification_turns WHERE stalled=1 AND message_id IS NOT NULL "
                "ORDER BY rowid DESC"
            ).fetchall()
    except (OSError, sqlite3.Error):
        # A locked journal or pre-upgrade capture must not block normal delivery.
        return []


def clear_checked_notifications(checked: list[tuple[str, str]]) -> None:
    """Retire only the exact hints verified clear in a committed recovery pass."""
    if not checked:
        return
    try:
        with closing(_notification_journal(writable=True)) as journal, journal:
            journal.executemany(
                "UPDATE notification_turns SET stalled=0 WHERE session_id=? AND message_id=? AND stalled=1",
                checked,
            )
    except (OSError, sqlite3.Error):
        # Leave the hint for a later pass if the owner journal is busy.
        return


def _wait_text(value: str) -> str:
    return " ".join(value.split()).rstrip("。.")


def _continue_notification(
    store: AdaptationStore, session: str, turn: str, prompts: tuple[str, str, str], failure: str,
) -> dict[str, Any]:
    # Keep one bound per verified receipt, even if the read result or gap list
    # changes. The digest only prevents recapturing our own prompt as feedback.
    with store.transaction() as c:
        receipt = c.execute("SELECT stop_attempts,stalled FROM notification_turns WHERE session_id=? AND turn_id=?",
                            (session, turn)).fetchone()
        if not receipt:
            return {}
        if receipt["stalled"] or receipt["stop_attempts"] >= len(prompts):
            c.execute("UPDATE notification_turns SET stalled=1 WHERE session_id=? AND turn_id=?", (session, turn))
            return {"continue": False, "stopReason": failure, "systemMessage": failure}
        reason = prompts[receipt["stop_attempts"]]
        c.execute("UPDATE notification_turns SET stop_attempts=stop_attempts+1 WHERE session_id=? AND turn_id=?",
                  (session, turn))
        c.execute("INSERT INTO continuations VALUES(?,?,?) ON CONFLICT(session_id,turn_id) "
                  "DO UPDATE SET prompt_digest=excluded.prompt_digest", (session, turn, _digest(reason)))
    return {"decision": "block", "reason": reason}


def _unreadable_notification(store: AdaptationStore, session: str, turn: str) -> dict[str, Any]:
    reason = (
        "Supervision ledger unavailable. Outstanding work is unknown. Verify current state through "
        "the authorized read path. Do not infer a gap, issue work, poll or resend on this error. "
        "The next Stop will recheck the ledger."
    )
    return _continue_notification(
        store, session, turn, (reason, "Recheck: " + reason, "Final recovery: " + reason),
        "CAOの監督継続に失敗。台帳を読み取れず、未達の有無を確認できません。",
    )


def _verified_turn(store: AdaptationStore, session: str, turn: str, config: Path | None) -> bool:
    from .config import Settings

    key = (session, turn)
    with store.transaction() as c:
        if c.execute("SELECT 1 FROM notification_turns WHERE session_id=? AND turn_id=?", key).fetchone():
            return True
        pending = c.execute(
            "SELECT message_id,fingerprint FROM pending_notifications WHERE session_id=? AND turn_id=?", key
        ).fetchone()
        if not pending:
            return False
        uri = Settings.load(config).database_path.as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
            db.row_factory = sqlite3.Row
            delivery = _notification_delivery(db, session, pending["message_id"])
        # Keep a matching in-flight hint for a later Stop, without using a retry.
        if delivery and delivery.fingerprint == pending["fingerprint"] and not delivery.confirmed:
            return False
        c.execute("DELETE FROM pending_notifications WHERE session_id=? AND turn_id=?", key)
        if not delivery or delivery.fingerprint != pending["fingerprint"]:
            return False
        c.execute(
            "INSERT INTO notification_turns(session_id,turn_id,message_id) VALUES(?,?,?)",
            (*key, pending["message_id"]),
        )
        return True


def _before_notification_stop(
    store: AdaptationStore, event: Mapping[str, Any], config: Path | None,
) -> dict[str, Any]:
    """Recheck actual assignment or a concrete blocker, only for a genuine notification."""
    from .config import Settings
    from .purpose_continuation import EXTERNAL_WAIT_GUIDANCE, HOLD_GUIDANCE, last_report_gaps_tx

    session, turn = _identity(event.get("session_id")), _identity(event.get("turn_id"))
    try:
        if not _verified_turn(store, session, turn, config):
            return {}
        with closing(sqlite3.connect(Settings.load(config).database_path.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN")
            gaps = last_report_gaps_tx(db, session)
    except (ControlPlaneError, sqlite3.Error, ValueError, OSError):
        return _unreadable_notification(store, session, turn)
    if gaps is None:
        return {}
    # Free gaps have no decision ID. A specific dependency may explain one
    # such gap for this turn only. A pending checkpoint always needs a receipt.
    unresolved = dict(gaps)
    stated: dict[str, set[tuple[str, str]]] = {}
    for line in str(event.get("last_assistant_message") or "").splitlines():
        # Parse only the field boundaries. Never infer dependency, object or
        # required transition from a closing message.
        match = re.fullmatch(
            r"(?:[-*] )?(?:(mwt_[a-f0-9]{32}|[a-f0-9]{8})\s+)?"
            r"(?:保留理由|Blocked by)\s*[:\uff1a]?\s*(.+?)\s*(?:再開条件|Resume when)\s*[:\uff1a]?\s*(.+)",
            line.strip(), re.IGNORECASE,
        )
        if not match:
            continue
        ref, blocker, signal = match.groups()
        targets = [key for key in gaps if not ref or ref in (key, key[-8:])]
        if len(targets) == 1:
            stated.setdefault(targets[0], set()).add((_wait_text(blocker), _wait_text(signal)))
    for key, claims in stated.items():
        expected = {(_wait_text(blocker), _wait_text(signal)) for blocker, signal in gaps[key].waits}
        if expected and claims == expected:
            unresolved.pop(key)
    if not unresolved:
        with store.transaction() as c:
            c.execute("UPDATE notification_turns SET stalled=0 WHERE session_id=? AND stalled=1", (session,))
        return {}
    items = ", ".join(key + (" (" + ", ".join(gap.pending) + ")" if gap.pending else "")
                      for key, gap in unresolved.items())
    reason = (
        "Unresolved purpose gaps in priority order: " + items
        + ". Issue each independent authorized action now and verify the receipt. For a listed "
        "continuation ID, read its generation and record the decision with cao_record_purpose_next_action "
        "or bind the assignment to it. Text alone cannot settle it. Honor holds and unknown effects. "
        + (HOLD_GUIDANCE if any(gap.can_record_hold for gap in unresolved.values()) else "")
        + (EXTERNAL_WAIT_GUIDANCE if any(gap.waits for gap in unresolved.values()) else "")
        + "Ask once only for genuinely missing input with a recommendation. Never poll or resend."
    )
    # The hook can report failure but cannot issue Work or send notifications.
    # The dispatcher validates the original delivery before a recovery wake.
    prompts = (
        reason,
        "Check the latest tool result and resolve the remaining gaps. " + reason,
        "Final recovery: resolve the specific error or give the actual blocking dependency. " + reason,
    )
    return _continue_notification(
        store, session, turn, prompts, "CAOの監督継続に失敗。次の指示または判断が未解決です。対象 " + items,
    )


def run_native_hook(
    store: AdaptationStore, event: Mapping[str, Any], config: Path | None, command: str = "",
    *, project_only: bool = False,
) -> dict[str, Any]:
    name = event.get("hook_event_name")
    # Older installations can still invoke the former personal hooks.
    if name in {"SessionStart", "PostCompact"}:
        return {}
    if name not in {"UserPromptSubmit", "Stop"}:
        raise ValueError("unsupported supervision hook event")
    session = _identity(event.get("session_id"))
    turn = _identity(event.get("turn_id"))
    from . import case_intake
    from .config import Settings

    if project_only:
        settings = Settings.load(config, prepare_directories=False)
        if name == "Stop":
            return case_intake.stop(settings, session, turn, bool(event.get("stop_hook_active")))
        if not settings.database_path.is_file():
            return {}
        if cao_hook_source(event, config, project_only=True) != "requester":
            return {}
        return case_intake.submit(settings, session, turn, str(event.get("prompt") or ""))
    try:
        source = cao_hook_source(event, config)
    except (ControlPlaneError, sqlite3.Error, ValueError, OSError):
        if name != "Stop":
            raise
        if not (store.root / ".capture" / "receipts.sqlite3").is_file():
            return {}
        return _unreadable_notification(store, session, turn)
    if isinstance(source, _PendingNotification):
        # A dispatch is only a hint. Never persist the prompt or start supervision here.
        with store.transaction() as c:
            c.execute(
                "INSERT OR IGNORE INTO pending_notifications VALUES(?,?,?,?)",
                (session, turn, *source),
            )
        return {}
    if source == "unattached":
        return {}
    if source != "notification" and not (store.root / ".capture" / "receipts.sqlite3").is_file():
        return {}
    if name == "Stop":
        return _before_notification_stop(store, event, config)

    context = ""
    with store.transaction() as connection:
        if connection.execute(
            "SELECT 1 FROM notification_turns WHERE session_id=? AND stalled=1 LIMIT 1", (session,)
        ).fetchone():
            context = (
                "A prior notification ended with an unresolved supervision failure. Respect the current "
                "request first. At the next supervisory action read the current assignment_review and "
                "resolve outstanding decisions from the ledger. Never replay old actions.\n"
            )
        if source == "notification":
            from .notifications import notification_message_id

            connection.execute(
                "INSERT OR IGNORE INTO notification_turns(session_id,turn_id,message_id) VALUES(?,?,?)",
                (session, turn, notification_message_id(str(event["prompt"]))),
            )
    if source == "notification":
        query = notification_recall_query(event, config)
        experience = _experience_context(event, config, query)
        if experience:
            context += experience + "After the final report, act on runnable gaps."
    if not context:
        return {}
    return {"hookSpecificOutput": {"hookEventName": name, "additionalContext": context}}


def recover_native(store: AdaptationStore, event: Mapping[str, Any], config: Path | None) -> None:
    session, turn = _identity(event.get("session_id")), _identity(event.get("turn_id"))
    with store.transaction() as connection:
        connection.execute(
            "INSERT OR IGNORE INTO native_inputs VALUES(?,?,'pending')", (session, turn)
        )

    async def recover() -> list[str]:
        return await asyncio.wait_for(recover_initial_input(event, config), timeout=8.0)

    for prompt in asyncio.run(recover()):
        store.intake(session, turn, prompt)
    with store.transaction() as connection:
        connection.execute(
            "UPDATE native_inputs SET state='complete' WHERE session_id=? AND turn_id=?",
            (session, turn),
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=default_root())
    parser.add_argument("--control-plane-config", type=Path)
    parser.add_argument("--session", default=os.environ.get("CODEX_THREAD_ID"))
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("hook", help="Consume one native hook JSON event from stdin")
    commands.add_parser(
        "hooks-config", help="Print a reviewable hook definition without installing it"
    )
    pending = commands.add_parser("pending", help="Read unresolved feedback for this exact session")
    pending.add_argument("--include-source", action="store_true")
    recover = commands.add_parser(
        "recover-native", help="Read one retained unavailable native input"
    )
    recover.add_argument("--turn-id", required=True)
    record = commands.add_parser("record", help="Create or update one active local micro-skill")
    record.add_argument("--id", required=True)
    record.add_argument("--scope", choices=_SCOPES, default="global")
    record.add_argument("--title")
    record.add_argument("--trigger", action="append", required=True)
    record.add_argument("--rule", required=True)
    record.add_argument("--verification", required=True)
    record.add_argument("--replace", action="store_true")
    record.add_argument("--feedback-id")
    record.add_argument("--expected-digest")
    resolve = commands.add_parser(
        "resolve", help="Settle one assessed feedback after verified capture"
    )
    resolve.add_argument("--feedback-id", required=True)
    resolve.add_argument("--outcome", choices=("captured", "no_rule"), required=True)
    resolve.add_argument("--reason", required=True)
    recall = commands.add_parser("recall", help="Recall active rules through abstractions and cues")
    recall.add_argument("query")
    recall.add_argument("--scope", action="append", choices=_SCOPES)
    status = commands.add_parser("set-status", help="Retire or supersede one local capsule")
    status.add_argument("--id", required=True)
    status.add_argument("--status", choices=("active", "superseded", "retired"), required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    store = AdaptationStore(args.root)
    try:
        if args.command == "hook":
            event = json.load(sys.stdin)
            if not isinstance(event, dict):
                raise ValueError("invalid native hook payload")
            result = run_native_hook(store, event, args.control_plane_config)
        elif args.command == "hooks-config":
            command_parts = [sys.executable, "-m", "cao_control_plane.adaptation", "--root", str(args.root)]
            if args.control_plane_config:
                command_parts.extend(["--control-plane-config", str(args.control_plane_config)])
            command = shlex.join(command_parts)
            result = {
                "hooks": {
                    name: [
                        {
                            "hooks": [
                                {"type": "command", "command": command + " hook", "timeout": 10}
                            ]
                        }
                    ]
                    for name in ("UserPromptSubmit", "Stop")
                }
            }
        elif args.command == "pending":
            result = {
                "pending": store.pending(args.session, include_source=args.include_source),
                "native_inputs": store.pending_native(args.session),
            }
        elif args.command == "recover-native":
            if args.turn_id not in store.pending_native(args.session):
                raise ValueError("native input is not pending in this session")
            event = {"session_id": args.session, "turn_id": args.turn_id, "hook_event_name": "Stop"}
            if not cao_hook_allowed(event, args.control_plane_config):
                raise ValueError("CAO attachment is unavailable")
            recover_native(store, event, args.control_plane_config)
            result = {"recovered_turn": args.turn_id}
        elif args.command == "record":
            result = store.record(
                capsule_id=args.id,
                scope=args.scope,
                title=args.title or args.id.replace("-", " ").title(),
                triggers=args.trigger,
                rule=args.rule,
                verification=args.verification,
                replace=args.replace,
                feedback_id=args.feedback_id,
                session=args.session,
                expected_digest=args.expected_digest,
            )
        elif args.command == "resolve":
            result = store.resolve(args.feedback_id, args.session, args.outcome, args.reason)
        elif args.command == "recall":
            result = store.recall(args.query, scopes=tuple(args.scope or ["global", "cao"]))
        else:
            if not _ID.fullmatch(args.id):
                raise ValueError("invalid capsule identity")
            with store.transaction():
                path = store.capsules / f"{args.id}.md"
                read_capsule(path)
                text = path.read_text(encoding="utf-8")
                text, count = re.subn(
                    r"(?m)^status: (active|superseded|retired)$",
                    f"status: {args.status}",
                    text,
                    count=1,
                )
                if count != 1:
                    raise ValueError("invalid capsule status")
                store._atomic_write(path, text)
            result = {"id": args.id, "status": args.status}
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except (ValueError, OSError, sqlite3.Error, RuntimeError) as error:
        # Native errors must never echo a prompt, credential, or private path.
        if args.command == "hook":
            print(
                json.dumps(
                    {
                        "systemMessage": "CAO notification supervision is unverified. "
                        "Check the current supervision status before waiting."
                    }
                )
            )
            return 0
        print(
            f"adaptation error: {error}"
            if isinstance(error, ValueError)
            else "adaptation storage is unavailable",
            file=sys.stderr,
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
