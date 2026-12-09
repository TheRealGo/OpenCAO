"""Open a retained Worker conversation on the Dashboard operator's Mac."""

from __future__ import annotations

import json
import os
import re
import select
import sqlite3
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path

from .canonical import canonical_sha256
from .dashboard_history import HISTORY_REFERENCE, history_reference
from .database import read_only_sqlite_connection

URL_PREFIX = "cao-session://work/"
_NATIVE_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


class SessionUnavailable(ValueError):
    """A fixed, operator-facing explanation safe to show in the local app."""

    def __init__(self, message: str, status: str = "unavailable"):
        super().__init__(message)
        self.status = status


def _recorded_session(db: sqlite3.Connection, reference: str) -> tuple[str, str]:
    db.create_function("work_reference", 1, lambda key: history_reference("work", key))
    work = db.execute(
        """SELECT w.id, w.state FROM work_items w
           JOIN principals p ON p.id=w.assigned_worker_id AND p.role='worker'
           JOIN goal_revisions g ON g.work_item_id=w.id AND g.version=w.goal_version
           WHERE w.operator_scope='production' AND work_reference(w.id)=?""",
        (reference,),
    ).fetchone()
    if work is None:
        raise SessionUnavailable("このMacのCAOに該当する作業がありません。")
    adapter, digest, _ = _work_session(db, work["id"], work["state"])
    return adapter, digest


def _assigned_worker_session(db: sqlite3.Connection, work_id: str) -> tuple[str, str] | None:
    """Before first output, resolve only a retained chat of this assignment's exact Worker."""
    route = db.execute(
        """SELECT DISTINCT r.adapter, r.native_session_id, w.managed_worker_thread_id, a.worker_id
           FROM work_items w JOIN attempts a ON a.work_item_id=w.id AND a.goal_version=w.goal_version
               AND a.worker_id=w.assigned_worker_id
           JOIN managed_worker_threads t ON t.id=w.managed_worker_thread_id AND t.generation=w.managed_worker_thread_generation
           JOIN managed_worker_specs spec ON spec.id=t.managed_spec_id AND spec.principal_id=w.assigned_worker_id
           JOIN runtime_sessions r ON r.id=spec.runtime_session_id AND r.id=a.runtime_session_id AND r.principal_id=a.worker_id
           JOIN messages m ON m.work_item_id=w.id AND m.attempt_id=a.id AND m.kind='assignment'
           JOIN message_deliveries d ON d.message_id=m.id AND d.runtime_session_id=r.id AND d.recipient_id=a.worker_id
           WHERE w.id=? AND t.state='active' AND spec.state='enabled' AND a.state='assigned'
             AND d.state IN ('queued','claimed','dispatched')
             AND a.attempt_number=(SELECT MAX(attempt_number) FROM attempts WHERE work_item_id=w.id)""",
        (work_id,),
    ).fetchall()
    if len(route) != 1:
        return None
    adapter, native_id, thread, worker = route[0]
    if adapter not in {"claude", "codex-app-server"} or not _NATIVE_ID.fullmatch(native_id or ""):
        return None
    digest = canonical_sha256(native_id)
    previous = db.execute(
        """SELECT 1 FROM work_items w JOIN attempts a ON a.work_item_id=w.id AND a.worker_id=w.assigned_worker_id
           JOIN worker_output_streams s ON s.work_item_id=w.id AND s.attempt_id=a.id
           JOIN runtime_sessions r ON r.id=s.runtime_session_id AND r.principal_id=a.worker_id AND r.adapter=?
           WHERE w.managed_worker_thread_id=? AND w.assigned_worker_id=? AND w.id<>? AND w.operator_scope='production'
             AND s.source_thread_digest=? AND s.settled_at<>'' LIMIT 1""",
        (adapter, thread, worker, work_id, digest),
    ).fetchone()
    return (adapter, digest) if previous else None


def _work_session(db: sqlite3.Connection, work_id: str, state: str) -> tuple[str, str, bool]:
    # A runtime can be rebound. Only evidence recorded for this Work identifies
    # its original conversation, including after a logical Worker was deleted.
    sessions = db.execute(
        """SELECT r.adapter, s.source_thread_digest FROM worker_output_streams s
           JOIN runtime_sessions r ON r.id=s.runtime_session_id
           JOIN attempts a ON a.id=s.attempt_id AND a.work_item_id=s.work_item_id AND a.worker_id=r.principal_id
           WHERE s.work_item_id=? AND s.source_thread_digest<>''
           UNION
           SELECT r.adapter, json_extract(e.data_json,'$.thread_digest')
           FROM attempts a JOIN events e ON e.aggregate_type='attempt' AND e.aggregate_id=a.id
           JOIN runtime_sessions r ON r.id=json_extract(e.data_json,'$.runtime_session_id')
           WHERE a.work_item_id=? AND r.principal_id=a.worker_id AND e.event_type='attempt.provider_turn_started'
             AND json_extract(e.data_json,'$.thread_digest') IS NOT NULL""",
        (work_id, work_id),
    ).fetchall()
    if not sessions and state not in {"completed", "canceled", "failed"}:
        if route := _assigned_worker_session(db, work_id):
            return route[0], route[1], True
        raise SessionUnavailable("進行中の作業で、元の会話はまだ記録されていません。", "pending")
    if len(sessions) != 1:
        raise SessionUnavailable("この作業の記録から元の会話を一つに特定できません。")
    adapter, digest = sessions[0]
    if (
        adapter not in {"claude", "codex-app-server"}
        or not isinstance(digest, str)
        or not HISTORY_REFERENCE.fullmatch(digest)
    ):
        raise SessionUnavailable("この会話のアプリを特定できません。")
    return adapter, digest, False


def _local_session_id(adapter: str, digest: str, history_root: Path) -> str:
    # Enumerate native filenames only. No transcript body or private path is
    # read into the Dashboard, and no history is copied, restored, or indexed.
    patterns = (
        ("projects/*/*.jsonl",)
        if adapter == "claude"
        else ("sessions/*/*/*/rollout-*.jsonl*", "archived_sessions/rollout-*.jsonl*")
    )
    matches: dict[Path, str] = {}
    for pattern in patterns:
        for path in history_root.glob(pattern):
            rollout = path.with_suffix("") if path.suffix == ".zst" else path
            if rollout.suffix != ".jsonl":
                continue
            native_id = rollout.stem if adapter == "claude" else rollout.stem[-36:]
            if (
                _NATIVE_ID.fullmatch(native_id)
                and canonical_sha256(native_id) == digest
                and path.is_file()
                and not path.is_symlink()
            ):
                # Codex can read both storage forms of the same rollout directly.
                matches[rollout] = native_id
                if len(matches) > 1:
                    raise SessionUnavailable(
                        "このMacに同じIDの履歴が複数あり、元の会話を特定できません。"
                    )
    if matches:
        return next(iter(matches.values()))
    raise SessionUnavailable("このMacのアプリに、該当する会話の履歴が見つかりません。", "missing")


def _history_root(adapter: str) -> Path:
    if adapter == "claude":
        return Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude")
    return Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex")


def session_availability(db: sqlite3.Connection, work_id: str, state: str) -> str:
    """Return only the availability of the selected Work on the operator's host."""
    try:
        adapter, digest, assigned = _work_session(db, work_id, state)
        root = _history_root(adapter)
        native_id = _local_session_id(adapter, digest, root)
        if adapter == "claude":
            desktop, workers, others = _claude_holders(root, native_id)
            if not desktop and (workers or others):
                if others:
                    return "other_terminal"
                return "assigned_busy" if assigned else "worker_busy"
        return "assigned" if assigned else "ready"
    except SessionUnavailable as error:
        return error.status
    except OSError:
        return "unavailable"


def resolve_session(
    uri: str, database: Path, *, codex_home: Path, claude_home: Path
) -> tuple[str, str]:
    reference = uri.removeprefix(URL_PREFIX)
    if not uri.startswith(URL_PREFIX) or not HISTORY_REFERENCE.fullmatch(reference):
        raise SessionUnavailable("CAOの作業履歴リンクを確認してください。")
    with closing(read_only_sqlite_connection(database)) as db:
        db.execute("BEGIN")
        adapter, digest = _recorded_session(db, reference)
    native_id = _local_session_id(
        adapter, digest, claude_home if adapter == "claude" else codex_home
    )
    return adapter, native_id


def _claude_holders(claude_home: Path, native_id: str) -> tuple[bool, set[int], bool]:
    """Identify live Claude registrations for this exact original chat."""
    desktop = others = False
    workers: set[int] = set()
    for path in (claude_home / "sessions").glob("[1-9]*.json"):
        try:
            if path.is_symlink() or not path.is_file():
                continue
            pid = int(path.stem)
            record = json.loads(path.read_bytes())
            if (not isinstance(record, dict) or record.get("pid") != pid
                    or record.get("kind") != "interactive" or record.get("sessionId") != native_id):
                continue
            os.kill(pid, 0)
            if record.get("entrypoint") == "claude-desktop" and record.get("hostSessionId") == f"local_{native_id}":
                desktop = True
            elif record.get("entrypoint") == "sdk-cli":
                workers.add(pid)
            else:
                others = True
        except (OSError, ValueError, OverflowError):
            continue
    return desktop, workers, others


def _launch(command: list[str], app: str) -> subprocess.CompletedProcess[bytes]:
    try:
        return subprocess.run(
            command,
            cwd=Path.home(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=30,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        raise SessionUnavailable(f"{app}への起動要求が30秒以内に完了しませんでした。") from error
    except OSError as error:
        raise SessionUnavailable(f"{app}の起動コマンドを実行できませんでした。") from error


def _open_url(url: str, app: str) -> None:
    result = _launch(["/usr/bin/open", url], app)
    if result.returncode:
        raise SessionUnavailable(f"macOSが{app}の会話リンクを開けませんでした。終了コード {result.returncode}。")


def _open_claude(native_id: str, claude_home: Path, binary: str) -> set[int]:
    # Use Claude's own handoff; only its explicit in-use response permits
    # focusing an existing Desktop chat or waiting for the original writer.
    result = _launch(["/usr/bin/script", "-q", "/dev/null", binary, "--desktop", "--resume", native_id], "Claude Code")
    if not result.returncode:
        return set()
    detail = result.stdout or b""
    if f"Session {native_id} is open in another terminal.".encode() in detail:
        desktop, workers, others = _claude_holders(claude_home, native_id)
        if desktop:
            _open_url(f"claude://code/continue?session=local_{native_id}", "Claude Desktop")
            return set()
        if workers and not others:
            return workers
        raise SessionUnavailable("別のターミナルがこの会話を使用中です。そちらで /desktop を実行するとClaude Desktopに移せます。")
    if f"No session found with ID {native_id}.".encode() in detail:
        raise SessionUnavailable("Claude Codeが指定された会話を履歴から見つけられませんでした。")
    if b"Claude Desktop is not installed." in detail:
        raise SessionUnavailable("このMacにClaude Desktopが見つかりません。")
    raise SessionUnavailable(f"Claude CodeからDesktopに会話を渡せませんでした。終了コード {result.returncode}。")


@contextmanager
def _pending_open(native_id: str) -> Iterator[bool]:
    """Coalesce clicks on the same conversation until its handoff finishes."""
    import fcntl

    path = Path(tempfile.gettempdir()) / f"cao-session-open-{os.getuid()}-{native_id}.lock"
    with os.fdopen(os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600), "r+b") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        try:
            same_request = os.path.samestat(os.fstat(handle.fileno()), path.stat(follow_symlinks=False))
        except FileNotFoundError:
            same_request = False
        if not same_request:
            yield False
            return
        try:
            yield True
        finally:
            path.unlink(missing_ok=True)


_WAIT_DIALOG = (
    'display dialog "Workerの回答が終わると、この会話をClaude Desktopで開きます。" '
    'with title "CAO · セッションを開く" buttons {"取り消す"} default button "取り消す"'
)


def _wait_for_release(pids: set[int]) -> bool:
    """A user click waits on process exit or Cancel, with no polling or daemon."""
    if sys.platform != "darwin":
        raise RuntimeError("Waiting for a desktop session requires macOS")
    with closing(select.kqueue()) as queue:
        remaining = set()
        for pid in pids:
            try:
                change = select.kevent(
                    pid, filter=select.KQ_FILTER_PROC,
                    flags=select.KQ_EV_ADD | select.KQ_EV_ONESHOT, fflags=select.KQ_NOTE_EXIT,
                )
                queue.control([change], 0, 0)
                remaining.add(pid)
            except ProcessLookupError:
                continue
        if not remaining:
            return True
        dialog = subprocess.Popen(
            ["/usr/bin/osascript", "-e", _WAIT_DIALOG],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        try:
            change = select.kevent(
                dialog.pid, filter=select.KQ_FILTER_PROC,
                flags=select.KQ_EV_ADD | select.KQ_EV_ONESHOT, fflags=select.KQ_NOTE_EXIT,
            )
            try:
                queue.control([change], 0, 0)
            except ProcessLookupError:
                return False
            while remaining:
                events = queue.control([], len(remaining) + 1)
                if dialog.poll() is not None or any(event.ident == dialog.pid for event in events):
                    return False
                remaining.difference_update(event.ident for event in events)
            return True
        finally:
            if dialog.poll() is None:
                dialog.terminate()
            dialog.wait()


def open_session(
    uri: str, database: Path, *, codex_home: Path, claude_home: Path, claude_binary: str
) -> None:
    adapter, native_id = resolve_session(uri, database, codex_home=codex_home, claude_home=claude_home)
    if adapter == "codex-app-server":
        _open_url(f"codex://threads/{native_id}", "Codex")
        return
    if not claude_binary or not os.access(claude_binary, os.X_OK):
        raise SessionUnavailable("Claude Codeをインストールして起動用アプリを再登録してください。")
    with _pending_open(native_id) as owner:
        if not owner:
            return
        workers = _open_claude(native_id, claude_home, claude_binary)
        while workers:
            if not _wait_for_release(workers):
                return
            workers = _open_claude(native_id, claude_home, claude_binary)


def main() -> int:
    local_app = sys.argv[1:2] == ["--app"]
    try:
        database, claude, uri = sys.argv[2:] if local_app else sys.argv[1:]
        open_session(
            uri,
            Path(database),
            codex_home=_history_root("codex-app-server"),
            claude_home=_history_root("claude"),
            claude_binary=claude,
        )
    except SessionUnavailable as error:
        message = str(error)
    except (OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired):
        message = "このMacのCAO設定とアプリの登録を確認してください。"
    else:
        return 0
    if local_app:
        subprocess.run(["/usr/bin/osascript", "-e", 'on run argv', "-e",
            'display alert "セッションを開けませんでした" message (item 1 of argv)', "-e", 'end run', message])
    else:
        print(message)
    return 1


if __name__ == "__main__":
    sys.exit(main())
