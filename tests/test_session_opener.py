from __future__ import annotations

import json
import os
import subprocess
import sys
from uuid import uuid4

import pytest
from test_dashboard_read_model import _managed_dashboard_item
from test_dashboard_worker_output import _production_capture
from test_worker_output_delivery import _event
from test_worker_thread_lifecycle_core import (
    _attached,
    _seed_managed_thread,
    _seeded_managed_work_assignment,
)

from cao_control_plane.canonical import canonical_sha256
from cao_control_plane.dashboard import DashboardReadModel
from cao_control_plane.dashboard_history import history_reference
from cao_control_plane.models import WorkAssignment
from cao_control_plane.session_opener import (
    URL_PREFIX,
    SessionUnavailable,
    _wait_for_release,
    open_session,
    resolve_session,
)


@pytest.mark.parametrize("directory", ["sessions/2026/01/01", "archived_sessions"])
def test_codex_resolves_locally_compressed_rollouts(system, tmp_path, directory):
    service = system["service"]
    _managed_dashboard_item(system, adapter="codex-app-server", model="fixture", effort="low")
    work = service.db.fetchone("SELECT id FROM work_items")["id"]
    attempt = service.db.fetchone("SELECT id FROM attempts WHERE work_item_id=?", (work,))["id"]
    native_id = str(uuid4())
    with service.db.transaction() as conn:
        service._event(
            conn, "attempt.provider_turn_started", "attempt", attempt, "",
            {"runtime_session_id": system["runtime"]["id"], "thread_digest": canonical_sha256(native_id)},
        )
        conn.execute("UPDATE work_items SET state='completed' WHERE id=?", (work,))
    rollout = tmp_path / directory / f"rollout-fixture-{native_id}.jsonl"
    rollout.parent.mkdir(parents=True)
    compressed = rollout.with_suffix(".jsonl.zst")
    compressed.touch()
    uri = URL_PREFIX + history_reference("work", work)

    def resolve():
        return resolve_session(uri, service.db.path, codex_home=tmp_path, claude_home=tmp_path)

    assert resolve() == ("codex-app-server", native_id)
    assert compressed.exists() and not rollout.exists()
    rollout.touch()
    assert resolve() == ("codex-app-server", native_id)
    rollout.unlink()
    compressed.rename(rollout.with_suffix(".jsonl.zst.partial"))
    with pytest.raises(SessionUnavailable, match="見つかりません"):
        resolve()


@pytest.mark.parametrize("adapter", ["claude", "codex-app-server"])
def test_opening_managed_or_finished_work_uses_the_original_interactive_chat(system, tmp_path, adapter, monkeypatch):
    service = system["service"]
    _managed_dashboard_item(system, adapter=adapter, model="fixture", effort="low")
    item = DashboardReadModel(service).work_history()["items"][0]
    uri = URL_PREFIX + item["history_reference"]
    db = service.db
    work = db.fetchone("SELECT id FROM work_items ORDER BY created_at DESC LIMIT 1")["id"]
    attempt = db.fetchone("SELECT id FROM attempts WHERE work_item_id=?", (work,))["id"]
    runtime = system["runtime"]["id"]
    native_id = str(uuid4())
    if adapter == "claude":
        transcript = tmp_path / "projects" / "fixture" / f"{native_id}.jsonl"
    else:
        transcript = tmp_path / "sessions/2026/01/01" / f"rollout-fixture-{native_id}.jsonl"
    transcript.parent.mkdir(parents=True)
    transcript.touch()

    def resolve():
        return resolve_session(uri, db.path, codex_home=tmp_path, claude_home=tmp_path)

    def add_event(ident):
        with db.transaction() as conn:
            service._event(
                conn,
                "attempt.provider_turn_started",
                "attempt",
                attempt,
                "",
                {"runtime_session_id": runtime, "thread_digest": canonical_sha256(ident)},
            )

    with pytest.raises(SessionUnavailable, match="進行中"):
        resolve()
    monkeypatch.setenv("CODEX_HOME" if adapter == "codex-app-server" else "CLAUDE_CONFIG_DIR", str(tmp_path))
    def availability():
        return DashboardReadModel(service).work_history(work=item["history_reference"])["session_availability"]

    assert availability() == "pending"
    db.execute("UPDATE work_items SET state='completed' WHERE id=?", (work,))
    db.execute("UPDATE runtime_sessions SET native_session_id=? WHERE id=?", (native_id, runtime))
    with pytest.raises(SessionUnavailable, match="特定"):
        resolve()
    add_event(native_id)
    assert availability() == "ready"
    launched = []

    def native_launch(command, **kwargs):
        assert kwargs["stdin"] == subprocess.DEVNULL
        launched.append(command)
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr("cao_control_plane.session_opener.subprocess.run", native_launch)
    expected = (
        ["/usr/bin/open", f"codex://threads/{native_id}"] if adapter == "codex-app-server" else
        ["/usr/bin/script", "-q", "/dev/null", sys.executable, "--desktop", "--resume", native_id]
    )
    for state in ("completed", "waiting_user"):
        db.execute("UPDATE work_items SET state=? WHERE id=?", (state, work))
        assert open_session(
            uri, db.path, codex_home=tmp_path, claude_home=tmp_path, claude_binary=sys.executable
        ) is None
    assert launched == [expected, expected]

    # A later runtime binding must not retarget this Work's original chat.
    db.execute("UPDATE runtime_sessions SET native_session_id=? WHERE id=?", (str(uuid4()), runtime))
    assert resolve() == (adapter, native_id)
    assert native_id not in json.dumps(
        DashboardReadModel(service).work_history(work=item["history_reference"])
    )
    transcript.unlink()
    assert availability() == "missing"
    with pytest.raises(SessionUnavailable, match="見つかりません"):
        resolve()
    transcript.touch()
    duplicate = transcript.parent.parent / "other" / transcript.name
    duplicate.parent.mkdir()
    duplicate.touch()
    assert availability() == "unavailable"
    with pytest.raises(SessionUnavailable, match="複数"):
        resolve()
    duplicate.unlink()
    add_event(str(uuid4()))
    with pytest.raises(SessionUnavailable, match="特定"):
        resolve()


@pytest.mark.parametrize("cancel", [True, False])
def test_busy_worker_click_transfers_original_after_exit_or_cancels(tmp_path, monkeypatch, cancel):
    import cao_control_plane.session_opener as opener

    native_id = str(uuid4())
    monkeypatch.setattr(opener, "resolve_session", lambda *a, **kw: ("claude", native_id))
    sessions = tmp_path / "sessions"
    sessions.mkdir()
    pid = os.getpid()
    registration = sessions / f"{pid}.json"
    registration.write_text(json.dumps({"pid": pid, "kind": "interactive", "sessionId": native_id, "entrypoint": "sdk-cli"}))
    commands = []

    def handoff(command, app):
        commands.append(command)
        assert command[-2:] == ["--resume", native_id]
        if registration.exists():
            return subprocess.CompletedProcess(command, 1, stdout=f"Session {native_id} is open in another terminal.".encode())
        return subprocess.CompletedProcess(command, 0)

    def wait(pids):
        assert pids == {pid}
        # A second Dashboard row for the same chat cannot request another handoff.
        opener.open_session("same", tmp_path, codex_home=tmp_path, claude_home=tmp_path, claude_binary=sys.executable)
        if not cancel:
            registration.unlink()
        return not cancel

    monkeypatch.setattr(opener, "_launch", handoff)
    monkeypatch.setattr(opener, "_wait_for_release", wait)
    opener.open_session("first", tmp_path, codex_home=tmp_path, claude_home=tmp_path, claude_binary=sys.executable)
    assert len(commands) == (1 if cancel else 2)


def test_assigned_work_links_only_its_workers_proven_existing_chat(system, tmp_path, monkeypatch):
    service = system["service"]
    db = service.db
    native = str(uuid4())
    actor = _attached(system)
    ids = _seed_managed_thread(system, actor, ordinal=1, native_session_id=native)
    runtime = ids["runtime_id"]
    db.execute("UPDATE runtime_sessions SET adapter='claude' WHERE id=?", (runtime,))

    def assign(title):
        return service.assign_work(actor, _seeded_managed_work_assignment(
            ids, title=title, objective="Review the example.", acceptance=["An answer is available."],
            idempotency_key=title,
        ))["id"]

    prior = assign("previous")
    service.cancel_work(actor, prior, "Fixture turn ended.", idempotency_key="end-previous")
    current = assign("current")
    path = tmp_path / "projects" / "fixture" / f"{native}.jsonl"
    path.parent.mkdir(parents=True)
    path.touch()
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    ref = history_reference("work", current)
    def availability():
        return DashboardReadModel(service).work_history(work=ref)["session_availability"]

    assert availability() == "pending"
    db.execute("""INSERT INTO worker_output_streams(
        id,work_item_id,attempt_id,runtime_session_id,source_message_id,delivery_generation,
        enrollment_generation,work_generation,owner_token_digest,source_thread_digest,settled_at,created_at)
        SELECT 'retained-stream',m.work_item_id,m.attempt_id,?,m.id,1,1,1,'fixture',?,m.created_at,m.created_at
        FROM messages m WHERE m.work_item_id=? AND m.kind='assignment'""", (runtime, canonical_sha256(native), prior))
    assert availability() == "assigned"
    assert resolve_session(URL_PREFIX + ref, db.path, codex_home=tmp_path, claude_home=tmp_path) == ("claude", native)
    db.execute("UPDATE runtime_sessions SET native_session_id=? WHERE id=?", (str(uuid4()), runtime))
    assert availability() == "pending"
    db.execute("UPDATE runtime_sessions SET native_session_id=? WHERE id=?", (native, runtime))
    db.execute("UPDATE work_items SET state='completed' WHERE id=?", (current,))
    assert availability() == "unavailable"


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS process-exit notification")
@pytest.mark.parametrize("cancel", [False, True])
def test_native_process_exit_wait_observes_only_click_or_worker(tmp_path, monkeypatch, cancel):
    monkeypatch.setattr("cao_control_plane.session_opener._WAIT_DIALOG", "return" if cancel else "delay 15")
    with subprocess.Popen([sys.executable, "-c", f"import time; time.sleep({8 if cancel else 0.4})"]) as writer:
        try:
            assert _wait_for_release({writer.pid}) is (not cancel)
            if cancel:
                assert writer.poll() is None
        finally:
            writer.terminate()


@pytest.mark.parametrize("holder", ["desktop", "terminal", "wrong-chat", "wrong-window", "exited", "missing"])
def test_reopening_a_warm_claude_session_selects_only_its_live_desktop_chat(tmp_path, monkeypatch, holder):
    native_id = str(uuid4())
    monkeypatch.setattr("cao_control_plane.session_opener.resolve_session", lambda *a, **kw: ("claude", native_id))
    pid = os.getpid()
    sessions = tmp_path / "sessions"
    sessions.mkdir()
    (sessions / "123.json").write_text("{")
    if holder != "missing":
        record = {
            "pid": pid,
            "sessionId": str(uuid4()) if holder == "wrong-chat" else native_id,
            "hostSessionId": f"local_{uuid4()}" if holder == "wrong-window" else f"local_{native_id}",
            "entrypoint": "cli" if holder == "terminal" else "claude-desktop",
            "kind": "interactive",
        }
        (sessions / f"{pid}.json").write_text(json.dumps(record))
    if holder == "exited":

        def dead_pid(pid, signal):
            raise ProcessLookupError

        monkeypatch.setattr("cao_control_plane.session_opener.os.kill", dead_pid)
    calls = []

    def launch(command, **kwargs):
        calls.append(command)
        if command[0] == "/usr/bin/script":
            message = f"Session {native_id} is open in another terminal. Run /desktop there instead."
            return subprocess.CompletedProcess(command, 1, stdout=message.encode())
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr("cao_control_plane.session_opener.subprocess.run", launch)

    def open_chat():
        open_session("unused", tmp_path, codex_home=tmp_path, claude_home=tmp_path, claude_binary=sys.executable)

    if holder == "desktop":
        open_chat()
        assert calls[1:] == [["/usr/bin/open", f"claude://code/continue?session=local_{native_id}"]]
    else:
        with pytest.raises(SessionUnavailable, match="使用中"):
            open_chat()
        assert len(calls) == 1


@pytest.mark.parametrize("adapter", ["claude", "codex-app-server"])
def test_unrecognized_launch_failure_reports_stage_and_exit_without_guessing_auth(tmp_path, monkeypatch, adapter):
    native_id = str(uuid4())
    monkeypatch.setattr("cao_control_plane.session_opener.resolve_session", lambda *a, **kw: (adapter, native_id))
    # An existing Desktop writer is not grounds to redirect a different failure.
    pid = os.getpid()
    sessions = tmp_path / "sessions"
    sessions.mkdir()
    (sessions / f"{pid}.json").write_text(json.dumps({
        "pid": pid, "sessionId": native_id, "hostSessionId": f"local_{native_id}",
        "entrypoint": "claude-desktop", "kind": "interactive",
    }))
    calls = []

    def launch(command, **kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(command, 17, stdout=b"private diagnostic information")

    monkeypatch.setattr("cao_control_plane.session_opener.subprocess.run", launch)
    with pytest.raises(SessionUnavailable, match="終了コード 17") as error:
        open_session("unused", tmp_path, codex_home=tmp_path, claude_home=tmp_path, claude_binary=sys.executable)
    assert len(calls) == 1
    assert ("Claude Code" if adapter == "claude" else "Codex") in str(error.value)
    assert "ログイン" not in str(error.value) and "private" not in str(error.value)


def test_original_session_from_worker_output_after_runtime_reuse(system, tmp_path):
    service = system["service"]
    _actor, work, binding = _production_capture(system)
    native_id = str(uuid4())
    runtime = system["runtime"]["id"]
    service.db.execute(
        "UPDATE runtime_sessions SET native_session_id=? WHERE id=?", (native_id, runtime)
    )
    service.observe_worker_output(**binding, event=_event(native_thread_id=native_id))
    service.db.execute("UPDATE work_items SET state='completed' WHERE id=?", (work["id"],))
    service.db.execute(
        "UPDATE runtime_sessions SET native_session_id=? WHERE id=?", (str(uuid4()), runtime)
    )
    path = tmp_path / "projects" / "fixture" / f"{native_id}.jsonl"
    path.parent.mkdir(parents=True)
    path.touch()
    assert resolve_session(
        URL_PREFIX + history_reference("work", work["id"]),
        service.db.path,
        codex_home=tmp_path,
        claude_home=tmp_path,
    ) == ("claude", native_id)


@pytest.mark.parametrize(
    "uri",
    [
        "cao-session://work/not-a-reference",
        "https://example.invalid/" + "a" * 64,
        URL_PREFIX + "a" * 64 + "?prompt=test",
        URL_PREFIX + "0" * 64 + "/extra",
    ],
)
def test_only_exact_display_references_can_reach_the_local_database(uri, tmp_path):
    with pytest.raises(SessionUnavailable, match="リンク"):
        resolve_session(uri, tmp_path / "absent.db", codex_home=tmp_path, claude_home=tmp_path)


def test_hidden_work_cannot_be_opened_by_its_exact_reference(system, tmp_path):
    work = system["service"].assign_work(
        system["cao"],
        WorkAssignment(
            worker_id=system["worker"]["id"],
            title="Fixture",
            objective="Test private scope",
            acceptance=["Not visible"],
        ),
    )
    with pytest.raises(SessionUnavailable, match="該当する作業"):
        resolve_session(
            URL_PREFIX + history_reference("work", work["id"]),
            system["service"].db.path,
            codex_home=tmp_path,
            claude_home=tmp_path,
        )
