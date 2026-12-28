"""Offline services-only restart. No launchd, network, or host discovery."""

import hashlib
import json
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pytest
import test_dashboard_lifecycle as fixtures

from cao_control_plane import dashboard_lifecycle as lifecycle
from cao_control_plane import database as storage


def exercise(root, fault="", rows=0):
    settings = fixtures._settings(root)
    (root / "control-plane.toml").write_text(
        f"[server]\nstate_dir = {json.dumps(str(root))}\n"
        f"[runtime]\nruntime_launch_dir = {json.dumps(str(root / 'launches'))}\n"
    )
    (root / "control-plane.toml").chmod(0o600)
    db = storage.Database(lifecycle.Settings(state_dir=root, runtime_launch_dir=root / "launches"))
    target = fixtures._release_identity()
    with db.transaction() as conn:
        conn.executemany(
            "INSERT OR REPLACE INTO metadata(key,value) VALUES (?,?)",
            [
                ("conversation_mcp_catalog_digest", target.mcp_catalog_digest),
                (
                    "conversation_mcp_proxy_abi_version",
                    str(lifecycle.CAO_CONVERSATION_PROXY_ABI_VERSION),
                ),
            ],
        )
        conn.execute("CREATE TABLE synthetic(id TEXT UNIQUE, route TEXT, payload BLOB)")
        conn.execute("CREATE INDEX synthetic_route ON synthetic(route)")
        conn.executemany(
            "INSERT INTO synthetic VALUES (?,?,zeroblob(256))",
            (
                (hashlib.sha256(str(i).encode()).hexdigest(), str(i * 7919 % 100003))
                for i in range(rows)
            ),
        )
        cache = conn.execute("PRAGMA cache_size").fetchone()[0]
    if fault == "migration":
        with db.transaction() as conn:
            conn.execute("DROP INDEX IF EXISTS runtime_enrollment_tickets_attempt_generation_idx")
            conn.execute("ALTER TABLE runtime_enrollment_tickets DROP COLUMN attempt_id")
            conn.execute("DELETE FROM schema_migrations WHERE version = 29")
            conn.execute("UPDATE metadata SET value = '28' WHERE key = 'schema_version'")
            conn.execute("PRAGMA user_version = 28")
    layout = lifecycle.build_dashboard_lifecycle_plan(settings)
    args = {}
    for name, agent in (("control_plane", layout.control_plane), ("edge", layout.edge)):
        path = root / (name + ".plist")
        data = lifecycle.canonical_launchagent_plist(agent)
        path.write_bytes(data)
        path.chmod(0o644)
        args[name + "_plist_path"] = path
        args[name + "_plist_sha256"] = hashlib.sha256(data).hexdigest()
    dest = root / "backups" / "final.sqlite3"
    trace = []
    stamps = {}
    start = time.perf_counter()

    def mark(event):
        assert event not in stamps
        stamps[event] = time.perf_counter() - start
        trace.append(event)

    plan = lifecycle.build_dashboard_upgrade_plan(
        layout,
        database_path=db.path,
        backup_destination=dest,
        credentials_file=settings.credentials_file,
        source_identity=storage.inspect_sqlite_database(db.path),
        services_only=True,
        target_identity=target,
        **args,
    )
    mark("plan")
    agents = {"edge": plan.edge, "control": plan.control_plane}
    stopped = set()

    class Runner:
        def run(self, command):
            assert command[0] == "launchctl"
            action = command[1]
            if action == "getenv":
                return lifecycle.CommandResult(command, 0, "")
            name = next(
                k
                for k, v in agents.items()
                if command[-1] in (f"gui/{os.getuid()}/{v.label}", v.plist_path)
            )
            if action == "print":
                if name in stopped:
                    mark("unloaded:" + name)
                    return lifecycle.CommandResult(command, 1)
                return lifecycle.CommandResult(
                    command, 0, fixtures._loaded_launchctl_output(agents[name])
                )
            mark(action + ":" + name)
            if action == "bootout":
                stopped.add(name)
            else:
                assert action == "bootstrap" and dest.is_file()
            return lifecycle.CommandResult(command, 0)

    class Controller(fixtures.FakeUpgradeProcessController):
        def fence_after_bootout(self, identities):
            super().fence_after_bootout(identities)
            if fault == "fence":
                raise RuntimeError("fence")

    class Probe(fixtures.FakeUpgradeProbe):
        def wait_for_stopped(self, plan):
            super().wait_for_stopped(plan)
            if fault == "collision":
                dest.parent.mkdir(mode=0o700)
                dest.write_bytes(b"other")
            if fault == "fk":
                with closing(sqlite3.connect(db.path)) as writer, writer:
                    writer.execute("PRAGMA foreign_keys=OFF")
                    writer.execute("CREATE TABLE orphan(ref TEXT REFERENCES synthetic(id))")
                    writer.execute("INSERT INTO orphan VALUES ('missing')")
            mark("offline")

        def wait_for_edge(self, plan):
            super().wait_for_edge(plan)
            mark("ready")
            if fault == "edge":
                raise RuntimeError("edge")

    def preflight(p, runner, backup):
        result = lifecycle.preflight_dashboard_upgrade(
            p,
            runner,
            backup,
            release_identity=lambda: target,
        )
        if fault == "drift":
            Path(p.edge.plist_path).write_bytes(b"changed")
        mark("preflight")
        return result

    def retire(p):
        mark("verified")
        if fault == "migration":
            assert storage.inspect_sqlite_database(dest).schema_version == 28

        assert dest.is_file()
        if fault == "retire":
            raise RuntimeError("retire")
        return lifecycle.retire_stopped_worker_connections(p)

    def run():
        return lifecycle.upgrade_dashboard_lifecycle(
            plan,
            Runner(),
            execute=True,
            owner_confirmed=True,
            probe=Probe(trace, fail_control_plane=fault == "control"),
            process_controller=Controller(trace),
            preflight=preflight,
            retire_worker_connections=retire,
        )

    if fault and fault != "migration":
        with pytest.raises(
            (RuntimeError, ValueError, FileExistsError, lifecycle.LifecycleUnknownOutcome)
        ):
            run()
        last = dict(
            fk="offline",
            drift="probe:preflight",
            fence="process:fenced",
            collision="offline",
            retire="verified",
            control="probe:control-plane",
            edge="ready",
        )
        assert trace[-1] == last[fault]
        assert dest.exists() == (fault in ("collision", "retire", "control", "edge"))
        if fault == "collision":
            assert dest.read_bytes() == b"other"
        elif dest.exists():
            assert storage.inspect_sqlite_database(dest) == plan.source_identity
    else:
        result = run()
        mark("cleanup")
        if fault == "migration":
            assert storage.inspect_sqlite_database(db.path).schema_version == target.schema_version
        assert not dest.exists() and not result.backup_retained
        assert list(stamps) == [
            "plan",
            "preflight",
            "bootout:edge",
            "bootout:control",
            "unloaded:edge",
            "unloaded:control",
            "offline",
            "verified",
            "bootstrap:control",
            "bootstrap:edge",
            "ready",
            "cleanup",
        ]
        assert trace.index("probe:control-plane") < trace.index("bootstrap:edge")
    return dict(
        fault=fault,
        rows=rows,
        size=db.path.stat().st_size,
        cache=cache,
        sqlite=sqlite3.sqlite_version,
        trace=trace,
        seconds=stamps,
    )


@pytest.mark.parametrize(
    "fault", ["", "migration", "fk", "drift", "fence", "collision", "retire", "control", "edge"]
)
def test_offline_restart(tmp_path, fault):
    print(json.dumps(exercise(tmp_path, fault)))


def test_offline_checks(tmp_path, monkeypatch):
    original = storage.read_only_sqlite_connection
    reads = []

    def traced(path):
        connection = original(path)
        queries = []
        reads.append(queries)
        connection.set_trace_callback(queries.append)
        return connection

    monkeypatch.setattr(storage, "read_only_sqlite_connection", traced)
    exercise(tmp_path)
    checks = [q for q in reads if "PRAGMA integrity_check" in q]
    assert len(checks) == 9
    assert all("PRAGMA foreign_key_check" in q for q in checks)
    cache = "PRAGMA cache_size = -16384"
    assert [cache in q for q in checks] == [False] * 7 + [True, True]


if __name__ == "__main__":
    import sys
    import tempfile

    for count in sys.argv[1:]:
        with tempfile.TemporaryDirectory() as directory:
            print(json.dumps(exercise(Path(directory), rows=int(count))), flush=True)
