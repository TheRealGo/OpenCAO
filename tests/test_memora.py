"""Independent generation publication and retrieval through real local Chroma."""

from __future__ import annotations

import json
from array import array
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from test_supervision_memory import (  # noqa: F401
    _actor,
    _read,
    _remember,
    _search,
    _write,
    memory_case,
)

from cao_control_plane import cli, futura, memora_index, planning_recall
from cao_control_plane.database import Database
from cao_control_plane.errors import AuthorizationError, ConflictError, NotFoundError
from cao_control_plane.mcp import MCPServer, _memory_metadata_projection
from cao_control_plane.memora_activation import activate
from cao_control_plane.models import MemorySearchInput
from cao_control_plane.supervision_memory import search_memories_tx

pytest.importorskip("chromadb")


def test_new_corpus_replaces_only_verified_project_scope(memory_case, monkeypatch, tmp_path):  # noqa: F811
    case = memory_case
    service, actor = case["service"], case["actor"]
    directory = service.settings.state_dir
    old = _remember(case, scope="project")
    private = _remember(case, scope="conversation", idempotency_key="private")
    other = _actor(case, "unrelated", project="d" * 64)
    source = tmp_path / "publication.json"
    source.write_text(json.dumps([dict(
        sources=["b" * 64], primary_abstraction="Verify a physical pass", cue_anchors=["turnstile"],
        value="Check entry on the actual reader.")]))
    source.chmod(0o600)
    past = (datetime.now(UTC) - timedelta(seconds=3)).strftime("%Y-%m-%dT%H:%M:%SZ")
    monkeypatch.setattr("cao_control_plane.memora_activation.datetime",
                        type("Clock", (datetime,), {"now": classmethod(lambda cls, tz: datetime.now(tz) + timedelta(seconds=8))}))
    cutoff = (datetime.now(UTC) + timedelta(seconds=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
    params = dict(source=source, project_digest=actor["_cao_project_digest"],
                  attachment_id=actor["_cao_attachment_id"], before=cutoff)
    with pytest.raises(AuthorizationError):
        activate(service, actor, **params)
    with pytest.raises(ConflictError, match="incomplete"):
        activate(service, case["cao"], **params)
    vector = array("f", [1.0] + [0.0] * (planning_recall.DIMENSIONS - 1)).tobytes()
    identity = planning_recall._identity("Verify a physical pass turnstile")
    memora_index.put(directory, {identity: vector})
    assert activate(service, case["cao"], **{**params, "before": past})["retiring"] == 0
    preview = activate(service, case["cao"], **params)
    assert preview["retiring"] == 1
    with pytest.raises(ConflictError, match="changed"):
        activate(service, case["cao"], expected="wrong", **params)
    assert _read(case, old)["content"]
    activate(service, case["cao"], expected=preview["digest"], **params)
    with pytest.raises(ConflictError, match="already"):
        activate(service, case["cao"], expected=preview["digest"], **params)
    assert _read(case, private)["content"]
    with pytest.raises(NotFoundError):
        _read(case, old)
    with pytest.raises(NotFoundError):
        _remember(case, scope="project")
    with service.db.connection_scope() as connection:
        assert not futura._lesson_details_tx(connection, [old])
    new, = _search(case, "turnstile")["memories"]
    assert _read(case, new)["content"] == "Check entry on the actual reader."
    assert not _search({**case, "actor": other}, "turnstile")["memories"]
    (directory / planning_recall.KEY).write_text("synthetic")
    (directory / planning_recall.KEY).chmod(0o600)
    calls = []

    def fetch(secret, texts):
        assert secret == "synthetic"
        calls.append(texts)
        return [vector] * len(texts)

    monkeypatch.setattr(planning_recall, "_fetch", fetch)
    query = "entrance access"
    with service.db.connection_scope() as connection:
        def lookup():
            return search_memories_tx(connection, actor, MemorySearchInput(query=query),
                                      project_only=True, planning_query=query)["memories"]
        with planning_recall.collect() as batch:
            assert not lookup()
        assert batch.fill()
        item, = lookup()
        assert calls == [[query]]
        assert item["memory_id"] == new["memory_id"] and item["matched_by"] == ["semantic"]
        assert futura._lesson_details_tx(connection, [item])[0]["experience"] == "Check entry on the actual reader."
    revised = _remember(case, memory_id=new["memory_id"], expected_revision=1, scope="project",
                        primary_abstraction="Check a physical badge", idempotency_key="revision")
    assert revised["revision"] == 2
    assert _read(case, new)["content"] == "Check entry on the actual reader."
    assert _search(case, "turnstile")["memories"][0]["revision"] == 2

    # A subsequent decision sees the new version in Chroma, never a retired,
    # cross-project or conversation-private candidate. A match does not merge it.
    request = _write(case, scope="project", primary_abstraction="Confirm reader operation",
                     idempotency_key="another")
    server = MCPServer(service)
    def submit(command):
        return server.call_tool(actor, "cao_remember_memory", command.model_dump(exclude_none=True))

    before = service.db.fetchone("SELECT count(*) FROM supervision_memory_revisions")[0]
    receipt = submit(request)
    assert receipt["status"] == "decision_required" and not receipt["saved"]
    related, = receipt["similar_memories"]
    assert related["memory_id"] == new["memory_id"] and related["revision"] == 2
    assert "content" not in related
    assert _memory_metadata_projection(related)["matched_by"] == ["semantic"]
    assert len(calls) == 2
    assert submit(request) == receipt
    assert len(calls) == 2
    assert service.db.fetchone("SELECT count(*) FROM supervision_memory_revisions")[0] == before
    assert _read(case, related)["content"] == request.value
    proposed = request.model_copy(update={"memory_id": receipt["proposed_memory_id"]})
    with pytest.raises(ConflictError):
        service.remember_memory(actor, proposed.model_copy(update={"value": "Different evidence."}))
    saved = submit(proposed)
    assert saved["revision"] == 1 and saved["memory_id"] == receipt["proposed_memory_id"]
    assert submit(proposed) == saved
    assert service.db.fetchone("SELECT count(*) FROM supervision_memory_revisions")[0] == before + 1
    other_request = _write(case, scope="project", primary_abstraction="Another condition",
                           idempotency_key="another-condition")
    matched = submit(other_request)
    # CAO chooses an update rather than a separate addition. The old preview expires.
    updated = submit(other_request.model_copy(update={"memory_id": new["memory_id"], "expected_revision": 2}))
    assert updated["revision"] == 3
    with pytest.raises(ConflictError):
        service.remember_memory(actor, other_request.model_copy(update={
            "memory_id": matched["proposed_memory_id"], "idempotency_key": "old-preview"}))
    merged = submit(_write(case, work_item_id=None, scope="project", memory_id=updated["memory_id"],
                           expected_revision=3, merge_from={saved["memory_id"]: 1}, idempotency_key="merge"))
    assert merged["revision"] == 4
    assert all("richvalueneedle" not in text for batch in calls for text in batch)


def _published(service, actor, title):
    from cao_control_plane.memora_activation import EpisodeLesson, _insert

    with service.db.transaction() as db:
        _insert(db, actor["id"], actor["_cao_attachment_id"], actor["_cao_project_digest"], "c"*64,
                "mem_ep_" + "d"*32, EpisodeLesson(primary_abstraction=title, cue_anchors=["on site"],
                                                 value="Inspect the actual device.", sources=["a"*64]))
    key = service.settings.state_dir / planning_recall.KEY
    key.write_text("synthetic")
    key.chmod(0o600)


def test_credit_exhaustion_skips_memory_but_keeps_review_and_next_assignment(system, monkeypatch):
    from test_futura import LESSON, _instruction, _review, _setup

    service, actor, ids, work = _setup(system)
    _published(service, actor, "Check calendar access")
    attempts = []

    def exhausted(_transport, request):
        attempts.append(request.url.path)
        return httpx.Response(429, json={"error": {"code": "credit_balance_exhausted"}})

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", exhausted)
    response = service.review(actor, _review(work, prediction_check=dict(
        verdict="missed", observed="The microphone failed.", outcome="direct_failure", lesson=LESSON)))
    evidence = next(e for e in response["reviews"][0]["evidence"] if e["kind"] == "prediction_check")
    assert evidence["memory_decision"]["status"] == "memora_unavailable"
    assert evidence["memory_decision"]["saved"] is False
    standby = _write({"work": work}, scope="project", **LESSON)
    result = MCPServer(service).call_tool(actor, "cao_remember_memory", standby.model_dump(exclude_none=True))
    assert result == evidence["memory_decision"]
    new = _instruction(service, actor, ids, "Investigate calendar voice launch through the microphone.",
                       prediction="The microphone records the trigger.",
                       purpose_contribution={"criterion_ids": ["capture"], "reason": "Check live capture."})
    assert new["id"] != work["id"]
    assert service.db.fetchone("SELECT count(*) FROM supervision_memory_revisions")[0] == 1
    assert not _search({"service": service, "actor": actor}, "microphone")["memories"]
    assert service.db.fetchone("SELECT count(*) FROM messages WHERE kind='assignment'")[0] == 2
    assert service.list_managed_workers(actor)
    assert attempts == ["/v1/embeddings"]
    # No new job. A fresh explicit request after the cooldown uses semantic search again.
    import sqlite3
    from contextlib import closing

    with closing(sqlite3.connect(service.settings.state_dir / planning_recall.CACHE)) as cache, cache:
        cache.execute("DELETE FROM cooldown")
    def recovered(key, texts):
        return [array("f", [float("microphone" in text), float("microphone" not in text)]
                      + [0.0] * (planning_recall.DIMENSIONS - 2)).tobytes() for text in texts]
    monkeypatch.setattr(planning_recall, "_fetch", recovered)
    assert service.remember_memory(actor, standby)["revision"] == 1
    assert service.db.fetchone("SELECT count(*) FROM supervision_memory_revisions")[0] == 2


def test_forecast_collision_is_returned_to_cao_before_memory_commit(system, monkeypatch):
    from test_futura import LESSON, _review, _setup

    service, actor, _, work = _setup(system)
    _published(service, actor, "Inspect audio input")
    vector = array("f", [1.0] + [0.0] * (planning_recall.DIMENSIONS - 1)).tobytes()
    monkeypatch.setattr(planning_recall, "_fetch", lambda key, texts: [vector] * len(texts))
    check = dict(verdict="missed", observed="Voice input unavailable.", outcome="proxy_only", lesson=LESSON)
    request = _review(work, prediction_check=check)
    result = MCPServer(service).call_tool(actor, "cao_review", request.model_dump(exclude_none=True, exclude_unset=True))
    evidence = next(e for e in result["reviews"][0]["evidence"] if e["kind"] == "prediction_check")
    assert "memory_id" not in evidence
    prompt = evidence["memory_decision"]
    assert prompt["saved"] is False and prompt["similar_memories"][0]["revision"] == 1
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 1
    receipt = service.remember_memory(actor, _write({"work": work}, **LESSON, scope="project",
                                                   memory_id=prompt["proposed_memory_id"]))
    assert receipt["revision"] == 1
    assert service.db.fetchone("SELECT count(*) FROM supervision_memories")[0] == 2


def test_publication_preview_does_not_bootstrap_or_schedule_recovery(memory_case, monkeypatch, tmp_path):  # noqa: F811
    case = memory_case
    service, actor = case["service"], case["actor"]
    source = tmp_path / "publication.json"
    source.write_text(json.dumps([dict(
        sources=["a" * 64], primary_abstraction="Check on site", cue_anchors=["onsite"],
        value="Verify the actual path.")]))
    source.chmod(0o600)
    memora_index.put(service.settings.state_dir, {
        planning_recall._identity("Check on site onsite"): array("f", [1.0, 0.0]).tobytes(),
    })

    def forbidden(*args, **kwargs):
        pytest.fail("A maintenance preview attempted startup effects")

    monkeypatch.setattr(Database, "initialize", forbidden)
    monkeypatch.setattr(type(service), "_schedule_executable_recovery_notifications", forbidden)
    monkeypatch.setattr(type(service), "bootstrap", forbidden)
    monkeypatch.setattr(cli, "_settings", lambda args: service.settings)
    monkeypatch.setattr(cli, "_actor", lambda *args: case["cao"])
    with service.db.transaction():
        assert cli.main(["memory", "activate-memora", "--source", str(source),
                         "--attachment-id", actor["_cao_attachment_id"],
                         "--project-digest", actor["_cao_project_digest"],
                         "--before", "2025-01-01T00:00:00Z"]) == 0
    assert service.db.fetchone("SELECT COUNT(*) FROM supervision_memories")[0] == 0


def test_memora_store_failure_rolls_back_review_and_lesson(system, monkeypatch):
    from test_futura import LESSON, _review, _setup

    from cao_control_plane import supervision_memory

    service, actor, _, work = _setup(system)
    _published(service, actor, "Compare daylight readings")
    def fetch(key, texts):
        return [array("f", [float(text == LESSON["primary_abstraction"]),
                            float(text != LESSON["primary_abstraction"])]
                      + [0.0] * (planning_recall.DIMENSIONS - 2)).tobytes() for text in texts]
    monkeypatch.setattr(planning_recall, "_fetch", fetch)
    request = _review(work, prediction_check=dict(
        verdict="missed", observed="Voice input unavailable.", outcome="proxy_only", lesson=LESSON))
    records = ("reviews", "supervision_memories", "supervision_memory_revisions", "supervision_memory_cues")
    def counts():
        return [service.db.fetchone(f"SELECT count(*) FROM {table}")[0] for table in records]

    before = counts()
    persist = supervision_memory._MemoryStore.add
    def failed_write(store, entry):
        assert entry.index == LESSON["primary_abstraction"] and entry.value == LESSON["value"]
        assert list(entry.cue_indices) == LESSON["cue_anchors"]
        assert store.connection.in_transaction
        persist(store, entry)
        raise OSError("Synthetic commit error")

    with monkeypatch.context() as failure:
        failure.setattr(supervision_memory._MemoryStore, "add", failed_write)
        with pytest.raises(OSError, match="Synthetic commit"):
            service.review(actor, request)
    assert counts() == before
    service.review(actor, request)
    after = counts()
    assert after[:3] == [n + 1 for n in before[:3]]
    assert after[3] > before[3]


def test_pending_vector_does_not_hide_cached_matches(memory_case, monkeypatch, caplog):  # noqa: F811
    service = memory_case["service"]
    directory = service.settings.state_dir
    key = directory / planning_recall.KEY
    key.write_text("synthetic")
    key.chmod(0o600)
    vector = array("f", [1.0] + [0.0] * (planning_recall.DIMENSIONS - 1)).tobytes()
    indexed = "physical reader"
    pending = "new badge"
    query = "gate check"
    candidates = {"current": indexed, "new": pending}
    memora_index.put(directory, {planning_recall._identity(indexed): vector})
    calls = []

    def fetch(secret, texts):
        calls.append(texts)
        return [vector] * len(texts)

    monkeypatch.setattr(planning_recall, "_fetch", fetch)
    with service.db.connection_scope() as connection:
        def rank(items):
            return planning_recall.rank(connection, query, items, memora=True)

        with planning_recall.collect() as cold:
            assert not rank({"current": indexed})
        assert cold.fill()
        assert not rank({"new": pending})
        assert not planning_recall.rank(connection, query, candidates, memora=True, updates=True)
        assert set(rank(candidates)) == {"current"}
        with planning_recall.collect() as batch:
            assert set(rank(candidates)) == {"current"}
        assert list(batch.missing.values()) == [pending]
        assert calls == [[query]]
        assert batch.fill()
        assert calls == [[query], [pending]]
        assert set(rank(candidates)) == {"current", "new"}
        assert "Memora search unavailable" not in caplog.text
