"""OpenAI embeddings for scoped Futura recall. No network call inside a CAO transaction."""

from __future__ import annotations

import hashlib
import logging
import math
import os
import re
import sqlite3
import stat
import time
from array import array
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import wraps
from pathlib import Path
from typing import ParamSpec, TypeVar

import httpx

from . import memora_index
from .dashboard_credentials import _read_owner_only_file

MODEL = "text-embedding-3-large"
DIMENSIONS = 3072
KEY = "openai-embeddings.key"
CACHE = "planning-vectors.sqlite3"
_LOG = logging.getLogger(__name__)
# Inputs have already passed the packet credential and private locator checks.
# Keep contact details, URLs, long identifiers and structured payloads local too.
_PRIVATE = re.compile(r"@|://|www\.|[/\\]|[<>{}\x00-\x08]|[A-Za-z0-9_-]{32,}|\d{7,}|sk-[\w-]{8,}", re.I)


def _identity(text: str) -> bytes:
    return hashlib.sha256((MODEL + "\0" + text).encode()).digest()


def _fetch(secret: str, texts: list[str]) -> list[bytes]:
    """One fixed origin, no redirects, SDK retries, ambient proxies or error bodies in logs."""
    with httpx.Client(timeout=httpx.Timeout(3.0, connect=1.5), trust_env=False, follow_redirects=False) as client:
        response = client.post(
            "https://api.openai.com/v1/embeddings",
            headers={"Authorization": "Bearer " + secret},
            json={"model": MODEL, "input": texts, "encoding_format": "float"},
        )
    response.raise_for_status()
    payload = response.json()
    rows = payload["data"]
    if payload["model"] != MODEL or not isinstance(rows, list) or len(rows) != len(texts):
        raise ValueError
    result: list[bytes] = [b""] * len(rows)
    for row in rows:
        index, values = row["index"], row["embedding"]
        if type(index) is not int or not 0 <= index < len(rows) or result[index]:
            raise ValueError
        if not isinstance(values, list) or len(values) != DIMENSIONS or any(type(v) not in (int, float) for v in values):
            raise ValueError
        vector = array("f", values)
        if not 0.999 < math.hypot(*vector) < 1.001:
            raise ValueError
        result[index] = vector.tobytes()
    return result


def _private_file(path: Path) -> bool:
    info = path.lstat()
    return (stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid()
            and info.st_nlink == 1 and stat.S_IMODE(info.st_mode) == 0o600)


def _cache(directory: Path) -> sqlite3.Connection:
    path = directory / CACHE
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if not _private_file(path) or not os.path.samestat(info, path.lstat()):
            raise ValueError
    finally:
        os.close(fd)
    db = sqlite3.connect(path, timeout=0.05)
    try:
        db.execute("CREATE TABLE IF NOT EXISTS vectors (digest BLOB UNIQUE, vector BLOB NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS cooldown (until INTEGER NOT NULL)")
        return db
    except sqlite3.Error:
        db.close()
        raise


def _cached(db: sqlite3.Connection, keys: list[bytes]) -> dict[bytes, bytes]:
    result: dict[bytes, bytes] = {}
    for pos in range(0, len(keys), 500):
        chunk = keys[pos:pos + 500]
        result.update(db.execute(
            f"SELECT digest,vector FROM vectors WHERE digest IN ({','.join('?' * len(chunk))})", chunk,
        ))
    return result


@dataclass
class Batch:
    """Collect only eligible misses in one authenticated read or admitted rehearsal."""

    directory: Path | None = None
    missing: dict[bytes, str] = field(default_factory=dict, repr=False)

    indexed: set[bytes] = field(default_factory=set, repr=False)

    def fill(self) -> bool:
        if not self.directory or not self.missing:
            return False
        try:
            secret = _read_owner_only_file(self.directory / KEY).strip()
            if not secret or not secret.isascii() or not secret.isprintable() or " " in secret:
                return False
            # Serialize only the disposable cache. Another caller can still read
            # cached vectors and the live Control Plane is never locked here.
            with closing(_cache(self.directory)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                existing = _cached(db, [k for k in self.missing if k not in self.indexed])
                if self.indexed:
                    # The same index can be filled by a concurrent planning request.
                    try:
                        absent = memora_index.missing(self.directory, self.indexed)
                    except Exception as exc:
                        _LOG.warning("Memora index unavailable (%s)", type(exc).__name__)
                        return False
                    for key in self.indexed - absent:
                        existing[key] = b""
                pending = [(k, v) for k, v in self.missing.items() if k not in existing]
                if not pending:
                    return True
                if db.execute("SELECT 1 FROM cooldown WHERE until > ?", (time.time(),)).fetchone():
                    return False
                db.execute("DELETE FROM cooldown")
                # A UTF-8 byte is a conservative upper bound on one token.
                # One bounded request per invocation, even on a cold index.
                batch: dict[bytes, str] = {}
                remaining = 290_000
                for key, text in pending:
                    size = len(text.encode())
                    if size > remaining or len(batch) >= 128:
                        break
                    remaining -= size
                    batch[key] = text
                try:
                    vectors = _fetch(secret, list(batch.values()))
                except (httpx.HTTPError, OSError, ValueError, TypeError, KeyError, OverflowError) as error:
                    # Back off across short-lived hook processes, including on quota errors.
                    db.execute("INSERT INTO cooldown VALUES (?)", (int(time.time()) + 60,))
                    status = error.response.status_code if isinstance(error, httpx.HTTPStatusError) else type(error).__name__
                    _LOG.warning("Planning embeddings unavailable (%s)", status)
                    return False
                records = dict(zip(batch, vectors, strict=True))
                if self.indexed:
                    try:
                        memora_index.put(self.directory, {k: v for k, v in records.items() if k in self.indexed})
                    except Exception as exc:
                        _LOG.warning("Memora index unavailable (%s)", type(exc).__name__)
                        return False
                db.executemany("INSERT INTO vectors VALUES (?,?)",
                               [(k, v) for k, v in records.items() if k not in self.indexed])
                db.execute("DELETE FROM vectors WHERE rowid IN (SELECT rowid FROM vectors ORDER BY rowid DESC LIMIT -1 OFFSET 4096)")
                return True
        except (OSError, ValueError, sqlite3.Error):
            return False


_COLLECT: ContextVar[Batch | None] = ContextVar("planning_vectors", default=None)


@contextmanager
def collect() -> Iterator[Batch]:
    batch = Batch()
    token = _COLLECT.set(batch)
    try:
        yield batch
    finally:
        _COLLECT.reset(token)


_P = ParamSpec("_P")
_R = TypeVar("_R")


def enrich_read(method: Callable[_P, _R]) -> Callable[_P, _R]:
    """Batch a whole read projection and recheck attachment, scope and revisions after I/O."""
    @wraps(method)
    def read(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        with collect() as batch:
            result = method(*args, **kwargs)
        return method(*args, **kwargs) if batch.fill() else result
    return read


def rank(connection: sqlite3.Connection, query: str, candidates: dict[str, str],
         *, memora: bool = False, updates: bool = False) -> dict[str, float]:
    """Score only the supplied current revisions. Similarity cannot establish authority."""
    if not candidates or not query.strip() or _PRIVATE.search(query) or len(query.encode()) > 8192:
        return {}
    db = next(row[2] for row in connection.execute("PRAGMA database_list") if row[1] == "main")
    if not db:
        return {}
    directory = Path(db).parent
    try:
        if not _private_file(directory / KEY):
            return {}
        query_key = _identity(query)
        inputs = {query_key: query}
        eligible = {k: v for k, v in candidates.items() if v.strip() and not _PRIVATE.search(v) and len(v.encode()) <= 8192}
        if not eligible:
            return {}
        keys = {key: _identity(text) for key, text in eligible.items()}
        if not memora:
            inputs.update({_identity(text): text for text in eligible.values()})
        # Do not create files or change any state from a history-only read.
        path = directory / CACHE
        vectors = {}
        if path.exists():
            if not _private_file(path):
                return {}
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.05)) as cache:
                vectors = _cached(cache, list(inputs))
        batch = _COLLECT.get()
        if batch is not None and batch.directory in (None, directory):
            batch.directory = directory
            batch.missing.update({k: v for k, v in inputs.items() if k not in vectors})
        else:
            batch = None
        if memora and (batch is not None or query_key in vectors):
            try:
                absent = memora_index.missing(directory, set(keys.values()))
            except Exception as exc:
                _LOG.warning("Memora index unavailable (%s)", type(exc).__name__)
                return {}
            if batch is not None:
                batch.indexed.update(absent)
                batch.missing.update({k: eligible[i] for i, k in keys.items() if k in absent})
            # Chroma rejects the entire query if even one requested ID is missing.
            # An incomplete set can inform planning, never a duplicate decision.
            if updates and absent:
                return {}
            keys = {i: k for i, k in keys.items() if k not in absent}
        if query_key not in vectors:
            return {}
        vector = memoryview(vectors[query_key]).cast("f")
        scores: dict[str, float] = {}
        if memora:
            try:
                scores = memora_index.scores(directory, vectors[query_key], keys, 5 if updates else 3)
            except Exception as exc:
                _LOG.warning("Memora search unavailable (%s)", type(exc).__name__)
                return {}
        else:
            scores = _dot_scores(keys, vector, vectors)
    except (OSError, sqlite3.Error, TypeError, ValueError):
        return {}
    if not scores:
        return {}
    if updates:
        return scores  # Memora owns the candidate threshold.
    cutoff = max(0.32, max(scores.values()) - 0.075)
    limit = 2
    closest = sorted(scores.items(), key=lambda item: -item[1])[:limit]
    return {key: value for key, value in closest if value >= cutoff}


def _dot_scores(keys: dict[str, bytes], vector: memoryview[float], vectors: dict[bytes, bytes]) -> dict[str, float]:
    scores = {}
    for key, identity in keys.items():
        blob = vectors.get(identity)
        if blob is not None and len(blob) == len(vector) * 4 == DIMENSIONS * 4:
            score = sum(a * b for a, b in zip(vector, memoryview(blob).cast("f"), strict=True))
            if math.isfinite(score):
                scores[key] = score
    return scores
