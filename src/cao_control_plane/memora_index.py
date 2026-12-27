"""Local semantic index for new Memora records. Only digest keys and vectors go to Chroma."""

from __future__ import annotations

import importlib
import os
import stat
from array import array
from functools import lru_cache
from pathlib import Path
from typing import Any


@lru_cache(maxsize=1)
def collection(directory: Path) -> Any:
    path = directory / "memora"
    path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("The local memory index requires a private directory")
    chroma = importlib.import_module("chromadb")
    settings = chroma.config.Settings(anonymized_telemetry=False)
    client = chroma.PersistentClient(path=str(path), settings=settings)
    return client.get_or_create_collection(
        name="memora-cues", embedding_function=None, configuration={"hnsw": {"space": "cosine"}},
    )


def missing(directory: Path, keys: set[bytes]) -> set[bytes]:
    if not keys:
        return set()
    index = collection(directory)
    found = index.get(ids=[k.hex() for k in keys], include=[])["ids"]
    return keys.difference(bytes.fromhex(key) for key in found)


def put(directory: Path, vectors: dict[bytes, bytes]) -> None:
    if vectors:
        collection(directory).upsert(
            ids=[key.hex() for key in vectors],
            embeddings=[list(memoryview(data).cast("f")) for data in vectors.values()],
        )


def read(directory: Path, key: bytes) -> bytes | None:
    data = collection(directory).get(ids=[key.hex()], include=["embeddings"])
    return array("f", data["embeddings"][0]).tobytes() if data["ids"] else None


def scores(directory: Path, vector: bytes, eligible: dict[str, bytes], limit: int) -> dict[str, float]:
    """Restrict retrieval to authenticated, active revisions before applying top-k."""
    if not eligible:
        return {}
    identities = list({v.hex() for v in eligible.values()})
    result = collection(directory).query(
        ids=identities, query_embeddings=[list(memoryview(vector).cast("f"))],
        n_results=min(limit, len(identities)), include=["distances"],
    )
    ranked = {key: 1.0 - float(distance) for key, distance in
              zip(result["ids"][0], result["distances"][0], strict=True)}
    return {item: ranked[key.hex()] for item, key in eligible.items() if key.hex() in ranked}
