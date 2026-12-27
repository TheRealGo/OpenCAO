"""Microsoft/Memora MemoryBuilder runtime subset, MIT.
https://github.com/microsoft/Memora/blob/dec3f8f2444eace7004fc084abe1be9f3d88270e/src/memora/builder/memory_builder.py

Vendored _query_update_candidates (typing modernized) and adapted upsert
dispatch. The host supplies scoped primary entries and a CAO decision instead
of loading a second chat model. The host commits history atomically, never
deleting an old revision or logging its contents.
"""
# MIT License
#
# Copyright (c) 2025 Microsoft
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Protocol


class QueryMode(Enum):
    PRIMARY_ONLY = "primary_only"


@dataclass(frozen=True)
class MemoryEntry:
    index: str
    creation_time: str
    score: float = 0.0
    memory_id: str = ""
    value: str = field(default="", repr=False)
    cue_indices: tuple[str, ...] = ()


class AgentMemory(Protocol):
    available: bool

    def decide(self, candidates: list[MemoryEntry]) -> dict[str, Any] | None: ...
    def add(self, entry: MemoryEntry) -> dict[str, Any]: ...

    def query(self, index: str, *, top_k: int, where: dict[str, Any],
              query_mode: QueryMode, enhance_query: bool, return_history: bool) -> list[MemoryEntry]: ...


@dataclass
class MemoryBuilder:
    agent_memory: AgentMemory
    UPDATE_SCORE_THRESHOLD = 0.8

    def _query_update_candidates(self, entry: MemoryEntry) -> list[MemoryEntry]:
        """
        Query existing memories to find candidates for update consideration.
        Returns:
            List of MemoryEntry objects that are candidates for update
        """
        # Create filter for user_id, excluding same batch and linked memories
        where = {
            "$and": [
                # Exclude memories from the same batch (same timestamp)
                {"creation_time": {"$ne": entry.creation_time}},
                # Exclude cue indices with linked memory
                {"linked_memory": {"$eq": ""}},
                # Only consider factual memories for updates (episodic memories are immutable for now)
                {"memory_type": {"$eq": "factual"}},
            ]
        }

        # Search for similar existing memories using semantic similarity
        query_results: list[MemoryEntry] = self.agent_memory.query(
            entry.index,
            top_k=5,
            where=where,
            query_mode=QueryMode.PRIMARY_ONLY,  # use the where condition only on the primary memory
            enhance_query=False,  # Disable enhanced queries
            return_history=False,  # Disable return history for update consideration
        )

        # Filter candidates based on similarity threshold for update consideration
        update_candidates = []
        for cand in query_results:
            score = cand.score
            if score >= self.UPDATE_SCORE_THRESHOLD:
                update_candidates.append(cand)
        return update_candidates

    def upsert_memory_entry(self, entry: MemoryEntry) -> dict[str, Any]:
        """Run Memora's candidate → decision → AgentMemory.add flow.

        CAO's versioned decision replaces _decide_memory_update. The storage
        adapter appends updates as revisions rather than deleting an old
        primary. Never print duplicate text or store an unresolved proposal.
        """
        update_candidates = self._query_update_candidates(entry)
        if not self.agent_memory.available:
            return {
                "status": "memora_unavailable", "saved": False,
                "guidance": "Similarity check unavailable. No memory saved. Continue supervision without retrying.",
            }
        if update_candidates or entry.memory_id:
            pending = self.agent_memory.decide(update_candidates)
            if pending is not None:
                return pending
        return self.agent_memory.add(entry)
