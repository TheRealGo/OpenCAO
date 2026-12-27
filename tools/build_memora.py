"""Build the independent local index from CAO's source-linked, sanitized decisions.

Run in the separate owner build environment with Microsoft/Memora on PYTHONPATH.
The control plane never loads the generation client or the native conversations.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from memora.builder.chat_memory_builder import ChatMemoryBuilder
from memora.builder.memory_builder import MemoryOutput, MemoryOutputs
from memora.utils.memory import convert_memory_output
from omegaconf import OmegaConf
from pydantic import TypeAdapter

from cao_control_plane import memora_index, planning_recall
from cao_control_plane.dashboard_credentials import _read_owner_only_file
from cao_control_plane.memora_activation import EpisodeLesson
from cao_control_plane.supervision_memory import _normalize, require_memory_safe_payload


def build(source: Path, directory: Path, output: Path) -> None:
    decisions = TypeAdapter(list[EpisodeLesson]).validate_json(_read_owner_only_file(source))
    entries = {}
    texts = {}
    for i, lesson in enumerate(decisions):
        require_memory_safe_payload([lesson.primary_abstraction, lesson.cue_anchors, lesson.value])
        # Use the official structured output boundary. Conversation-aware CAO
        # has generated the index, facts and cues in its own context.
        result = MemoryOutput(memory_type="factual", index=lesson.primary_abstraction, value=lesson.value)
        entry, = convert_memory_output(MemoryOutputs(entries=[result]),
                                       {"creation_time": str(i), "episodic_memory_id": lesson.sources[0]}, False)
        entry.episodic_memory_ids = lesson.sources
        entry.cue_indices = "||".join(sorted(lesson.cue_anchors, key=_normalize))
        if entry.index in entries or entry.index is None or any("||" in cue for cue in lesson.cue_anchors):
            raise ValueError("Conflicting or ambiguous CAO decision")
        entries[entry.index] = entry
        text = " ".join([entry.index, *entry.get_cue_indices()])
        if planning_recall._PRIVATE.search(text) or len(text.encode()) > 8192:
            raise ValueError("A search cue is not eligible for embedding")
        texts[entry.index] = text
    if not entries or len(entries) > 128 or sum(len(s.encode()) for s in texts.values()) > 290_000:
        raise ValueError("Expected a single bounded publication")
    keys = {name: planning_recall._identity(text) for name, text in texts.items()}
    missing = memora_index.missing(directory, set(keys.values()))
    if missing:
        pending = {keys[name]: text for name, text in texts.items() if keys[name] in missing}
        vectors = planning_recall._fetch(_read_owner_only_file(directory / planning_recall.KEY).strip(),
                                         list(pending.values()))
        memora_index.put(directory, dict(zip(pending, vectors, strict=True)))
    if memora_index.missing(directory, set(keys.values())):
        raise RuntimeError("Incomplete vector readback")

    class Publication:
        def query(self, index, *, top_k, where, **options):
            # Only factual, primary entries from this new publication have
            # been admitted. Never consult a previous generation.
            created = where["$and"][0]["creation_time"]["$ne"]
            candidates = {name: key for name, key in keys.items() if entries[name].creation_time != created}
            vector = memora_index.read(directory, keys[index])
            if vector is None:
                raise RuntimeError("Missing vector")
            scores = memora_index.scores(directory, vector, candidates, top_k)
            return [entries[k].model_copy(update={"score": score})
                    for k, score in sorted(scores.items(), key=lambda v: -v[1])]

    builder = ChatMemoryBuilder(OmegaConf.create({"memory": {"update_score_threshold": 0.8}}),
                                Publication(), None)
    rows, pairs = [], set()
    order = {name: i for i, name in enumerate(entries)}
    for name, entry in entries.items():
        for match in builder._query_update_candidates(entry):
            pairs.add(tuple(sorted([order[name], order[match.index]])))
        rows.append(EpisodeLesson(primary_abstraction=entry.index, value=entry.value,
                                  cue_anchors=entry.get_cue_indices(), sources=entry.episodic_memory_ids))
    with os.fdopen(os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        f.write(TypeAdapter(list[EpisodeLesson]).dump_json(rows).decode())
    print(json.dumps({"entries": len(rows), "related_for_cao": sorted(pairs)}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("directory", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    build(args.source, args.directory, args.output)
