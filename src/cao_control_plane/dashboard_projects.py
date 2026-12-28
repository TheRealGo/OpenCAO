"""Display-only membership and Futura links for the operator snapshot."""

from __future__ import annotations

import json
import re
import sqlite3
import unicodedata
from collections.abc import Mapping
from importlib import import_module
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field, ValidationError

from . import goal_graph
from .canonical import canonical_sha256
from .projection import sanitize_operator_text
from .security import contains_generic_credential_text

_PRIVATE = re.compile(
    r"(?i)(?:\b(?:mwt|mws|mwe|wrk|att|prn|run|enr|msg|cao|csa|bnd|rev|evt|dlv)_[\w-]+"
    r"|[0-9a-f]{32,}|[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}"
    r"|(?:secret|password|token|api[_-]?key|authorization)\s*[:=]|bearer\s+"
    r"|[\\/]|[\x00-\x1f\u202a-\u202e\u2066-\u2069]|\[.*?-redacted\])"
)


def _display(value: object, limit: int) -> str | None:
    if not isinstance(value, str) or len(value) > limit:
        return None
    clean = sanitize_operator_text(value, limit=None)
    if (
        not clean
        or clean != " ".join(unicodedata.normalize("NFKC", value).split())
        or _PRIVATE.search(value)
        or _PRIVATE.search(clean)
        or contains_generic_credential_text(clean)
    ):
        return None
    # Do not merge distinct public names through display normalization.
    return value.strip()


def public_membership(raw: Mapping[str, Any]) -> dict[str, str]:
    result = {}
    label = _display(raw.get("project_label"), 96)
    if label and label != "未分類":
        result["project_label"] = label
    ref = raw.get("display_ref")
    if isinstance(ref, str) and re.fullmatch("[a-f0-9]{64}", ref):
        result["display_ref"] = ref
    return result


def _labels(
    connection: sqlite3.Connection, state_dir: Path, threads: list[str]
) -> dict[str, object]:
    try:
        notes = json.loads((state_dir / "dashboard-projects.json").read_bytes())
    except (OSError, ValueError, RecursionError):
        notes = {}
    registered: Mapping[str, str] = {}
    try:
        provider = import_module(".worker_projects", __package__)
    except ModuleNotFoundError as exc:
        if exc.name != __package__ + ".worker_projects":
            raise
    else:
        lookup = getattr(provider, "project_labels_tx", None)
        if lookup is not None:
            registered = lookup(connection, threads)
    return {
        thread: registered.get(thread, notes.get(thread) if isinstance(notes, dict) else None)
        for thread in threads
    }


Ref = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
Index = Annotated[int, Field(strict=True, ge=1, le=64)]


class _Link(BaseModel):
    worker: Ref
    role: Literal["produce", "verify", "use"]


class _Node(BaseModel):
    title: str
    status: Literal["met", "unmet", "unverified"]
    rule: Literal["observe", "all", "any", "sum"]
    inputs: list[Index] = Field(max_length=64)
    threshold: int | None = Field(default=None, strict=True, ge=1)
    total: int | None = Field(default=None, strict=True, ge=0)
    recheck: bool = Field(strict=True)
    links: list[_Link] = Field(max_length=128)


class _Influence(BaseModel):
    source: Index
    target: Index
    effect: Literal["enables", "conflicts", "improves", "degrades"]


class _Goal(BaseModel):
    display_ref: Ref
    title: str
    status: Literal["met", "unmet", "unverified", "verify_outcome"]
    root: Index
    nodes: list[_Node] = Field(min_length=1, max_length=64)
    influences: list[_Influence] = Field(max_length=128)


def public_goals(
    values: object, groups: Mapping[str, list[dict[str, Any]]]
) -> dict[str, list[dict[str, Any]]]:
    workers = {
        w["display_ref"]
        for key, group in groups.items()
        if key != "needs_attention"
        for w in group
        if "display_ref" in w
    }
    goals = _validated_goals(values, workers)
    _bind_finish_status(goals, groups)
    return {"shared_goals": goals} if goals else {}


def _bind_finish_status(
    goals: list[dict[str, Any]], groups: Mapping[str, list[dict[str, Any]]]
) -> None:
    """Bind only the candidate status inputs, never report text, clocks or unrelated cards."""
    if not goals:
        return
    statuses = {}
    for category in ("ready", "working", "cao_processing", "user_confirmation",
                     "stopped_or_failed", "inactive_workers"):
        for worker in groups.get(category, []):
            if "display_ref" not in worker:
                continue
            tasks = [
                [task.get(key) for key in (
                    "state", "attempt_state", "latest_cao_review_decision",
                    "pending_supervisor_boundary", "recovery_action", "requester_decision",
                )]
                for task in worker.get("current_work_items", [])
            ]
            statuses[worker["display_ref"]] = [
                category, worker.get("purpose_status"), worker.get("purpose_supervision_state"),
                worker.get("attention_reason"), sorted(tasks, key=canonical_sha256),
            ]
    for goal in goals:
        if "finish_ref" in goal:
            relevant = {ref: statuses.get(ref) for ref in _members(goal)}
            goal["finish_ref"] = canonical_sha256([goal["finish_ref"], relevant])


def _validated_goals(values: object, workers: set[str]) -> list[dict[str, Any]]:
    """Rebuild nested allowlists at both boundaries. Never drop just one dependency."""
    result = []
    for value in values if isinstance(values, list) else []:
        try:
            goal = _Goal.model_validate(value)
        except ValidationError:
            continue
        endpoints = [goal.root, *(i for node in goal.nodes for i in node.inputs)]
        endpoints.extend(i for edge in goal.influences for i in (edge.source, edge.target))
        if max(endpoints) > len(goal.nodes) or any(
            link.worker not in workers for node in goal.nodes for link in node.links
        ):
            continue
        goal.title = _display(goal.title, 800) or "目標名非表示"
        for node in goal.nodes:
            node.title = _display(node.title, 600) or "条件名非表示"
        result.append(goal.model_dump())
    # Only the displayed goal and the warnings on its candidates belong to
    # this confirmation. A global cursor would reject unrelated updates.
    warnings: dict[str, list[tuple[str, str, str]]] = {}
    for item in result:
        if item["status"] != "met":
            for worker in _members(item):
                warnings.setdefault(worker, []).append(
                    (item["display_ref"], item["status"], item["title"])
                )
    for item in result:
        if item["status"] == "met":
            overlaps = {w: sorted(warnings[w]) for w in _members(item) if w in warnings}
            item["finish_ref"] = canonical_sha256(["goal-finish", item, overlaps])
    return result


def _members(goal: dict[str, Any]) -> set[str]:
    return {link["worker"] for node in goal["nodes"] for link in node["links"]}


def _diagram(scope: tuple[str, str], graph: dict[str, Any], refs: dict[str, str]) -> dict[str, Any]:
    definition = graph["definition"]
    positions = {n["id"]: i for i, n in enumerate(definition["conditions"], 1)}
    nodes = []
    for condition in definition["conditions"]:
        key = condition["id"]
        state = graph["states"][key]
        nodes.append(
            dict(
                title=condition["condition"],
                status=state["status"],
                rule=condition["rule"],
                inputs=[positions[i] for i in condition["inputs"]],
                threshold=condition.get("threshold"),
                total=state.get("total"),
                recheck=state.get("recheck", False),
                links=[
                    dict(worker=refs[b["worker_thread_id"]], role=b["role"])
                    for b in graph["bindings"]
                    if b["node"] == key
                ],
            )
        )
    return dict(
        display_ref=canonical_sha256(["dashboard-goal", *scope, graph["goal_id"]]),
        title=definition["future"]["observable_result"],
        status=graph["status"],
        root=positions[definition["root"]],
        nodes=nodes,
        influences=[
            dict(source=positions[e["source"]], target=positions[e["target"]], effect=e["effect"])
            for e in definition["influences"]
        ],
    )


def enrich_tx(
    connection: sqlite3.Connection, state_dir: Path, workers: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    visible = {w["principal_id"]: w for w in workers if w["operator_scope"] == "production"}
    scopes, principals = _roster_tx(connection)
    threads = {t: visible[p] for t, p in principals.items() if p in visible}
    labels = _labels(connection, state_dir, list(threads)) if threads else {}
    refs = _worker_refs(threads)
    for thread, worker in threads.items():
        worker.update(
            public_membership(dict(display_ref=refs[thread], project_label=labels[thread]))
        )
    return _goals_tx(connection, scopes, refs)


def _roster_tx(
    connection: sqlite3.Connection,
    *,
    source_thread: str | None = None,
) -> tuple[dict[tuple[str, str], str], dict[str, str]]:
    # Historical production specs keep a scope discoverable after its last binding expires.
    rows = connection.execute("""
        SELECT a.principal_id, a.project_scope_digest, a.id, t.id, s.principal_id
        FROM managed_worker_specs s JOIN principals p ON p.id=s.principal_id
        JOIN cao_session_attachments a ON a.id=s.attachment_id
        LEFT JOIN managed_worker_threads t ON t.managed_spec_id=s.id AND t.state='active'
        WHERE p.operator_scope='production' ORDER BY a.id, t.id
    """)
    scopes = {}
    threads = {}
    for owner, scope, attachment, thread, principal in rows:
        if scope and (source_thread is None or thread == source_thread):
            scopes[owner, scope] = attachment
        if thread:
            threads[thread] = principal
    return scopes, threads


def _worker_refs(threads: Mapping[str, object]) -> dict[str, str]:
    return {thread: canonical_sha256(["dashboard-worker", thread]) for thread in threads}


def _goals_tx(
    connection: sqlite3.Connection, scopes: dict[tuple[str, str], str], refs: dict[str, str]
) -> list[dict[str, Any]]:
    goals = []
    for scope, attachment in scopes.items():
        graphs = goal_graph.current_tx(connection, attachment)
        for graph in graphs.values():
            if all(b["worker_thread_id"] in refs for b in graph["bindings"]):
                goals.append(_diagram(scope, graph, refs))
    return _validated_goals(goals, set(refs.values()))


def matches_goal_finish_tx(
    connection: sqlite3.Connection, finish_ref: str, selected: set[str]
) -> bool:
    """Compare the confirmation inside the same write transaction as every notice."""
    # Live goal bindings cannot cross an owner/project scope. Load only the
    # first selected thread's scope while holding the write transaction.
    if not selected:
        return False
    scopes, principals = _roster_tx(connection, source_thread=min(selected))
    refs = _worker_refs(principals)
    if not selected.issubset(refs):
        return False
    selected_refs = {refs[t] for t in selected}
    candidates = [
        goal for goal in _goals_tx(connection, scopes, refs)
        if "finish_ref" in goal and selected_refs <= _members(goal)
    ]
    if not candidates:
        return False

    # Rebuild the same public status fields inside this write transaction.
    from .dashboard import build_operator_view
    from .projection import (
        _operator_visible_work_ids,
        _operator_workers_projection,
        project_work_items_from_connection,
    )

    members = set().union(*(_members(goal) for goal in candidates))
    display = {principal: refs[t] for t, principal in principals.items() if refs[t] in members}
    workers = _operator_workers_projection(connection, principal_ids=set(display))
    for worker in workers:
        worker["display_ref"] = display[worker["principal_id"]]
    indexes = _operator_visible_work_ids(connection, list(display))
    work = project_work_items_from_connection(connection, work_ids=list(indexes))
    view = build_operator_view({"operator_workers": workers, "work_items": work})
    _bind_finish_status(candidates, view)
    return any(goal["finish_ref"] == finish_ref for goal in candidates)
