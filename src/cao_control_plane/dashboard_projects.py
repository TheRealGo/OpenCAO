"""Membership, Futura links and reversible goal visibility for the operator snapshot."""

from __future__ import annotations

import json
import re
import sqlite3
import unicodedata
from collections.abc import Mapping
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from . import goal_graph, project_map, roadmap_metrics
from .canonical import canonical_sha256
from .projection import sanitize_operator_text
from .security import contains_generic_credential_text

if TYPE_CHECKING:
    from .service import ControlPlane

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


_OutcomeStatus = Literal["met", "unmet", "unverified", "verify_outcome"]


class _Goal(BaseModel):
    display_ref: Ref
    archive_ref: Ref | None = None
    archived: bool = Field(default=False, strict=True)
    title: str
    status: _OutcomeStatus
    root: Index
    nodes: list[_Node] = Field(min_length=1, max_length=64)
    influences: list[_Influence] = Field(max_length=128)


def public_goals(
    values: object, groups: Mapping[str, list[dict[str, Any]]], maps: object = None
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
    result = {"shared_goals": goals} if goals else {}
    boards = _public_maps(maps, {g["display_ref"]: g["title"] for g in goals})
    if boards:
        result["goal_maps"] = boards
    return result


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
        item = goal.model_dump(exclude={"archive_ref", "archived"})
        if goal.status == "met":
            if goal.archived:
                item["archived"] = True
            if goal.archive_ref:
                item["archive_ref"] = goal.archive_ref
        result.append(item)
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
        if item["status"] == "met" and not item.get("archived"):
            if not _members(item):
                continue
            overlaps = {w: sorted(warnings[w]) for w in _members(item) if w in warnings}
            item["finish_ref"] = canonical_sha256(
                ["goal-finish", {k: v for k, v in item.items() if k != "archive_ref"}, overlaps]
            )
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
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    visible = {w["principal_id"]: w for w in workers if w["operator_scope"] == "production"}
    scopes, principals = _roster_tx(connection)
    threads = {t: visible[p] for t, p in principals.items() if p in visible}
    labels = _labels(connection, state_dir, list(threads)) if threads else {}
    refs = _worker_refs(threads)
    for thread, worker in threads.items():
        worker.update(
            public_membership(dict(display_ref=refs[thread], project_label=labels[thread]))
        )
    maps: list[dict[str, Any]] = []
    return _goals_tx(connection, scopes, refs, state_dir, maps), maps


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
    connection: sqlite3.Connection,
    scopes: dict[tuple[str, str], str],
    refs: dict[str, str],
    state_dir: Path | None = None,
    maps: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    from .card_requests import request_target

    target = request_target(connection, state_dir) if state_dir else None
    goals = []
    for scope, attachment in scopes.items():
        graphs = goal_graph.current_tx(connection, attachment)
        visible = {key for key, graph in graphs.items()
                   if all(b["worker_thread_id"] in refs for b in graph["bindings"])}
        projects = project_map.Projects(connection, attachment, graphs)
        roots = projects.roots()
        if maps is not None:
            # Within this production scope, a registration can outlive all
            # members. Still exclude products with only non-production members.
            member_projects = set(projects.members.values())
            for pid, keys in projects.goals.items():
                if pid in member_projects and pid not in projects.production:
                    continue
                board = _map_tx(connection, scope, attachment, projects, pid, visible & keys, graphs)
                if pid is not None or board["steps"] or board["instructions"]:
                    maps.append(board)
        for graph in graphs.values():
            if graph["goal_id"] in visible:
                item = _diagram(scope, graph, refs)
                if graph["status"] == "met" and graph["goal_id"] not in roots:
                    _archive_state(connection, item, graph, scope, target)
                goals.append(item)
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


class GoalVisibilityRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    action: Literal["archive_goal", "restore_goal"]
    display_ref: Ref
    archive_ref: Ref


def _archive_state(
    connection: sqlite3.Connection, item: dict[str, Any], graph: dict[str, Any],
    scope: tuple[str, str], target: sqlite3.Row | None,
) -> None:
    # A new decision always returns the goal to the ordinary list. The last
    # event also fences a replay after an archive/restore round trip.
    sequence, data = project_map.visibility_tx(connection, item["display_ref"])
    if data.get("revision") == graph["revision"] and data.get("archived"):
        item["archived"] = True
    if target and scope == (target["principal_id"], target["project_scope_digest"]):
        item["archive_ref"] = canonical_sha256(
            ["goal-visibility", target["id"], graph["revision"], sequence, item]
        )


def change_visibility(service: ControlPlane, sender: str, request: GoalVisibilityRequest) -> bool:
    from .card_requests import request_target

    with service.db.transaction() as connection:
        target = request_target(connection, service.settings.state_dir)
        if not target or not target["project_scope_digest"]:
            return False
        scope = (target["principal_id"], target["project_scope_digest"])
        scopes, principals = _roster_tx(connection)
        if scope not in scopes:
            return False
        refs = _worker_refs(principals)
        graphs = goal_graph.current_tx(connection, target["id"])
        roots = project_map.Projects(connection, target["id"], graphs).roots()
        for graph in graphs.values():
            if graph["goal_id"] in roots:
                continue
            if graph["status"] != "met" or any(
                b["worker_thread_id"] not in refs for b in graph["bindings"]
            ):
                continue
            item = _diagram(scope, graph, refs)
            if item["display_ref"] != request.display_ref:
                continue
            _archive_state(connection, item, graph, scope, target)
            archive = request.action == "archive_goal"
            if item["archive_ref"] != request.archive_ref or bool(item.get("archived")) == archive:
                return False
            service._event(
                connection, "goal_visibility.changed", "goal_visibility", request.display_ref,
                sender, {"revision": graph["revision"], "archived": archive},
                operator_scope="production",
            )
            return True
    return False


class _PastCondition(BaseModel):
    title: str
    status: Literal["met", "unmet", "unverified"]


class _Contribution(BaseModel):
    parent: Ref
    relation: Literal["requires", "supports", "alternative"]


class _Step(BaseModel):
    additional_parents: list[_Contribution] = Field(default_factory=list, max_length=255)
    has_former: bool = Field(default=False, strict=True)
    past: list[_PastCondition] = Field(max_length=64)
    goal: Ref
    parent: Ref | None
    relation: Literal["requires", "supports", "alternative", "root", "outside"]
    last_met: int | None = Field(strict=True, ge=1)


class _Instruction(BaseModel):
    display_ref: Ref
    title: str
    goal: Ref | None
    source: Literal["cao", "assignment", "unplaced"]


class _Projection(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", allow_inf_nan=False)


class _Point(_Projection):
    id: Ref
    kind: Literal["goal", "task"]
    owner: Ref | None = None
    status: _OutcomeStatus
    title: str
    criterion: str
    effect: str
    reason: str
    x: float | None
    y: float | None
    z: float | None
    distance: float | None
    remaining_x: float | None
    required: bool
    available: bool
    preview: float | None
    input_y: float | None = None
    input_z: float | None = None
    score_y: float | None = None
    score_z: float | None = None
    contribution_distance: float | None = None


class _RoadmapEdge(_Projection):
    source: Ref
    target: Ref
    relation: Literal["requires", "supports", "alternative"]
    group: Ref | None = None
    selected: bool | None = None
    length: float | None
    route_state: Literal["history", "from_current", "remaining", "inactive", "pending"] | None = None


_Origin = Annotated[float, Field(ge=0, le=0)]


class _Current(_Projection):
    x: _Origin
    y: _Origin
    z: _Origin
    met: list[Ref] = Field(max_length=769)
    next: list[Ref] = Field(max_length=769)


class _Roadmap(_Projection):
    root: Ref
    current: _Current | None = None
    yz_scale: float = Field(default=1.0, gt=0, le=1)
    unit: float | None
    remaining: float | None
    progress: float | None
    confirmation_pending: bool
    nodes: list[_Point] = Field(max_length=769)
    edges: list[_RoadmapEdge] = Field(max_length=1536)


def _public_roadmap(value: object, steps: list[_Step]) -> dict[str, Any] | None:
    """Recheck public fields and board membership at both serialization boundaries."""
    try:
        plan = _Roadmap.model_validate(value)
    except ValidationError:
        return None
    if [s.goal for s in steps if s.relation == "root"] != [plan.root]:
        return None
    goals = {s.goal for s in steps if s.relation != "outside"}
    if {n.id for n in plan.nodes if n.kind == "goal"} != goals:
        return None
    ids = {n.id for n in plan.nodes}
    if len(ids) != len(plan.nodes) or any(
        e.source not in ids
        or e.target not in ids
        or ("route_state" in e.model_fields_set and e.route_state is None)
        for e in plan.edges
    ):
        return None
    # Legacy projections omit current. Never infer candidates or routes from geometry.
    if "current" in plan.model_fields_set:
        if plan.current is None:
            return None
        met = {n.id for n in plan.nodes if n.status == "met"}
        for refs, allowed in ((plan.current.met, met), (plan.current.next, ids - met)):
            if len(set(refs)) != len(refs) or not allowed.issuperset(refs):
                return None
    for node in plan.nodes:
        if node.kind == "task" and node.owner not in goals:
            return None
        if node.kind == "goal" and node.owner is not None:
            return None
        if not all(_display(t, 800) for t in (node.title, node.criterion, node.effect, node.reason)):
            return None
    return plan.model_dump(exclude_unset=True)


class _Map(BaseModel):
    project_label: str | None = None
    display_ref: Ref
    steps: list[_Step]
    instructions: list[_Instruction]


def _public_maps(values: object, visible: dict[str, str]) -> list[dict[str, Any]]:
    from graphlib import CycleError, TopologicalSorter

    result = []
    seen: set[str] = set()
    for raw in values if isinstance(values, list) else []:
        try:
            board = _Map.model_validate(raw)
            ids = {s.goal for s in board.steps}
            if len(ids) != len(board.steps) or ids & seen or not ids <= visible.keys():
                continue
            roots = [s.goal for s in board.steps if s.relation == "root"]
            if len(roots) > 1 or any(
                (s.parent is None) != (s.relation in ("root", "outside")) for s in board.steps
            ):
                continue
            linked = {s.goal for s in board.steps if s.relation != "outside"}
            parents = {
                s.goal: ([s.parent] if s.parent else []) + [e.parent for e in s.additional_parents]
                for s in board.steps
            }
            if any(s.additional_parents and not s.parent for s in board.steps):
                continue
            if sum(map(len, parents.values())) > 256 or any(
                len(group) != len(set(group)) or not set(group) <= linked
                for group in parents.values()
            ):
                continue
            TopologicalSorter(parents).prepare()
            if any(i.goal and i.goal not in ids for i in board.instructions):
                continue
        except (ValidationError, CycleError):
            continue
        board.project_label = project_map.root_caption(board.project_label, 80)
        if not board.project_label or (roots and not project_map.root_caption(visible[roots[0]], 800)):
            # An older upstream may still expose a scope tree. Keep every
            # individual goal and its instructions without presenting a root.
            for step in board.steps:
                step.relation = "outside"
                step.parent = None
                step.additional_parents.clear()
        for step in board.steps:
            for condition in step.past:
                condition.title = _display(condition.title, 600) or "条件名非表示"
        for item in board.instructions:
            item.title = _display(item.title, 300) or "指示名非表示"
        seen.update(ids)
        item_data = board.model_dump()
        if isinstance(raw, dict) and raw.get("roadmap") is not None:
            roadmap = _public_roadmap(raw["roadmap"], board.steps)
            if roadmap is not None:
                item_data["roadmap"] = roadmap
        result.append(item_data)
    return result


def _map_tx(
    db: sqlite3.Connection, scope: tuple[str, str], attachment: str, projects: project_map.Projects,pid: int | None, keys: set[str],
    graphs: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    from .dashboard_history import history_reference


    data = project_map.snapshot(db, attachment, projects,pid,keys, production=True)
    refs = {key: canonical_sha256(["dashboard-goal", *scope, key]) for key in keys}
    tree = data["tree"] or {}
    # snapshot only returns a tree if all of its goals are visible here.
    # Preserve the first incoming edge for older readers, in submission order.
    incoming: dict[str, list[dict[str, str]]] = {}
    for branch in tree.get("branches", []):
        incoming.setdefault(branch["child"], []).append(branch)
    steps = []
    for key in sorted(keys):
        edges = incoming.get(key, [])
        edge = edges[0] if edges else {}
        relation = edge.get("relation", "root" if key == tree.get("root") else "outside")
        steps.append(
            dict(
                has_former=bool(graphs[key]["inactive_bindings"]),
                past=data["last_met_conditions"].get(key, []),
                goal=refs[key],
                parent=refs[edge["parent"]] if edge else None,
                additional_parents=[
                    dict(parent=refs[e["parent"]], relation=e["relation"]) for e in edges[1:]
                ],
                relation=relation,
                last_met=data["last_met"].get(key),
            )
        )
    board: dict[str, Any] = dict(
        project_label=data["project_label"],
        display_ref=canonical_sha256(["goal-map", *scope,pid]),
        steps=steps,
        instructions=[
            dict(
                display_ref=history_reference("work", item["work_item_id"]),
                title=_display(item["title"], 300) or "指示名非表示",
                goal=refs.get(item["goal_id"]),
                source=item["source"],
            )
            for item in data["instructions"]
        ],
    )
    if pid is not None and tree:
        plan = project_map.board_input_tx(db, projects, pid, graphs, data)
        if plan is not None:
            board["roadmap"] = roadmap_metrics.project_roadmap(plan)
    return board
