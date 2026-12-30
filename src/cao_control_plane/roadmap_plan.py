"""Versioned supervisor decisions. Only Futura supplies observations and verdicts."""

from graphlib import CycleError, TopologicalSorter
from typing import Annotated, Literal

from pydantic import Field

from . import roadmap_metrics
from .canonical import canonical_sha256
from .errors import ConflictError, ValidationError
from .goal_graph import Key, Record, Text
from .models import APIModel
from .supervision_memory import require_memory_safe_payload

Rating = Annotated[float, Field(strict=True, ge=0, le=100, allow_inf_nan=False)]


class GoalRating(APIModel):
    id: Key
    revision: int = Field(strict=True, ge=1)
    y: Rating | None
    reason: Text
    effect: Text


class Contribution(APIModel):
    work_item_id: str = Field(pattern=r"^wrk_[a-f0-9]{32}$")
    goal_version: int = Field(strict=True, ge=1)
    reason: Text


class Task(APIModel):
    id: Key
    owner: Key
    title: Text
    criterion: Text
    effect: Text
    z: Rating | None
    reason: Text
    condition: Key | None = None
    contribution: Contribution | None = None


class Edge(APIModel):
    source: Key
    target: Key
    relation: Literal["requires", "supports", "alternative"]
    group: Key | None = None
    selected: bool | None = Field(default=None, strict=True)


class Plan(APIModel):
    basis: Text
    unit: float | None = Field(strict=True, gt=0, allow_inf_nan=False)
    goals: list[GoalRating] = Field(min_length=1, max_length=257)
    tasks: list[Task] = Field(max_length=512)
    edges: list[Edge] = Field(max_length=1536)


def _edges(plan: Plan, tree: Record, nodes: dict[str, Record]) -> list[Record]:
    goals = {g.id for g in plan.goals}
    pairs: set[tuple[str, str]] = set()
    branches = set()
    groups: dict[tuple[str, str], list[bool | None]] = {}
    parents: dict[str, set[str]] = {k: set() for k in nodes}
    edges = []
    for edge in plan.edges:
        a, b = edge.source, edge.target
        if a not in nodes or b not in nodes or a == tree["root"] or (a, b) in pairs:
            raise ValidationError("Unknown endpoint, outgoing root or duplicate relation")
        pairs.add((a, b))
        parents[a].add(b)
        if a in goals and b in goals:
            branches.add((b, a, edge.relation))
        item = edge.model_dump(exclude_none=True)
        if edge.relation == "alternative":
            if not edge.group:
                raise ValidationError("Name the alternative group")
            groups.setdefault((b, edge.group), []).append(edge.selected)
            item["selected"] = edge.selected
        elif edge.group is not None or edge.selected is not None:
            raise ValidationError("Only alternatives have a selection")
        if (
            (edge.relation == "requires" or edge.selected)
            and nodes[b]["status"] == "met"
            and nodes[a]["status"] != "met"
        ):
            raise ValidationError("Reconcile missing prerequisites with the verified result")
        edges.append(item)
    if branches != {(e["parent"], e["child"], e["relation"]) for e in tree["branches"]}:
        raise ValidationError("Mirror every goal branch from child to parent")
    for (target, _), values in groups.items():
        pending = all(v is None for v in values)
        if (
            len(values) < 2
            or (pending and nodes[target]["status"] == "met")
            or (not pending and (None in values or values.count(True) != 1))
        ):
            raise ValidationError("Use at least two alternatives and one winner or all undecided")
    try:
        order = list(TopologicalSorter(parents).static_order())
    except CycleError:
        raise ValidationError("Cyclic roadmap") from None
    reachable: dict[str, set[str]] = {}
    for key in order:
        reachable[key] = {key}.union(*(reachable[p] for p in parents[key]))
        if tree["root"] not in reachable[key] or nodes[key].get("owner", key) not in reachable[key]:
            raise ValidationError("Connect every task to its owner and every outcome to the root")
    return edges


def record(
    plan: Plan,
    tree: Record,
    graphs: dict[str, Record],
    instructions: list[Record],
    revision: int,
    previous: Record,
) -> Record:
    require_memory_safe_payload(plan.model_dump(exclude={"tasks"}))
    if previous.get("unit") is not None and plan.unit not in (None, previous["unit"]):
        raise ConflictError("Keep the established project unit")
    root = tree["root"]
    goals = {g.id: g for g in plan.goals}
    if len(goals) != len(plan.goals) or set(goals) != {
        root,
        *(e["child"] for e in tree["branches"]),
    }:
        raise ValidationError("Rate each goal in the current tree exactly once")
    if goals[root].y != 0:
        raise ValidationError("Root necessity must be zero")
    nodes: dict[str, Record] = {}
    for key, g in goals.items():
        graph = graphs[key]
        if graph["revision"] != g.revision:
            raise ConflictError("Read the latest Futura revision before rating")
        definition = graph["definition"]
        criterion = next(
            c["condition"] for c in definition["conditions"] if c["id"] == definition["root"]
        )
        nodes[key] = dict(
            id=key,
            kind="goal",
            title=definition["future"]["observable_result"],
            criterion=criterion,
            status=graph["status"],
            effect=g.effect,
            y=g.y,
            z=0,
            reason=g.reason,
        )
    placed = {(i["work_item_id"], i["goal_version"]): i["goal_id"] for i in instructions}
    used = set()
    observations = set()
    links: dict[str, Record] = {}
    for t in plan.tasks:
        require_memory_safe_payload(t.model_dump(exclude={"contribution"}))
        if t.id in nodes or t.owner not in goals:
            raise ValidationError("Use unique task IDs and an owner in the same tree")
        status = "unverified"
        if t.condition:
            definition = graphs[t.owner]["definition"]
            condition = next((c for c in definition["conditions"] if c["id"] == t.condition), None)
            if (
                not condition
                or condition["condition"] != t.criterion
                or (t.owner, t.condition) in observations
            ):
                raise ValidationError("Use the exact owner condition once per outcome")
            observations.add((t.owner, t.condition))
            status = graphs[t.owner]["states"][t.condition]["status"]
            if t.condition == definition["root"]:
                status = graphs[t.owner]["status"]
        if t.contribution:
            c = t.contribution
            require_memory_safe_payload(c.reason)
            pair = (c.work_item_id, c.goal_version)
            if placed.get(pair) != t.owner or pair in used:
                raise ConflictError("Use one current instruction placed under this owner")
            used.add(pair)
            links[t.id] = c.model_dump()
        nodes[t.id] = dict(
            id=t.id,
            kind="task",
            title=t.title,
            status=status,
            y=goals[t.owner].y,
            z=t.z,
            reason=t.reason,
            criterion=t.criterion,
            effect=t.effect,
            owner=t.owner,
        )
    edges = _edges(plan, tree, nodes)
    data: Record = dict(
        root=root, unit=previous.get("unit") or plan.unit, nodes=list(nodes.values()), edges=edges
    )
    if data["unit"] is None:
        data["unit"] = roadmap_metrics.initial_unit(data)
    return dict(
        revision=revision,
        basis=plan.basis,
        unit=data["unit"],
        versions={k: g.revision for k, g in goals.items()},
        conditions={t.id: t.condition for t in plan.tasks if t.condition},
        contributions=links,
        input=data,
    )


def _public_input(data: Record, scope: tuple[str, str], project: str) -> Record | None:
    """Only call with a current validated snapshot. No raw references or private rationale."""
    from .dashboard_projects import _display

    refs = {
        n["id"]: canonical_sha256(
            ["dashboard-goal", *scope, n["id"]]
            if n["kind"] == "goal"
            else ["roadmap-task", project, n["id"]]
        )
        for n in data["nodes"]
    }
    nodes = []
    for node in data["nodes"]:
        item = {k: node[k] for k in ("kind", "status", "y", "z")}
        item["id"] = refs[node["id"]]
        for field in ("title", "criterion", "effect", "reason"):
            value = _display(node[field], 800)
            if not value:
                return None
            item[field] = value
        if "owner" in node:
            item["owner"] = refs[node["owner"]]
        nodes.append(item)
    edges = []
    for edge in data["edges"]:
        link = dict(
            source=refs[edge["source"]], target=refs[edge["target"]], relation=edge["relation"]
        )
        if "group" in edge:
            link.update(
                group=canonical_sha256(["roadmap-group", project, edge["target"], edge["group"]]),
                selected=edge["selected"],
            )
        edges.append(link)
    return dict(root=refs[data["root"]], nodes=nodes, edges=edges, unit=data["unit"])
