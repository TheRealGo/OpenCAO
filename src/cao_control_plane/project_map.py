"""CAO-only navigation over shared goals. Never an input to Futura evaluation."""

from __future__ import annotations

import json
import sqlite3
from graphlib import CycleError, TopologicalSorter
from typing import TYPE_CHECKING, Literal

from pydantic import Field

from . import goal_graph, roadmap_metrics, roadmap_plan
from .canonical import canonical_sha256
from .errors import ConflictError, ValidationError
from .goal_graph import Key, Record
from .models import APIModel
from .worker_projects import public_project_label

if TYPE_CHECKING:
    from .service import ControlPlane


class Branch(APIModel):
    parent: Key
    child: Key
    relation: Literal["requires", "supports", "alternative"]


class Tree(APIModel):
    root: Key
    branches: list[Branch] = Field(max_length=256)


class Placement(APIModel):
    work_item_id: str = Field(pattern=r"^wrk_[a-f0-9]{32}$")
    goal_version: int = Field(strict=True, ge=1)
    goal_id: Key | None  # null deliberately leaves it in the inbox


class MapRequest(APIModel):
    project_label: str | None = Field(default=None, min_length=1, max_length=80)
    expected_revision: int | None = Field(default=None, strict=True, ge=0)
    tree: Tree | None = None
    placement: Placement | None = None
    plan: roadmap_plan.Plan | None = None
    plan_revision: int | None = Field(default=None, strict=True, ge=1)


def _check(tree: Tree, goals: set[str]) -> None:
    parents: dict[str, set[str]] = {}
    for edge in tree.branches:
        if edge.child == tree.root or edge.parent in parents.setdefault(edge.child, set()):
            raise ValidationError("Root cannot be a child and each parent-child pair must be unique")
        parents[edge.child].add(edge.parent)
    nodes = set(parents) | {tree.root}
    if not nodes <= goals or any(not group <= nodes for group in parents.values()):
        raise ValidationError("Use existing project goals connected to the root")
    try:
        TopologicalSorter(parents).prepare()
    except CycleError:
        raise ValidationError("Cyclic goal map") from None


def _latest(db: sqlite3.Connection, scope: str, kind: str, key: str = "") -> Record:
    row = db.execute(
        """
        SELECT data_json FROM events WHERE aggregate_type='project_map' AND aggregate_id=?
        AND event_type=? AND correlation_id=? ORDER BY sequence DESC LIMIT 1
    """,
        (scope, kind, key),
    ).fetchone()
    return json.loads(row[0]) if row else {}


def root_caption(value: object, limit: int) -> str | None:
    """A root needs both a publishable registered name and an observable result."""
    from .dashboard_projects import _display

    caption = _display(value, limit)
    if not caption or caption.casefold() in {
        "所属不明",
        "未分類",
        "案件未指定",
        "未指定",
        "未登録",
        "未設定",
        "未定",
        "未整理",
        "不明",
        "目標名非表示",
        "unknown",
        "unclassified",
        "unassigned",
    }:
        return None
    return caption


def visibility_tx(db: sqlite3.Connection, ref: str) -> tuple[int | None, Record]:
    row = db.execute(
        """SELECT sequence, data_json FROM events
           WHERE aggregate_type='goal_visibility' AND aggregate_id=?
           AND event_type='goal_visibility.changed' ORDER BY sequence DESC LIMIT 1""",
        (ref,),
    ).fetchone()
    return (row[0], json.loads(row[1])) if row else (None, {})


class Projects:
    """Resolve the registered Worker projects in one authenticated snapshot."""

    def __init__(self, db: sqlite3.Connection, attachment: str, graphs: dict[str, Record]):
        self.scope = goal_graph._scope(db, attachment)
        self.outcomes = {
            key: root_caption(graph["definition"]["future"]["observable_result"], 800)
            for key, graph in graphs.items()
        }
        self.owner_scope = tuple(db.execute(
            "SELECT principal_id,project_scope_digest FROM cao_session_attachments WHERE id=?",
            (attachment,),
        ).fetchone())
        self.labels: dict[int, str] = {}
        self.members: dict[str, int] = {}
        self.production: set[int] = set()
        for pid, label, thread, mode in db.execute(
            """
            SELECT p.id,p.label,m.thread_id,w.operator_scope
            FROM cao_session_attachments a
            JOIN worker_project_roots p ON p.principal_id=a.principal_id AND p.scope=a.project_scope_digest
            LEFT JOIN worker_project_members m ON m.project_id=p.id
            LEFT JOIN managed_worker_threads t ON t.id=m.thread_id
            LEFT JOIN managed_worker_specs s ON s.id=t.managed_spec_id
            LEFT JOIN principals w ON w.id=s.principal_id
            WHERE a.id=? ORDER BY p.id
        """,
            (attachment,),
        ):
            if not public_project_label(label):
                continue
            self.labels[pid] = label
            if thread:
                self.members[thread] = pid
            if mode == "production":
                self.production.add(pid)

        # An unbound goal can be claimed explicitly in a tree. Removing a
        # branch leaves the goal with that project, never free for another one.
        owners: dict[str, set[int | None]] = {}
        self.maps: dict[int,Record] = {}
        for pid in self.labels:
            saved = _latest(db, self.key(pid), "map.recorded")
            self.maps[pid] = saved
            for goal in saved.get("owned", []):
                owners.setdefault(goal, set()).add(pid)
        self.goals: dict[int | None, set[str]] = {pid: set() for pid in self.labels}
        self.goals[None] = set()
        self.free: set[str] = set()
        self.ambiguous: set[str] = set()
        for key, graph in graphs.items():
            affiliations = owners.get(key, set()).copy()
            for binding in graph["bindings"] + graph["inactive_bindings"]:
                affiliations.add(self.members.get(binding["worker_thread_id"]))
            if not affiliations:
                self.free.add(key)
                self.goals[None].add(key)
            elif len(affiliations) == 1:
                self.goals[affiliations.pop()].add(key)
            else:
                # A shared or conflicting affiliation cannot appoint a project.
                self.ambiguous.add(key)
                self.goals[None].add(key)

    def roots(self) -> set[str]:
        result = set()
        for pid, saved in self.maps.items():
            tree = saved.get("tree")
            proof = self.root_proof(pid, tree)
            if tree and proof and saved.get("root_proof", proof) == proof and _nodes(tree) <= self.goals[pid]:
                result.add(tree["root"])
        return result

    def archived(self, db: sqlite3.Connection, graph: Record) -> bool:
        if graph["status"] != "met":
            return False
        ref = canonical_sha256(["dashboard-goal", *self.owner_scope, graph["goal_id"]])
        _, state = visibility_tx(db, ref)
        return state.get("revision") == graph["revision"] and state.get("archived") is True

    def root_proof(self, pid: int | None, tree: Record | None) -> str | None:
        if pid is None or not tree or not root_caption(self.labels.get(pid), 80):
            return None
        outcome = self.outcomes.get(tree["root"])
        return canonical_sha256([self.labels[pid], tree["root"], outcome]) if outcome else None

    def key(self, pid: int | None) -> str:
        return (
            self.scope if pid is None else canonical_sha256(["registered-project", self.scope, pid])
        )

    def select(self, label: str | None) -> int | None:
        if label is None:
            return None
        for pid, name in self.labels.items():
            if name == label:
                return pid
        raise ValidationError("Use an exact registered project_label from this scope")


def _nodes(tree: Record | None) -> set[str]:
    return {tree["root"], *(edge["child"] for edge in tree["branches"])} if tree else set()


def _works(
    db: sqlite3.Connection,
    attachment: str,
    pid: int | None,
    production: bool,
    work_id: str | None = None,
) -> list[sqlite3.Row]:
    return db.execute(
        """
        SELECT w.id,w.goal_version,g.title FROM work_items w
        JOIN goal_revisions g ON g.work_item_id=w.id AND g.version=w.goal_version
        JOIN cao_session_attachments a ON a.id=w.supervisor_attachment_id
        JOIN cao_session_attachments target ON target.id=? AND target.principal_id=a.principal_id
          AND target.project_scope_digest=a.project_scope_digest
        LEFT JOIN worker_project_members m ON m.thread_id=w.managed_worker_thread_id
        WHERE m.project_id IS ? AND w.managed_worker_thread_id IS NOT NULL AND w.supervisor_id=a.principal_id
          AND (CASE WHEN ? THEN w.operator_scope='production' ELSE a.id=target.id END) AND (? IS NULL OR w.id=?)
        ORDER BY w.created_at DESC,w.id
    """,
        (attachment, pid, production, work_id, work_id),
    ).fetchall()


def locate(
    db: sqlite3.Connection,
    attachment: str,
    projects: Projects,
    pid: int | None,
    goals: set[str],
    production: bool = False,
    work_id: str | None = None,
) -> list[Record]:
    scope = projects.key(pid)
    goals = goals - projects.ambiguous
    rows = _works(db, attachment, pid, production, work_id)
    if not rows:
        return []
    versions = {wid: version for wid, version, _ in rows}
    # Batch the same immutable assignment facts as goal_graph.assigned_tx.
    # No joins on current bindings, worker names, or titles.
    assigned: dict[str, set[str]] = {}
    for wid, key in db.execute(
        """
        SELECT aggregate_id,data_json->>'goal_id' FROM json_each(?) AS v
        CROSS JOIN events ON v.key=aggregate_id AND v.value=data_json->>'goal_version'
        WHERE aggregate_type='work_item' AND event_type='futura.assigned'
    """,
        (json.dumps(versions),),
    ):
        assigned.setdefault(wid, set()).add(key)
    choices = {
        wid: target
        for wid, target in db.execute(
            """
        SELECT data_json->>'work_item_id',data_json->>'goal_id' FROM events
        WHERE aggregate_type='project_map' AND aggregate_id=? AND event_type='map.placed'
        AND correlation_id IN (SELECT key || ':' || value FROM json_each(?))
        ORDER BY sequence
    """,
            (scope, json.dumps(versions)),
        )
    }
    items = []
    for wid, version, title in rows:
        frozen = sorted(assigned.get(wid, set()))
        target = choices.get(wid, frozen[0] if len(frozen) == 1 else None)
        items.append(
            dict(
                project_label=projects.labels.get(pid) if pid is not None else None,
                work_item_id=wid,
                goal_version=version,
                title=title,
                goal_id=target if target in goals else None,
                source="cao" if wid in choices else "assignment" if target in goals else "unplaced",
                assigned=[g for g in frozen if g in goals],
            )
        )
    return items


def snapshot(
    db: sqlite3.Connection,
    attachment: str,
    projects: Projects,
    pid: int | None,
    goals: set[str],
    *,
    production: bool = False,
) -> Record:
    scope = goal_graph._scope(db, attachment)
    current = _latest(db, projects.key(pid), "map.recorded")
    achieved = {}
    history = {}
    for key, raw in db.execute(
        """
        SELECT correlation_id,data_json FROM events WHERE sequence IN (
          SELECT max(sequence) FROM events WHERE aggregate_type='futura' AND aggregate_id=?
          AND event_type='futura.decided' AND data_json->>'status'='met' GROUP BY correlation_id)
    """,
        (scope,),
    ):
        if key not in goals:
            continue
        graph = json.loads(raw)
        achieved[key] = graph["revision"]
        history[key] = [
            dict(title=node["condition"], status=graph["states"][node["id"]]["status"])
            for node in graph["definition"]["conditions"]
        ]
    tree = current.get("tree")
    proof = projects.root_proof(pid, tree)
    if not proof or current.get("root_proof", proof) != proof or not _nodes(tree) <= goals:
        # A legacy scope record can supply history but never an active root.
        tree = None
    # Historical relationships are inspection-only. Reclassifying an
    # instruction appends another record without reviving the old tree.
    prior_relations = []
    if tree is None and not production:
        last = db.execute(
            """
            SELECT data_json FROM events WHERE aggregate_type='project_map'
            AND aggregate_id=? AND event_type='map.recorded' AND data_json->>'tree' IS NOT NULL
            ORDER BY sequence DESC LIMIT 1
        """,
            (projects.key(pid),),
        ).fetchone()
        if last:
            prior_relations = [
                edge
                for edge in json.loads(last[0])["tree"]["branches"]
                if {edge["parent"], edge["child"]} <= goals
            ]
    mapped = _nodes(tree)
    return dict(
        project_label=projects.labels.get(pid) if pid is not None else None,
        revision=current.get("revision", 0),
        tree=tree,
        overall_outcome=projects.outcomes[tree["root"]] if tree else None,
        outside=sorted(goals - mapped),
        prior_relations=prior_relations,
        last_met=achieved,
        last_met_conditions=history,
        instructions=locate(db, attachment, projects, pid, goals, production),
    )


def place(
    service: ControlPlane,
    db: sqlite3.Connection,
    actor: Record,
    attachment: str,
    placement: Placement,
    projects: Projects,
    pid: int | None,
) -> None:
    rows = _works(db, attachment, pid, False, placement.work_item_id)
    if not rows or rows[0][1] != placement.goal_version:
        raise ConflictError("Check project instruction and current goal version")
    if (
        placement.goal_id is not None
        and placement.goal_id not in projects.goals[pid] - projects.ambiguous
    ):
        raise ValidationError("Use a shared goal in this project")
    service._event(
        db,
        "map.placed",
        "project_map",
        projects.key(pid),
        actor["id"],
        placement.model_dump(),
        correlation_id=f"{placement.work_item_id}:{placement.goal_version}",
    )


def _plan_view(
    db: sqlite3.Connection, projects: Projects, pid: int, graphs: dict[str, Record],
    view: Record, saved: Record, historical: bool,
) -> Record:
    """Filter old Work links by current supervisor authority, even on historical reads."""
    versions = saved["versions"]
    tree = view["tree"]
    current = (
        not historical and tree == saved["tree"]
        and all(k in projects.goals[pid] and graphs[k]["revision"] == v
                and not projects.archived(db, graphs[k]) for k, v in versions.items())
    )
    visible = {(i["work_item_id"], i["goal_version"]): i["goal_id"] for i in view["instructions"]}
    links = {}
    owners = {n["id"]: n.get("owner") for n in saved["input"]["nodes"]}
    for task, link in saved["contributions"].items():
        key = (link["work_item_id"], link["goal_version"])
        if visible.get(key) != owners[task]:
            current = False
        links[task] = link if key in visible else {"reason": link["reason"]}
    return {
        "plan": {**saved, "contributions": links},
        "plan_state": "historical" if historical else "current" if current else "review_required",
        "public_input": roadmap_plan._public_input(
            saved["input"], projects.owner_scope, projects.key(pid)
        ) if current else None,
    }


def public_plan_tx(
    db: sqlite3.Connection, attachment: str, pid: int, visible_goals: set[str],
) -> Record | None:
    """For a board in this transaction. Restrict to its visible production subset."""
    graphs = goal_graph.current_tx(db, attachment)
    projects = Projects(db, attachment, graphs)
    if pid not in projects.labels:
        return None
    view = snapshot(db, attachment, projects, pid, visible_goals & projects.goals[pid],
                    production=True)
    return board_input_tx(db, projects, pid, graphs, view)


def board_input_tx(
    db: sqlite3.Connection, projects: Projects, pid: int, graphs: dict[str, Record], view: Record,
) -> Record | None:
    """Reuse the board's production snapshot. Its tree requires complete visibility."""
    if not view["tree"]:
        return None
    saved = _latest(db, projects.key(pid), "plan.recorded")
    if not saved or set(saved["versions"]) != _nodes(view["tree"]):
        return None
    result: Record | None = _plan_view(db, projects, pid, graphs, view, saved, False)["public_input"]
    return result


def command(
    service: ControlPlane, db: sqlite3.Connection, actor: Record, request: MapRequest
) -> Record:
    attachment, _ = service._worker_thread_command_attachment(actor, operation="goal map")
    service._require_current_cao_attachment_actor_tx(db, actor, allow_runtime_credential=False)
    graphs = goal_graph.current_tx(db, attachment)
    projects = Projects(db, attachment, graphs)
    pid = projects.select(request.project_label)
    scope = projects.key(pid)
    goals = projects.goals[pid]
    if request.plan_revision is not None and (request.tree or request.placement or request.plan):
        raise ValidationError("Read historical plans separately")
    if (request.plan or request.plan_revision is not None) and pid is None:
        raise ValidationError("Select a registered product for planning")
    saved = _latest(db, scope, "plan.recorded") if pid is not None else {}
    if request.tree or request.placement or request.plan:
        if request.tree and pid is None:
            raise ValidationError("Choose a registered project_label before editing a product tree")
        old = _latest(db, scope, "map.recorded")
        revision = old.get("revision", 0)
        if request.expected_revision != revision:
            raise ConflictError("Read cao_project_goal_map and check expected_revision")
        tree = request.tree.model_dump() if request.tree else old.get("tree")
        proof = projects.root_proof(pid, tree)
        if request.tree and not proof:
            raise ValidationError("Choose a named registered project and a visible agreed outcome")
        if not request.tree and (not proof or old.get("root_proof", proof) != proof):
            # Reclassifying a Work must not re-save an obsolete scope root.
            tree = None
            proof = None
        owned = set(old.get("owned", []))
        if request.tree:
            _check(request.tree, goals | projects.free)
            if projects.archived(db, graphs[request.tree.root]):
                raise ConflictError("Restore the individual goal before selecting it as the project root")
            owned.update(_nodes(tree))
            goals.update(_nodes(tree))
        if request.placement:
            place(service, db, actor, attachment, request.placement, projects, pid)
        if request.plan:
            if not tree or not _nodes(tree) <= goals or any(
                projects.archived(db, graphs[k]) for k in _nodes(tree)
            ):
                raise ConflictError("Confirm the current active tree before planning")
            saved = {
                **roadmap_plan.record(
                    request.plan, tree, graphs, locate(db, attachment, projects, pid, goals),
                    revision + 1, saved,
                ),
                "tree": tree,
                "previous_revision": saved.get("revision"),
            }
            service._event(db, "plan.recorded", "project_map", scope, actor["id"], saved)
        service._event(
            db,
            "map.recorded",
            "project_map",
            scope,
            actor["id"],
            dict(revision=revision + 1, tree=tree, root_proof=proof, owned=sorted(owned)),
        )
    view = snapshot(db, attachment, projects, pid, goals)
    if request.plan_revision is not None:
        row = db.execute(
            """SELECT data_json FROM events WHERE aggregate_type='project_map'
               AND aggregate_id=? AND event_type='plan.recorded'
               AND data_json->>'revision'=?""", (scope, request.plan_revision)
        ).fetchone()
        if not row:
            raise ValidationError("Unknown project plan revision")
        saved = json.loads(row[0])
    if saved and pid is not None:
        view.update(_plan_view(db, projects, pid, graphs, view, saved, request.plan_revision is not None))
        if view["public_input"] is not None:
            view["roadmap"] = roadmap_metrics.project_roadmap(view["public_input"])
    return {
        **view,
        "registered_projects": list(projects.labels.values()),
        "goals": [
            dict(
                goal_id=k, revision=g["revision"], status=g["status"], title=g["definition"]["future"]["observable_result"],
                archived=projects.archived(db, g)
            )
            for k, g in graphs.items()
            if k in goals
        ],
    }
