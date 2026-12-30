"""Project-local Futura judgments. Only CAO writes evidence, never a scheduler."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from collections.abc import Collection, Iterable, Mapping
from graphlib import CycleError, TopologicalSorter
from typing import TYPE_CHECKING, Annotated, Any, Literal

from pydantic import Field

from .errors import AuthorizationError, ConflictError, ValidationError
from .models import APIModel, FutureScene, GoalLink, GoalParticipation
from .supervision_memory import require_memory_safe_payload
from .worker_purpose import CONTRIBUTION_KEY, readable_worker_purpose_tx, worker_purpose_tx

if TYPE_CHECKING:
    from .service import ControlPlane

Record = dict[str, Any]
Index = dict[str, Record]
Paths = dict[str, set[str]]
Relation = tuple[str, str, str, str, str]

Key = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,63}$")]
Text = Annotated[str, Field(min_length=1, max_length=600, pattern=r"\S")]


class Condition(APIModel):
    id: Key
    condition: Text
    required_evidence: Text
    rule: Literal["observe", "all", "any", "sum"] = "observe"
    inputs: list[Key] = Field(default_factory=list, max_length=64)
    reason: Text
    threshold: int | None = Field(default=None, ge=1, strict=True)


class Influence(APIModel):
    source: Key
    target: Key
    effect: Literal["enables", "conflicts", "improves", "degrades"]
    reason: Text


class Definition(APIModel):
    future: FutureScene
    root: Key
    conditions: list[Condition] = Field(min_length=1, max_length=64)
    influences: list[Influence] = Field(default_factory=list, max_length=128)


class Judgment(APIModel):
    node: Key
    verdict: Literal["met", "unmet", "unverified"]
    evidence: Text
    # Same result reused along several paths counts only once.
    result_id: Key
    amount: int = Field(default=1, ge=0, strict=True)


class Allocation(APIModel):
    node: Key
    loss_impact: Text
    priority: Text
    reason: Text
    constraints: Text
    predicted_impact: Text
    untried: list[Text] = Field(default_factory=list, max_length=8)


class Binding(GoalLink):
    worker_thread_id: str = Field(pattern=r"^mwt_[a-zA-Z0-9_-]{1,100}$")
    purpose_version: int = Field(ge=1, strict=True)


class Direction(APIModel):
    kind: Literal["proposal", "method", "agreement"]
    reason: Text
    facts: list[Text] = Field(min_length=1, max_length=12)
    proposed_future: FutureScene | None = None
    method: Text | None = None
    # On agreement, explicitly justify observations which still apply.
    retain: dict[Key, Text] = Field(default_factory=dict, max_length=64)
    # A method may affect only some assignments without invalidating evidence.
    affected: list[Key] = Field(default_factory=list, max_length=64)


class Contribution(APIModel):
    work_item_id: str = Field(pattern=r"^wrk_[a-f0-9]{32}$")
    goal_version: int = Field(ge=1, strict=True)
    source_node: Key
    prediction: Text
    reason: Text
    cooperation_reason: Text | None = None


class Reassessment(APIModel):
    work_item_id: str = Field(pattern=r"^wrk_[a-f0-9]{32}$")
    goal_version: int = Field(ge=1, strict=True)
    source_node: Key
    decision: Literal["continue", "change", "unnecessary", "withdraw"]
    cooperation_reason: Text | None = None
    reason: Text
    node: Key | None = None
    prediction: Text | None = None


class GoalUpdate(APIModel):
    direction: Direction | None = None
    contributions: list[Contribution] = Field(default_factory=list, max_length=64)
    reassessments: list[Reassessment] = Field(default_factory=list, max_length=64)
    goal_id: Key
    expected_revision: int = Field(ge=0, strict=True)
    definition: Definition | None = None
    bindings: list[Binding] | None = Field(default=None, max_length=128)
    judgments: list[Judgment] = Field(default_factory=list, max_length=64)
    allocations: list[Allocation] = Field(default_factory=list, max_length=64)
    observed_use: Text | None = None
    counterevidence: Text | None = None


def _index(rows: Collection[Record], key: str) -> Index:
    result = {row[key]: row for row in rows}
    if len(result) != len(rows):
        raise ValidationError("Duplicate Futura entry")
    return result


def evaluate(previous: Record, change: GoalUpdate) -> Record:
    """Recompute bottom up. Keep old observations visible but fence their use."""
    revision = previous.get("revision", 0) + 1
    if previous and previous["goal_id"] != change.goal_id:
        raise ValidationError("Shared goal identity changed")
    if change.observed_use and change.counterevidence:
        raise ValidationError("Resolve conflicting observations before claiming success")
    if change.expected_revision != revision - 1:
        raise ConflictError(
            "Refresh the shared goal before deciding", reason_code="goal_revision_conflict"
        )
    values = change.model_dump(mode="json")
    definition = values["definition"] or previous.get("definition")
    if not definition:
        raise ValidationError("Define the shared goal first")
    nodes = _index(definition["conditions"], "id")
    root = definition["root"]
    judgments = _index(values["judgments"], "node")
    allocations = _index(values["allocations"], "node")
    if not {root, *judgments, *allocations} <= nodes.keys():
        raise ValidationError("Unknown condition in this goal")
    for edge in definition["influences"]:
        if not {edge["source"], edge["target"]} <= nodes.keys() or edge["source"] == edge["target"]:
            raise ValidationError("Invalid influence")
    old = previous.get("definition", definition)
    moved = old["future"] != definition["future"] or old["root"] != root
    direction = change.direction
    if moved != bool(direction and direction.kind == "agreement"):
        raise ValidationError("Changing the agreed scene or root requires an explicit agreement")
    invalidated: set[str] = set()
    if direction:
        if not previous:
            raise ValidationError("Record direction against an existing agreement")
        if direction.kind == "agreement":
            if direction.proposed_future or direction.affected or judgments or change.observed_use:
                raise ValidationError("Reassess evidence after recording the new agreement")
            unchanged = _index(old["conditions"], "id")
            for k in direction.retain:
                if (
                    k not in nodes
                    or nodes[k] != unchanged.get(k)
                    or previous["states"][k]["status"] != "met"
                    or nodes[k]["rule"] != "observe"
                ):
                    raise ValidationError("Only unchanged, passed observations may be retained")
            invalidated = {
                k
                for k, node in nodes.items()
                if node["rule"] == "observe" and k not in direction.retain
            }
        else:
            if (
                change.definition
                or change.bindings is not None
                or judgments
                or allocations
                or change.observed_use
                or change.counterevidence
                or direction.retain
                or change.contributions
                or change.reassessments
            ):
                raise ValidationError("Record a proposal or method separately from other judgments")
            if direction.kind == "method":
                if (
                    not direction.method
                    or direction.proposed_future
                    or not set(direction.affected) <= nodes.keys()
                ):
                    raise ValidationError("Identify the new method and existing affected nodes")
            elif direction.affected or not (direction.proposed_future or direction.method):
                raise ValidationError(
                    "State the proposed scene or method without changing decisions"
                )
    states = _condition_states(nodes, previous, judgments, revision, invalidated)
    if direction and any(states[k]["status"] != "met" for k in direction.retain):
        raise ValidationError("Retained evidence requires a surviving prerequisite route")
    choices = {k: v for k, v in previous.get("allocations", {}).items() if k in nodes}
    for key, choice in allocations.items():
        choices[key] = {**choice, "revision": revision, "basis": states[key]["version"]}
    # A new or removed influence warrants a new allocation judgment, not loss of
    # otherwise valid observations. Preserve this signal until CAO reconsiders.
    old_edges = previous.get("definition", {}).get("influences", [])
    if old_edges != definition["influences"]:
        changed_targets = {
            e["target"]
            for e in old_edges + definition["influences"]
            if e not in old_edges or e not in definition["influences"]
        }
        downstream, _ = _dependency_paths(definition)
        for key in choices.keys() - allocations.keys():
            if key in changed_targets or any(
                key in downstream.get(target, ()) for target in changed_targets
            ):
                choices[key] = {**choices[key], "influences_changed": True}
    result = dict(
        goal_id=change.goal_id,
        revision=revision,
        definition=definition,
        states=states,
        allocations=choices,
        bindings=previous.get("bindings", []) if change.bindings is None else values["bindings"],
    )
    if direction or change.contributions or change.reassessments:
        result["decision"] = {
            "revision": revision,
            "direction": values["direction"],
            "before": {"future": old["future"], "root": old["root"]},
            "after": {"future": definition["future"], "root": root},
            "contributions": values["contributions"],
            "reassessments": values["reassessments"],
        }
        if direction and direction.kind == "agreement":
            result["decision"]["prior_observations"] = {
                k: v["observation"] for k, v in previous["states"].items() if "observation" in v
            }
            result["decision"]["prior_use"] = previous.get("observed_use")
    if any(b["node"] not in nodes for b in result["bindings"]):
        raise ValidationError("Rebind removed conditions")
    result["status"] = states[root]["status"]
    if change.counterevidence or (previous.get("counterevidence") and not change.observed_use):
        result["counterevidence"] = change.counterevidence or previous["counterevidence"]
        result["status"] = "unmet"
    if result["status"] == "met":
        if change.observed_use:
            _verify_use(definition, states, change.observed_use)
            result["observed_use"] = change.observed_use
        elif (
            previous.get("observed_use")
            and previous["definition"]["future"] == definition["future"]
            and (previous["definition"]["root"] == root and states[root]["version"] != revision)
        ):
            result["observed_use"] = previous["observed_use"]
        else:
            result["status"] = "verify_outcome"
    elif change.observed_use:
        raise ValidationError("Missing shared prerequisites")
    return result


def _condition_states(
    nodes: Index,
    previous: Record,
    judgments: Index,
    revision: int,
    invalidated: Collection[str] = (),
) -> Index:
    for key, node in nodes.items():
        deps = node["inputs"]
        if len(set(deps)) != len(deps) or not set(deps) <= nodes.keys():
            raise ValidationError("Use distinct inputs from this goal")
        if (node["rule"] == "sum") != (node["threshold"] is not None):
            raise ValidationError("Only sums require thresholds")
        if node["rule"] != "observe" and (not deps or key in judgments):
            raise ValidationError("Derived conditions require inputs and cannot be asserted")
    try:
        order = list(TopologicalSorter({k: n["inputs"] for k, n in nodes.items()}).static_order())
    except CycleError:
        raise ValidationError("Cyclic prerequisites") from None

    states: Index = {}
    old_nodes = _index(previous.get("definition", {}).get("conditions", []), "id")
    for key in order:
        node = nodes[key]
        rule = node["rule"]
        prior = previous.get("states", {}).get(key, {})
        deps = {k: states[k] for k in node["inputs"]}
        passed = [k for k, d in deps.items() if d["status"] == "met"]
        missing = [k for k in deps if k not in passed]
        unknown = any(d["status"] == "unverified" for d in deps.values())
        status = "unverified" if unknown else "unmet"
        basis = {k: d["version"] for k, d in deps.items()}
        state: Record = {}
        changed = node != old_nodes.get(key) or key in invalidated
        if rule == "observe":
            if any(d["status"] == "unmet" for d in deps.values()):
                status = "unmet"
            if key in judgments:
                state["observation"] = {**judgments[key], "basis": basis, "revision": revision}
            elif "observation" in prior:
                state["observation"] = prior["observation"]
            obs = state.get("observation")
            stale = bool(
                obs
                and key not in judgments
                and (changed or prior.get("recheck") or basis != obs["basis"])
            )
            if stale:
                state["recheck"] = True
            if not missing:
                status = obs["verdict"] if obs and not stale else "unverified"
            if status == "met":
                assert obs is not None
                state["effects"] = {obs["result_id"]: obs["amount"]}
        else:
            effects: dict[str, int] = {}
            for child in passed:
                for result, amount in deps[child]["effects"].items():
                    if effects.setdefault(result, amount) != amount:
                        raise ValidationError("Conflicting amounts for one shared result")
            if rule == "sum":
                if any(nodes[k]["rule"] not in {"observe", "sum"} for k in deps):
                    raise ValidationError("Sum explicit effects, not alternative routes")
                state["total"] = sum(effects.values())
                enough = state["total"] >= node["threshold"]
            else:
                enough = bool(passed) if rule == "any" else not missing
                if rule == "all" and any(d["status"] == "unmet" for d in deps.values()):
                    status = "unmet"
            if enough:
                status = "met"
                state["effects"] = effects
        # A standing alternative can preserve a dependent observation only
        # if that route itself was already established at the old revision.
        stable = not changed and prior.get("status") == status
        if rule == "any" and status == "met":
            # Do not relay trust from A to a later B via a temporary overlap.
            surviving = {
                k: basis[k] for k in passed if prior.get("witnesses", {}).get(k) == basis[k]
            }
            stable &= bool(surviving)
            state["witnesses"] = surviving if stable else {k: basis[k] for k in passed}
        else:
            stable &= prior.get("basis") == basis and key not in judgments
        state.update(
            status=status,
            basis=basis,
            version=prior["version"] if stable else revision,
            routes={k: basis[k] for k in passed},
            missing=[] if status == "met" else missing,
        )
        states[key] = state
    return states


_COMMA = r"、\uff0c,"
_NOT_PERFORMED = re.compile(
    r"(?:未(?:実行|実施|着手)(?:です|でした|のまま)?|実(?:行|施)してい(?:ない|ません)|"
    rf"\b(?:not|never) (?:run|executed|performed|attempted|tested))\s*(?:[{_COMMA}]|[。.!\uff01]?\s*$)",
    re.IGNORECASE,
)
_NEW_TOPIC = re.compile(rf"(?<![はを])[{_COMMA}]\s*[^{_COMMA}\s]+[はもが]\s*$")


def _use_passages(observed: str) -> list[str]:
    """Keep contiguous source spans on either side of explicit non-execution."""
    from . import futura

    passages = []
    start = cursor = 0
    boundaries = (m.span() for m in futura._STATEMENT_BREAK.finditer(observed))
    for end, following in [*boundaries, (len(observed), len(observed))]:
        # A comma after a negative predicate ends the excluded clause. A comma
        # before it only starts a new clause if it introduces a distinct topic.
        for denied in _NOT_PERFORMED.finditer(observed, cursor, end):
            topic = _NEW_TOPIC.search(observed, cursor, denied.start())
            stop = topic.start() + 1 if topic else cursor
            if stop > start:
                passages.append(observed[start:stop])
            start = cursor = denied.end()
        cursor = following
    return [*passages, observed[start:]]


def _verify_use(definition: Record, states: Index, observed: str) -> None:
    from . import futura

    nodes = _index(definition["conditions"], "id")
    required: set[str] = set()

    def visit(key: str) -> None:
        if key in required:
            return
        required.add(key)
        if nodes[key]["rule"] != "observe":
            for child in states[key]["routes"]:
                visit(child)
        else:
            for child in nodes[key]["inputs"]:
                visit(child)

    visit(definition["root"])
    evidence = {
        k: states[k]["observation"]["evidence"]
        for k in sorted(required)
        if "observation" in states[k]
    }
    comparison = futura.infer_scene(
        futura._COMPARE,
        {
            "future": definition["future"],
            "observed": observed,
            "shared_route": {
                key: {
                    "condition": nodes[key]["condition"], "rule": nodes[key]["rule"],
                    "inputs": nodes[key]["inputs"] if nodes[key]["rule"] == "observe" else list(states[key]["routes"]),
                    **({"threshold": nodes[key]["threshold"]} if nodes[key]["rule"] == "sum" else {}),
                }
                for key in sorted(required)
            },
            "criteria": [
                {
                    "id": k,
                    "condition": nodes[k]["condition"],
                    "evidence": nodes[k]["required_evidence"],
                }
                for k in evidence
            ],
            "assessments": [{"criterion_id": k, "evidence": v} for k, v in evidence.items()],
            "report": "",
            "outcome": nodes[definition["root"]]["condition"],
        },
        futura.Comparison,
    )
    assert isinstance(comparison, futura.Comparison)
    covered, problem = comparison.check_observations(observed, "", evidence)
    # Provenance and coverage above apply to the original source. Only restrict
    # the endpoints further when that source actually contains an excluded span.
    if (
        not problem
        and (passages := _use_passages(observed)) != [observed]
        and not all(futura._literal(q, *passages) for q in (comparison.entry_quote, comparison.quote))
    ):
        problem = "A cited shared-use statement reports non-execution."
    # Reapply the same threshold/alternative rules using only supported observations.
    judgments = {k: states[k]["observation"] for k in evidence if k in covered}
    verified = _condition_states(nodes, {}, judgments, 1)
    if problem or verified[definition["root"]]["status"] != "met":
        raise ValidationError(
            "Shared outcome requires actual use and evidence for every prerequisite",
            reason_code="direct_outcome_required",
            missing_check=problem or "Verified observations do not establish the required route.",
        )


def _scope(db: sqlite3.Connection, attachment: str) -> str:
    row = db.execute(
        "SELECT principal_id,project_scope_digest FROM cao_session_attachments WHERE id=?",
        (attachment,),
    ).fetchone()
    if not row or not row[1]:
        raise AuthorizationError("Shared goals require a project attachment")
    return hashlib.sha256(json.dumps(list(row)).encode()).hexdigest()


def _stored_tx(db: sqlite3.Connection, attachment: str | None) -> Index:
    if not attachment:
        return {}
    rows = db.execute(
        """SELECT data_json FROM events WHERE sequence IN (
        SELECT max(sequence) FROM events WHERE aggregate_type='futura' AND aggregate_id=?
        AND event_type='futura.decided' GROUP BY correlation_id)""",
        (_scope(db, attachment),),
    )
    return {g["goal_id"]: g for g in (json.loads(r[0]) for r in rows)}


class WorkerInventory(list[Record]):
    """Preserve the Worker list API and carry its independent project snapshot."""

    def __init__(self, workers: Iterable[Record], graphs: Index) -> None:
        super().__init__(workers)
        self.shared_goals = [project(g) for g in graphs.values()]


def _binding_view(graph: Record, purposes: Mapping[str, Record | None]) -> Record:
    active: list[Record] = []
    inactive: list[Record] = []
    for link in graph["bindings"]:
        purpose = purposes.get(link["worker_thread_id"])
        valid = (
            purpose
            and purpose["version"] == link["purpose_version"]
            and any(
                c["id"] == link["criterion_id"]
                for c in purpose.get("contract", {}).get("criteria", [])
            )
        )
        (active if valid else inactive).append(link)
    return {**graph, "bindings": active, "inactive_bindings": inactive}


def _work_key(row: Record) -> tuple[str, int, str]:
    return row["work_item_id"], row["goal_version"], row["source_node"]


def _trace_tx(db: sqlite3.Connection, attachment: str, graphs: Index) -> None:
    """Replay only decision deltas and frozen assignments, never copy history into snapshots."""
    for graph in graphs.values():
        graph.pop("decision", None)
        graph["history"] = []
        graph["contributions"] = []
    for row in db.execute(
        """SELECT correlation_id, data_json->'decision' FROM events
           WHERE aggregate_type='futura' AND aggregate_id=? AND event_type='futura.decided'
           AND json_type(data_json,'$.decision')='object' ORDER BY sequence""",
        (_scope(db, attachment),),
    ):
        if row[0] not in graphs:
            continue
        graphs[row[0]]["history"].append(json.loads(row[1]))
    # Restrict even legacy assignments by both principal and project, never by goal name alone.
    for work, raw, metadata in db.execute(
        """SELECT w.id,e.data_json,r.metadata_json FROM events e
           JOIN work_items w ON w.id=e.aggregate_id
           JOIN goal_revisions r ON r.work_item_id=w.id AND r.version=e.data_json->>'goal_version'
           JOIN cao_session_attachments src ON src.id=w.supervisor_attachment_id
           JOIN cao_session_attachments dst ON dst.id=? AND dst.principal_id=src.principal_id
             AND dst.project_scope_digest=src.project_scope_digest
           WHERE e.aggregate_type='work_item' AND e.event_type='futura.assigned'
           ORDER BY e.sequence""",
        (attachment,),
    ):
        frozen = json.loads(raw)
        matched_graph = graphs.get(frozen["goal_id"])
        if not matched_graph:
            continue
        link = json.loads(metadata).get(CONTRIBUTION_KEY, {})
        # A single-criterion assignment can lack an individual reason. Show
        # its frozen allocation basis without attributing that text to the task.
        try:
            require_memory_safe_payload(link)
        except ValidationError:
            link = {}
        for allocation in frozen["allocations"]:
            matched_graph["contributions"].append(
                dict(
                    work_item_id=work,
                    goal_version=frozen["goal_version"],
                    source_node=allocation["node"],
                    revision=frozen["revision"],
                    prediction=link.get("prediction") or allocation["predicted_impact"],
                    reason=link.get("reason") or allocation["reason"],
                    original_reason_source="task" if link.get("reason") else "allocation",
                )
            )
    from .project_map import Projects

    # Include links saved before cooperation was explicit. Resolve only registered
    # memberships, never titles, condition names or the position of a card.
    ids = {
        c["work_item_id"] for g in graphs.values() for e in g["history"] for c in e["contributions"]
    }
    projects = Projects(db, attachment, graphs) if ids else None
    origins: dict[str, int | None] = {}
    if projects:
        for wid, thread in db.execute(
            "SELECT id,managed_worker_thread_id FROM work_items WHERE id IN (SELECT value FROM json_each(?))",
            (json.dumps(sorted(ids)),),
        ):
            origins[wid] = projects.members.get(thread)
    for key, graph in graphs.items():
        owner = (
            next((pid for pid in projects.labels if key in projects.goals[pid]), None)
            if projects
            else None
        )
        _replay(graph, origins, owner, projects.labels if projects else {})

    resolved = {
        (goal, revision, row["work_item_id"], row["goal_version"])
        for view in graphs.values()
        for row in view["contributions"]
        for goal, revision in row.get("resolved_placements", {}).items()
    }
    for key, graph in graphs.items():
        graph["unresolved_work"] = [
            item
            for item in graph["unresolved_work"]
            if (key, item["review_revision"], item["work_item_id"], item["goal_version"])
            not in resolved
        ]


def _replay(
    graph: Record, origins: dict[str, int | None], owner: int | None, labels: dict[int, str]
) -> None:
    unresolved: dict[tuple[str, int], Record] = {}
    rows = {_work_key(c): c for c in graph["contributions"]}
    for row in rows.values():
        row.update(
            node=row["source_node"],
            decision="assigned",
            origin="assignment",
            original_prediction=row["prediction"],
            original_reason=row["reason"],
        )
    for entry in graph["history"]:
        revision = entry["revision"]
        direction = entry["direction"]
        if direction and direction["kind"] != "proposal":
            entry["previous_method"] = graph.get("method")
            if direction["method"]:
                graph["method"] = direction["method"]
            entry["current_method"] = graph.get("method")
            for item in entry.get("unresolved_work", []):
                unresolved[item["work_item_id"], item["goal_version"]] = item
            affected = []
            for key, row in rows.items():
                if row["revision"] >= revision or row["decision"] in {
                    "unnecessary",
                    "unconfirmed",
                    "withdraw",
                }:
                    continue
                if direction["kind"] == "agreement" or row["node"] in direction["affected"]:
                    affected.append(
                        dict(work_item_id=key[0], goal_version=key[1], source_node=key[2])
                    )
                    row.update(decision="pending", review_revision=revision)
            entry["affected_work"] = affected
        for link in entry["contributions"]:
            key = _work_key(link)
            origin = origins.get(key[0])
            cross = origin is not None and owner is not None and origin != owner
            rows[key] = dict(
                link,
                node=link["source_node"],
                work_project=labels.get(origin) if origin is not None else None,
                goal_project=labels.get(owner) if owner is not None else None,
                decision="unconfirmed"
                if cross and not link.get("cooperation_reason")
                else "pending"
                if key[:2] in unresolved
                else "linked",
                origin="one_off",
                revision=revision,
            )
        for review in entry["reassessments"]:
            key = _work_key(review)
            if key in rows and rows[key]["revision"] < revision:
                if (
                    rows[key]["decision"] == "unconfirmed"
                    and not review.get("cooperation_reason")
                    and review["decision"] not in {"withdraw", "unnecessary"}
                ):
                    continue
                # Each decision records only newly resolved placements. Accumulate
                # exact goal revisions for this contribution without editing history.
                delta = {k: v for k, v in review.items() if k != "cooperation_reason" or v}
                if "resolved_placements" in delta:
                    delta["resolved_placements"] = (
                        rows[key].get("resolved_placements", {}) | delta["resolved_placements"]
                    )
                rows[key].update(delta, review_revision=revision)
                if review["decision"] != "withdraw":
                    unresolved.pop(key[:2], None)
    graph["unresolved_work"] = list(unresolved.values())
    for row in rows.values():
        if row["decision"] != "unconfirmed" and row["node"] and row["node"] not in graph["states"]:
            row["decision"] = "pending"
            row["node"] = None
    graph["contributions"] = list(rows.values())


def _reject_reuse_tx(db: sqlite3.Connection, attachment: str, change: GoalUpdate) -> None:
    """A later intermediate verdict must not make superseded evidence fresh again."""
    for row in db.execute(
        """SELECT data_json->'decision' FROM events WHERE aggregate_type='futura'
           AND aggregate_id=? AND event_type='futura.decided' AND correlation_id=?
           AND data_json->>'$.decision.direction.kind'='agreement'""",
        (_scope(db, attachment), change.goal_id),
    ):
        decision = json.loads(row[0])
        if (
            change.observed_use
            and change.observed_use.strip() == (decision["prior_use"] or "").strip()
        ):
            raise ValidationError("Observe the revised use again")
        for judgment in change.judgments:
            old = decision["prior_observations"].get(judgment.node)
            if (
                old
                and judgment.verdict == "met"
                and judgment.node not in decision["direction"]["retain"]
                and old["evidence"].strip() == judgment.evidence.strip()
            ):
                raise ValidationError("Supply fresh evidence for the changed condition")


def _check_links_tx(
    db: sqlite3.Connection,
    attachment: str,
    previous: Record,
    graph: Record,
) -> None:
    decision = graph.get("decision")
    if not decision or not (decision["contributions"] or decision["reassessments"]):
        return
    if not previous or decision["direction"]:
        raise ValidationError("Review work separately against an existing agreement")
    views = current_tx(db, attachment)
    current = views[graph["goal_id"]]
    known = {_work_key(c): c for c in current["contributions"]}
    seen = set()
    for link in decision["contributions"]:
        key = _work_key(link)
        if (
            key in known
            or key in seen
            or key[2] not in graph["states"]
            or not db.execute(
                """SELECT 1 FROM work_items WHERE id=? AND goal_version=?
               AND supervisor_attachment_id=? AND managed_worker_thread_id IS NOT NULL""",
                (key[0], key[1], attachment),
            ).fetchone()
        ):
            raise ValidationError("Link an exact current local Work once to an existing condition")
        seen.add(key)
    for review in decision["reassessments"]:
        key = _work_key(review)
        prior = known.get(key)
        if not prior or key in seen:
            raise ValidationError("Review each existing contribution at most once")
        seen.add(key)
        if review["decision"] == "withdraw":
            if (
                prior["decision"] != "unconfirmed"
                or review["node"]
                or review["prediction"]
                or review["cooperation_reason"]
            ):
                raise ValidationError("Withdraw only an unconfirmed link, with its reason")
            continue
        if prior["decision"] in {"unconfirmed", "withdraw"} and not review["cooperation_reason"]:
            raise ValidationError("Explain the cross-project cooperation or withdraw the proposal")
        if review["cooperation_reason"] and not (
            prior.get("work_project")
            and prior.get("goal_project")
            and prior["work_project"] != prior["goal_project"]
        ):
            raise ValidationError("Specify cooperation only on a cross-project one-off")
        if review["cooperation_reason"] and review["decision"] in {"continue", "change"}:
            # A later explicit scope decision can also explain a previously
            # unresolved placement. Never release a different or future revision.
            review["resolved_placements"] = {
                g: item["review_revision"]
                for g, view in views.items()
                for item in view["unresolved_work"]
                if item["project_label"] == prior["work_project"]
                and (item["work_item_id"], item["goal_version"]) == key[:2]
            }
        if review["decision"] == "unnecessary":
            if review["node"] or review["prediction"]:
                raise ValidationError("Retire a contribution without predicting a new effect")
        elif (
            review["node"] not in graph["states"]
            or not review["prediction"]
            or (review["decision"] == "continue" and review["node"] != prior["node"])
        ):
            raise ValidationError(
                "Identify the current condition and predicted effect; change to retarget"
            )


def current_tx(
    db: sqlite3.Connection,
    attachment: str | None,
    workers: Iterable[Record] | None = None,
) -> Index:
    """Resolve exact live purposes without rewriting history or transferring evidence."""
    graphs = _stored_tx(db, attachment)
    if not graphs:
        return {}
    assert attachment
    if workers is not None:
        purposes = {
            w["worker_thread_id"]: w.get("worker_purpose")
            for w in workers
            if w.get("thread_state") == "active"
        }
    else:
        linked = {b["worker_thread_id"] for g in graphs.values() for b in g["bindings"]}
        rows = db.execute(
            """
            SELECT t.id FROM managed_worker_threads t
            JOIN managed_worker_specs s ON s.id=t.managed_spec_id
            JOIN cao_session_attachments src ON src.id=s.attachment_id
            JOIN cao_session_attachments dst ON dst.id=? AND dst.principal_id=src.principal_id
              AND dst.project_scope_digest=src.project_scope_digest
            WHERE t.state='active' AND t.id IN (SELECT value FROM json_each(?))
        """,
            (attachment, json.dumps(sorted(linked))),
        )
        purposes = {r[0]: readable_worker_purpose_tx(db, r[0])[0] for r in rows}
    graphs = {key: _binding_view(g, purposes) for key, g in graphs.items()}
    _trace_tx(db, attachment, graphs)
    return graphs


def _capture_unresolved_tx(db: sqlite3.Connection, attachment: str, graph: Record) -> None:
    """Freeze the review cue at agreement time. Later map edits cannot clear it."""
    from .project_map import Projects, locate

    current = current_tx(db, attachment)
    projects = Projects(db, attachment, current)
    goal = graph["goal_id"]
    for pid in projects.labels:
        if goal not in projects.goals[pid]:
            continue
        covered = {
            (c["work_item_id"], c["goal_version"])
            for key, view in current.items()
            for c in view["contributions"]
            if c["decision"] not in {"unconfirmed", "withdraw"}
            and (
                key == goal
                or (
                    c.get("cooperation_reason")
                    and c.get("work_project") == projects.labels[pid]
                    and c.get("goal_project")
                    and c["goal_project"] != c["work_project"]
                )
            )
        }
        graph["decision"]["unresolved_work"] = [
            dict(
                work_item_id=w["work_item_id"],
                goal_version=w["goal_version"],
                project_label=w["project_label"],
                goal_id=goal,
                review_revision=graph["revision"],
                decision="pending",
                reason="placement_without_confirmed_contribution",
            )
            for w in locate(db, attachment, projects, pid, projects.goals[pid])
            if w["source"] == "cao"
            and w["goal_id"] == goal
            and (w["work_item_id"], w["goal_version"]) not in covered
        ]


def decide_tx(
    service: ControlPlane,
    db: sqlite3.Connection,
    actor: Record,
    change: GoalUpdate,
    *,
    participating_thread: str | None = None,
) -> Record:
    attachment, generation = service._worker_thread_command_attachment(
        actor, operation="shared goal"
    )
    service._require_current_cao_attachment_actor_tx(db, actor, allow_runtime_credential=False)
    require_memory_safe_payload(change.model_dump())
    previous = _stored_tx(db, attachment).get(change.goal_id, {})
    if change.bindings is not None:
        if len({tuple(b.model_dump().values()) for b in change.bindings}) != len(change.bindings):
            raise ValidationError("Duplicate shared assignment")
        for b in change.bindings:
            thread = service._managed_worker_thread_tx(
                db,
                actor=actor,
                attachment_id=attachment,
                attachment_generation=generation,
                worker_thread_id=b.worker_thread_id,
            )
            purpose = worker_purpose_tx(db, b.worker_thread_id)
            if (
                thread["thread_state"] != "active"
                or not purpose
                or purpose["version"] != b.purpose_version
                or b.criterion_id
                not in {c["id"] for c in purpose.get("contract", {}).get("criteria", [])}
            ):
                raise ConflictError("Check current shared goal purpose and criterion")
    if participating_thread is not None:
        # A purpose edit owns only this Worker's links. Carry other links verbatim,
        # including archived history, without admitting them as fresh assignments.
        assert change.bindings is not None
        retained = [
            b for b in previous.get("bindings", []) if b["worker_thread_id"] != participating_thread
        ]
        change = GoalUpdate.model_validate(
            {**change.model_dump(), "bindings": retained + change.bindings}
        )
    graph = evaluate(previous, change)
    if change.judgments or change.observed_use:
        _reject_reuse_tx(db, attachment, change)
    _check_links_tx(db, attachment, previous, graph)
    if change.direction and change.direction.kind == "agreement":
        _capture_unresolved_tx(db, attachment, graph)
    service._event(
        db,
        "futura.decided",
        "futura",
        _scope(db, attachment),
        actor["id"],
        graph,
        correlation_id=change.goal_id,
    )
    return project(current_tx(db, attachment)[change.goal_id])


def participate_tx(
    service: ControlPlane,
    db: sqlite3.Connection,
    actor: Record,
    purpose: Record,
    participation: GoalParticipation | None,
) -> Record:
    if participation:
        key = participation.goal_id
        thread = purpose["worker_thread_id"]
        bindings = [
            Binding(worker_thread_id=thread, purpose_version=purpose["version"], **link.model_dump())
            for link in participation.links
        ]
        decide_tx(
            service,
            db,
            actor,
            GoalUpdate(
                goal_id=key, expected_revision=participation.expected_revision, bindings=bindings
            ),
            participating_thread=thread,
        )
    graphs = current_tx(db, actor["_cao_attachment_id"])
    return related(graphs, purpose)


def _dependency_paths(definition: Record) -> tuple[Paths, Paths]:
    """Return potential downstream impact and the inputs needed on every route."""
    nodes = _index(definition["conditions"], "id")
    order = list(TopologicalSorter({k: node["inputs"] for k, node in nodes.items()}).static_order())
    required: Paths = {}
    for key in order:
        node = nodes[key]
        branches = [required[child] | {child} for child in node["inputs"]]
        if node["rule"] in {"any", "sum"}:
            # Contributions have no fixed upper bound. A threshold alone cannot
            # make an individual contribution compulsory.
            required[key] = set.intersection(*branches)
        else:
            required[key] = set().union(*branches)

    downstream: Paths = {k: set() for k in nodes}
    for key in reversed(order):
        for dep in nodes[key]["inputs"]:
            downstream[dep].add(key)
            downstream[dep].update(downstream[key])
    return downstream, required


def _dependency_kind(
    source: Record,
    target: Record,
    downstream: Paths,
    required: Paths,
) -> Literal["prerequisite", "alternative"] | None:
    if source["role"] == "use" or source["worker_thread_id"] == target["worker_thread_id"]:
        return None
    start, end = source["node"], target["node"]
    if start == end:
        if target["role"] == "use" or (source["role"] == "produce" and target["role"] == "verify"):
            return "prerequisite"
        return None
    if end in downstream[start]:
        return "prerequisite" if start in required[end] else "alternative"
    return None


def project(graph: Record) -> Record:
    """Keep a possible effect separate from a failed mandatory dependency."""
    states = graph["states"]
    downstream, required = _dependency_paths(graph["definition"])
    influence_reviews = []
    choices = graph["allocations"]
    reconsider = {
        k
        for k, v in choices.items()
        if v["basis"] != states[k]["version"] or v.get("influences_changed")
    }
    for edge in graph["definition"]["influences"]:
        source, target = edge["source"], edge["target"]
        targets = {target, *downstream[target]}
        affected = [b for b in graph["bindings"] if b["node"] in targets]
        changed = sorted(
            k
            for k in targets & choices.keys()
            if states[source]["version"] > choices[k]["revision"]
        )
        reconsider.update(changed)
        influence_reviews.append(
            {
                **edge,
                "source_status": states[source]["status"],
                "sources": [b for b in graph["bindings"] if b["node"] == source],
                "targets": sorted(targets),
                "bindings": affected,
                "reconsider": changed,
            }
        )
    gaps: list[str] = []
    seen: set[str] = set()

    def visit(key: str) -> None:
        if key in seen or states[key]["status"] == "met":
            return
        seen.add(key)
        if not states[key]["missing"]:
            gaps.append(key)
        for dep in states[key]["missing"]:
            visit(dep)

    visit(graph["definition"]["root"])
    participants = _goal_participants(graph)
    dependencies: dict[tuple[str, str, str, str], None] = {}
    for source in participants:
        for target in participants:
            if _dependency_kind(source, target, downstream, required):
                edge = (source["worker_thread_id"], source["node"], target["worker_thread_id"], target["node"])
                dependencies[edge] = None
    assigned = {b["node"] for b in graph["bindings"] if b["role"] != "use"}
    return {
        **graph,
        "unassigned": not graph["bindings"],
        "unassigned_gaps": [key for key in gaps if key not in assigned],
        "gaps": gaps,
        "impact": {k: sorted(v) for k, v in downstream.items() if v},
        "dependencies": [list(edge) for edge in dependencies],
        "required_inputs": {k: sorted(inputs) for k, inputs in required.items()},
        "affected_bindings": [b for b in graph["bindings"] if states[b["node"]].get("recheck")],
        "unobserved_options": [
            option for v in graph["allocations"].values() for option in v["untried"]
        ],
        "influence_reviews": influence_reviews,
        "reconsider": sorted(reconsider),
        "allocation_needed": sorted({b["node"] for b in graph["bindings"]} - choices.keys()),
    }


def related(graphs: Index, purpose: Record | None) -> dict[str, list[Record]]:
    if not purpose:
        return {}
    views = [
        project(g)
        for g in graphs.values()
        if any(
            b["worker_thread_id"] == purpose["worker_thread_id"]
            and b["purpose_version"] == purpose["version"]
            for b in g["bindings"]
        )
    ]
    return {"shared_goals": views} if views else {}


def require_continuation(graphs: Index, work_id: str, version: int) -> None:
    """Check the exact source version before continuing it or sealing its successor."""
    for goal in graphs.values():
        if any(
            c["work_item_id"] == work_id
            and c["goal_version"] == version
            and c["decision"] in {"pending", "unnecessary"}
            for c in goal["contributions"] + goal.get("unresolved_work", [])
        ):
            raise ConflictError(
                "Resolve the previous contribution before continuing this Work",
                reason_code="shared_reassessment_required",
                goal_id=goal["goal_id"],
            )


def seal_tx(
    service: ControlPlane,
    db: sqlite3.Connection,
    attachment: str | None,
    purpose: Record,
    link: Record,
    work_id: str,
    version: int,
) -> None:
    if not attachment:
        return
    graphs = current_tx(db, attachment)
    if version > 1:
        require_continuation(graphs, work_id, version - 1)
    for goal in graphs.values():
        roles = [
            b
            for b in goal["bindings"]
            if b["worker_thread_id"] == purpose["worker_thread_id"]
            and b["purpose_version"] == purpose["version"]
            and b["criterion_id"] in link["criterion_ids"]
        ]
        if any(
            c["work_item_id"] == work_id
            and c["goal_version"] == version - 1
            and c["decision"] in {"continue", "change"}
            and c["origin"] == "assignment"
            and c["node"] not in {b["node"] for b in roles}
            for c in goal["contributions"]
        ):
            raise ConflictError(
                "Align the binding with the reviewed condition before revising this Work",
                reason_code="shared_binding_changed",
                goal_id=goal["goal_id"],
            )
        if roles:
            required = {b["node"] for b in roles}
            missing = sorted(
                k
                for k in required
                if k not in goal["allocations"]
                or goal["allocations"][k]["basis"] != goal["states"][k]["version"]
            )
            if missing:
                raise ConflictError(
                    "Use cao_decide_shared_goal to record or refresh the allocation before dispatch",
                    reason_code="shared_allocation_required",
                    goal_id=goal["goal_id"],
                    expected_revision=goal["revision"],
                    nodes=missing,
                )
            service._event(
                db,
                "futura.assigned",
                "work_item",
                work_id,
                db.execute(
                    "SELECT principal_id FROM cao_session_attachments WHERE id=?", (attachment,)
                ).fetchone()[0],
                {
                    "goal_id": goal["goal_id"],
                    "revision": goal["revision"],
                    "goal_version": version,
                    "roles": roles,
                    "condition_versions": {
                        b["node"]: goal["states"][b["node"]]["version"] for b in roles
                    },
                    "allocations": [
                        v for k, v in goal["allocations"].items() if k in {b["node"] for b in roles}
                    ],
                },
            )


def work_tx(
    db: sqlite3.Connection,
    attachment: str | None,
    purpose: Record | None,
    work_id: str,
    version: int,
) -> dict[str, list[Record]]:
    graphs = current_tx(db, attachment)
    data = related(graphs, purpose)
    keys = {v["goal_id"] for v in data.get("shared_goals", [])}
    for goal in graphs.values():
        if goal["goal_id"] not in keys and any(
            c["work_item_id"] == work_id and c["goal_version"] == version
            for c in goal["contributions"] + goal.get("unresolved_work", [])
        ):
            data.setdefault("shared_goals", []).append(project(goal))
    frozen = assigned_tx(db, work_id, version)
    if frozen:
        data["assigned_goals"] = frozen
        keys = {v["goal_id"] for v in data.get("shared_goals", [])}
        data.setdefault("shared_goals", []).extend(
            project(graphs[g["goal_id"]])
            for g in frozen
            if g["goal_id"] in graphs and g["goal_id"] not in keys
        )
        for record in frozen:
            current = graphs.get(record["goal_id"], {}).get("states", {})
            record["current_contributions"] = [
                c
                for c in graphs.get(record["goal_id"], {}).get("contributions", [])
                if c["work_item_id"] == work_id and c["goal_version"] == version
            ]
            record["changed_conditions"] = [
                k
                for k, v in record["condition_versions"].items()
                if current.get(k, {}).get("version") != v
            ]
    return data


def assigned_tx(db: sqlite3.Connection, work_id: str, version: int) -> list[Record]:
    return [
        json.loads(r[0])
        for r in db.execute(
            """SELECT data_json FROM events WHERE
        aggregate_type='work_item' AND aggregate_id=? AND event_type='futura.assigned'
        AND data_json->>'goal_version'=?""",
            (work_id, version),
        )
    ]


def _goal_participants(graph: Record) -> list[Record]:
    """Conditions contributing to the root, including optional influences."""
    required = {graph["definition"]["root"]}
    predecessors = {k: set(s["basis"]) for k, s in graph["states"].items()}
    for edge in graph["definition"]["influences"]:
        predecessors[edge["target"]].add(edge["source"])
    pending = list(required)
    while pending:
        new = predecessors[pending.pop()] - required
        required.update(new)
        pending.extend(new)
    return [b for b in graph["bindings"] if b["node"] in required]


def represented_relations(
    graphs: Iterable[Record],
    worker_id: str,
    criteria: Collection[str],
) -> list[Relation]:
    """Index current criterion pairs by the actual directed paths in each goal."""
    relations: set[Relation] = set()
    for graph in graphs:
        active = _goal_participants(graph)
        local = [b for b in active if b["worker_thread_id"] == worker_id and b["criterion_id"] in criteria]
        if not local:
            continue
        downstream, required = _dependency_paths(graph["definition"])
        for peer in active:
            if peer["worker_thread_id"] == worker_id:
                continue
            for own in local:
                pair = (peer["worker_thread_id"], own["criterion_id"], peer["criterion_id"])
                relations.add((*pair, "local", "joint_outcome"))
                for direction, src, dst in (("peer", peer, own), ("local", own, peer)):
                    start, end = src["node"], dst["node"]
                    kind = _dependency_kind(src, dst, downstream, required)
                    if kind:
                        relations.add((*pair, direction, kind))
                        relations.add((*pair, direction, "enables"))
                    for edge in graph["definition"]["influences"]:
                        target = edge["target"]
                        if edge["source"] == start and (target == end or end in downstream[target]):
                            relations.add((*pair, direction, edge["effect"]))
    return sorted(relations)


def peer_purposes_tx(db: sqlite3.Connection, attachment: str, worker_id: str) -> list[Record]:
    """All other active purposes within the same principal and project."""
    peers = []
    for row in db.execute(
        """SELECT t.id FROM managed_worker_threads t
           JOIN managed_worker_specs s ON s.id=t.managed_spec_id
           JOIN cao_session_attachments src ON src.id=s.attachment_id
           JOIN cao_session_attachments dst ON dst.id=? AND dst.principal_id=src.principal_id
             AND dst.project_scope_digest=src.project_scope_digest
           WHERE t.state='active' AND t.id<>? AND dst.project_scope_digest<>''
           ORDER BY t.id""",
        (attachment, worker_id),
    ):
        peer, _ = readable_worker_purpose_tx(db, row[0])
        if not peer:
            continue
        contract = peer.get("contract", {})
        peers.append(
            {
                "worker_thread_id": row[0],
                "version": peer["version"],
                "purpose": peer["text"][:360],
                "outcome": contract.get("outcome", "")[:360],
                "conditions": {item["id"]: item["condition"] for item in contract.get("criteria", [])},
            }
        )
    return peers


def planning_tx(
    db: sqlite3.Connection,
    attachment: str,
    participation: GoalParticipation | None,
    worker_id: str,
) -> Record:
    peers = peer_purposes_tx(db, attachment, worker_id)
    context = {"peer_purposes": peers} if peers else {}
    if not participation:
        return {"shared_context": context} if context else {}
    goal = current_tx(db, attachment).get(participation.goal_id)
    if not goal or goal["revision"] != participation.expected_revision:
        raise ConflictError("Refresh the shared goal before planning")
    return {
        "shared_context": {
            **context,
            "goal": project(goal),
            "links": [b.model_dump() for b in participation.links],
        }
    }
