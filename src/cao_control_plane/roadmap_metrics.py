"""Geometry and contribution accounting for a validated, single-project plan."""

from collections.abc import Iterable
from copy import deepcopy
from graphlib import TopologicalSorter
from math import dist, fsum, hypot, isfinite, sqrt
from typing import Any, NamedTuple

Plan = dict[str, Any]


class _Endpoint(NamedTuple):
    x: float | None = None
    y: float | None = None
    z: float | None = None
    scale: float = 1.0


class _Graph:
    def __init__(self, plan: Plan):
        self.root: str = plan["root"]
        self.nodes = {n["id"]: n for n in plan["nodes"]}
        self.parents: dict[str, set[str]] = {key: set() for key in self.nodes}
        choices: dict[tuple[str, str], list[str]] = {}
        self.targets: dict[str, set[str]] = {key: set() for key in self.nodes}
        for edge in plan["edges"]:
            target, source = edge["target"], edge["source"]
            self.targets[source].add(target)
            if edge["relation"] == "requires":
                self.parents[target].add(source)
            elif edge["relation"] == "alternative":
                selected = choices.setdefault((target, edge["group"]), [])
                if edge["selected"] is True:
                    selected.append(source)

        self.unresolved = set()
        for (target, _), selected in choices.items():
            if len(selected) == 1:
                self.parents[target].update(selected)
            else:
                self.unresolved.add(target)

        self.order = list(TopologicalSorter(self.parents).static_order())
        self.required = {self.root}
        for key in reversed(self.order):
            if key in self.required:
                self.required.update(self.parents[key])

    def scores(self, key: str) -> tuple[float | None, float | None]:
        node = self.nodes[key]
        if key == self.root:
            return 0, 0
        if node["kind"] == "goal":
            return node["y"], 0
        owner = node["owner"]
        return (0 if owner == self.root else self.nodes[owner]["y"]), node["z"]

    def weights(self) -> dict[str, float] | None:
        if self.required & self.unresolved:
            return None
        weights = {}
        for key in self.required:
            if self.nodes[key]["kind"] == "task":
                y, z = self.scores(key)
                if y is None or z is None:
                    return None
                weights[key] = hypot(1, y, z)
        return weights

    def endpoint(self, progress: "_Progress") -> _Endpoint:
        if progress.complete:
            return _Endpoint(0.0, 0.0, 0.0)
        if progress.remaining is None or progress.unit is None:
            return _Endpoint()
        pending, unit, radius = progress.pending, progress.unit, progress.radius
        # Work in rating units before scaling to avoid squaring extreme unit values.
        ys, zs = [], []
        for key in pending:
            y, z = self.scores(key)
            assert y is not None and z is not None  # weights validated all required axes
            ys.append(y)
            zs.append(z)
        y_sum, z_sum = fsum(ys), fsum(zs)
        # A required goal may depend solely on work owned by another goal.
        # Reserve its height once, without adding any work to the radius.
        height = y_sum
        for key in self.required:
            node = self.nodes[key]
            if (
                key != self.root
                and node["kind"] == "goal"
                and node["status"] != "met"
                and node["y"] is not None
            ):
                height = max(height, node["y"])
        count = len(pending)
        provisional = hypot(count, height, z_sum)
        if height > y_sum and provisional > radius:
            # Scale the whole provisional vector onto the sphere. Its positive
            # X component is the exact solution without subtractive cancellation.
            scale = radius / provisional
            span = count * scale
        else:
            # With no extra height the triangle inequality guarantees a fit.
            scale = 1.0
            transverse = hypot(height, z_sum)
            span = sqrt((radius - transverse) * (radius + transverse))
        axis_unit = unit * scale
        return _Endpoint(unit * span, axis_unit * height, axis_unit * z_sum, scale)

    def positions(self, span: float | None, met: set[str]) -> dict[str, float]:
        """Reserve one interval before the leftmost outstanding prerequisite."""
        positions = dict.fromkeys(met, 0.0)
        if span is None or span == 0:
            return positions
        # Geometry includes unselected branches. Scoring still uses only required.
        # Visit results first so every shared prerequisite clears all its results.
        depth: dict[str, int] = {}
        for key in TopologicalSorter(self.targets).static_order():
            if key in met:
                continue
            if key == self.root:
                depth[key] = 0
            else:
                depth[key] = 1 + max((depth[t] for t in self.targets[key] - met), default=0)
        intervals = max(depth.values()) + 1
        for key, level in depth.items():
            positions[key] = span * ((intervals - level) / intervals)
        return positions


def path_length(edges: Iterable[dict[str, Any]]) -> float | None:
    """Sum a caller-selected contiguous path of projected edges."""
    lengths = []
    previous = None
    for edge in edges:
        if previous is not None and previous != edge["source"]:
            raise ValueError("disconnected path")
        if edge["length"] is None:
            return None
        lengths.append(edge["length"])
        previous = edge["target"]
    return fsum(lengths)


def initial_unit(plan: Plan) -> float | None:
    """Calculate once at agreement, including already confirmed contributions."""
    weights = _Graph(plan).weights()
    return 100 / fsum(weights.values()) if weights else None


def _percent(done: float, total: float) -> float | None:
    # The last task alone cannot confirm the outcome.
    return 100 * (done / total) if done < total else None


class _Progress:
    """One plan revision. Predictions never feed back into confirmed totals."""

    def __init__(self, graph: _Graph, plan: Plan):
        self.met = {k for k, n in graph.nodes.items() if n["status"] == "met"}
        self.complete = graph.root in self.met
        self.available = {
            key
            for key in graph.required - self.met - graph.unresolved
            if not self.complete and graph.parents[key] <= self.met
        }
        weights = graph.weights()
        self.unit: float | None = plan["unit"]
        self.pending = {k: w for k, w in (weights or {}).items() if k not in self.met}
        self.confirmation_pending = not self.complete and weights is not None and not self.pending
        self.total = fsum(weights.values()) if weights else 0.0
        self.done = fsum(w for k, w in weights.items() if k in self.met) if weights else 0.0
        self.radius = fsum(self.pending.values())
        self.percent = 100.0 if self.complete else _percent(self.done, self.total)
        self.remaining: float | None = None
        if self.complete:
            self.remaining = 0.0
        elif self.pending and self.unit is not None:
            value = self.unit * self.radius
            if isfinite(value) and value > 0:
                self.remaining = value

    def preview(self, key: str) -> float | None:
        if key not in self.available or key not in self.pending or len(self.pending) == 1:
            return None
        return _percent(self.done + self.pending[key], self.total)

    def contribution(self, key: str) -> float | None:
        if self.remaining and self.unit is not None and key in self.pending:
            return self.unit * self.pending[key]
        return None


_Point = tuple[float, float, float]


def _project_nodes(
    graph: _Graph, progress: _Progress, endpoint: _Endpoint, positions: dict[str, float]
) -> dict[str, _Point]:
    axis_unit = progress.unit * endpoint.scale if progress.unit is not None else None
    # Freeze ratings before replacing any goal coordinates in the projection.
    ratings = {key: graph.scores(key) for key in graph.nodes}
    points = {}
    for key, node in graph.nodes.items():
        x = positions.get(key)
        score_y, score_z = ratings[key]
        y: float | None
        z: float | None
        if key in progress.met:
            # Confirmed outcomes form one current state. Ratings remain separate.
            y, z = 0.0, 0.0
        elif key == graph.root:
            y, z = endpoint.y, endpoint.z
        else:
            y = axis_unit * score_y if axis_unit is not None and score_y is not None else None
            z = axis_unit * score_z if axis_unit is not None and score_z is not None else None
        if x is not None and y is not None and z is not None:
            points[key] = (x, y, z)
        node.update(
            contribution_distance=progress.contribution(key),
            input_y=node["y"],
            input_z=node["z"],
            score_y=score_y,
            score_z=score_z,
            x=x,
            y=y,
            z=z,
            required=key in graph.required,
            available=key in progress.available,
            distance=hypot(*points[key]) if key in points else None,
            remaining_x=endpoint.x - x if endpoint.x is not None and x is not None else None,
            preview=progress.preview(key),
        )
    return points


def _project_edges(
    edges: list[Plan], graph: _Graph, progress: _Progress, points: dict[str, _Point]
) -> None:
    for edge in edges:
        source, target = edge["source"], edge["target"]
        selected = edge["relation"] == "requires" or (
            edge["relation"] == "alternative" and edge["selected"] is True
        )
        if target in progress.met:
            state = "history"
        elif (
            progress.complete
            or not selected
            or target not in graph.required
            or source not in graph.parents[target]
        ):
            state = "inactive"
        elif progress.remaining is None:
            state = "pending"
        else:
            state = "from_current" if source in progress.met else "remaining"
        edge["route_state"] = state
        start, end = points.get(source), points.get(target)
        edge["length"] = dist(start, end) if start and end else None


def project_roadmap(plan: Plan) -> Plan:
    """Return a detached projection. Only the supplied facts establish completion."""
    result = deepcopy(plan)
    graph = _Graph(result)
    progress = _Progress(graph, result)
    endpoint = graph.endpoint(progress)
    positions = graph.positions(endpoint.x, progress.met)
    result.update(
        remaining=progress.remaining,
        yz_scale=endpoint.scale,
        progress=progress.percent,
        confirmation_pending=progress.confirmation_pending,
    )
    points = _project_nodes(graph, progress, endpoint, positions)
    result["current"] = {
        "x": 0.0,
        "y": 0.0,
        "z": 0.0,
        "met": sorted(progress.met),
        "next": sorted(k for k in progress.available if positions.get(k, 0) > 0),
    }
    _project_edges(result["edges"], graph, progress, points)
    return result
