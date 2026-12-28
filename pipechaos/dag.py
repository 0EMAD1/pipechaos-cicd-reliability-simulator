"""DAG construction, matrix expansion, cycle detection, and critical-path analysis.

Converts validated PipeChaos workflow manifests into deterministic directed
acyclic graphs using Python stdlib only. Supports Cartesian matrix expansion
with ``${{ matrix.<axis> }}`` substitution, closed cycle-path detection via
sorted iterative DFS, stable lexicographic Kahn topological ordering via
``heapq``, and forward-pass nominal critical-path computation.
"""

from __future__ import annotations

from dataclasses import dataclass
import heapq
import itertools
import re
from typing import Any

from .parser import CycleError, ManifestValidationError, validate_manifest

__all__ = [
    "StepSpec",
    "JobNode",
    "WorkflowDAG",
    "expand_matrix_jobs",
    "detect_cycle",
    "topological_sort",
    "compute_critical_path",
    "build_dag",
]

_MATRIX_REF_RE = re.compile(r"\$\{\{\s*matrix\.([^}\s]+)\s*\}\}")
_DURATION_TOLERANCE = 1e-9


@dataclass
class StepSpec:
    """Normalized step definition within a job node."""

    id: str
    name: str
    duration_seconds: float
    timeout_minutes: float | None
    cache_key: str | None
    retries: int


@dataclass
class JobNode:
    """Concrete job node in the expanded workflow DAG."""

    id: str
    base_job_id: str
    matrix_values: dict[str, str | int | bool]
    needs: list[str]
    steps: list[StepSpec]
    timeout_minutes: float | None
    cache_key: str | None
    retries: int
    base_duration_seconds: float


@dataclass
class WorkflowDAG:
    """Validated, topologically ordered workflow DAG with nominal critical path."""

    name: str
    nodes: dict[str, JobNode]
    edges: list[tuple[str, str]]
    topo_order: list[str]
    critical_path: list[str]
    critical_path_duration_seconds: float


def _format_matrix_value(value: str | int | bool) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _substitute_matrix(
    text: str | None,
    matrix_values: dict[str, str | int | bool],
    job_id: str,
) -> str | None:
    if text is None:
        return None

    def _replace(match: re.Match[str]) -> str:
        axis = match.group(1)
        if axis not in matrix_values:
            raise ManifestValidationError(
                f"job {job_id!r} references unknown matrix axis {axis!r}"
            )
        return _format_matrix_value(matrix_values[axis])

    return _MATRIX_REF_RE.sub(_replace, text)


def _build_steps(
    raw_steps: list[dict[str, Any]],
    matrix_values: dict[str, str | int | bool],
    job_id: str,
) -> list[StepSpec]:
    steps: list[StepSpec] = []
    for raw_step in raw_steps:
        step_id = raw_step["id"]
        raw_name = raw_step["name"]
        substituted_name = _substitute_matrix(raw_name, matrix_values, job_id)
        name = step_id if substituted_name is None else substituted_name
        raw_cache_key = raw_step["cache_key"]
        cache_key = _substitute_matrix(raw_cache_key, matrix_values, job_id)
        raw_timeout = raw_step["timeout_minutes"]
        timeout_minutes = None if raw_timeout is None else float(raw_timeout)
        steps.append(
            StepSpec(
                id=step_id,
                name=name,
                duration_seconds=float(raw_step["duration_seconds"]),
                timeout_minutes=timeout_minutes,
                cache_key=cache_key,
                retries=int(raw_step["retries"]),
            )
        )
    return steps


def _expand_validated_matrix_jobs(validated: dict[str, Any]) -> dict[str, JobNode]:
    raw_jobs: dict[str, dict[str, Any]] = validated["jobs"]
    expanded_map: dict[str, list[str]] = {}
    pending_nodes: list[
        tuple[str, str, dict[str, str | int | bool], list[str], dict[str, Any]]
    ] = []
    seen_ids: set[str] = set()

    for base_job_id in sorted(raw_jobs):
        job_spec = raw_jobs[base_job_id]
        matrix: dict[str, list[str | int | bool]] = job_spec["matrix"]
        raw_needs: list[str] = list(job_spec["needs"])

        if matrix:
            matrix_keys = sorted(matrix)
            value_lists = [matrix[key] for key in matrix_keys]
            instance_ids: list[str] = []
            for combination in itertools.product(*value_lists):
                matrix_values = dict(zip(matrix_keys, combination))
                label = ",".join(
                    f"{key}={_format_matrix_value(matrix_values[key])}"
                    for key in matrix_keys
                )
                instance_id = f"{base_job_id}[{label}]"
                if instance_id in seen_ids:
                    raise ManifestValidationError(
                        f"duplicate expanded job id {instance_id!r}"
                    )
                seen_ids.add(instance_id)
                instance_ids.append(instance_id)
                pending_nodes.append(
                    (instance_id, base_job_id, matrix_values, raw_needs, job_spec)
                )
            expanded_map[base_job_id] = sorted(instance_ids)
        else:
            if base_job_id in seen_ids:
                raise ManifestValidationError(
                    f"duplicate expanded job id {base_job_id!r}"
                )
            seen_ids.add(base_job_id)
            expanded_map[base_job_id] = [base_job_id]
            pending_nodes.append(
                (base_job_id, base_job_id, {}, raw_needs, job_spec)
            )

    nodes: dict[str, JobNode] = {}
    for instance_id, base_job_id, matrix_values, raw_needs, job_spec in pending_nodes:
        expanded_needs_set: set[str] = set()
        for dep in raw_needs:
            if dep not in expanded_map:
                raise ManifestValidationError(
                    f"job {base_job_id!r} needs unknown job {dep!r}"
                )
            expanded_needs_set.update(expanded_map[dep])

        steps = _build_steps(job_spec["steps"], matrix_values, instance_id)
        cache_key = _substitute_matrix(
            job_spec["cache_key"], matrix_values, instance_id
        )
        raw_timeout = job_spec["timeout_minutes"]
        timeout_minutes = None if raw_timeout is None else float(raw_timeout)
        base_duration = round(sum((step.duration_seconds for step in steps), 0.0), 3)

        nodes[instance_id] = JobNode(
            id=instance_id,
            base_job_id=base_job_id,
            matrix_values=dict(matrix_values),
            needs=sorted(expanded_needs_set),
            steps=steps,
            timeout_minutes=timeout_minutes,
            cache_key=cache_key,
            retries=int(job_spec["retries"]),
            base_duration_seconds=base_duration,
        )

    return dict(sorted(nodes.items()))


def expand_matrix_jobs(manifest: dict[str, Any]) -> dict[str, JobNode]:
    """Expand matrix jobs via Cartesian product and rewrite downstream needs.

    Matrix axes are processed in sorted order to produce deterministic IDs of
    the form ``"{job_id}[{k1}={v1},{k2}={v2}]"``. Substitutes
    ``"${{ matrix.<axis> }}"`` in job ``cache_key`` and step ``name`` and
    ``cache_key``. Downstream ``needs`` referencing a matrix job are rewritten
    to depend on all sorted expanded instances of that job.
    """
    validated = validate_manifest(manifest)
    return _expand_validated_matrix_jobs(validated)


def _build_adjacency(nodes: dict[str, JobNode]) -> dict[str, list[str]]:
    adj_sets: dict[str, set[str]] = {node_id: set() for node_id in sorted(nodes)}
    for node_id in sorted(nodes):
        for dep in nodes[node_id].needs:
            if dep not in nodes:
                raise ManifestValidationError(
                    f"job {node_id!r} needs unknown job {dep!r}"
                )
            adj_sets[dep].add(node_id)
    return {node_id: sorted(neighbors) for node_id, neighbors in adj_sets.items()}


def detect_cycle(nodes: dict[str, JobNode]) -> list[str] | None:
    """Detect a directed cycle using deterministic sorted DFS.

    Returns a closed path ``[a, b, ..., a]`` when a cycle exists, or ``None``.
    """
    adj = _build_adjacency(nodes)
    # 0 = unvisited, 1 = visiting (on active stack), 2 = finished
    state: dict[str, int] = {node_id: 0 for node_id in adj}

    for start in adj:
        if state[start] != 0:
            continue
        state[start] = 1
        stack: list[str] = [start]
        stack_index: dict[str, int] = {start: 0}
        iter_pos: list[int] = [0]

        while stack:
            current = stack[-1]
            idx = iter_pos[-1]
            neighbors = adj[current]
            if idx < len(neighbors):
                nxt = neighbors[idx]
                iter_pos[-1] = idx + 1
                nxt_state = state[nxt]
                if nxt_state == 1:
                    return stack[stack_index[nxt] :] + [nxt]
                if nxt_state == 0:
                    state[nxt] = 1
                    stack_index[nxt] = len(stack)
                    stack.append(nxt)
                    iter_pos.append(0)
            else:
                stack.pop()
                iter_pos.pop()
                del stack_index[current]
                state[current] = 2

    return None


def topological_sort(nodes: dict[str, JobNode]) -> list[str]:
    """Compute stable lexicographic topological order using Kahn's algorithm.

    Uses a ``heapq`` min-heap for deterministic tie-breaking and raises
    ``CycleError(cycle_path)`` when the graph contains a cycle.
    """
    adj = _build_adjacency(nodes)
    in_degree: dict[str, int] = {node_id: 0 for node_id in adj}
    for neighbors in adj.values():
        for nxt in neighbors:
            in_degree[nxt] += 1

    heap: list[str] = [node_id for node_id, deg in in_degree.items() if deg == 0]
    heapq.heapify(heap)

    order: list[str] = []
    while heap:
        current = heapq.heappop(heap)
        order.append(current)
        for nxt in adj[current]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                heapq.heappush(heap, nxt)

    if len(order) != len(adj):
        cycle_path = detect_cycle(nodes)
        raise CycleError([] if cycle_path is None else cycle_path)

    return order


def compute_critical_path(
    nodes: dict[str, JobNode],
    topo_order: list[str],
) -> tuple[list[str], float]:
    """Compute the nominal critical path and total duration via forward DP.

    Breaks duration ties lexicographically across full candidate paths and
    rounds the resulting duration to 3 decimal places.
    """
    if not nodes and not topo_order:
        return [], 0.0
    if nodes and not topo_order:
        raise ManifestValidationError("topo_order must not be empty for a non-empty DAG")

    finish_time: dict[str, float] = {}
    paths: dict[str, list[str]] = {}

    for node_id in topo_order:
        if node_id not in nodes:
            raise ManifestValidationError(
                f"topo_order contains unknown node {node_id!r}"
            )
        if node_id in paths:
            raise ManifestValidationError(
                f"topo_order contains duplicate node {node_id!r}"
            )

        node = nodes[node_id]
        deps = sorted(set(node.needs))
        if not deps:
            start_time = 0.0
            best_path = [node_id]
        else:
            best_dep_finish = -1.0
            best_dep_path: list[str] | None = None
            for dep in deps:
                if dep not in finish_time:
                    raise ManifestValidationError(
                        f"node {node_id!r} appears before dependency {dep!r} in topo_order"
                    )
                dep_finish = finish_time[dep]
                dep_path = paths[dep]
                if (
                    best_dep_path is None
                    or dep_finish > best_dep_finish + _DURATION_TOLERANCE
                    or (
                        abs(dep_finish - best_dep_finish) <= _DURATION_TOLERANCE
                        and dep_path < best_dep_path
                    )
                ):
                    best_dep_finish = dep_finish
                    best_dep_path = dep_path
            start_time = best_dep_finish
            best_path = best_dep_path + [node_id]

        finish_time[node_id] = start_time + node.base_duration_seconds
        paths[node_id] = best_path

    best_overall_finish = -1.0
    best_overall_path: list[str] = []
    for node_id in topo_order:
        candidate_finish = finish_time[node_id]
        candidate_path = paths[node_id]
        if (
            not best_overall_path
            or candidate_finish > best_overall_finish + _DURATION_TOLERANCE
            or (
                abs(candidate_finish - best_overall_finish) <= _DURATION_TOLERANCE
                and candidate_path < best_overall_path
            )
        ):
            best_overall_finish = candidate_finish
            best_overall_path = candidate_path

    return best_overall_path, round(best_overall_finish, 3)


def build_dag(manifest: dict[str, Any]) -> WorkflowDAG:
    """Validate a manifest, expand matrices, sort topologically, and find critical path."""
    validated = validate_manifest(manifest)
    nodes = _expand_validated_matrix_jobs(validated)
    edges: list[tuple[str, str]] = sorted(
        (dep, node_id) for node_id, node in nodes.items() for dep in set(node.needs)
    )
    topo_order = topological_sort(nodes)
    critical_path, critical_path_duration = compute_critical_path(nodes, topo_order)
    return WorkflowDAG(
        name=validated["name"],
        nodes=nodes,
        edges=edges,
        topo_order=topo_order,
        critical_path=critical_path,
        critical_path_duration_seconds=critical_path_duration,
    )
