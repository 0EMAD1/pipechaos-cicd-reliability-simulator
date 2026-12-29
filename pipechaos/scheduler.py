"""In-process seeded simulation scheduler and Mermaid renderer for PipeChaos.

Executes a validated :class:`~pipechaos.dag.WorkflowDAG` in topological order
using an isolated :class:`random.Random` instance (no global RNG, no sleep, no
OS calls) to produce deterministic execution timelines and Mermaid flowchart
definitions highlighting the simulated critical path.
"""

from __future__ import annotations

import math
import random
from typing import Any

from .dag import WorkflowDAG

__all__ = [
    "simulate_workflow",
    "render_mermaid",
]

_MIN_STEP_DURATION = 0.001
_DURATION_TOLERANCE = 1e-9
_SCHEMA_VERSION = "1.0"


def _compute_simulated_critical_path(
    topo_order: list[str],
    needs_by_job: dict[str, list[str]],
    end_by_job: dict[str, float],
) -> tuple[list[str], float]:
    """Compute the simulated critical path via forward DP with lexicographic tie-breaking."""
    if not topo_order:
        return [], 0.0

    predecessor: dict[str, str | None] = {}
    best_end_id: str | None = None
    best_end_time = -1.0

    for job_id in topo_order:
        deps = needs_by_job[job_id]
        best_pred_id: str | None = None
        best_pred_end = -1.0

        for dep_id in sorted(deps):
            dep_end = end_by_job[dep_id]
            if (
                best_pred_id is None
                or dep_end > best_pred_end + _DURATION_TOLERANCE
                or (
                    abs(dep_end - best_pred_end) <= _DURATION_TOLERANCE
                    and dep_id < best_pred_id
                )
            ):
                best_pred_id = dep_id
                best_pred_end = dep_end

        predecessor[job_id] = best_pred_id

        job_end = end_by_job[job_id]
        if (
            best_end_id is None
            or job_end > best_end_time + _DURATION_TOLERANCE
            or (
                abs(job_end - best_end_time) <= _DURATION_TOLERANCE
                and job_id < best_end_id
            )
        ):
            best_end_id = job_id
            best_end_time = job_end

    path: list[str] = []
    cursor = best_end_id
    while cursor is not None:
        path.append(cursor)
        cursor = predecessor[cursor]
    path.reverse()

    return path, round(best_end_time, 3)


def _escape_mermaid_label(text: str) -> str:
    """Escape characters that would break a Mermaid quoted flowchart label."""
    return (
        text.replace("\r\n", " ")
        .replace("\r", " ")
        .replace("\n", " ")
        .replace('"', "#quot;")
    )


def simulate_workflow(
    dag: WorkflowDAG,
    seed: int = 0,
    jitter_ratio: float = 0.15,
    *, step_effects=None,
) -> dict[str, Any]:
    """Simulate workflow execution deterministically using an isolated RNG.

    Args:
        dag: Validated :class:`WorkflowDAG` produced by ``build_dag``.
        seed: Integer seed for the isolated :class:`random.Random` instance.
        jitter_ratio: Non-negative finite multiplicative jitter bound applied
            uniformly in ``[-jitter_ratio, jitter_ratio]`` to each step's
            nominal duration.

    Returns:
        A JSON-serializable execution timeline dictionary matching schema
        version ``"1.0"``.
    """
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise ValueError(f"seed must be an int, got {type(seed).__name__}")
    if (
        isinstance(jitter_ratio, bool)
        or not isinstance(jitter_ratio, (int, float))
        or not math.isfinite(jitter_ratio)
        or jitter_ratio < 0.0
    ):
        raise ValueError(
            f"jitter_ratio must be a finite number >= 0, got {jitter_ratio!r}"
        )

    jitter = float(jitter_ratio)
    rng = random.Random(seed)

    end_by_job: dict[str, float] = {}
    needs_by_job: dict[str, list[str]] = {}
    status_by_job: dict[str, str] = {}
    job_records: list[dict[str, Any]] = []

    for job_id in dag.topo_order:
        if job_id not in dag.nodes:
            raise ValueError(f"Job '{job_id}' in topo_order not found in DAG nodes")
        job = dag.nodes[job_id]

        missing_deps = [dep for dep in job.needs if dep not in end_by_job]
        if missing_deps:
            raise ValueError(
                f"Job '{job_id}' depends on unscheduled job(s): "
                + ", ".join(missing_deps)
            )

        job_start = round(
            max((end_by_job[dep] for dep in job.needs), default=0.0),
            3,
        )
        step_cursor = job_start
        step_records: list[dict[str, Any]] = []

        job_status = "skipped" if any(status_by_job[dep] != "succeeded" for dep in job.needs) else "succeeded"
        for step in job.steps:
            nominal_duration = float(step.duration_seconds)
            factor = 1.0 + rng.uniform(-jitter, jitter)
            step_duration = max(_MIN_STEP_DURATION, round(nominal_duration * factor, 3))
            events = []
            step_status = "succeeded"
            if job_status != "succeeded":
                step_duration, step_status = 0, "skipped"
            elif step_effects is not None:
                step_duration, step_status, events = step_effects(job, step, step_duration)
                if step_status == "failed":
                    job_status = "failed"
            step_start = round(step_cursor, 3)
            step_end = round(step_start + step_duration, 3)
            step_cursor = step_end

            step_records.append(
                {
                    "id": step.id,
                    "name": step.name,
                    "start_seconds": step_start,
                    "end_seconds": step_end,
                    "duration_seconds": step_duration,
                    "nominal_duration_seconds": nominal_duration,
                    "timeout_minutes": step.timeout_minutes,
                    "cache_key": step.cache_key,
                    "retries": step.retries,
                    "status": step_status,
                    **({"faults":events} if events else {}),
                }
            )

        job_end = round(step_cursor, 3)
        job_duration = round(job_end - job_start, 3)
        status_by_job[job_id] = job_status
        end_by_job[job_id] = job_end
        needs_by_job[job_id] = list(job.needs)

        job_records.append(
            {
                "id": job.id,
                "base_job_id": job.base_job_id,
                "matrix_values": dict(sorted(job.matrix_values.items())),
                "needs": list(job.needs),
                "timeout_minutes": job.timeout_minutes,
                "cache_key": job.cache_key,
                "retries": job.retries,
                "start_seconds": job_start,
                "end_seconds": job_end,
                "duration_seconds": job_duration,
                "status": job_status,
                "on_critical_path": False,
                "steps": step_records,
            }
        )

    simulated_critical_path, total_duration_seconds = _compute_simulated_critical_path(
        dag.topo_order,
        needs_by_job,
        end_by_job,
    )
    critical_job_ids = set(simulated_critical_path)
    for record in job_records:
        record["on_critical_path"] = record["id"] in critical_job_ids

    edges = [
        {"from": src, "to": dst}
        for src, dst in sorted(dag.edges)
    ]

    return {
        "schema_version": _SCHEMA_VERSION,
        "workflow_name": dag.name,
        "seed": seed,
        "jitter_ratio": jitter,
        "topo_order": list(dag.topo_order),
        "edges": edges,
        "nominal_critical_path": list(dag.critical_path),
        "nominal_critical_path_duration_seconds": round(
            float(dag.critical_path_duration_seconds), 3
        ),
        "simulated_critical_path": simulated_critical_path,
        "total_duration_seconds": total_duration_seconds,
        "jobs": job_records,
    }


def render_mermaid(timeline: dict[str, Any]) -> str:
    """Render a simulated execution timeline as a deterministic Mermaid flowchart.

    Uses ``flowchart LR`` with stable node aliases (``n0``, ``n1``, ...),
    quoted labels containing each job ID and rounded duration, and styling
    highlighting jobs and edges on the simulated critical path.
    """
    if not isinstance(timeline, dict) or not isinstance(timeline.get("jobs"), list):
        raise ValueError("timeline must be a dict containing a 'jobs' list")

    jobs_by_id: dict[str, dict[str, Any]] = {}
    for job in timeline["jobs"]:
        if not isinstance(job, dict) or not isinstance(job.get("id"), str):
            raise ValueError("Each job entry in timeline['jobs'] must be a dict with string 'id'")
        jobs_by_id[job["id"]] = job

    raw_topo = timeline.get("topo_order")
    ordered_ids: list[str] = []
    seen: set[str] = set()
    if isinstance(raw_topo, list):
        for job_id in raw_topo:
            if isinstance(job_id, str) and job_id in jobs_by_id and job_id not in seen:
                ordered_ids.append(job_id)
                seen.add(job_id)
    for job_id in sorted(jobs_by_id):
        if job_id not in seen:
            ordered_ids.append(job_id)
            seen.add(job_id)

    alias_by_id = {job_id: f"n{index}" for index, job_id in enumerate(ordered_ids)}
    order_index = {job_id: index for index, job_id in enumerate(ordered_ids)}

    raw_critical_path = timeline.get("simulated_critical_path")
    critical_path = (
        [jid for jid in raw_critical_path if isinstance(jid, str)]
        if isinstance(raw_critical_path, list)
        else []
    )
    critical_nodes: set[str] = set(critical_path)
    for job_id, job in jobs_by_id.items():
        if job.get("on_critical_path"):
            critical_nodes.add(job_id)

    critical_edges: set[tuple[str, str]] = {
        (critical_path[i], critical_path[i + 1])
        for i in range(len(critical_path) - 1)
    }

    lines: list[str] = ["flowchart LR"]

    for job_id in ordered_ids:
        job = jobs_by_id[job_id]
        duration = round(float(job.get("duration_seconds", 0.0)), 3)
        label = _escape_mermaid_label(f"{job_id} ({duration:.3f}s)")
        lines.append(f'    {alias_by_id[job_id]}["{label}"]')

    edge_pairs: list[tuple[str, str]] = []
    raw_edges = timeline.get("edges")
    if isinstance(raw_edges, list):
        for edge in raw_edges:
            if (
                not isinstance(edge, dict)
                or not isinstance(edge.get("from"), str)
                or not isinstance(edge.get("to"), str)
            ):
                raise ValueError("Each edge entry must be a dict with string 'from' and 'to'")
            src, dst = edge["from"], edge["to"]
            if src not in alias_by_id or dst not in alias_by_id:
                raise ValueError(f"Edge references unknown job ID: {src!r} -> {dst!r}")
            edge_pairs.append((src, dst))
    else:
        for job_id in ordered_ids:
            needs = jobs_by_id[job_id].get("needs", [])
            if isinstance(needs, list):
                for dep in needs:
                    if isinstance(dep, str) and dep in alias_by_id:
                        edge_pairs.append((dep, job_id))

    edge_pairs = sorted(
        set(edge_pairs),
        key=lambda pair: (order_index[pair[0]], order_index[pair[1]], pair[0], pair[1]),
    )

    critical_edge_indices: list[int] = []
    for idx, (src, dst) in enumerate(edge_pairs):
        lines.append(f"    {alias_by_id[src]} --> {alias_by_id[dst]}")
        if (src, dst) in critical_edges:
            critical_edge_indices.append(idx)

    critical_aliases = [
        alias_by_id[job_id] for job_id in ordered_ids if job_id in critical_nodes
    ]
    if critical_aliases:
        lines.append(
            "    classDef critical stroke:#d93025,stroke-width:3px,fill:#fce8e6,color:#202124"
        )
        lines.append(f"    class {','.join(critical_aliases)} critical")

    for idx in critical_edge_indices:
        lines.append(f"    linkStyle {idx} stroke:#d93025,stroke-width:3px")

    return "\n".join(lines) + "\n"
