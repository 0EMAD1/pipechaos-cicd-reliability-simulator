"""Validated synthetic CI faults. No commands, processes or I/O are injected."""
import json
import math
import random
from pathlib import Path

from .parser import parse_yaml_subset
from .scheduler import simulate_workflow

FAULTS = {
    "exit_code": ("code", 1), "timeout": ("seconds", 10),
    "io_latency": ("multiplier", 2), "cache_corruption": ("seconds", 5),
    "oom": (None, None), "skip_upstream": (None, None),
}


def number(value, minimum, maximum, label):
    if type(value) not in (float, int) or not minimum <= value <= maximum:
        raise ValueError(f"{label} must be between {minimum} and {maximum}")
    return value


def load_suite(path, dag):
    path = Path(path)
    with path.open(encoding="utf-8") as stream:
        text = stream.read(262145)
    if len(text) > 262144:
        raise ValueError("chaos suite exceeds 256 KiB")
    raw = json.loads(text) if path.suffix.lower() == ".json" else parse_yaml_subset(text)
    if not isinstance(raw, dict) or set(raw) != {"scenarios"} or not isinstance(raw["scenarios"], list):
        raise ValueError("chaos suite must contain a scenarios list")
    scenarios = {}
    if not 1 <= len(raw["scenarios"]) <= 32:
        raise ValueError("specify 1 to 32 scenarios")
    for entry in raw["scenarios"]:
        if not isinstance(entry, dict) or set(entry) != {"name", "faults"}:
            raise ValueError("each scenario requires name and faults")
        name, rules = entry["name"], entry["faults"]
        if not isinstance(name, str) or not name.strip() or name in scenarios:
            raise ValueError("scenario names must be nonempty and unique")
        if not isinstance(rules, list) or not 1 <= len(rules) <= 32:
            raise ValueError(f"{name}: specify 1 to 32 faults")
        resolved = []
        for rule in rules:
            if not isinstance(rule, dict):
                raise ValueError(f"{name}: fault must be an object")
            kind, job, step = (rule.get(key) for key in ("type", "job", "step"))
            if not isinstance(kind, str) or kind not in FAULTS or not all(isinstance(value, str) for value in (job, step)):
                raise ValueError(f"{name}: valid type, job and step are required")
            parameter, default = FAULTS[kind]
            allowed = {"type", "job", "step", "probability"}
            if parameter:
                allowed.add(parameter)
            if set(rule) - allowed:
                raise ValueError(f"{name}: unexpected parameters for {kind}")
            targets = {(node.id, item.id) for node in dag.nodes.values()
                       if job in (node.id, node.base_job_id) for item in node.steps if item.id == step}
            if not targets:
                raise ValueError(f"{name}: no matching step {job}/{step}")
            probability = number(rule.get("probability"), 0, 1, "probability")
            value = rule.get(parameter, default)
            if kind == "exit_code":
                if type(value) is not int or not 1 <= value <= 255:
                    raise ValueError("exit code must be an integer from 1 to 255")
            elif parameter:
                value = number(value, 1 if kind == "io_latency" else 0, 3600, parameter)
            resolved.append((kind, targets, probability, value))
        scenarios[name] = resolved
    return scenarios


def trial(dag, rules, seed, jitter):
    rng = random.Random(seed)
    selected = {}
    for kind, targets, probability, value in rules:
        for target in sorted(targets):
            if rng.random() < probability:
                selected.setdefault(target, []).append((kind, value))

    def effects(job, step, duration):
        events = []
        for kind, value in selected.get((job.id, step.id), ()):
            code = None
            if kind == "exit_code":
                code = value
                duration *= 2 if step.retries else 1
            elif kind == "timeout":
                ceiling = step.timeout_minutes or job.timeout_minutes
                duration = min(duration + value, ceiling * 60) if ceiling else duration + value
                code = 124
            elif kind == "io_latency":
                duration *= value
            elif kind == "cache_corruption":
                duration += value
            elif kind == "oom":
                code = 137
            elif kind == "skip_upstream":
                duration = 0
                code = 1
            recovered = kind == "exit_code" and step.retries > 0
            events.append({"job":job.id,"step":step.id,"type":kind,"exit_code":code,"recovered":recovered})
        status = "failed" if any(event["exit_code"] and not event["recovered"] for event in events) else "succeeded"
        return duration, status, events

    return simulate_workflow(dag, seed, jitter, step_effects=effects)


def monte_carlo(dag, scenarios, count, seed, jitter):
    seeds = random.Random(seed)
    pairs = []
    for _ in range(count):
        replay_seed = seeds.getrandbits(63)
        baseline = simulate_workflow(dag, replay_seed, jitter)["total_duration_seconds"]
        pairs.append((replay_seed, baseline))
    summaries = {}
    for name, rules in scenarios.items():
        failures, deltas = [], []
        for replay_seed, baseline in pairs:
            timeline = trial(dag, rules, replay_seed, jitter)
            deltas.append(round(timeline["total_duration_seconds"] - baseline, 3))
            if any(job["status"] == "failed" for job in timeline["jobs"]):
                failures.append(replay_seed)
        deltas.sort()
        summaries[name] = {
            "failure_rate": len(failures) / count,
            "duration_delta_seconds": {f"p{p}":deltas[math.ceil(count*p/100)-1] for p in (50,95,99)},
            "failure_replay_seeds": failures,
        }
    return {"seed":seed,"trials":count,"scenarios":summaries}

