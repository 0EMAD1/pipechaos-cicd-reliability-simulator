"""Render a self-contained browser report using real offline simulator output."""
import argparse
from collections import Counter
import json
from pathlib import Path
import random

from .chaos import load_suite, trial
from .dag import build_dag
from .parser import PipeChaosError, load_manifest
from .scheduler import simulate_workflow
from .telemetry import analyze_reliability


def collect(manifest, suite=None, comparison=None, seed=42, trials=20, extra_seeds=()):
    if not 1 <= trials <= 100 or len(extra_seeds)>20:
        raise ValueError("choose 1 to 100 trials and at most 20 extra replay seeds")
    dag = build_dag(load_manifest(manifest))
    timeline = simulate_workflow(dag,seed)
    runs = [{"label":f"Baseline | seed {seed}","timeline":timeline}]
    summaries = []
    rng = random.Random(seed)
    seeds = [rng.getrandbits(63) for _ in range(trials)]
    for name,rules in (load_suite(suite,dag).items() if suite else ()):
        affected = Counter()
        failures, durations = 0, []
        example = None
        for replay_seed in seeds:
            item = trial(dag,rules,replay_seed,0.15)
            broken = [job["id"] for job in item["jobs"] if job["status"]!="succeeded"]
            affected.update(broken)
            if broken:
                failures += 1
                if example is None:
                    example = replay_seed
            durations.append(item["total_duration_seconds"])
        selected = dict.fromkeys([seeds[0], example if example is not None else seeds[0], *extra_seeds])
        for replay_seed in selected:
            item = trial(dag,rules,replay_seed,0.15)
            runs.append({"label":f"{name} | seed {replay_seed}","timeline":item})
        summaries.append({"name":name,"failures":failures,"trials":trials,"durations":durations,
                          "affected":{job["id"]:affected[job["id"]] for job in timeline["jobs"]}})
    graph = [{"id":job["id"],"needs":job["needs"]} for job in timeline["jobs"]]
    return {"name":timeline["workflow_name"],"graph":graph,"runs":runs,"scenarios":summaries,
            "comparison":comparison,"findings":analyze_reliability([run["timeline"] for run in runs])}


def render(payload):
    template = Path(__file__).with_name("explorer.html").read_text(encoding="utf-8-sig")
    encoded = json.dumps(payload,ensure_ascii=True,separators=(",",":"),allow_nan=False).replace("<","\\u003c")
    return template.replace("__PIPECHAOS_DATA__",encoded,1)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="pipechaos report",description=__doc__)
    parser.add_argument("--manifest",required=True,type=Path)
    parser.add_argument("--chaos-suite",type=Path)
    parser.add_argument("--comparison",type=Path,help="JSON exported by pipechaos compare.")
    parser.add_argument("--output",required=True,type=Path)
    parser.add_argument("--seed",type=int,default=42)
    parser.add_argument("--trials",type=int,default=20)
    parser.add_argument("--replay-seed",type=int,action="append",default=[])
    args = parser.parse_args(argv)
    try:
        diff = json.loads(args.comparison.read_text(encoding="utf-8")) if args.comparison else None
        payload = collect(args.manifest,args.chaos_suite,diff,args.seed,args.trials,args.replay_seed)
        args.output.parent.mkdir(parents=True,exist_ok=True)
        args.output.write_text(render(payload),encoding="utf-8")
    except (OSError, ValueError, PipeChaosError) as error:
        parser.error(str(error))
    return 0

