"""Compare local CI workflows under paired, seeded synthetic fault scenarios."""
import argparse
import json
import math
from pathlib import Path
import random
from statistics import fmean

from .chaos import load_suite, trial
from .dag import build_dag
from .parser import CycleError, PipeChaosError, load_manifest


def workflow_metrics(dag, scenarios, seeds, slo_seconds):
    durations, impacted, wasted = [], [], []
    passed = 0
    for rules in scenarios.values():
        for seed in seeds:
            timeline = trial(dag,rules,seed,0.15)
            duration = timeline["total_duration_seconds"]
            jobs = timeline["jobs"]
            unsuccessful = [job for job in jobs if job["status"]!="succeeded"]
            passed += not unsuccessful and duration <= slo_seconds
            durations.append(duration)
            impacted.append(len(unsuccessful))
            wasted.append(sum(job["duration_seconds"] for job in jobs)/60 if unsuccessful else 0)
    durations.sort()
    return {
        "slo_pass_rate":passed/len(durations),
        "p95_duration_seconds":durations[math.ceil(len(durations)*0.95)-1],
        "blast_radius":round(fmean(impacted),6),
        "wasted_runner_minutes":round(fmean(wasted),6),
    }


def compare_workflows(baseline, candidate, suite, trials=100, seed=0, slo_seconds=120,
                      max_rate_drop=0, max_p95_increase=0, max_blast_increase=0,
                      max_wasted_increase=0):
    if type(trials) is not int or not 1<=trials<=1000:
        raise ValueError("trials must be an integer between 1 and 1000")
    limits = {
        "slo_pass_rate":max_rate_drop,
        "p95_duration_seconds":max_p95_increase,
        "blast_radius":max_blast_increase,
        "wasted_runner_minutes":max_wasted_increase,
    }
    if not math.isfinite(slo_seconds) or slo_seconds<=0 or any(
            not math.isfinite(limit) or limit<0 for limit in limits.values()) or max_rate_drop>1:
        raise ValueError("SLO must be positive and tolerances finite and nonnegative. Rate drop must be at most 1.")
    rng = random.Random(seed)
    seeds = [rng.getrandbits(63) for _ in range(trials)]
    before = build_dag(load_manifest(baseline))
    after = build_dag(load_manifest(candidate))
    before_suite = load_suite(suite,before)
    after_suite = load_suite(suite,after)
    left = workflow_metrics(before,before_suite,seeds,slo_seconds)
    right = workflow_metrics(after,after_suite,seeds,slo_seconds)
    changes = {key:round(right[key]-left[key],6) for key in limits}
    checks = {key:(-delta if key=="slo_pass_rate" else delta)<=limits[key] for key,delta in changes.items()}
    return {"schema_version":1,"seed":seed,"trials_per_scenario":trials,
            "scenarios":list(before_suite),"slo_seconds":slo_seconds,"baseline":left,"candidate":right,
            "difference":changes,"thresholds":limits,"checks":checks,"passed":all(checks.values())}


def main(argv=None):
    parser = argparse.ArgumentParser(prog="pipechaos compare",description=__doc__)
    parser.add_argument("--baseline",required=True)
    parser.add_argument("--candidate",required=True)
    parser.add_argument("--chaos-suite",required=True)
    parser.add_argument("--trials",type=int,default=100)
    parser.add_argument("--seed",type=int,default=0)
    parser.add_argument("--slo-seconds",type=float,default=120)
    parser.add_argument("--max-rate-drop",type=float,default=0)
    parser.add_argument("--max-p95-increase",type=float,default=0)
    parser.add_argument("--max-blast-increase",type=float,default=0)
    parser.add_argument("--max-wasted-increase",type=float,default=0)
    parser.add_argument("--output",type=Path)
    args = vars(parser.parse_args(argv))
    output_path = args.pop("output")
    args["suite"] = args.pop("chaos_suite")
    try:
        report = compare_workflows(**args)
        result = json.dumps(report,indent=2,sort_keys=True,allow_nan=False)+"\n"
        if output_path:
            output_path.write_text(result,encoding="utf-8")
        else:
            print(result,end="")
    except CycleError as exc:
        import sys
        print(f"error: cycle: {exc}",file=sys.stderr)
        return 3
    except (PipeChaosError, OSError, ValueError) as exc:
        parser.error(str(exc))
    return 0 if report["passed"] else 1


if __name__=="__main__":
    raise SystemExit(main())

