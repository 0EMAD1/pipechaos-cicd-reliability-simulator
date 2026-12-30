"""Offline telemetry and reliability checks for PipeChaos timeline or replay JSON."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
from statistics import fmean, pstdev

from .dag import build_dag
from .parser import load_manifest, PipeChaosError
from .scheduler import simulate_workflow


def identifier(value, length):
    return hashlib.sha256(value.encode()).hexdigest()[:length]


def spans_for(timeline):
    canonical = json.dumps(timeline, sort_keys=True, separators=(",", ":"), allow_nan=False)
    trace = identifier(canonical, 32)
    spans = {}

    def add(kind, key, record, parent=None):
        span_id = identifier(json.dumps([trace,kind,key]), 16)
        span = {
            "traceId": trace, "spanId": span_id, "name": f"{kind}:{key[-1]}",
            "startTimeUnixNano": str(round(record["start_seconds"] * 1e9)),
            "endTimeUnixNano": str(round(record["end_seconds"] * 1e9)),
            "attributes":[{"key":"pipechaos.simulated","value":{"boolValue":True}}],
            "status":{"code":2 if record.get("status")=="failed" else 0},
        }
        if parent:
            span["parentSpanId"] = parent
        spans[(kind,*key)] = span
        return span_id

    root = add("workflow",[timeline["workflow_name"]],
               {"start_seconds":0,"end_seconds":timeline["total_duration_seconds"]})
    for job in timeline["jobs"]:
        job_id = add("job",[job["id"]],job,root)
        for step in job["steps"]:
            step_id = add("step",[job["id"],step["id"]],step,job_id)
            if any(event.get("recovered") for event in step.get("faults", [])):
                start, end = step["start_seconds"], step["end_seconds"]
                middle = (start + end) / 2
                for attempt, lo, hi in ((1,start,middle),(2,middle,end)):
                    add("attempt",[job["id"],step["id"],attempt],
                        {"start_seconds":lo,"end_seconds":hi,"status":"failed" if attempt==1 else step["status"]},step_id)
    return trace, spans


def export_telemetry(timeline):
    trace, spans = spans_for(timeline)
    records = [json.dumps({"run_id":trace,"trace_id":trace,"span_id":span["spanId"],
                           "event":span["name"],"start_ns":span["startTimeUnixNano"],
                           "end_ns":span["endTimeUnixNano"],"failed":span["status"]["code"]==2})
               for span in spans.values()]
    metrics = []
    for metric, description, field in (
        ("duration_seconds","Simulated elapsed seconds","duration_seconds"),
        ("configured_retries","Configured job retries","retries"),
    ):
        name = "pipechaos_job_" + metric
        metrics.extend([f"# HELP {name} {description}.",f"# TYPE {name} gauge"])
        for job in timeline["jobs"]:
            label = job["id"].replace("\\","\\\\").replace('"','\\"').replace("\n","\\n")
            metrics.append(f'{name}{{job="{label}"}} {job[field]}')
    tree = {"resourceSpans":[{"scopeSpans":[{"scope":{"name":"pipechaos.simulator"},
                                          "spans":list(spans.values())}]}]}
    return {"jsonl":"\n".join(records)+"\n","prometheus":"\n".join(metrics)+"\n",
            "spans":json.dumps(tree,indent=2)+"\n"}


def analyze_reliability(timelines):
    findings = []
    samples = defaultdict(list)
    seen = set()
    for timeline in timelines:
        _, spans = spans_for(timeline)
        jobs = timeline["jobs"]
        dependencies = {dep for job in jobs for dep in job["needs"]}

        def add(kind, key, remediation):
            if (kind,key) not in seen:
                seen.add((kind,key))
                findings.append({"type":kind,"target":"/".join(key[1:]),
                                 "span_ids":[spans[key]["spanId"]],"remediation":remediation})

        for job in jobs:
            job_id = job["id"]
            key = ("job",job_id)
            if job_id in dependencies and not job["retries"]:
                add("single_point_failure",key,"Add a bounded retry for transient failures or isolate downstream work.")
            for record, target in [(job,key), *[(step,("step",job_id,step["id"])) for step in job["steps"]]]:
                if not record["timeout_minutes"] and (target==key or not job["timeout_minutes"]):
                    add("missing_timeout",target,"Set timeout_minutes based on the normal execution budget.")
                if record["retries"] >= 4:
                    add("retry_amplification",target,"Reduce retries and set a bounded failure budget.")
                cache = record.get("cache_key")
                if cache and not any(ch.isdigit() for ch in cache):
                    add("unpinned_cache_key",target,"Include a version or input digest in cache_key.")
            for step in job["steps"]:
                if step["status"]=="succeeded":
                    key = ("step",job_id,step["id"])
                    samples[key].append((step["duration_seconds"],spans[key]["spanId"]))
    for key, values in samples.items():
        durations = [duration for duration,_ in values]
        if len(durations)>=3 and fmean(durations)>0 and pstdev(durations)/fmean(durations)>=0.35:
            findings.append({"type":"high_variance_flaky_step","target":"/".join(key[1:]),
                             "span_ids":list(dict.fromkeys(span for _,span in values))[:5],
                             "remediation":"Collect more runs and isolate variable inputs or cache misses."})
    return findings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--manifest", help="Run a local synthetic workflow.")
    group.add_argument("--timeline", action="append", help="Read a local timeline or chaos replay. Repeat for analysis.")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--format", choices=("jsonl","prometheus","spans","findings"), default="findings")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    try:
        if args.manifest:
            timelines = [simulate_workflow(build_dag(load_manifest(args.manifest)),args.seed)]
        else:
            timelines = [json.loads(Path(path).read_text(encoding="utf-8")) for path in args.timeline]
        if args.format=="findings":
            output = json.dumps(analyze_reliability(timelines),indent=2)+"\n"
        else:
            if len(timelines)!=1:
                parser.error("export one timeline at a time")
            output = export_telemetry(timelines[0])[args.format]
        if args.output:
            args.output.write_text(output,encoding="utf-8")
        else:
            print(output,end="")
    except (OSError, ValueError, KeyError, TypeError, PipeChaosError) as exc:
        parser.error(f"Unable to read or export the timeline: {exc}")


if __name__=="__main__":
    main()

