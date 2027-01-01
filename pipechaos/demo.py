"""Exercise the bundled synthetic fixtures and export an offline report."""
import argparse
import json
from pathlib import Path

from .compare import compare_workflows
from .dag import build_dag
from .parser import CycleError, load_manifest
from .report import collect, render
from .scheduler import simulate_workflow
from .telemetry import export_telemetry


def run_demo(fixtures, output):
    output.mkdir(parents=True,exist_ok=True)
    summary = {"manifests":[],"comparisons":{},"cycle_rejected":False}
    for path in sorted(fixtures.iterdir()):
        if path.suffix not in (".json",".yaml",".yml") or "suite" in path.stem:
            continue
        try:
            graph = build_dag(load_manifest(path))
        except CycleError:
            if path.stem!="invalid_cycle":
                raise
            summary["cycle_rejected"]=True
            continue
        timeline = simulate_workflow(graph,42)
        if not timeline["jobs"]:
            raise ValueError(f"Empty timeline: {path}")
        summary["manifests"].append(path.name)
        if path.stem=="linear":
            (output/"timeline.json").write_text(json.dumps(timeline,indent=2)+"\n",encoding="utf-8")
            formats = export_telemetry(timeline)
            for fmt,name in (("jsonl","events.jsonl"),("prometheus","metrics.prom"),("spans","spans.json")):
                (output/name).write_text(formats[fmt],encoding="utf-8")
    for pair in ("timeouts","bottleneck","cache"):
        before, after = (fixtures/f"{side}_{pair}.json" for side in ("baseline","candidate"))
        suite = fixtures/"compare_suite.json"
        report = compare_workflows(before,after,suite,40,42,max_p95_increase=8)
        reverse = compare_workflows(after,before,suite,40,42,max_p95_increase=8)
        if not report["passed"] or reverse["passed"]:
            raise ValueError(f"Unexpected gate results: {pair}")
        summary["comparisons"][pair] = {"forward":report["passed"],"reverse":reverse["passed"]}
        (output/f"compare-{pair}.json").write_text(json.dumps(report,indent=2)+"\n",encoding="utf-8")
    # The dedicated comparison suite is also exercised above on both sides of every pair.
    diff = json.loads((output/"compare-bottleneck.json").read_text(encoding="utf-8"))
    payload = collect(fixtures/"linear.yaml",fixtures/"chaos_suite.json",diff)
    summary["chaos_scenarios"] = len(payload["scenarios"])
    (output/"index.html").write_text(render(payload),encoding="utf-8")
    (output/"summary.json").write_text(json.dumps(summary,indent=2)+"\n",encoding="utf-8")
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(prog="pipechaos demo",description=__doc__)
    parser.add_argument("--fixtures",type=Path,default=Path("fixtures"))
    parser.add_argument("--output",required=True,type=Path)
    args = parser.parse_args(argv)
    try:
        summary = run_demo(args.fixtures,args.output)
    except (OSError,ValueError) as error:
        parser.error(str(error))
    print(json.dumps(summary,indent=2))
    return 0

