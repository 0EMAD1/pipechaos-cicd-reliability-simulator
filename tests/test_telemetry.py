import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest

from pipechaos.chaos import load_suite, trial
from pipechaos.dag import build_dag
from pipechaos.parser import load_manifest
from pipechaos.scheduler import simulate_workflow
from pipechaos.telemetry import analyze_reliability, export_telemetry, spans_for

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


class TelemetryTests(unittest.TestCase):
    def setUp(self):
        self.dag = build_dag(load_manifest(FIXTURES / "linear.yaml"))
        self.timeline = simulate_workflow(self.dag, 42)

    def test_exports_and_parent_links(self):
        rules = load_suite(FIXTURES / "chaos_suite.json", self.dag)
        replay = trial(self.dag,rules["exit_code"],42,0)
        exports = export_telemetry(replay)
        self.assertEqual(exports,export_telemetry(replay))
        spans = json.loads(exports["spans"])["resourceSpans"][0]["scopeSpans"][0]["spans"]
        ids = {span["spanId"] for span in spans}
        self.assertEqual(len(spans),len(ids))
        self.assertEqual(sum("parentSpanId" not in span for span in spans),1)
        self.assertEqual(sum(span["name"].startswith("attempt:") for span in spans),2)
        for span in spans:
            if "parentSpanId" in span:
                self.assertIn(span["parentSpanId"],ids)
        records = [json.loads(line) for line in exports["jsonl"].splitlines()]
        self.assertEqual({item["span_id"] for item in records},ids)
        self.assertEqual(len({item["run_id"] for item in records}),1)
        self.assertEqual(exports["prometheus"].count("# TYPE pipechaos_job_duration_seconds"),1)
        self.assertIn('pipechaos_job_duration_seconds{job="checkout"}',exports["prometheus"])

    def test_all_five_findings_have_real_span_ids(self):
        data = copy.deepcopy(self.timeline)
        job = data["jobs"][0]
        job.update(retries=0,timeout_minutes=None,cache_key="latest")
        job["steps"][0].update(retries=9,timeout_minutes=None)
        timelines = [copy.deepcopy(data) for _ in range(3)]
        for timeline, duration in zip(timelines,(1,2,20)):
            timeline["jobs"][0]["steps"][0]["duration_seconds"] = duration
        findings = analyze_reliability(timelines)
        self.assertEqual({finding["type"] for finding in findings},
                         {"single_point_failure","missing_timeout","retry_amplification",
                          "unpinned_cache_key","high_variance_flaky_step"})
        span_ids = {span["spanId"] for timeline in timelines for span in spans_for(timeline)[1].values()}
        self.assertTrue(all(f["span_ids"] and set(f["span_ids"])<=span_ids and f["remediation"] for f in findings))
        self.assertNotIn("high_variance_flaky_step",{f["type"] for f in analyze_reliability([data])})

    def test_cli_exports_real_json_lines_and_rejects_bad_input(self):
        command = [sys.executable,"-m","pipechaos.telemetry","--format","jsonl"]
        output = subprocess.check_output(command+["--manifest",str(FIXTURES/"linear.yaml")],text=True)
        self.assertTrue(json.loads(output.splitlines()[0])["trace_id"])
        bad = subprocess.run(command+["--timeline","missing.json"],capture_output=True,text=True)
        self.assertEqual(bad.returncode,2)
        self.assertIn("Unable to read",bad.stderr)

