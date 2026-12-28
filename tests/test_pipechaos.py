import json
import subprocess
import sys
import unittest


class PipeChaosIntegrationTests(unittest.TestCase):
    def call(self, name, output_format="json"):
        return subprocess.run([sys.executable, "-m", "pipechaos.cli", "--manifest", f"fixtures/{name}",
                               "--seed", "42", "--format", output_format], capture_output=True, text=True, timeout=10)

    def timeline(self, name):
        result = self.call(name)
        self.assertEqual(result.returncode, 0, result.stderr)
        timeline = json.loads(result.stdout)
        jobs = {job["id"]: job for job in timeline["jobs"]}
        for edge in timeline["edges"]:
            self.assertLessEqual(jobs[edge["from"]]["end_seconds"], jobs[edge["to"]]["start_seconds"])
        self.assertEqual(timeline["total_duration_seconds"], max(job["end_seconds"] for job in jobs.values()))
        return timeline, jobs

    def test_linear_pipeline_is_deterministic_and_its_graph_has_the_chain(self):
        timeline, jobs = self.timeline("linear.yaml")
        self.assertEqual(timeline["topo_order"], ["checkout", "lint", "build", "test"])
        self.assertEqual(timeline["simulated_critical_path"], list(jobs))
        self.assertEqual(timeline, json.loads(self.call("linear.yaml").stdout))
        graph = self.call("linear.yaml", "mermaid")
        self.assertEqual(graph.returncode, 0, graph.stderr)
        self.assertIn("n0 --> n1", graph.stdout)
        self.assertIn("n2 --> n3", graph.stdout)

    def test_fan_in_waits_for_each_branch(self):
        _, jobs = self.timeline("fanout_fanin.json")
        self.assertEqual(jobs["release-gate"]["start_seconds"],
                         max(jobs[name]["end_seconds"] for name in ("lint","security","test")))
        self.assertEqual(jobs["lint"]["start_seconds"], jobs["security"]["start_seconds"])

    def test_matrix_expands_nine_jobs_and_aggregates_after_all_of_them(self):
        _, jobs = self.timeline("matrix_build.yaml")
        expanded = [job for job in jobs.values() if job["base_job_id"] == "test-matrix"]
        self.assertEqual(len(expanded), 9)
        self.assertEqual(jobs["aggregate-results"]["start_seconds"], max(job["end_seconds"] for job in expanded))
        self.assertEqual(len({tuple(job["matrix_values"].values()) for job in expanded}), 9)

    def test_cycle_is_rejected_with_nonzero_exit(self):
        cycle = self.call("invalid_cycle.json")
        self.assertEqual(cycle.returncode, 1)
        self.assertIn("cycle detected", cycle.stderr)
        self.assertEqual(cycle.stdout, "")


if __name__ == "__main__":
    unittest.main()
