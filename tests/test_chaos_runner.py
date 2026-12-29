import json
from pathlib import Path
import subprocess
import sys

import pytest

from pipechaos.chaos import load_suite, monte_carlo, trial
from pipechaos.dag import build_dag
from pipechaos.parser import load_manifest
from pipechaos.scheduler import simulate_workflow

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


@pytest.fixture
def workflow():
    return build_dag(load_manifest(FIXTURES / "linear.yaml"))


def test_seeded_batch_and_replay(workflow):
    suite = load_suite(FIXTURES / "chaos_suite.json", workflow)
    report = monte_carlo(workflow, suite, 500, 42, 0.15)
    assert report == monte_carlo(workflow, suite, 500, 42, 0.15)
    assert report["scenarios"]["exit_code"]["failure_rate"] == 0
    for kind in ("timeout","oom","skip_upstream"):
        item = report["scenarios"][kind]
        assert item["failure_rate"] == 1
        seed = item["failure_replay_seeds"][0]
        replay = trial(workflow, suite[kind], seed, 0.15)
        assert replay == trial(workflow, suite[kind], seed, 0.15)
        faults = [event for job in replay["jobs"] for step in job["steps"] for event in step.get("faults", [])]
        assert faults[0]["type"] == kind
        assert any(job["status"] == "failed" for job in replay["jobs"])
    for kind in ("io_latency","cache_corruption","exit_code"):
        assert report["scenarios"][kind]["duration_delta_seconds"]["p50"] > 0


def test_yaml_validation_and_probability_zero(workflow, tmp_path):
    path = tmp_path / "suite.yaml"
    content = """scenarios:
  - name: off
    faults:
      - type: oom
        job: build
        step: compile-package
        probability: 0
"""
    path.write_text(content)
    rules = load_suite(path, workflow)["off"]
    assert trial(workflow, rules, 24, 0.15) == simulate_workflow(workflow, 24, 0.15)
    for bad in (content.replace("probability: 0","probability: 2"), content.replace("compile-package","absent")):
        path.write_text(bad)
        with pytest.raises(ValueError):
            load_suite(path, workflow)


def test_cli_reports_and_replays_failure():
    command = [sys.executable,"-m","pipechaos.cli","--manifest",str(FIXTURES/"linear.yaml"),
               "--chaos-suite",str(FIXTURES/"chaos_suite.json"),"--scenario","oom"]
    report = json.loads(subprocess.check_output(command+["--trials","3"],text=True))
    seed = report["scenarios"]["oom"]["failure_replay_seeds"][0]
    replay = json.loads(subprocess.check_output(command+["--replay-seed",str(seed)],text=True))
    assert replay["seed"] == seed
    test_job = next(job for job in replay["jobs"] if job["id"]=="test")
    assert test_job["status"] == "skipped"
