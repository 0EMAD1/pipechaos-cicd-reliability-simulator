import json
from pathlib import Path
import subprocess
import sys

import pytest

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def run(baseline, candidate, *flags):
    return subprocess.run([sys.executable,"-m","pipechaos.cli","compare","--baseline",
                           str(FIXTURES / f"{baseline}.json"),"--candidate",str(FIXTURES / f"{candidate}.json"),
                           "--chaos-suite",str(FIXTURES/"compare_suite.json"),"--trials","40",
                           "--seed","42",*flags],capture_output=True,text=True,timeout=15)


@pytest.mark.parametrize("case",["timeouts","bottleneck","cache"])
def test_forward_pair_passes_and_reversed_pair_fails(case):
    forward = run(f"baseline_{case}",f"candidate_{case}","--max-p95-increase","8")
    assert forward.returncode==0, forward.stderr or forward.stdout
    diff = json.loads(forward.stdout)
    assert diff["passed"]
    assert diff["trials_per_scenario"]==40
    if case=="timeouts":
        assert diff["difference"]["slo_pass_rate"]>0
        assert diff["difference"]["blast_radius"]<0
        assert diff["difference"]["wasted_runner_minutes"]<0
    else:
        assert diff["difference"]["p95_duration_seconds"]<0
    reverse = run(f"candidate_{case}",f"baseline_{case}","--max-p95-increase","8")
    assert reverse.returncode==1, reverse.stderr or reverse.stdout
    assert not json.loads(reverse.stdout)["passed"]


def test_gate_can_tighten_explicit_duration_budget_and_is_deterministic(tmp_path):
    strict = run("baseline_timeouts","candidate_timeouts")
    assert strict.returncode==1, strict.stderr or strict.stdout
    assert not json.loads(strict.stdout)["checks"]["p95_duration_seconds"]
    flags = ["--max-p95-increase","8"]
    accepted = run("baseline_timeouts","candidate_timeouts",*flags)
    assert accepted.stdout==run("baseline_timeouts","candidate_timeouts",*flags).stdout
    output = tmp_path / "diff.json"
    assert run("baseline_timeouts","candidate_timeouts",*flags,"--output",str(output)).returncode==0
    assert output.read_text()==accepted.stdout


def test_invalid_inputs_have_different_exit_codes_than_a_regression():
    assert run("baseline_cache","candidate_cache","--trials","0").returncode==2
    assert run("baseline_cache","candidate_cache","--max-rate-drop","nan").returncode==2
    assert run("baseline_cache","missing").returncode==2
    assert run("invalid_cycle","candidate_cache").returncode==3

