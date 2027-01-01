import json
from pathlib import Path
import subprocess
import sys

from pipechaos.demo import run_demo
from pipechaos.report import collect, render

FIXTURES = Path(__file__).resolve().parents[1]/"fixtures"


def test_demo_exports_real_results(tmp_path):
    summary = run_demo(FIXTURES,tmp_path)
    assert summary["cycle_rejected"]
    assert len(summary["manifests"])==9
    assert summary["chaos_scenarios"]==6
    assert all(r=={"forward":True,"reverse":False} for r in summary["comparisons"].values())
    timeline=json.loads((tmp_path/"timeline.json").read_text(encoding="utf-8"))
    assert {job["id"] for job in timeline["jobs"]}=={"checkout","lint","build","test"}
    events=[json.loads(line) for line in (tmp_path/"events.jsonl").read_text(encoding="utf-8").splitlines()]
    spans=json.loads((tmp_path/"spans.json").read_text(encoding="utf-8"))["resourceSpans"][0]["scopeSpans"][0]["spans"]
    assert {e["span_id"] for e in events}=={s["spanId"] for s in spans}
    assert "pipechaos_job_duration_seconds" in (tmp_path/"metrics.prom").read_text(encoding="utf-8")
    assert (tmp_path/"index.html").read_bytes()==(FIXTURES.parent/"docs/index.html").read_bytes()


def test_report_bundles_exact_requested_replay_and_escapes_markup(tmp_path):
    result=collect(FIXTURES/"linear.yaml",FIXTURES/"chaos_suite.json",trials=3,extra_seeds=[123])
    exact=[run["timeline"] for run in result["runs"] if run["timeline"]["seed"]==123]
    assert len(exact)==6
    assert any(job["status"]=="failed" for run in exact for job in run["jobs"])
    result["name"]="</script><script>throw Error('bad')</script>"
    html=render(result)
    assert "\\u003c/script>" in html and "<script>throw Error" not in html
    assert [s["trials"] for s in result["scenarios"]]==[3]*6
    output=tmp_path/"report.html"
    subprocess.run([sys.executable,"-m","pipechaos.cli","report","--manifest",str(FIXTURES/"linear.yaml"),
                    "--output",str(output)],check=True)
    assert "Resilience Explorer" in output.read_text(encoding="utf-8")


def test_explorer_runs_interactively_in_chromium(tmp_path, monkeypatch):
    import pytest

    sync=pytest.importorskip("playwright.sync_api")
    chromium=Path("/usr/bin/chromium")
    if not chromium.exists():
        pytest.skip("Chromium is supplied in the Docker runner")
    monkeypatch.setenv("XDG_CONFIG_HOME",str(tmp_path / "config"))
    monkeypatch.setenv("XDG_CACHE_HOME",str(tmp_path / "cache"))
    with sync.sync_playwright() as browser_api:
        browser=browser_api.chromium.launch(executable_path=str(chromium),args=["--no-sandbox"])
        page=browser.new_page(offline=True)
        errors=[]
        external=[]
        page.on("pageerror",lambda error:errors.append(str(error)))
        page.on("request",lambda request:external.append(request.url) if request.url.startswith(("http:","https:")) else None)
        page.goto((FIXTURES.parent/"docs/index.html").as_uri())
        assert page.locator("#waterfall .bar").count()==4
        assert page.locator("#graph tbody tr").count()==4
        assert page.locator("#scenarios svg").count()==6
        assert page.locator("#comparison .card").count()==4
        assert "Gate passed" in page.locator("#comparison").inner_text()
        initial=page.locator("#run-summary").inner_text()
        page.get_by_role("button",name="Next replay").click()
        assert page.locator("#run-summary").inner_text()!=initial
        options=page.locator("#run option").all_text_contents()
        oom=next(i for i,label in enumerate(options) if label.startswith("oom "))
        page.locator("#run").select_option(index=oom)
        assert page.locator("#waterfall .failed").count()==1
        assert page.locator("#waterfall .skipped").count()==1
        page.locator("#job-detail summary").filter(has_text="build").click()
        assert page.locator("#job-detail dd").filter(has_text="oom").first.is_visible()
        assert not errors and not external
        browser.close()

