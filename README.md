# PipeChaos

PipeChaos is a zero-dependency, offline CI workflow simulator. It reads a local workflow manifest, expands job matrices, checks dependencies, and estimates the critical path with repeatable simulated timings. It does not execute workflow commands or connect to a CI system.

## Quick start

Run from the repository root with Python 3.11 or newer.

```powershell
python -m pipechaos.cli --manifest fixtures/linear.yaml --seed 42
python -m pipechaos.cli --manifest fixtures/fanout_fanin.json --seed 42 --format mermaid
python -m unittest discover -s tests -v
```

Use `--format json`, `mermaid`, or `both` and optionally write to a file with `--output`. A fixed seed makes the same input and jitter setting reproducible. Simulated timings are estimates, and retry, timeout, and cache fields are metadata in this first milestone.

## Input format

Use JSON or the local YAML subset. A manifest has a name and a mapping of jobs. Jobs list predecessors in `needs` and use `steps` with an ID and a `duration_seconds` value. A job can provide a matrix of named axes with explicit values. See the fixtures for supported patterns.

| Fixture | Behavior |
| --- | --- |
| `linear.yaml` | Checkout, lint, build, and test run in order |
| `fanout_fanin.json` | Independent jobs start together and the release gate waits for all |
| `matrix_build.yaml` | A two-axis matrix creates nine jobs before aggregation |
| `invalid_cycle.json` | A dependency cycle produces exit status 1 and a diagnostic |

The YAML parser supports a documented subset of mappings, sequences, and common scalars. Anchors, aliases, tags, block scalars, and multi-document files are outside this format. Invalid input exits with status 2.

## Data flow

```mermaid
flowchart LR
    A[Local manifest] --> B[Validate and normalize]
    B --> C[Expand matrix and build dependency graph]
    C --> D[Simulate job timings using the chosen seed]
    D --> E[Emit JSON timeline or Mermaid flowchart]
```

## Synthetic fault simulation

Run a seeded batch from the repository root:

    python -m pipechaos.cli --manifest fixtures/linear.yaml --chaos-suite fixtures/chaos_suite.json --seed 42 --trials 500

Each scenario reports a failure rate, p50/p95/p99 duration deltas against paired baseline runs, and failure replay seeds. Use the same workflow, suite and jitter when replaying a seed:

    python -m pipechaos.cli --manifest fixtures/linear.yaml --chaos-suite fixtures/chaos_suite.json --scenario oom --replay-seed 123

Replace 123 with a seed from the summary. Without a chaos suite, the original timing and Mermaid commands still work.

A suite has a scenarios list. Each scenario has a unique name and a list of faults. Specify type, job, step, and probability (0 to 1). A base job ID targets its matching matrix jobs. Use an expanded job ID for a single matrix job. Suites support JSON and the same YAML subset as workflow manifests.

- exit_code simulates one transient failure. A step with retries configured attempts the work once more.
- timeout adds a stall, bounds elapsed time at the configured timeout if available, and records exit 124.
- io_latency scales the step duration.
- cache_corruption adds time to simulate rebuilding a cache.
- oom records exit 137.
- skip_upstream records a missing required output and blocks downstream work.

These are timing and failure models for synthetic data. They do not run CI instructions, use the network or terminate real processes.

    python -m pytest -q

## Offline telemetry and reliability

    python -m pipechaos.telemetry --manifest fixtures/linear.yaml --format jsonl
    python -m pipechaos.telemetry --manifest fixtures/linear.yaml --format prometheus --output metrics.prom
    python -m pipechaos.telemetry --timeline replay.json --format spans --output spans.json
    python -m pipechaos.telemetry --timeline first.json --timeline second.json --timeline third.json --format findings

Use the original simulation or chaos replay CLI to produce timeline JSON. The span export uses the OpenTelemetry JSON structure and reconstructs a workflow, its jobs, steps, and simulated retry attempts. Span timestamps are simulated offsets. Prometheus output is local text. Findings cite exported span IDs. Variance requires at least three successful observations for the same step. Findings are heuristics for synthetic workloads.

Run the regression and telemetry tests with `python -m pytest -q`.

## Offline CI gate

Compare two synthetic workflow manifests using the same chaos suite and trial seeds.

    python -m pipechaos.cli compare --baseline fixtures/baseline_timeouts.json --candidate fixtures/candidate_timeouts.json --chaos-suite fixtures/compare_suite.json --trials 40 --seed 42 --max-p95-increase 8

The JSON report shows candidate-minus-baseline changes. The SLO pass rate requires a successful run within --slo-seconds (120 by default). Blast radius is the average number of failed or skipped jobs. Wasted runner-minutes are the average job minutes spent on unsuccessful runs. P95 uses the nearest-rank percentile. All four gates default to zero allowed regression. The timeout/retry fixture permits up to eight seconds of extra p95 because recovered work takes time. The other examples compare a split bottleneck and a cache-related timing improvement using explicit synthetic step durations.

The gate exits 0 for pass, 1 for a threshold regression, 2 for invalid input and 3 for a workflow cycle. Use --output to write the same report to a local file. A shared fault selector must resolve in both manifests.

## Resilience Explorer

Run the bundled demo and open the resulting index.html in a browser:

    python -m pipechaos.cli demo --output output/pipechaos-demo

The HTML works offline. Use the replay selector to switch from the baseline to bundled runs. The report includes a job dependency table, a Gantt-style timeline with expandable step details, a scenario impact heatmap, duration sparklines, a gate comparison, and reliability findings with span IDs. Job bars use actual simulated durations. The demo also writes JSON timelines and comparisons, JSONL events, Prometheus text, and an OpenTelemetry JSON span export.

To export a report for a particular recorded seed, include it when generating the report:

    python -m pipechaos.cli report --manifest fixtures/linear.yaml --chaos-suite fixtures/chaos_suite.json --comparison output/pipechaos-demo/compare-bottleneck.json --replay-seed 123 --output explorer.html

Replace 123 with a recorded replay seed. The standalone page selects runs already included at generation time. The report compares the bundled bottleneck pair separately from the linear workflow shown in the timeline.

    python -m pytest -q

<!-- MAD verified demos -->
## Verification and project evidence

The sandbox tests passed. [Read the verification transcript](demo/verification.txt).

The demonstration below was captured from the running project in the Docker sandbox.

![Verified demonstration: interaction-1](demo/interaction-1.png)

![Verified demonstration: interaction-2](demo/interaction-2.png)

![Verified demonstration: interaction-3](demo/interaction-3.png)

![Verified demonstration: interaction-4](demo/interaction-4.png)

![Verified demonstration: screen-1](demo/screen-1.png)

