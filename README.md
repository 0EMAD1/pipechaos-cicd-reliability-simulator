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

<!-- MAD verified demos -->
## Verification and project evidence

The sandbox tests passed. [Read the verification transcript](demo/verification.txt).

The demonstration below was captured from the running project in the Docker sandbox.

![Verified demonstration: screen-cli](demo/screen-cli.png)

- [terminal.txt](demo/terminal.txt)
