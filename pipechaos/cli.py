"""Command-line entrypoint for PipeChaos offline workflow simulation.

Wires together manifest loading and validation (:mod:`pipechaos.parser`),
DAG construction and critical-path analysis (:mod:`pipechaos.dag`), and
seeded simulation with Mermaid rendering (:mod:`pipechaos.scheduler`).

Exit codes:
    0: Simulation succeeded and output was written.
    1: Workflow cycle detected, unexpected PipeChaos error, or output write error.
    2: Invalid CLI arguments, invalid manifest/jitter input, or manifest read error.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
import math
from pathlib import Path
import sys
from typing import Any

from .chaos import load_suite, monte_carlo, trial
from .dag import build_dag
from .parser import (
    CycleError,
    ManifestSyntaxError,
    ManifestValidationError,
    PipeChaosError,
    load_manifest,
)
from .scheduler import render_mermaid, simulate_workflow

__all__ = [
    "build_parser",
    "format_output",
    "main",
]

_VALID_FORMATS = ("json", "mermaid", "both")


def build_parser() -> argparse.ArgumentParser:
    """Build the argument parser for ``python3 -m pipechaos.cli``."""
    parser = argparse.ArgumentParser(
        prog="pipechaos",
        description=(
            "Offline CI/CD workflow DAG validator and seeded timing simulator. "
            "Exit codes: 0=success, 1=cycle/runtime error, 2=usage/input error."
        ),
    )
    parser.add_argument(
        "--manifest",
        required=True,
        type=str,
        help="Path to a local workflow manifest file (.json, .yaml, or .yml).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=0,
        help="Deterministic integer seed for the isolated simulation RNG (default: 0).",
    )
    parser.add_argument(
        "--jitter",
        type=float,
        default=0.15,
        help="Fractional duration jitter ratio >= 0.0 (default: 0.15).",
    )
    parser.add_argument(
        "--format",
        dest="output_format",
        choices=_VALID_FORMATS,
        default="json",
        help="Output format: json, mermaid, or both (default: json).",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Optional output file path (UTF-8). Writes to stdout when omitted.",
    )
    parser.add_argument("--chaos-suite", help="JSON or YAML file with synthetic fault scenarios.")
    parser.add_argument("--trials", type=int, help="Run this many trials per scenario (default: 500 with a suite).")
    parser.add_argument("--scenario", help="Run only the named scenario.")
    parser.add_argument("--replay-seed", type=int, help="Replay one recorded seed. Requires --scenario.")
    return parser


def format_output(timeline: dict[str, Any], output_format: str) -> str:
    """Render a simulation timeline as deterministic JSON, Mermaid, or both."""
    if output_format == "json":
        return json.dumps(timeline, indent=2, sort_keys=True, allow_nan=False) + "\n"
    if output_format == "mermaid":
        mermaid_text = render_mermaid(timeline)
        return mermaid_text if mermaid_text.endswith("\n") else mermaid_text + "\n"
    if output_format == "both":
        json_text = json.dumps(timeline, indent=2, sort_keys=True, allow_nan=False)
        mermaid_text = render_mermaid(timeline).rstrip("\n")
        return f"{json_text}\n\n```mermaid\n{mermaid_text}\n```\n"
    raise ValueError(f"Unsupported output format: {output_format!r}")


def _write_output(rendered: str, output_path_str: str | None) -> None:
    """Write rendered output to stdout or to a UTF-8 file with LF newlines."""
    if output_path_str is None:
        sys.stdout.write(rendered)
        return

    output_path = Path(output_path_str)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write(rendered)


def main(argv: Sequence[str] | None = None) -> int:
    """Run the PipeChaos CLI and return process exit code (0, 1, or 2)."""
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0]=="compare":
        from .compare import main as compare_main
        return compare_main(argv[1:])
    if argv and argv[0]=="report":
        from .report import main as report_main
        return report_main(argv[1:])
    if argv and argv[0]=="demo":
        from .demo import main as demo_main
        return demo_main(argv[1:])
    parser = build_parser()
    args = parser.parse_args(argv)

    if not args.chaos_suite and any(value is not None for value in (args.trials,args.scenario,args.replay_seed)):
        parser.error("chaos options require --chaos-suite")
    if args.chaos_suite and args.output_format != "json":
        parser.error("chaos output requires --format json")
    if args.trials is not None and not 1 <= args.trials <= 1000:
        parser.error("--trials must be between 1 and 1000")
    if args.replay_seed is not None and (not args.scenario or args.trials is not None):
        parser.error("--replay-seed requires --scenario and cannot be combined with --trials")
    if not math.isfinite(args.jitter) or args.jitter < 0.0:
        print(
            f"error: --jitter must be a finite number >= 0.0, got {args.jitter!r}",
            file=sys.stderr,
        )
        return 2

    try:
        manifest = load_manifest(args.manifest)
    except ManifestSyntaxError as exc:
        print(f"error: manifest syntax error: {exc}", file=sys.stderr)
        return 2
    except ManifestValidationError as exc:
        print(f"error: manifest validation error: {exc}", file=sys.stderr)
        return 2
    except PipeChaosError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except (OSError, ValueError) as exc:
        print(f"error: failed to load manifest {args.manifest!r}: {exc}", file=sys.stderr)
        return 2

    try:
        dag = build_dag(manifest)
    except CycleError as exc:
        cycle_path = getattr(exc, "cycle_path", None)
        if cycle_path:
            cycle_text = " -> ".join(cycle_path)
            print(f"error: cycle detected: {cycle_text}", file=sys.stderr)
        else:
            print(f"error: cycle detected: {exc}", file=sys.stderr)
        return 1
    except ManifestValidationError as exc:
        print(f"error: manifest validation error: {exc}", file=sys.stderr)
        return 2
    except PipeChaosError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    if args.chaos_suite:
        try:
            scenarios = load_suite(args.chaos_suite, dag)
            if args.scenario:
                if args.scenario not in scenarios:
                    raise ValueError("unknown scenario: " + args.scenario)
                scenarios = {args.scenario:scenarios[args.scenario]}
            if args.replay_seed is None:
                outcome = monte_carlo(dag, scenarios, args.trials or 500, args.seed, args.jitter)
            else:
                outcome = trial(dag, scenarios[args.scenario], args.replay_seed, args.jitter)
            rendered = json.dumps(outcome, indent=2, sort_keys=True, allow_nan=False) + "\n"
        except (ValueError, PipeChaosError, OSError) as exc:
            print(f"error: {exc}",file=sys.stderr)
            return 2
        try:
            _write_output(rendered, args.output)
        except OSError as exc:
            print(f"error: {exc}",file=sys.stderr)
            return 1
        return 0

    try:
        timeline = simulate_workflow(dag, seed=args.seed, jitter_ratio=args.jitter)
    except PipeChaosError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except ValueError as exc:
        print(f"error: invalid simulation parameter: {exc}", file=sys.stderr)
        return 2

    try:
        rendered = format_output(timeline, args.output_format)
    except ValueError as exc:
        print(f"error: failed to format output: {exc}", file=sys.stderr)
        return 1

    try:
        _write_output(rendered, args.output)
    except OSError as exc:
        print(f"error: failed to write output {args.output!r}: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
