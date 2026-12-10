"""Command-line interface for the rollout cohort validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from .acceptance import render_text_report, run_acceptance
from .performance import run_benchmark
from .scenario import run_safe_incident


def _print_json(value: object) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=False))


def _demo_text(result: object) -> str:
    checks = result.checks
    passed = sum(1 for check in checks if check["passed"])
    lines = [
        "Feature Rollout Cohort Validator demo",
        f"overall_ok={result.ok}",
        f"scenario checks: {passed}/{len(checks)} passed",
        f"verification: ok={result.verification.ok}, violations={len(result.verification.violations)}",
        f"legacy pathologies detected: {len(result.naive.detected_codes)}/8",
        f"max switch convergence: {result.metrics['switch_max_convergence_ms']} ms "
        f"(deadline 3000 ms)",
        f"max kill fence convergence: {result.metrics['kill_max_convergence_ms']} ms",
        f"gateway calls: {result.metrics['gateway_calls_by_tenant']}",
        f"rollback new calls first/second: "
        f"{result.metrics['rollback_first_new_calls']}/{result.metrics['rollback_second_new_calls']}",
    ]
    failed = [check["name"] for check in checks if not check["passed"]]
    if failed:
        lines.append("failed checks: " + ", ".join(failed))
    return "\n".join(lines)


def _cmd_demo(args: argparse.Namespace) -> int:
    result = run_safe_incident(seed=args.seed)
    payload = result.to_dict()
    if args.output:
        path = Path(args.output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    if args.json:
        _print_json(payload)
    else:
        print(_demo_text(result))
        if args.output:
            print(f"report written to {args.output}")
    return 0 if result.ok else 1


def _cmd_benchmark(args: argparse.Namespace) -> int:
    report = run_benchmark(
        iterations=args.iterations,
        latency_samples=args.latency_samples,
        rounds=args.rounds,
    )
    payload = report.to_dict()
    if args.output:
        path = Path(args.output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    if args.json:
        _print_json(payload)
    else:
        print(
            "Benchmark: "
            f"throughput_ratio_best={report.throughput_ratio_best:.4f} "
            f"(>= {report.required_throughput_ratio}); "
            f"safe_p99={report.safe_p99_ns / 1000:.3f}us; "
            f"added_p99={report.added_p99_ns / 1000:.3f}us "
            f"(budget {report.added_p99_budget_ns / 1000:.0f}us); "
            f"passed={report.passed}"
        )
        if args.output:
            print(f"report written to {args.output}")
    return 0 if report.passed else 1


def _cmd_acceptance(args: argparse.Namespace) -> int:
    output = args.output or (
        "artifacts/feature-rollout-cohort-acceptance-quick.json"
        if args.quick
        else "artifacts/feature-rollout-cohort-acceptance.json"
    )
    report = run_acceptance(quick=args.quick, output=output)
    if args.json:
        _print_json(report)
    else:
        print(render_text_report(report))
        print(f"report written to {output}")
    if args.strict and not report["ok"]:
        return 1
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="feature-rollout-cohort-validator",
        description="Deterministic safety validator for feature rollout cohorts and side effects.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    demo = subparsers.add_parser("demo", help="run the deterministic incident and negative control")
    demo.add_argument("--seed", type=int, default=7)
    demo.add_argument("--json", action="store_true", help="emit only JSON")
    demo.add_argument("--output", help="write JSON report to this path")
    demo.set_defaults(func=_cmd_demo)

    benchmark = subparsers.add_parser("benchmark", help="run paired throughput/P99 guard benchmark")
    benchmark.add_argument("--iterations", type=int, default=20_000)
    benchmark.add_argument("--latency-samples", type=int, default=5_000)
    benchmark.add_argument("--rounds", type=int, default=5)
    benchmark.add_argument("--json", action="store_true")
    benchmark.add_argument("--output", help="write JSON report to this path")
    benchmark.set_defaults(func=_cmd_benchmark)

    acceptance = subparsers.add_parser("acceptance", help="run scenario, bounds, chaos, and SLO gates")
    acceptance.add_argument("--quick", action="store_true", help="smaller deterministic campaign/benchmark")
    acceptance.add_argument("--json", action="store_true", help="emit only JSON")
    acceptance.add_argument("--output", help="write JSON report to this path")
    acceptance.add_argument(
        "--strict",
        action="store_true",
        help="exit nonzero when any acceptance gate fails",
    )
    acceptance.set_defaults(func=_cmd_acceptance)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except Exception as exc:  # noqa: BLE001 - CLI boundary
        print(f"error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
