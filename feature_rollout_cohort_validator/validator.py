"""Standard validation suite used by ``python validate.py`` and CI scripts."""

from __future__ import annotations

import argparse
import json
import time
import traceback
from pathlib import Path
from typing import Any, Callable

from .acceptance import run_memory_bound_check
from .chaos import run_chaos_campaign
from .naive import EXPECTED_NAIVE_CODES, run_naive_incident
from .performance import run_benchmark
from .scenario import run_safe_incident


def run_check(name: str, function: Callable[[], dict[str, Any] | None]) -> dict[str, Any]:
    try:
        details = function() or {}
        return {"name": name, "passed": True, "details": json_safe(details)}
    except Exception as exc:  # noqa: BLE001 - report every validation failure
        return {
            "name": name,
            "passed": False,
            "error": f"{type(exc).__name__}: {exc}",
            "traceback": traceback.format_exc(),
            "details": {},
        }


def json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, dict):
        return {str(key): json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [json_safe(item) for item in value]
    if hasattr(value, "to_dict"):
        return json_safe(value.to_dict())
    if hasattr(value, "__dataclass_fields__"):
        return json_safe({name: getattr(value, name) for name in value.__dataclass_fields__})
    return repr(value)


def check_legacy_detection() -> dict[str, Any]:
    result = run_naive_incident(seed=7)
    assert result.all_pathologies_detected, (
        f"missing naive codes: {set(EXPECTED_NAIVE_CODES) - set(result.detected_codes)}"
    )
    return {
        "detector_passed": True,
        "detected_codes": result.detected_codes,
        "expected_codes": EXPECTED_NAIVE_CODES,
        "events": len(result.events),
        "calls": len(result.calls),
        "collisions": result.collisions,
    }


def check_safe_incident() -> dict[str, Any]:
    result = run_safe_incident(seed=7)
    failed_checks = [check["name"] for check in result.checks if not check["passed"]]
    assert result.ok, f"safe incident failed: {failed_checks}; violations={result.verification.violations}"
    return {
        "checks_total": len(result.checks),
        "checks_passed": sum(1 for check in result.checks if check["passed"]),
        "verification_checks": result.verification.check_count,
        "violation_count": len(result.verification.violations),
        "max_switch_convergence_ms": result.metrics["switch_max_convergence_ms"],
        "max_kill_convergence_ms": result.metrics["kill_max_convergence_ms"],
        "gateway_calls_by_tenant": result.metrics["gateway_calls_by_tenant"],
        "rollback_new_calls": [
            result.metrics["rollback_first_new_calls"],
            result.metrics["rollback_second_new_calls"],
        ],
    }


def check_memory_bounds() -> dict[str, Any]:
    report = run_memory_bound_check()
    assert report["passed"], "memory/queue hard bounds did not behave as required"
    return {
        "passed": True,
        "cohort_added": report["cohort_added"],
        "cohort_rejected": report["cohort_rejected"],
        "wait_added": report["wait_added"],
        "wait_rejected": report["wait_rejected"],
        "containers": report["containers"],
    }


def check_chaos_campaign(quick: bool) -> dict[str, Any]:
    seeds = (7,) if quick else (7, 42, 101)
    steps = 40 if quick else 80
    campaign = run_chaos_campaign(seeds=seeds, steps=steps)
    assert all(item["verification_ok"] and item["rollback_ok"] for item in campaign), campaign
    return {"campaign": campaign}


def check_performance(quick: bool) -> tuple[dict[str, Any], dict[str, Any]]:
    report = run_benchmark(
        iterations=2_000 if quick else 12_000,
        latency_samples=1_000 if quick else 3_000,
        rounds=2 if quick else 4,
    )
    assert report.passed, report.to_dict()
    performance = {
        "throughput_ratio": report.throughput_ratio_best,
        "throughput_ratio_median": report.throughput_ratio_median,
        "throughput_required_ratio": 0.80,
        "throughput_passed": report.throughput_passed,
        "safe_p99_latency_ns": report.safe_p99_ns,
        "baseline_p99_latency_ns": report.baseline_p99_ns,
        "added_p99_latency_ns": report.added_p99_ns,
        "p99_budget_ns": 2_000_000,
        "p99_required_max_ns": 2_000_000,
        "p99_passed": report.p99_passed,
        "method": report.to_dict()["method"],
    }
    return {"performance": performance, "benchmark": report.to_dict()}, performance


def run_validation(quick: bool = False, include_benchmark: bool = True) -> dict[str, Any]:
    started = time.perf_counter()
    checks: list[dict[str, Any]] = [
        run_check("legacy-failure-is-detected", check_legacy_detection),
        run_check("safe-incident-invariants", check_safe_incident),
        run_check("bounded-memory-and-wait-queues", check_memory_bounds),
        run_check("chaos-campaign", lambda: check_chaos_campaign(quick)),
    ]
    performance: dict[str, Any] | None = None
    if include_benchmark:
        def performance_check() -> dict[str, Any]:
            details, performance_summary = check_performance(quick)
            nonlocal performance
            performance = performance_summary
            return details

        checks.append(run_check("performance-slo", performance_check))

    duration = time.perf_counter() - started
    success = all(check["passed"] for check in checks)
    return {
        "schema": "feature-rollout-cohort-validator/validation/v1",
        "success": success,
        "duration_seconds": round(duration, 6),
        "mode": "quick" if quick else "full",
        "checks": checks,
        "performance": performance,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python validate.py",
        description="Run feature rollout cohort validator checks and write JSON report.",
    )
    parser.add_argument("--output", default="artifacts/validation-report.json")
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--no-benchmark", action="store_true")
    parser.add_argument("--quiet", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    report = run_validation(quick=args.quick, include_benchmark=not args.no_benchmark)
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )
    passed = sum(1 for check in report["checks"] if check["passed"])
    total = len(report["checks"])
    status = "PASS" if report["success"] else "FAIL"
    print(
        f"[{status}] feature rollout cohort validation: {passed}/{total} checks passed; "
        f"report={output_path}"
    )
    if not args.quiet:
        for check in report["checks"]:
            marker = "OK " if check["passed"] else "ERR"
            print(f"  {marker} {check['name']}")
            if not check["passed"]:
                print(f"      {check.get('error', 'unknown error')}")
        if report.get("performance"):
            performance = report["performance"]
            print(
                "  SLO throughput ratio=%.3f (>=%.2f), safe P99=%.3fus "
                "(budget<=%.0fus), added P99=%.3fus"
                % (
                    performance["throughput_ratio"],
                    performance["throughput_required_ratio"],
                    performance["safe_p99_latency_ns"] / 1_000,
                    performance["p99_budget_ns"] / 1_000,
                    performance["added_p99_latency_ns"] / 1_000,
                )
            )
    return 0 if report["success"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
