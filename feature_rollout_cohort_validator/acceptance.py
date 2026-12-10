"""Acceptance orchestration: incident, bounded memory, chaos, and SLO report."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .bounded import CapacityExceeded
from .chaos import run_chaos_campaign
from .model import RuntimeLimits
from .performance import run_benchmark
from .runtime import RolloutPlatform
from .scenario import run_safe_incident, make_generation


def run_memory_bound_check() -> dict[str, Any]:
    limits = RuntimeLimits.tight()
    platform = RolloutPlatform(limits)
    runtime = platform.tenant("bound-tenant")
    generation = make_generation(sequence=1, tenant_id="bound-tenant", phase="g1")
    runtime.publish_generation(generation)
    runtime.converge_config()

    cohort_rejected = 0
    cohort_added = 0
    for index in range(24):
        try:
            runtime.resolve_session(f"bound-session-{index}", {"beta": "true"}, attribute_version=1)
            cohort_added += 1
        except CapacityExceeded:
            cohort_rejected += 1

    wait_added = 0
    wait_rejected = 0
    for index in range(24):
        try:
            runtime.enqueue_waiter(f"bound-request-{index}")
            wait_added += 1
        except CapacityExceeded:
            wait_rejected += 1

    memory = platform.memory_snapshot()
    containers = [
        runtime.cohorts.assignments.snapshot(),
        runtime.cohorts.active_sessions.snapshot(),
        runtime.waiters.snapshot(),
        runtime.idempotency.records.snapshot(),
        runtime.resources.resources.snapshot(),
        runtime.compensations.records.snapshot(),
        runtime.configs.snapshot(),
    ]
    bounds_ok = all(container["within_limits"] for container in containers)
    passed = bounds_ok and cohort_rejected > 0 and wait_rejected > 0 and wait_added <= limits.wait_max_items
    return {
        "passed": passed,
        "cohort_added": cohort_added,
        "cohort_rejected": cohort_rejected,
        "wait_added": wait_added,
        "wait_rejected": wait_rejected,
        "limits": {
            "cohort_max_entries": limits.cohort_max_entries,
            "wait_max_items": limits.wait_max_items,
            "wait_max_bytes": limits.wait_max_bytes,
        },
        "containers": containers,
        "memory_snapshot": memory,
    }


def run_acceptance(quick: bool = False, output: str | Path | None = None) -> dict[str, Any]:
    incident = run_safe_incident(seed=7)
    memory_check = run_memory_bound_check()
    chaos_seeds = (7,) if quick else (7, 42, 101)
    chaos_steps = 40 if quick else 120
    chaos = run_chaos_campaign(seeds=chaos_seeds, steps=chaos_steps)
    benchmark = run_benchmark(
        iterations=2_000 if quick else 20_000,
        latency_samples=1_000 if quick else 5_000,
        rounds=3 if quick else 5,
    )

    chaos_passed = all(item["verification_ok"] and item["rollback_ok"] for item in chaos)
    report = {
        "schema": "feature-rollout-cohort-validator/acceptance/v1",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "mode": "quick" if quick else "full",
        "requirements": {
            "convergence_deadline_ms": 3_000,
            "throughput_min_ratio": 0.80,
            "added_p99_budget_ns": 2_000_000,
            "memory_caps_real": True,
            "tenant_isolation": True,
        },
        "ok": incident.ok and memory_check["passed"] and chaos_passed and benchmark.passed,
        "incident": incident.to_dict(),
        "memory_bound_check": memory_check,
        "chaos_campaign": chaos,
        "performance": benchmark.to_dict(),
    }
    if output is not None:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False), encoding="utf-8")
    return report


def render_text_report(report: dict[str, Any]) -> str:
    lines = [
        "Feature Rollout Cohort Validator 验收报告",
        f"模式: {report['mode']} | overall_ok={report['ok']}",
        "",
        "主事故剧本:",
        f"  checks={report['incident']['checks'] and len(report['incident']['checks'])} "
        f"passed={sum(1 for c in report['incident']['checks'] if c['passed'])}",
        f"  verification_ok={report['incident']['verification']['ok']} "
        f"violations={report['incident']['verification']['violation_count']}",
        f"  naive_pathologies={len(report['incident']['naive']['detected_codes'])}/8",
        f"  max_switch_convergence_ms={report['incident']['metrics']['switch_max_convergence_ms']}",
        f"  max_kill_convergence_ms={report['incident']['metrics']['kill_max_convergence_ms']}",
        "",
        "内存边界:",
        f"  passed={report['memory_bound_check']['passed']} "
        f"cohort_rejected={report['memory_bound_check']['cohort_rejected']} "
        f"wait_rejected={report['memory_bound_check']['wait_rejected']}",
        "",
        "混沌战役:",
    ]
    for item in report["chaos_campaign"]:
        lines.append(
            f"  seed={item['seed']} steps={item['steps']} verification={item['verification_ok']} "
            f"violations={item['violation_count']} rollback_new_calls={item['rollback_new_calls']} "
            f"max_switch_ms={item['switch_max_latency_ms']}"
        )
    performance = report["performance"]
    lines.extend(
        [
            "",
            "性能门禁:",
            f"  throughput_ratio_best={performance['throughput_ratio_best']:.4f} "
            f"required>={performance['required_throughput_ratio']} passed={performance['throughput_passed']}",
            f"  throughput_ratio_median={performance['throughput_ratio_median']:.4f}",
            f"  safe_p99_us={performance['safe_guard']['p99_latency_us']:.3f} "
            f"added_p99_us={performance['added_p99_latency_us']:.3f} "
            f"budget<=2000us passed={performance['p99_passed']}",
            "",
            "结论: " + ("全部门禁通过" if report["ok"] else "存在失败门禁"),
        ]
    )
    return "\n".join(lines)
