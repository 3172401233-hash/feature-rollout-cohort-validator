"""Paired performance measurements for the added cohort/generation guard."""

from __future__ import annotations

import statistics
import time
from dataclasses import dataclass, field
from typing import Any, Callable

from .hashing import stable_bucket
from .model import Cohort, RuntimeLimits
from .runtime import RolloutPlatform
from .scenario import make_generation


def percentile_ns(samples_ns: list[int], ratio: float = 0.99) -> int:
    if not samples_ns:
        return 0
    ordered = sorted(samples_ns)
    index = min(len(ordered) - 1, max(0, int(round(ratio * len(ordered))) - 1))
    return ordered[index]


@dataclass
class BenchmarkReport:
    iterations_per_round: int
    rounds: int
    latency_samples: int
    baseline_throughput_samples: list[float] = field(default_factory=list)
    safe_throughput_samples: list[float] = field(default_factory=list)
    baseline_p99_ns: int = 0
    safe_p99_ns: int = 0
    added_p99_ns: int = 0
    throughput_ratio_best: float = 0.0
    throughput_ratio_median: float = 0.0
    required_throughput_ratio: float = 0.80
    added_p99_budget_ns: int = 2_000_000
    throughput_passed: bool = False
    p99_passed: bool = False

    @property
    def passed(self) -> bool:
        return self.throughput_passed and self.p99_passed

    def to_dict(self) -> dict[str, Any]:
        baseline_best = max(self.baseline_throughput_samples or [0.0])
        safe_best = max(self.safe_throughput_samples or [0.0])
        baseline_median = statistics.median(self.baseline_throughput_samples or [0.0])
        safe_median = statistics.median(self.safe_throughput_samples or [0.0])
        return {
            "schema": "feature-rollout-cohort-validator/performance/v1",
            "method": "paired in-process guard evaluation; best-of-round throughput and per-call P99",
            "iterations_per_round": self.iterations_per_round,
            "rounds": self.rounds,
            "latency_samples": self.latency_samples,
            "baseline": {
                "throughput_samples_per_second": self.baseline_throughput_samples,
                "best_throughput_per_second": baseline_best,
                "median_throughput_per_second": baseline_median,
                "p99_latency_ns": self.baseline_p99_ns,
                "p99_latency_us": self.baseline_p99_ns / 1_000,
            },
            "safe_guard": {
                "throughput_samples_per_second": self.safe_throughput_samples,
                "best_throughput_per_second": safe_best,
                "median_throughput_per_second": safe_median,
                "p99_latency_ns": self.safe_p99_ns,
                "p99_latency_us": self.safe_p99_ns / 1_000,
            },
            "throughput_ratio_best": self.throughput_ratio_best,
            "throughput_ratio_median": self.throughput_ratio_median,
            "required_throughput_ratio": self.required_throughput_ratio,
            "throughput_passed": self.throughput_passed,
            "baseline_p99_ns": self.baseline_p99_ns,
            "safe_p99_ns": self.safe_p99_ns,
            "added_p99_ns": self.added_p99_ns,
            "added_p99_latency_us": self.added_p99_ns / 1_000,
            "added_p99_budget_ns": self.added_p99_budget_ns,
            "p99_passed": self.p99_passed,
            "passed": self.passed,
        }


def build_guard_fixture(limits: RuntimeLimits | None = None) -> tuple[Any, Any, Any]:
    platform = RolloutPlatform(limits or RuntimeLimits())
    runtime = platform.tenant("bench-tenant")
    generation = make_generation(sequence=1, tenant_id="bench-tenant", phase="g1")
    runtime.publish_generation(generation)
    runtime.converge_config()
    attributes = {"beta": "true", "plan": "pro"}
    assignment = runtime.resolve_session("bench-session", attributes, attribute_version=1)
    ticket = runtime.issue_ticket(
        "bench-session",
        "bench-request",
        "bench-idem-0",
        attributes,
        assignment,
    )
    return runtime, assignment, ticket


def baseline_evaluate(index: int) -> Cohort:
    bucket = stable_bucket(
        "bench-tenant",
        "rollout-cohort-1",
        "bench-session",
        f"attribute-{index % 64}",
        "baseline-salt",
        modulus=10_000,
    )
    return Cohort.EXPERIMENT if bucket < 5_000 else Cohort.CONTROL


def make_safe_evaluate(runtime: Any) -> Callable[[int], Cohort | bool]:
    def safe_evaluate(index: int) -> Cohort | bool:
        assignment = runtime.cohorts.get_active("bench-tenant", "rollout-cohort-1", "bench-session")
        bundle = runtime.configs.get(assignment.generation_id)
        if assignment.bundle_digest != bundle.digest:
            raise RuntimeError("bench fixture generation digest mismatch")
        idempotency_record = runtime.idempotency.get(f"bench-idem-{index % 20_000}")
        if runtime.kill.active:
            raise RuntimeError("bench fixture kill switch should be inactive")
        return assignment.cohort, idempotency_record is not None

    return safe_evaluate


def measure_throughput(fn: Callable[[int], Any], iterations: int, rounds: int) -> list[float]:
    for index in range(min(500, iterations)):
        fn(index)
    samples: list[float] = []
    for round_index in range(rounds):
        start_ns = time.perf_counter_ns()
        offset = round_index * iterations
        for index in range(iterations):
            fn(offset + index)
        elapsed_ns = time.perf_counter_ns() - start_ns
        samples.append(iterations / (elapsed_ns / 1_000_000_000))
    return samples


def measure_p99(fn: Callable[[int], Any], samples: int) -> int:
    for index in range(min(300, samples)):
        fn(index)
    latencies: list[int] = []
    for index in range(samples):
        start_ns = time.perf_counter_ns()
        fn(index)
        latencies.append(time.perf_counter_ns() - start_ns)
    return percentile_ns(latencies, 0.99)


def run_benchmark(
    iterations: int = 20_000,
    latency_samples: int = 5_000,
    rounds: int = 5,
    limits: RuntimeLimits | None = None,
) -> BenchmarkReport:
    runtime, _, _ = build_guard_fixture(limits)
    safe_evaluate = make_safe_evaluate(runtime)

    baseline_tps = measure_throughput(baseline_evaluate, iterations, rounds)
    safe_tps = measure_throughput(safe_evaluate, iterations, rounds)
    baseline_p99 = measure_p99(baseline_evaluate, latency_samples)
    safe_p99 = measure_p99(safe_evaluate, latency_samples)

    best_ratio = max(safe_tps) / max(baseline_tps) if max(baseline_tps) else 0.0
    median_ratio = (
        statistics.median(safe_tps) / statistics.median(baseline_tps)
        if statistics.median(baseline_tps)
        else 0.0
    )
    added_p99 = max(0, safe_p99 - baseline_p99)
    report = BenchmarkReport(
        iterations_per_round=iterations,
        rounds=rounds,
        latency_samples=latency_samples,
        baseline_throughput_samples=baseline_tps,
        safe_throughput_samples=safe_tps,
        baseline_p99_ns=baseline_p99,
        safe_p99_ns=safe_p99,
        added_p99_ns=added_p99,
        throughput_ratio_best=best_ratio,
        throughput_ratio_median=median_ratio,
        required_throughput_ratio=RuntimeLimits().throughput_min_ratio,
        added_p99_budget_ns=RuntimeLimits().added_p99_budget_ns,
        throughput_passed=best_ratio >= RuntimeLimits().throughput_min_ratio,
        p99_passed=safe_p99 <= RuntimeLimits().added_p99_budget_ns
        and added_p99 <= RuntimeLimits().added_p99_budget_ns,
    )
    return report
