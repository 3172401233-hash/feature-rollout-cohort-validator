"""Deterministic invariant verification for safe and aggregate platform runs."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .model import EffectKind, EffectStatus, ResourceStatus, Tier
from .runtime import RolloutPlatform, TenantRuntime


@dataclass
class VerificationReport:
    schema: str = "feature-rollout-cohort-validator/verification/v1"
    tenant_id: str | None = None
    checks: list[dict[str, Any]] = field(default_factory=list)
    violations: list[dict[str, Any]] = field(default_factory=list)

    def add_check(
        self,
        name: str,
        passed: bool,
        details: dict[str, Any] | None = None,
        code: str | None = None,
    ) -> None:
        self.checks.append({"name": name, "passed": bool(passed), "details": details or {}})
        if not passed:
            self.violations.append(
                {
                    "code": code or name.upper().replace("-", "_"),
                    "check": name,
                    "tenant_id": self.tenant_id,
                    "details": details or {},
                }
            )

    @property
    def ok(self) -> bool:
        return not self.violations

    @property
    def check_count(self) -> int:
        return len(self.checks)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "tenant_id": self.tenant_id,
            "ok": self.ok,
            "check_count": self.check_count,
            "violation_count": len(self.violations),
            "checks": self.checks,
            "violations": self.violations,
        }


FORWARD_EFFECT_KINDS = {
    EffectKind.PROVISION,
    EffectKind.BILL,
    EffectKind.DELAYED_WRITE,
}


def verify_runtime(runtime: TenantRuntime) -> VerificationReport:
    report = VerificationReport(tenant_id=runtime.tenant_id)

    containers = [
        runtime.cohorts.assignments,
        runtime.cohorts.active_sessions,
        runtime.configs,
        runtime.idempotency.records,
        runtime.resources.resources,
        runtime.compensations.records,
        runtime.waiters,
    ]
    memory_snapshots = [container.snapshot() for container in containers]
    bounds_ok = all(item["within_limits"] for item in memory_snapshots)
    report.add_check(
        "memory-and-queue-hard-bounds",
        bounds_ok,
        {"containers": memory_snapshots},
        "MEMORY_BOUND_EXCEEDED",
    )

    tenant_records_ok = True
    tenant_details: dict[str, Any] = {}
    bad_effects = [
        record.idempotency_key
        for record in runtime.idempotency.all()
        if record.request.tenant_id != runtime.tenant_id
    ]
    bad_resources = [
        ownership.resource_key
        for ownership in runtime.resources.all()
        if ownership.tenant_id != runtime.tenant_id
    ]
    bad_compensations = [
        record.compensation_id
        for record in runtime.compensations.all()
        if record.tenant_id != runtime.tenant_id
    ]
    bad_calls = [call.seq for call in runtime.gateway.calls if call.tenant_id != runtime.tenant_id]
    tenant_details = {
        "bad_effects": bad_effects,
        "bad_resources": bad_resources,
        "bad_compensations": bad_compensations,
        "bad_gateway_calls": bad_calls,
    }
    tenant_records_ok = not any(tenant_details.values())
    report.add_check("tenant-scoped-registries", tenant_records_ok, tenant_details, "CROSS_TENANT_STATE")

    generations_ok = True
    generation_details: list[dict[str, Any]] = []
    for generation in runtime.configs.values():
        complete_rules = set(generation.rules) == set(Tier)
        digest_ok = len(generation.digest) == 64
        item_ok = complete_rules and digest_ok
        generations_ok &= item_ok
        generation_details.append(
            {
                "generation_id": generation.generation_id,
                "seq": generation.generation_seq,
                "complete_tier_rules": complete_rules,
                "digest_length": len(generation.digest),
                "digest_ok": digest_ok,
            }
        )
    report.add_check(
        "complete-immutable-config-generations",
        generations_ok,
        {"generations": generation_details},
        "INCOMPLETE_CONFIG_GENERATION",
    )

    cohort_violations: list[dict[str, Any]] = []
    assignments_by_session: dict[str, list[Any]] = {}
    for assignment in runtime.cohorts.all_assignments():
        assignments_by_session.setdefault(assignment.session_key, []).append(assignment)
    for session_key, assignments in assignments_by_session.items():
        assignments.sort(key=lambda item: item.epoch)
        active_epoch = runtime.cohorts.active_epoch(session_key)
        if active_epoch != assignments[-1].epoch:
            cohort_violations.append({"session_key": session_key, "issue": "active_epoch_not_latest"})
        for assignment in assignments:
            if assignment.epoch <= 1:
                continue
            transition = any(
                event.kind == "cohort_epoch_transition"
                and event.details.get("session_id") == assignment.session_id
                and event.details.get("new_epoch") == assignment.epoch
                for event in runtime.events
            )
            if not transition:
                cohort_violations.append(
                    {
                        "session_id": assignment.session_id,
                        "epoch": assignment.epoch,
                        "cohort": assignment.cohort.value,
                        "generation_id": assignment.generation_id,
                        "issue": "cohort_changed_without_explicit_epoch",
                    }
                )
    report.add_check(
        "stable-cohort-or-explicit-epoch-transition",
        not cohort_violations,
        {"violations": cohort_violations, "assignment_count": len(runtime.cohorts.all_assignments())},
        "COHORT_FLIP_WITHOUT_EPOCH",
    )

    path_violations: list[dict[str, Any]] = []
    for record in runtime.idempotency.all():
        request = record.request
        bundle = runtime.configs.get(request.generation_id)
        if bundle is None:
            path_violations.append({"key": request.idempotency_key, "issue": "generation_missing"})
        elif bundle.digest != request.bundle_digest:
            path_violations.append({"key": request.idempotency_key, "issue": "bundle_digest_mismatch"})
        if record.status == EffectStatus.EXECUTED and record.external_calls != runtime.gateway.count(
            request.idempotency_key
        ):
            path_violations.append(
                {
                    "key": request.idempotency_key,
                    "issue": "recorded_call_count_mismatch",
                    "recorded": record.external_calls,
                    "actual": runtime.gateway.count(request.idempotency_key),
                }
            )

    for ownership in runtime.resources.all():
        bundle = runtime.configs.get(ownership.generation_id)
        if bundle is None or bundle.digest != ownership.bundle_digest:
            path_violations.append({"resource_key": ownership.resource_key, "issue": "ownership_bundle_invalid"})
        for effect_key in ownership.effect_keys:
            record = runtime.idempotency.get(effect_key)
            if record is None:
                path_violations.append(
                    {"resource_key": ownership.resource_key, "effect_key": effect_key, "issue": "effect_record_missing"}
                )
                continue
            request = record.request
            if (
                request.cohort != ownership.cohort
                or request.generation_id != ownership.generation_id
                or request.bundle_digest != ownership.bundle_digest
            ):
                path_violations.append(
                    {
                        "resource_key": ownership.resource_key,
                        "effect_key": effect_key,
                        "issue": "resource_path_lineage_mixed",
                        "resource": {
                            "cohort": ownership.cohort.value,
                            "generation_id": ownership.generation_id,
                        },
                        "effect": {
                            "cohort": request.cohort.value,
                            "generation_id": request.generation_id,
                        },
                    }
                )
    report.add_check(
        "single-cohort-complete-generation-per-resource",
        not path_violations,
        {"violations": path_violations},
        "MIXED_COHORT_OR_GENERATION_PATH",
    )

    duplicate_calls: list[dict[str, Any]] = []
    calls_by_key: dict[str, list[Any]] = {}
    for call in runtime.gateway.calls:
        calls_by_key.setdefault(call.idempotency_key, []).append(call)
    for key, calls in calls_by_key.items():
        if len(calls) > 1:
            duplicate_calls.append(
                {
                    "idempotency_key": key,
                    "call_count": len(calls),
                    "seq": [call.seq for call in calls],
                }
            )
    report.add_check(
        "idempotent-external-effects",
        not duplicate_calls,
        {"duplicate_keys": duplicate_calls, "total_gateway_calls": len(runtime.gateway.calls)},
        "DUPLICATE_EXTERNAL_SIDE_EFFECT",
    )

    kill_violations: list[dict[str, Any]] = []
    if runtime.kill.active and runtime.kill.activated_at_ms is not None:
        late_calls = [
            {
                "seq": call.seq,
                "at_ms": call.at_ms,
                "key": call.idempotency_key,
                "kind": call.kind.value,
                "worker_id": call.worker_id,
            }
            for call in runtime.gateway.calls
            if call.kind in FORWARD_EFFECT_KINDS and call.at_ms > runtime.kill.activated_at_ms
        ]
        kill_violations.extend(late_calls)
    report.add_check(
        "kill-switch-blocks-new-forward-effects",
        not kill_violations,
        {
            "kill_active": runtime.kill.active,
            "fence_seq": runtime.kill.fence_seq,
            "activated_at_ms": runtime.kill.activated_at_ms,
            "late_forward_calls": kill_violations,
        },
        "FORWARD_EFFECT_AFTER_KILL_SWITCH",
    )

    compensation_violations: list[dict[str, Any]] = []
    compensations_by_resource: dict[str, list[Any]] = {}
    for compensation in runtime.compensations.all():
        compensations_by_resource.setdefault(compensation.resource_id, []).append(compensation)
    for ownership in runtime.resources.all():
        comps = compensations_by_resource.get(ownership.resource_id, [])
        if not ownership.reversible and ownership.status not in {
            ResourceStatus.REVOKED,
            ResourceStatus.COMPENSATED,
            ResourceStatus.RETAINED,
            ResourceStatus.ATTRIBUTED,
        }:
            compensation_violations.append(
                {"resource_key": ownership.resource_key, "issue": "irreversible_action_unresolved"}
            )
        if ownership.status in {ResourceStatus.ATTRIBUTED, ResourceStatus.COMPENSATED} and not comps:
            compensation_violations.append(
                {"resource_key": ownership.resource_key, "issue": "compensation_or_attribution_missing"}
            )
        if ownership.status == ResourceStatus.RETAINED and not any(
            item.kind.value == "retention" for item in comps
        ):
            compensation_violations.append(
                {"resource_key": ownership.resource_key, "issue": "retention_decision_not_recorded"}
            )
    report.add_check(
        "irreversible-actions-attributed-or-compensated",
        not compensation_violations,
        {"violations": compensation_violations, "compensation_count": len(runtime.compensations.all())},
        "COMPENSATION_OR_ATTRIBUTION_MISSING",
    )

    convergence_violations = [
        sample for sample in runtime.switch_samples if not sample.get("passed", False)
    ]
    kill_convergence_violations = [
        sample for sample in runtime.kill_samples if not sample.get("passed", False)
    ]
    report.add_check(
        "configuration-converges-within-3-seconds",
        not convergence_violations and not kill_convergence_violations,
        {
            "switch_samples": runtime.switch_samples,
            "kill_samples": runtime.kill_samples,
            "deadline_ms": runtime.limits.convergence_deadline_ms,
        },
        "CONVERGENCE_DEADLINE_EXCEEDED",
    )

    wait_snapshot = runtime.waiters.snapshot()
    report.add_check(
        "waiting-request-queue-bounded",
        wait_snapshot["within_limits"],
        wait_snapshot,
        "WAIT_QUEUE_BOUND_EXCEEDED",
    )
    return report


def verify_platform(platform: RolloutPlatform) -> VerificationReport:
    aggregate = VerificationReport(schema="feature-rollout-cohort-validator/platform-verification/v1")
    runtimes = platform.tenants()
    tenant_ids = [runtime.tenant_id for runtime in runtimes]
    aggregate.add_check("unique-tenant-runtimes", len(tenant_ids) == len(set(tenant_ids)), {"tenant_ids": tenant_ids})

    registry_identities = [
        (
            runtime.tenant_id,
            id(runtime.cohorts.assignments),
            id(runtime.cohorts.active_sessions),
            id(runtime.configs),
            id(runtime.idempotency.records),
            id(runtime.resources.resources),
            id(runtime.compensations.records),
            id(runtime.waiters),
            id(runtime.gateway),
        )
        for runtime in runtimes
    ]
    identity_sets = [tuple(item[1:]) for item in registry_identities]
    aggregate.add_check(
        "tenant-registries-and-rule-state-not-shared",
        len(set(identity_sets)) == len(identity_sets),
        {"registry_identities": registry_identities},
        "SHARED_TENANT_RULE_OR_STATE",
    )

    resource_identity_keys: list[tuple[str, str]] = []
    for runtime in runtimes:
        for ownership in runtime.resources.all():
            resource_identity_keys.append((runtime.tenant_id, ownership.resource_key))
    aggregate.add_check(
        "tenant-scoped-resource-keys",
        len(resource_identity_keys) == len(set(resource_identity_keys)),
        {"resource_keys": resource_identity_keys},
        "CROSS_TENANT_RESOURCE_COLLISION",
    )

    for runtime in runtimes:
        subreport = verify_runtime(runtime)
        aggregate.checks.extend(
            {
                "name": f"tenant:{runtime.tenant_id}:{check['name']}",
                "passed": check["passed"],
                "details": check["details"],
            }
            for check in subreport.checks
        )
        for violation in subreport.violations:
            violation["tenant_id"] = runtime.tenant_id
            aggregate.violations.append(violation)
    return aggregate
