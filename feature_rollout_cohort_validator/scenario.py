"""Deterministic end-to-end rollout incident and safe reference run."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .model import (
    AttributeRule,
    Cohort,
    CohortRule,
    ConfigGeneration,
    EffectKind,
    EffectRequest,
    EffectStatus,
    ResourceStatus,
    ResourcePolicy,
    RuntimeLimits,
    Tier,
)
from .naive import NaiveIncidentResult, run_naive_incident
from .runtime import RolloutPlatform, TenantRuntime
from .verifier import VerificationReport, verify_platform


DEFAULT_ROLLOUT = "rollout-cohort-1"


def _tier_rules(phase: str) -> dict[Tier, CohortRule]:
    if phase in {"g0", "rollback"}:
        return {
            tier: CohortRule(
                tier=tier,
                rule_id=f"rule-{tier.value}-{phase}",
                salt=f"salt-{phase}-{tier.value}",
                hash_percent_bp=0,
            )
            for tier in Tier
        }
    if phase == "g1":
        return {
            Tier.INGRESS: CohortRule(
                Tier.INGRESS,
                "rule-ingress-g1",
                "salt-g1-ingress",
                5_000,
                (AttributeRule("beta", "true", Cohort.EXPERIMENT, 10),),
            ),
            Tier.BACKEND: CohortRule(
                Tier.BACKEND,
                "rule-backend-g1",
                "salt-g1-backend",
                2_000,
                (AttributeRule("beta", "true", Cohort.EXPERIMENT, 10),),
            ),
            Tier.SDK: CohortRule(
                Tier.SDK,
                "rule-sdk-g1",
                "salt-g1-sdk",
                8_000,
                (AttributeRule("beta", "true", Cohort.EXPERIMENT, 10),),
            ),
        }
    if phase == "g2":
        return {
            Tier.INGRESS: CohortRule(
                Tier.INGRESS,
                "rule-ingress-g2",
                "salt-g2-ingress",
                1_000,
                (AttributeRule("beta", "false", Cohort.CONTROL, 10),),
            ),
            Tier.BACKEND: CohortRule(
                Tier.BACKEND,
                "rule-backend-g2",
                "salt-g2-backend",
                1_000,
                (AttributeRule("beta", "false", Cohort.CONTROL, 10),),
            ),
            Tier.SDK: CohortRule(
                Tier.SDK,
                "rule-sdk-g2",
                "salt-g2-sdk",
                9_000,
                (AttributeRule("beta", "false", Cohort.CONTROL, 10),),
            ),
        }
    raise ValueError(f"unknown phase {phase}")


DEFAULT_DELAYS: dict[str, dict[Tier, int]] = {
    "g0": {Tier.INGRESS: 20, Tier.BACKEND: 40, Tier.SDK: 80},
    "g1": {Tier.INGRESS: 30, Tier.BACKEND: 180, Tier.SDK: 420},
    "g2": {Tier.INGRESS: 20, Tier.BACKEND: 120, Tier.SDK: 260},
    "rollback": {Tier.INGRESS: 25, Tier.BACKEND: 90, Tier.SDK: 180},
}


def make_generation(
    *,
    sequence: int,
    tenant_id: str,
    phase: str,
    rollout_id: str = DEFAULT_ROLLOUT,
    generation_id: str | None = None,
    created_at_ms: float = 0.0,
    parent_generation_id: str | None = None,
    delays_ms: dict[Tier, int] | None = None,
) -> ConfigGeneration:
    flags = {
        "new_resource_flow": phase in {"g1", "g2"},
        "billing_v2": phase in {"g1", "g2"},
        "delayed_write": phase in {"g1", "g2"},
    }
    return ConfigGeneration(
        generation_id=generation_id or f"gen-{tenant_id}-{phase}-{sequence:02d}",
        generation_seq=sequence,
        rollout_id=rollout_id,
        tenant_id=tenant_id,
        created_at_ms=created_at_ms,
        rules=_tier_rules(phase),
        flags=flags,
        resource_policy=ResourcePolicy(),
        delivery_delay_ms=delays_ms or DEFAULT_DELAYS[phase],
        parent_generation_id=parent_generation_id,
        note=f"deterministic {phase} generation",
    )


@dataclass
class SafeIncidentResult:
    platform: RolloutPlatform
    verification: VerificationReport
    checks: list[dict[str, Any]]
    metrics: dict[str, Any]
    naive: NaiveIncidentResult

    @property
    def ok(self) -> bool:
        return (
            self.verification.ok
            and all(check["passed"] for check in self.checks)
            and self.naive.all_pathologies_detected
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": "feature-rollout-cohort-validator/safe-incident/v1",
            "ok": self.ok,
            "checks": self.checks,
            "verification": self.verification.to_dict(),
            "naive": self.naive.to_dict(),
            "metrics": self.metrics,
        }


def _request(
    runtime: TenantRuntime,
    *,
    key: str,
    request_id: str,
    resource_key: str,
    kind: EffectKind,
    assignment: Any,
    generation: ConfigGeneration,
    amount_cents: int = 0,
    reversible: bool = True,
    resource_type: str = "compute",
    payload: dict[str, Any] | None = None,
    remediation: bool = False,
    remediation_generation_id: str | None = None,
    worker_id: str = "service",
) -> EffectRequest:
    return EffectRequest(
        request_id=request_id,
        idempotency_key=key,
        tenant_id=runtime.tenant_id,
        rollout_id=generation.rollout_id,
        session_id=assignment.session_id,
        resource_key=resource_key,
        kind=kind,
        cohort=assignment.cohort,
        generation_id=generation.generation_id,
        bundle_digest=generation.digest,
        created_at_ms=runtime.clock_ms,
        resource_type=resource_type,
        amount_cents=amount_cents,
        payload=payload or {},
        reversible=reversible,
        remediation=remediation,
        remediation_generation_id=remediation_generation_id,
        origin_worker=worker_id,
    )


def run_safe_incident(seed: int = 7, limits: RuntimeLimits | None = None) -> SafeIncidentResult:
    limits = limits or RuntimeLimits()
    platform = RolloutPlatform(limits)
    tenant_a = platform.tenant("tenant-a")
    tenant_b = platform.tenant("tenant-b")
    checks: list[dict[str, Any]] = []

    def record(name: str, passed: bool, **details: Any) -> bool:
        checks.append({"name": name, "passed": bool(passed), "details": details})
        return bool(passed)

    g0_a = make_generation(sequence=1, tenant_id="tenant-a", phase="g0")
    tenant_a.publish_generation(g0_a)
    conv0 = tenant_a.converge_config()
    sample0 = tenant_a.switch_samples[-1]
    record("g0-all-tiers-converge", conv0["converged"] and sample0["passed"], sample=sample0)
    tenant_a.register_worker("worker-ingress-a", Tier.INGRESS, g0_a.generation_id)
    tenant_a.register_worker("worker-backend-a", Tier.BACKEND, g0_a.generation_id)
    tenant_a.register_worker("worker-sdk-a", Tier.SDK, g0_a.generation_id)

    g0_b = make_generation(sequence=1, tenant_id="tenant-b", phase="g0")
    tenant_b.publish_generation(g0_b)
    tenant_b.converge_config()
    tenant_b.register_worker("worker-ingress-b", Tier.INGRESS, g0_b.generation_id)
    tenant_b.register_worker("worker-backend-b", Tier.BACKEND, g0_b.generation_id)

    tenant_a.advance_to(1_000)
    g1_a = make_generation(
        sequence=2,
        tenant_id="tenant-a",
        phase="g1",
        parent_generation_id=g0_a.generation_id,
    )
    tenant_a.publish_generation(g1_a)
    conv1 = tenant_a.converge_config()
    sample1 = tenant_a.switch_samples[-1]
    record("g1-rolling-generation-converges", conv1["converged"] and sample1["passed"], sample=sample1)
    tenant_a.register_worker(
        "worker-old-g1",
        Tier.BACKEND,
        g1_a.generation_id,
        auto_receive=False,
    )

    tenant_a.advance_to(1_500)
    main_attributes = {"beta": "true", "plan": "pro"}
    pin_main = tenant_a.resolve_session("sess-main", main_attributes, attribute_version=1)
    record(
        "main-session-pinned-to-experiment-g1",
        pin_main.cohort == Cohort.EXPERIMENT
        and pin_main.generation_id == g1_a.generation_id
        and pin_main.epoch == 1,
        assignment=pin_main.to_dict(),
    )

    provision_key = "idem-provision-main-1"
    provision_ticket = tenant_a.issue_ticket(
        "sess-main", "req-main-create", provision_key, main_attributes, pin_main
    )
    provision_request = _request(
        tenant_a,
        key=provision_key,
        request_id="req-main-create",
        resource_key="resource-main-1",
        kind=EffectKind.PROVISION,
        assignment=pin_main,
        generation=g1_a,
        payload={"sku": "feature-rollout", "tenant": "tenant-a"},
    )
    provision_outcome = tenant_a.execute_effect(provision_request, provision_ticket)
    record(
        "main-resource-provisioned-once-under-pinned-path",
        provision_outcome.status == EffectStatus.EXECUTED
        and tenant_a.gateway.count(provision_key) == 1
        and provision_outcome.record.resource_id is not None,
        outcome=provision_outcome.to_dict(),
    )

    billing_key = "idem-bill-main-1"
    billing_ticket = tenant_a.issue_ticket(
        "sess-main", "req-main-bill", billing_key, main_attributes, pin_main
    )
    billing_request = _request(
        tenant_a,
        key=billing_key,
        request_id="req-main-bill",
        resource_key="resource-main-1",
        kind=EffectKind.BILL,
        assignment=pin_main,
        generation=g1_a,
        amount_cents=1_299,
    )
    tenant_a.gateway.inject_unknown_once(billing_key)
    billing_outcome = tenant_a.execute_effect(billing_request, billing_ticket)
    record(
        "billing-committed-but-response-lost-is-recorded-unknown",
        billing_outcome.status == EffectStatus.UNKNOWN
        and tenant_a.gateway.count(billing_key) == 1
        and len(tenant_a.gateway.billing_charges) == 1,
        outcome=billing_outcome.to_dict(),
    )

    delayed_key = "idem-delayed-main-1"
    delayed_ticket = tenant_a.issue_ticket(
        "sess-main", "req-main-delayed", delayed_key, main_attributes, pin_main
    )
    delayed_request = _request(
        tenant_a,
        key=delayed_key,
        request_id="req-main-delayed",
        resource_key="resource-main-1",
        kind=EffectKind.DELAYED_WRITE,
        assignment=pin_main,
        generation=g1_a,
        payload={"topic": "rollout-events", "event": "feature-enabled"},
    )
    delayed_outcome = tenant_a.execute_effect(delayed_request, delayed_ticket)
    record("delayed-write-executed", delayed_outcome.status == EffectStatus.EXECUTED)

    tenant_a.advance_to(2_000)
    tenant_a.record_attribute_update(
        "sess-main",
        {"beta": "false", "plan": "control"},
        attribute_version=2,
    )
    pin_after_update = tenant_a.resolve_session(
        "sess-main",
        {"beta": "false", "plan": "control"},
        attribute_version=2,
    )
    record(
        "attribute-update-does-not-silently-flip-existing-session",
        pin_after_update is pin_main
        or (
            pin_after_update.epoch == 1
            and pin_after_update.cohort == Cohort.EXPERIMENT
            and pin_after_update.generation_id == g1_a.generation_id
        ),
        after=pin_after_update.to_dict(),
    )

    tenant_a.advance_to(2_200)
    g2_a = make_generation(
        sequence=3,
        tenant_id="tenant-a",
        phase="g2",
        parent_generation_id=g1_a.generation_id,
    )
    tenant_a.publish_generation(g2_a)
    conv2 = tenant_a.converge_config()
    sample2 = tenant_a.switch_samples[-1]
    record("g2-attribute-control-generation-converges", conv2["converged"] and sample2["passed"], sample=sample2)

    tenant_a.advance_to(2_600)
    provision_retry = tenant_a.execute_effect(provision_request, provision_ticket)
    billing_retry = tenant_a.execute_effect(billing_request, billing_ticket)
    delayed_retry = tenant_a.execute_effect(delayed_request, delayed_ticket)
    record(
        "retries-under-new-config-reuse-original-ownership",
        provision_retry.duplicated
        and billing_retry.reconciled
        and billing_retry.status == EffectStatus.EXECUTED
        and delayed_retry.duplicated
        and tenant_a.gateway.count(provision_key) == 1
        and tenant_a.gateway.count(billing_key) == 1
        and tenant_a.gateway.count(delayed_key) == 1
        and tenant_a.resources.require("resource-main-1").billed_amount_cents == 1_299,
        provision_retry=provision_retry.to_dict(),
        billing_retry=billing_retry.to_dict(),
        delayed_retry=delayed_retry.to_dict(),
    )

    tenant_a.advance_to(2_700)
    fixture_resources = [
        ("resource-partial-revoked", "idem-provision-partial", True),
        ("resource-active-to-revoke", "idem-provision-active", True),
        ("resource-irreversible", "idem-provision-irreversible", False),
        ("resource-retained", "idem-provision-retained", True),
    ]
    fixture_outcomes: dict[str, Any] = {}
    for resource_key, key, reversible in fixture_resources:
        request = _request(
            tenant_a,
            key=key,
            request_id=f"req-{key}",
            resource_key=resource_key,
            kind=EffectKind.PROVISION,
            assignment=pin_main,
            generation=g1_a,
            reversible=reversible,
            payload={"fixture": resource_key},
        )
        outcome = tenant_a.execute_effect(request)
        fixture_outcomes[resource_key] = outcome
    record(
        "rollback-fixture-resources-owned-by-g1",
        all(outcome.status == EffectStatus.EXECUTED for outcome in fixture_outcomes.values()),
        outcomes={key: outcome.to_dict() for key, outcome in fixture_outcomes.items()},
    )

    irreversible_bill_key = "idem-bill-irreversible-1"
    irreversible_bill_request = _request(
        tenant_a,
        key=irreversible_bill_key,
        request_id="req-bill-irreversible",
        resource_key="resource-irreversible",
        kind=EffectKind.BILL,
        assignment=pin_main,
        generation=g1_a,
        amount_cents=5_000,
        reversible=False,
    )
    irreversible_bill_outcome = tenant_a.execute_effect(irreversible_bill_request)
    record("irreversible-settlement-charge-recorded", irreversible_bill_outcome.status == EffectStatus.EXECUTED)

    partial_revoke_key = "pre-rollback-revoke-partial"
    partial_revoke_request = _request(
        tenant_a,
        key=partial_revoke_key,
        request_id="req-pre-rollback-partial-revoke",
        resource_key="resource-partial-revoked",
        kind=EffectKind.REVOKE,
        assignment=pin_main,
        generation=g1_a,
        remediation=True,
        worker_id="partial-rollback-worker",
        payload={"phase": "partial-rollback"},
    )
    partial_revoke_outcome = tenant_a.execute_effect(partial_revoke_request)
    record(
        "partial-rollback-already-revoked-one-service",
        partial_revoke_outcome.status == EffectStatus.EXECUTED
        and tenant_a.resources.require("resource-partial-revoked").status.value == "revoked",
        outcome=partial_revoke_outcome.to_dict(),
    )

    tenant_b.advance_to(1_200)
    g1_b = make_generation(sequence=2, tenant_id="tenant-b", phase="g1")
    tenant_b.publish_generation(g1_b)
    tenant_b.converge_config()
    pin_b = tenant_b.resolve_session("sess-main", main_attributes, attribute_version=1)
    b_provision_key = "idem-provision-b-main"
    b_ticket = tenant_b.issue_ticket("sess-main", "req-b-main", b_provision_key, main_attributes, pin_b)
    b_request = _request(
        tenant_b,
        key=b_provision_key,
        request_id="req-b-main",
        resource_key="resource-main-1",
        kind=EffectKind.PROVISION,
        assignment=pin_b,
        generation=g1_b,
    )
    b_outcome = tenant_b.execute_effect(b_request, b_ticket)
    resource_a = tenant_a.resources.require("resource-main-1")
    resource_b = tenant_b.resources.require("resource-main-1")
    cross_tenant_ticket_rejected = False
    try:
        tenant_b.execute_effect(provision_request, provision_ticket)
    except Exception as exc:  # noqa: BLE001 - expected isolation boundary
        cross_tenant_ticket_rejected = type(exc).__name__ in {
            "TenantIsolationError",
            "CohortMismatchError",
            "GenerationMismatchError",
        }
    record(
        "same-session-and-resource-keys-are-tenant-isolated",
        b_outcome.status == EffectStatus.EXECUTED
        and resource_a.resource_id != resource_b.resource_id
        and cross_tenant_ticket_rejected
        and all(call.tenant_id == "tenant-b" for call in tenant_b.gateway.calls),
        resource_a=resource_a.to_dict(),
        resource_b=resource_b.to_dict(),
        cross_tenant_ticket_rejected=cross_tenant_ticket_rejected,
    )

    tenant_a.advance_to(3_000)
    kill_info = tenant_a.activate_kill(
        reason="duplicate side effects and mixed cohort risk",
        fence_delay_ms=120,
    )
    tenant_a.advance(500)
    kill_sample = tenant_a.kill_samples[-1]
    record(
        "kill-switch-fence-converges-within-deadline",
        kill_sample["passed"],
        kill_info=kill_info,
        sample=kill_sample,
    )

    tenant_a.advance_to(3_600)
    stale_key = "idem-old-worker-post-kill"
    stale_request = _request(
        tenant_a,
        key=stale_key,
        request_id="req-old-worker-post-kill",
        resource_key="resource-old-after-kill",
        kind=EffectKind.PROVISION,
        assignment=pin_main,
        generation=g1_a,
        worker_id="worker-old-g1",
        payload={"stale": True},
    )
    stale_outcome = tenant_a.execute_effect(stale_request)
    record(
        "old-worker-new-side-effect-is-fenced-after-kill",
        stale_outcome.blocked
        and stale_outcome.error_code == "KILL_SWITCH_ACTIVE"
        and tenant_a.gateway.count(stale_key) == 0
        and tenant_a.resources.get("resource-old-after-kill") is None,
        outcome=stale_outcome.to_dict(),
    )
    committed_replay_after_kill = tenant_a.execute_effect(provision_request, provision_ticket)
    record(
        "committed-retry-after-kill-returns-original-without-new-effect",
        committed_replay_after_kill.duplicated
        and tenant_a.gateway.count(provision_key) == 1,
        outcome=committed_replay_after_kill.to_dict(),
    )

    for index in range(5):
        tenant_a.enqueue_waiter(f"req-wait-{index}", reason="rollout-admission-control")
    admitted = tenant_a.admit_waiter()
    record(
        "waiting-request-queue-remains-bounded-and-fifo",
        admitted.request_id == "req-wait-0" and len(tenant_a.waiters) == 4,
        queue=tenant_a.waiters.snapshot(),
        admitted=admitted.to_dict(),
    )

    tenant_a.advance_to(4_000)
    g4_a = make_generation(
        sequence=4,
        tenant_id="tenant-a",
        phase="rollback",
        parent_generation_id=g2_a.generation_id,
    )
    tenant_a.publish_generation(g4_a)
    conv4 = tenant_a.converge_config()
    sample4 = tenant_a.switch_samples[-1]
    record("rollback-generation-converges", conv4["converged"] and sample4["passed"], sample=sample4)

    rollback_plan = {
        "resource-partial-revoked": {
            "decision": "revoke",
            "reason": "partial rollback already revoked by previous worker",
        },
        "resource-active-to-revoke": {
            "decision": "revoke",
            "reason": "complete rollback revocation",
        },
        "resource-irreversible": {
            "decision": "compensate",
            "reason": "third-party settlement is irreversible; issue idempotent refund",
            "amount_cents": 5_000,
        },
        "resource-retained": {
            "decision": "retain",
            "reason": "customer data retention contract requires explicit retention",
        },
    }
    rollback_first = tenant_a.reconcile_rollback(g4_a, rollback_plan, "rollback-20261210-001")
    rollback_second = tenant_a.reconcile_rollback(g4_a, rollback_plan, "rollback-20261210-001")
    record(
        "rollback-reconciliation-resolves-partial-states-idempotently",
        rollback_first.ok
        and rollback_second.ok
        and rollback_first.new_gateway_calls == 2
        and rollback_second.new_gateway_calls == 0
        and tenant_a.resources.require("resource-partial-revoked").status == ResourceStatus.REVOKED
        and tenant_a.resources.require("resource-active-to-revoke").status == ResourceStatus.REVOKED
        and tenant_a.resources.require("resource-irreversible").status == ResourceStatus.COMPENSATED
        and tenant_a.resources.require("resource-retained").status == ResourceStatus.RETAINED,
        first=rollback_first.to_dict(),
        second=rollback_second.to_dict(),
    )

    verification = verify_platform(platform)
    record(
        "all-safe-platform-invariants-pass",
        verification.ok,
        violation_count=len(verification.violations),
        violations=verification.violations,
    )

    naive_result = run_naive_incident(seed)
    record(
        "legacy-negative-control-detects-all-pathologies",
        naive_result.all_pathologies_detected,
        detected_codes=naive_result.detected_codes,
        details=naive_result.violation_details,
    )

    switch_latencies = [sample["convergence_latency_ms"] for runtime in platform.tenants() for sample in runtime.switch_samples]
    kill_latencies = [sample["convergence_latency_ms"] for runtime in platform.tenants() for sample in runtime.kill_samples]
    metrics = {
        "seed": seed,
        "tenant_count": len(platform.tenants()),
        "check_count": len(checks),
        "verification_check_count": verification.check_count,
        "verification_violation_count": len(verification.violations),
        "switch_max_convergence_ms": max(switch_latencies or [0.0]),
        "kill_max_convergence_ms": max(kill_latencies or [0.0]),
        "switch_deadline_ms": limits.convergence_deadline_ms,
        "gateway_calls_by_tenant": {
            runtime.tenant_id: len(runtime.gateway.calls) for runtime in platform.tenants()
        },
        "resource_count_by_tenant": {
            runtime.tenant_id: len(runtime.resources.resources) for runtime in platform.tenants()
        },
        "compensation_count_by_tenant": {
            runtime.tenant_id: len(runtime.compensations.records) for runtime in platform.tenants()
        },
        "waiter_peak_items": {runtime.tenant_id: runtime.waiters.peak_items for runtime in platform.tenants()},
        "rollback_first_new_calls": rollback_first.new_gateway_calls,
        "rollback_second_new_calls": rollback_second.new_gateway_calls,
        "naive_detected_codes": naive_result.detected_codes,
        "memory": platform.memory_snapshot(),
    }
    return SafeIncidentResult(
        platform=platform,
        verification=verification,
        checks=checks,
        metrics=metrics,
        naive=naive_result,
    )
