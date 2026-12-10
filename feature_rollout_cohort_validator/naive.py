"""Deliberately unsafe legacy rollout behavior used as a negative control."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .model import AttributeRule, Cohort, CohortRule, Tier


EXPECTED_NAIVE_CODES = [
    "NAIVE_MIXED_TIER_COHORT_PATH",
    "NAIVE_SESSION_COHORT_FLIP",
    "NAIVE_DUPLICATE_PROVISION",
    "NAIVE_DUPLICATE_BILLING",
    "NAIVE_POST_KILL_SIDE_EFFECT",
    "NAIVE_DUPLICATE_ROLLBACK_REVOCATION",
    "NAIVE_MISSING_IRREVERSIBLE_COMPENSATION",
    "NAIVE_CROSS_TENANT_STATE_COLLISION",
]


@dataclass
class NaiveIncidentResult:
    events: list[dict[str, Any]] = field(default_factory=list)
    calls: list[dict[str, Any]] = field(default_factory=list)
    resources: dict[str, dict[str, Any]] = field(default_factory=dict)
    charges: list[dict[str, Any]] = field(default_factory=list)
    revocations: list[dict[str, Any]] = field(default_factory=list)
    collisions: list[dict[str, Any]] = field(default_factory=list)
    detected_codes: list[str] = field(default_factory=list)
    violation_details: dict[str, Any] = field(default_factory=dict)

    @property
    def all_pathologies_detected(self) -> bool:
        return all(code in self.detected_codes for code in EXPECTED_NAIVE_CODES)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": "feature-rollout-cohort-validator/naive-incident/v1",
            "all_pathologies_detected": self.all_pathologies_detected,
            "expected_codes": EXPECTED_NAIVE_CODES,
            "detected_codes": self.detected_codes,
            "violation_details": self.violation_details,
            "events": self.events,
            "calls": self.calls,
            "resources": self.resources,
            "charges": self.charges,
            "revocations": self.revocations,
            "collisions": self.collisions,
        }


class NaiveRolloutSystem:
    """Last-writer-wins implementation with the task's failure modes."""

    def __init__(self) -> None:
        self.rules = {
            Tier.INGRESS: CohortRule(
                tier=Tier.INGRESS,
                rule_id="naive-ingress",
                salt="shared-salt",
                hash_percent_bp=0,
                attribute_rules=(AttributeRule("beta", "true", Cohort.EXPERIMENT, 10),),
            ),
            Tier.BACKEND: CohortRule(
                tier=Tier.BACKEND,
                rule_id="naive-backend",
                salt="shared-salt",
                hash_percent_bp=0,
                attribute_rules=(AttributeRule("beta", "true", Cohort.CONTROL, 10),),
            ),
            Tier.SDK: CohortRule(
                tier=Tier.SDK,
                rule_id="naive-sdk",
                salt="shared-salt",
                hash_percent_bp=10_000,
            ),
        }
        self.session_cohort_cache: dict[str, Cohort] = {}
        self.resources: dict[str, dict[str, Any]] = {}
        self.charges: list[dict[str, Any]] = []
        self.revocations: list[dict[str, Any]] = []
        self.calls: list[dict[str, Any]] = []
        self.collisions: list[dict[str, Any]] = []
        self.events: list[dict[str, Any]] = []
        self.central_kill_active = False
        self.old_worker_cached_kill = False
        self._sequence = 0

    def _event(self, kind: str, **details: Any) -> None:
        self.events.append({"kind": kind, "sequence": len(self.events) + 1, **details})

    def resolve_tier(
        self,
        tier: Tier,
        session_id: str,
        attributes: dict[str, Any],
        tenant_id: str,
    ) -> Cohort:
        # The naive code passes one global tenant label and caches only by session.
        cohort = self.rules[tier].resolve("shared-rule-tenant", "naive-rollout", session_id, attributes)
        self.session_cohort_cache[session_id] = cohort
        self._event(
            "naive_tier_resolved",
            tier=tier.value,
            tenant_id=tenant_id,
            session_id=session_id,
            cohort=cohort.value,
        )
        return cohort

    def _record_call(self, **details: Any) -> dict[str, Any]:
        self._sequence += 1
        call = {"seq": self._sequence, **details}
        self.calls.append(call)
        return call

    def handle_request(
        self,
        tenant_id: str,
        session_id: str,
        resource_key: str,
        request_key: str,
        attributes: dict[str, Any],
        generation_id: str,
    ) -> dict[Tier, Cohort]:
        decisions = {
            tier: self.resolve_tier(tier, session_id, attributes, tenant_id)
            for tier in Tier
        }
        mixed = len({cohort.value for cohort in decisions.values()}) > 1
        existing = self.resources.get(resource_key)
        if existing is not None and existing.get("tenant_id") != tenant_id:
            collision = {
                "resource_key": resource_key,
                "previous_tenant_id": existing.get("tenant_id"),
                "current_tenant_id": tenant_id,
                "session_id": session_id,
            }
            self.collisions.append(collision)
            self._event("naive_cross_tenant_collision", **collision)

        self.resources[resource_key] = {
            "resource_key": resource_key,
            "tenant_id": tenant_id,
            "session_id": session_id,
            "generation_id": generation_id,
            "cohort_decisions": {tier.value: cohort.value for tier, cohort in decisions.items()},
        }
        self.charges.append(
            {
                "request_key": request_key,
                "resource_key": resource_key,
                "tenant_id": tenant_id,
                "amount_cents": 1299,
                "generation_id": generation_id,
            }
        )
        self._record_call(
            kind="provision_resource",
            request_key=request_key,
            resource_key=resource_key,
            tenant_id=tenant_id,
            generation_id=generation_id,
        )
        self._record_call(
            kind="charge_billing",
            request_key=request_key,
            resource_key=resource_key,
            tenant_id=tenant_id,
            generation_id=generation_id,
        )
        self._event(
            "naive_request_executed",
            tenant_id=tenant_id,
            session_id=session_id,
            resource_key=resource_key,
            request_key=request_key,
            generation_id=generation_id,
            decisions={tier.value: cohort.value for tier, cohort in decisions.items()},
            mixed_tier_path=mixed,
        )
        return decisions

    def old_worker_submit_after_kill(
        self,
        tenant_id: str,
        session_id: str,
        resource_key: str,
        request_key: str,
    ) -> None:
        if self.old_worker_cached_kill:
            self._event("old_worker_skipped_after_local_kill", request_key=request_key)
            return
        self.resources[resource_key] = {
            "resource_key": resource_key,
            "tenant_id": tenant_id,
            "session_id": session_id,
            "generation_id": "gen-naive-g1",
        }
        self.charges.append(
            {
                "request_key": request_key,
                "resource_key": resource_key,
                "tenant_id": tenant_id,
                "amount_cents": 777,
                "generation_id": "gen-naive-g1",
            }
        )
        self._record_call(
            kind="provision_resource",
            request_key=request_key,
            resource_key=resource_key,
            tenant_id=tenant_id,
            generation_id="gen-naive-g1",
            after_central_kill=True,
            worker="worker-old-g1",
        )
        self._event(
            "old_worker_submitted_after_kill",
            request_key=request_key,
            resource_key=resource_key,
            tenant_id=tenant_id,
        )

    def rollback_revoke(self, resource_key: str, revocation_key: str, tenant_id: str = "tenant-a") -> None:
        self.revocations.append(
            {
                "revocation_key": revocation_key,
                "resource_key": resource_key,
                "tenant_id": tenant_id,
            }
        )
        self._record_call(
            kind="revoke_resource",
            request_key=revocation_key,
            resource_key=resource_key,
            tenant_id=tenant_id,
            generation_id="gen-naive-rollback",
        )
        self._event("naive_rollback_revocation", resource_key=resource_key, revocation_key=revocation_key)


def run_naive_incident(seed: int = 7) -> NaiveIncidentResult:
    del seed
    system = NaiveRolloutSystem()
    session = "sess-main"

    first = system.handle_request(
        tenant_id="tenant-a",
        session_id=session,
        resource_key="resource-main",
        request_key="req-main-1",
        attributes={"beta": "true", "plan": "pro"},
        generation_id="gen-naive-g1",
    )

    system.central_kill_active = True
    system._event("central_kill_activated_but_old_worker_cache_stale")

    updated = system.handle_request(
        tenant_id="tenant-a",
        session_id=session,
        resource_key="resource-main",
        request_key="req-main-1-retry-new-config",
        attributes={"beta": "false", "plan": "control"},
        generation_id="gen-naive-g2-control",
    )

    system.old_worker_submit_after_kill(
        tenant_id="tenant-a",
        session_id=session,
        resource_key="resource-after-kill",
        request_key="req-old-worker-after-kill",
    )

    system.rollback_revoke("resource-partial", "revoke-partial-1")
    system.rollback_revoke("resource-partial", "revoke-partial-1")
    system.rollback_revoke("resource-active", "revoke-active-1")
    system._event(
        "irreversible_charge_left_without_compensation",
        resource_key="resource-irreversible",
        amount_cents=5000,
    )

    system.handle_request(
        tenant_id="tenant-b",
        session_id=session,
        resource_key="resource-main",
        request_key="req-tenant-b",
        attributes={"beta": "true"},
        generation_id="gen-naive-g1",
    )

    result = NaiveIncidentResult(
        events=system.events,
        calls=system.calls,
        resources=system.resources,
        charges=system.charges,
        revocations=system.revocations,
        collisions=system.collisions,
    )

    first_mixed = any(event.get("mixed_tier_path") for event in system.events)
    if first_mixed or len({cohort.value for cohort in first.values()}) > 1:
        result.detected_codes.append("NAIVE_MIXED_TIER_COHORT_PATH")
        result.violation_details["first_decisions"] = {
            tier.value: cohort.value for tier, cohort in first.items()
        }

    if first[Tier.INGRESS] != updated[Tier.INGRESS]:
        result.detected_codes.append("NAIVE_SESSION_COHORT_FLIP")
        result.violation_details["ingress_cohort_before_after"] = [
            first[Tier.INGRESS].value,
            updated[Tier.INGRESS].value,
        ]

    provision_counts: dict[str, int] = {}
    billing_counts: dict[str, int] = {}
    for call in system.calls:
        if call["kind"] == "provision_resource":
            provision_counts[call["resource_key"]] = provision_counts.get(call["resource_key"], 0) + 1
    for charge in system.charges:
        billing_counts[charge["resource_key"]] = billing_counts.get(charge["resource_key"], 0) + 1
    duplicate_provisions = {key: count for key, count in provision_counts.items() if count > 1}
    duplicate_billing = {key: count for key, count in billing_counts.items() if count > 1}
    if duplicate_provisions:
        result.detected_codes.append("NAIVE_DUPLICATE_PROVISION")
        result.violation_details["duplicate_provisions"] = duplicate_provisions
    if duplicate_billing:
        result.detected_codes.append("NAIVE_DUPLICATE_BILLING")
        result.violation_details["duplicate_billing"] = duplicate_billing

    post_kill = [call for call in system.calls if call.get("after_central_kill")]
    if post_kill:
        result.detected_codes.append("NAIVE_POST_KILL_SIDE_EFFECT")
        result.violation_details["post_kill_calls"] = post_kill

    revocation_counts: dict[str, int] = {}
    for revocation in system.revocations:
        revocation_counts[revocation["revocation_key"]] = revocation_counts.get(
            revocation["revocation_key"], 0
        ) + 1
    duplicate_revocations = {key: count for key, count in revocation_counts.items() if count > 1}
    if duplicate_revocations:
        result.detected_codes.append("NAIVE_DUPLICATE_ROLLBACK_REVOCATION")
        result.violation_details["duplicate_revocations"] = duplicate_revocations

    if any(event["kind"] == "irreversible_charge_left_without_compensation" for event in system.events):
        result.detected_codes.append("NAIVE_MISSING_IRREVERSIBLE_COMPENSATION")

    if system.collisions:
        result.detected_codes.append("NAIVE_CROSS_TENANT_STATE_COLLISION")
        result.violation_details["collisions"] = system.collisions

    return result
