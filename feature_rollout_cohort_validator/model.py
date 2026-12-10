"""Domain model and hard SLO/memory limits."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from .errors import ConfigurationError
from .hashing import digest_value, stable_bucket


class Cohort(str, Enum):
    CONTROL = "control"
    EXPERIMENT = "experiment"


class Tier(str, Enum):
    INGRESS = "ingress"
    BACKEND = "backend"
    SDK = "sdk"


class EffectKind(str, Enum):
    PROVISION = "provision_resource"
    BILL = "charge_billing"
    DELAYED_WRITE = "write_delayed_event"
    REVOKE = "revoke_resource"
    REFUND = "refund_billing"
    COMPENSATE = "compensate_record"


class EffectStatus(str, Enum):
    RESERVED = "reserved"
    EXECUTED = "executed"
    UNKNOWN = "unknown"
    REJECTED = "rejected"
    FAILED = "failed"


class ResourceStatus(str, Enum):
    ACTIVE = "active"
    REVOKING = "revoking"
    REVOKED = "revoked"
    RETAINED = "retained"
    ATTRIBUTED = "irreversible_attributed"
    COMPENSATED = "compensated"


class CompensationKind(str, Enum):
    REFUND = "refund"
    CREDIT = "credit"
    MANUAL_TICKET = "manual_ticket"
    ATTRIBUTION = "attribution"
    RETENTION = "retention"


class CompensationStatus(str, Enum):
    RECORDED = "recorded"
    EXECUTED = "executed"
    FAILED = "failed"


class RemediationDecision(str, Enum):
    REVOKE = "revoke"
    COMPENSATE = "compensate"
    RETAIN = "retain"


def to_jsonable(value: Any) -> Any:
    if hasattr(value, "__dataclass_fields__"):
        return {
            name: to_jsonable(getattr(value, name))
            for name in value.__dataclass_fields__
        }
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {str(key): to_jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [to_jsonable(item) for item in value]
    return value


@dataclass(frozen=True)
class AttributeRule:
    attribute: str
    equals: str
    cohort: Cohort
    priority: int = 0

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class CohortRule:
    tier: Tier
    rule_id: str
    salt: str
    hash_percent_bp: int = 0
    attribute_rules: tuple[AttributeRule, ...] = ()

    def __post_init__(self) -> None:
        if not 0 <= self.hash_percent_bp <= 10_000:
            raise ValueError("hash_percent_bp must be between 0 and 10000")

    def resolve(
        self,
        tenant_id: str,
        rollout_id: str,
        session_id: str,
        attributes: dict[str, Any],
    ) -> Cohort:
        for rule in sorted(self.attribute_rules, key=lambda item: item.priority, reverse=True):
            if str(attributes.get(rule.attribute, "")) == rule.equals:
                return rule.cohort
        bucket = stable_bucket(
            tenant_id,
            rollout_id,
            session_id,
            self.rule_id,
            self.salt,
            modulus=10_000,
        )
        return Cohort.EXPERIMENT if bucket < self.hash_percent_bp else Cohort.CONTROL

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class ResourcePolicy:
    provision_enabled: bool = True
    billing_enabled: bool = True
    delayed_write_enabled: bool = True
    reversible_resource_types: tuple[str, ...] = ("compute", "storage", "subscription")

    def is_reversible_type(self, resource_type: str) -> bool:
        return resource_type in self.reversible_resource_types

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class ConfigGeneration:
    generation_id: str
    generation_seq: int
    rollout_id: str
    tenant_id: str
    created_at_ms: float
    rules: dict[Tier, CohortRule]
    flags: dict[str, bool] = field(default_factory=dict)
    resource_policy: ResourcePolicy = field(default_factory=ResourcePolicy)
    delivery_delay_ms: dict[Tier, int] = field(default_factory=dict)
    parent_generation_id: str | None = None
    note: str = ""
    digest: str = ""

    def __post_init__(self) -> None:
        if self.generation_seq < 1:
            raise ValueError("generation_seq must be positive")
        missing = [tier for tier in Tier if tier not in self.rules]
        if missing:
            raise ConfigurationError(
                f"generation {self.generation_id} missing tier rules: {[t.value for t in missing]}"
            )
        material = {
            "generation_id": self.generation_id,
            "generation_seq": self.generation_seq,
            "rollout_id": self.rollout_id,
            "tenant_id": self.tenant_id,
            "parent_generation_id": self.parent_generation_id,
            "rules": {tier.value: rule.to_dict() for tier, rule in sorted(self.rules.items(), key=lambda item: item[0].value)},
            "flags": self.flags,
            "resource_policy": self.resource_policy.to_dict(),
            "note": self.note,
        }
        object.__setattr__(self, "digest", digest_value(material))

    def rule_for(self, tier: Tier) -> CohortRule:
        return self.rules[tier]

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass
class KillSwitchState:
    active: bool = False
    fence_seq: int = 0
    activated_at_ms: float | None = None
    reason: str = ""
    scope_tenant_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class AttributeUpdate:
    session_id: str
    attribute_version: int
    attributes: dict[str, Any]
    updated_at_ms: float
    source: str = "profile-service"

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class CohortAssignment:
    tenant_id: str
    rollout_id: str
    session_id: str
    epoch: int
    cohort: Cohort
    generation_id: str
    bundle_digest: str
    attribute_version: int
    rule_digest: str
    assigned_at_ms: float
    stable_pin: bool = True

    @property
    def assignment_key(self) -> str:
        return f"assignment:{self.tenant_id}:{self.rollout_id}:{self.session_id}:e{self.epoch}"

    @property
    def session_key(self) -> str:
        return f"session:{self.tenant_id}:{self.rollout_id}:{self.session_id}"

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class ExecutionTicket:
    ticket_id: str
    tenant_id: str
    rollout_id: str
    session_id: str
    request_id: str
    idempotency_key: str
    cohort: Cohort
    generation_id: str
    bundle_digest: str
    issued_at_ms: float
    kill_fence_seq: int = 0
    digest: str = ""

    def __post_init__(self) -> None:
        material = {
            "ticket_id": self.ticket_id,
            "tenant_id": self.tenant_id,
            "rollout_id": self.rollout_id,
            "session_id": self.session_id,
            "request_id": self.request_id,
            "idempotency_key": self.idempotency_key,
            "cohort": self.cohort.value,
            "generation_id": self.generation_id,
            "bundle_digest": self.bundle_digest,
            "issued_at_ms": self.issued_at_ms,
            "kill_fence_seq": self.kill_fence_seq,
        }
        object.__setattr__(self, "digest", digest_value(material))

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class EffectRequest:
    request_id: str
    idempotency_key: str
    tenant_id: str
    rollout_id: str
    session_id: str
    resource_key: str
    kind: EffectKind
    cohort: Cohort
    generation_id: str
    bundle_digest: str
    created_at_ms: float
    resource_type: str = "compute"
    amount_cents: int = 0
    payload: dict[str, Any] = field(default_factory=dict)
    reversible: bool = True
    remediation: bool = False
    remediation_generation_id: str | None = None
    origin_worker: str = "service"

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass
class EffectCall:
    seq: int
    at_ms: float
    tenant_id: str
    idempotency_key: str
    kind: EffectKind
    worker_id: str
    generation_id: str
    external_id: str | None = None
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass
class EffectRecord:
    idempotency_key: str
    fingerprint: str
    request: EffectRequest
    status: EffectStatus
    updated_at_ms: float
    attempts: int = 1
    external_effect_id: str | None = None
    external_calls: int = 0
    resource_id: str | None = None
    error_code: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "fingerprint": self.fingerprint,
            "request": self.request.to_dict(),
            "status": self.status.value,
            "updated_at_ms": self.updated_at_ms,
            "attempts": self.attempts,
            "external_effect_id": self.external_effect_id,
            "external_calls": self.external_calls,
            "resource_id": self.resource_id,
            "error_code": self.error_code,
        }


@dataclass
class ResourceOwnership:
    resource_id: str
    resource_key: str
    tenant_id: str
    rollout_id: str
    session_id: str
    cohort: Cohort
    generation_id: str
    bundle_digest: str
    owner_request_id: str
    resource_type: str
    reversible: bool
    created_at_ms: float
    updated_at_ms: float
    effect_keys: list[str] = field(default_factory=list)
    irreversible_action_keys: list[str] = field(default_factory=list)
    external_resource_id: str | None = None
    billed_amount_cents: int = 0
    status: ResourceStatus = ResourceStatus.ACTIVE
    retention_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass
class CompensationRecord:
    compensation_id: str
    idempotency_key: str
    tenant_id: str
    rollout_id: str
    resource_id: str
    kind: CompensationKind
    reason: str
    amount_cents: int
    created_at_ms: float
    status: CompensationStatus = CompensationStatus.RECORDED
    executed_at_ms: float | None = None
    external_compensation_id: str | None = None
    linked_effect_key: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class WaitTicket:
    wait_id: str
    tenant_id: str
    request_id: str
    enqueued_at_ms: float
    estimated_bytes: int = 0
    reason: str = "admission-control"

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class TraceEvent:
    seq: int
    at_ms: float
    tenant_id: str
    kind: str
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class RuntimeLimits:
    cohort_max_entries: int = 20_000
    cohort_max_bytes: int = 64 * 1024 * 1024
    active_session_max_entries: int = 20_000
    active_session_max_bytes: int = 16 * 1024 * 1024
    config_max_generations: int = 256
    config_max_bytes: int = 16 * 1024 * 1024
    idempotency_max_entries: int = 100_000
    idempotency_max_bytes: int = 64 * 1024 * 1024
    resource_max_entries: int = 50_000
    resource_max_bytes: int = 64 * 1024 * 1024
    compensation_max_entries: int = 20_000
    compensation_max_bytes: int = 32 * 1024 * 1024
    wait_max_items: int = 1_024
    wait_max_bytes: int = 4 * 1024 * 1024
    convergence_deadline_ms: float = 3_000.0
    added_p99_budget_ns: int = 2_000_000
    throughput_min_ratio: float = 0.80

    @classmethod
    def tight(cls, **overrides: Any) -> "RuntimeLimits":
        values = {
            "cohort_max_entries": 8,
            "cohort_max_bytes": 8_192,
            "active_session_max_entries": 8,
            "active_session_max_bytes": 8_192,
            "config_max_generations": 8,
            "config_max_bytes": 65_536,
            "idempotency_max_entries": 16,
            "idempotency_max_bytes": 16_384,
            "resource_max_entries": 8,
            "resource_max_bytes": 16_384,
            "compensation_max_entries": 8,
            "compensation_max_bytes": 16_384,
            "wait_max_items": 3,
            "wait_max_bytes": 4_096,
        }
        values.update(overrides)
        return cls(**values)
