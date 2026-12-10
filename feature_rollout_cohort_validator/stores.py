"""Tenant-scoped bounded registries for cohort, effects, resources, and compensation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .bounded import BoundedMap
from .model import (
    CompensationRecord,
    CohortAssignment,
    EffectRecord,
    ResourceOwnership,
    RuntimeLimits,
)


@dataclass
class CohortRegistry:
    limits: RuntimeLimits
    assignments: BoundedMap = None  # type: ignore[assignment]
    active_sessions: BoundedMap = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.assignments is None:
            self.assignments = BoundedMap(
                "cohort_assignments",
                self.limits.cohort_max_entries,
                self.limits.cohort_max_bytes,
            )
        if self.active_sessions is None:
            self.active_sessions = BoundedMap(
                "active_session_cohorts",
                self.limits.active_session_max_entries,
                self.limits.active_session_max_bytes,
            )

    def store(self, assignment: CohortAssignment) -> None:
        self.assignments.put(assignment.assignment_key, assignment)
        self.active_sessions.put(assignment.session_key, assignment.epoch)

    def active_epoch(self, session_key: str) -> int | None:
        return self.active_sessions.get(session_key)

    def get_active(self, tenant_id: str, rollout_id: str, session_id: str) -> CohortAssignment | None:
        session_key = f"session:{tenant_id}:{rollout_id}:{session_id}"
        epoch = self.active_sessions.get(session_key)
        if epoch is None:
            return None
        assignment_key = f"assignment:{tenant_id}:{rollout_id}:{session_id}:e{epoch}"
        return self.assignments.get(assignment_key)

    def all_assignments(self) -> list[CohortAssignment]:
        return list(self.assignments.values())

    def snapshot(self) -> dict[str, Any]:
        return {
            "assignments": self.assignments.snapshot(),
            "active_sessions": self.active_sessions.snapshot(),
        }


class IdempotencyStore:
    def __init__(self, limits: RuntimeLimits) -> None:
        self.records = BoundedMap(
            "idempotency_records",
            limits.idempotency_max_entries,
            limits.idempotency_max_bytes,
        )

    def get(self, key: str) -> EffectRecord | None:
        return self.records.get(key)

    def save(self, record: EffectRecord) -> EffectRecord:
        return self.records.put(record.idempotency_key, record)

    def all(self) -> list[EffectRecord]:
        return list(self.records.values())

    def snapshot(self) -> dict[str, Any]:
        return self.records.snapshot()


class ResourceRegistry:
    def __init__(self, limits: RuntimeLimits) -> None:
        self.resources = BoundedMap(
            "resource_ownership",
            limits.resource_max_entries,
            limits.resource_max_bytes,
        )

    def get(self, resource_key: str) -> ResourceOwnership | None:
        return self.resources.get(resource_key)

    def require(self, resource_key: str) -> ResourceOwnership:
        return self.resources.require(resource_key)

    def save(self, ownership: ResourceOwnership) -> ResourceOwnership:
        return self.resources.put(ownership.resource_key, ownership)

    def all(self) -> list[ResourceOwnership]:
        return list(self.resources.values())

    def snapshot(self) -> dict[str, Any]:
        return self.resources.snapshot()


class CompensationRegistry:
    def __init__(self, limits: RuntimeLimits) -> None:
        self.records = BoundedMap(
            "compensation_records",
            limits.compensation_max_entries,
            limits.compensation_max_bytes,
        )

    def get(self, idempotency_key: str) -> CompensationRecord | None:
        return self.records.get(idempotency_key)

    def save(self, record: CompensationRecord) -> CompensationRecord:
        return self.records.put(record.idempotency_key, record)

    def all(self) -> list[CompensationRecord]:
        return list(self.records.values())

    def snapshot(self) -> dict[str, Any]:
        return self.records.snapshot()
