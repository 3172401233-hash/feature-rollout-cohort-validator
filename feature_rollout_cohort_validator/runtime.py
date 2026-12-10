"""Tenant-scoped rollout runtime and authoritative coordination surface."""

from __future__ import annotations

from dataclasses import dataclass, field
from threading import RLock
from typing import Any

from .bounded import BoundedMap, BoundedQueue
from .effects import ExternalSideEffectGateway, UnknownOutcome
from .errors import (
    CohortMismatchError,
    ConfigurationError,
    GenerationMismatchError,
    IdempotencyConflict,
    ResourceLineageError,
    TenantIsolationError,
)
from .hashing import digest_value, sha256_hex
from .model import (
    CohortAssignment,
    CompensationKind,
    CompensationRecord,
    CompensationStatus,
    ConfigGeneration,
    EffectKind,
    EffectRecord,
    EffectRequest,
    EffectStatus,
    ExecutionTicket,
    KillSwitchState,
    ResourceOwnership,
    ResourceStatus,
    RuntimeLimits,
    Tier,
    TraceEvent,
    WaitTicket,
)
from .stores import CohortRegistry, CompensationRegistry, IdempotencyStore, ResourceRegistry


@dataclass
class DeliveryJob:
    seq: int
    due_at_ms: float
    kind: str
    tier: Tier | None = None
    generation_id: str | None = None
    fence_seq: int | None = None


@dataclass
class WorkerState:
    worker_id: str
    tier: Tier
    generation_id: str | None
    registered_at_ms: float
    kill_fence_seq: int = 0
    auto_receive: bool = True


@dataclass
class EffectOutcome:
    accepted: bool
    status: EffectStatus
    record: EffectRecord
    duplicated: bool = False
    reconciled: bool = False
    blocked: bool = False
    error_code: str | None = None

    @property
    def external_id(self) -> str | None:
        return self.record.external_effect_id

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "status": self.status.value,
            "duplicated": self.duplicated,
            "reconciled": self.reconciled,
            "blocked": self.blocked,
            "error_code": self.error_code,
            "external_id": self.external_id,
            "record": self.record.to_dict(),
        }


@dataclass
class ReconciliationReport:
    rollback_key: str
    rollback_generation_id: str
    started_at_ms: float
    finished_at_ms: float
    items: list[dict[str, Any]] = field(default_factory=list)
    gateway_calls_before: int = 0
    gateway_calls_after: int = 0
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        successful_statuses = {
            EffectStatus.EXECUTED.value,
            CompensationStatus.RECORDED.value,
            "already_revoked",
        }
        return not self.errors and all(item.get("status") in successful_statuses for item in self.items)

    @property
    def new_gateway_calls(self) -> int:
        return self.gateway_calls_after - self.gateway_calls_before

    def to_dict(self) -> dict[str, Any]:
        return {
            "rollback_key": self.rollback_key,
            "rollback_generation_id": self.rollback_generation_id,
            "started_at_ms": self.started_at_ms,
            "finished_at_ms": self.finished_at_ms,
            "items": self.items,
            "gateway_calls_before": self.gateway_calls_before,
            "gateway_calls_after": self.gateway_calls_after,
            "new_gateway_calls": self.new_gateway_calls,
            "errors": self.errors,
            "ok": self.ok,
        }


def request_fingerprint(request: EffectRequest) -> str:
    return digest_value(
        {
            "tenant_id": request.tenant_id,
            "rollout_id": request.rollout_id,
            "idempotency_key": request.idempotency_key,
            "resource_key": request.resource_key,
            "resource_type": request.resource_type,
            "kind": request.kind.value,
            "amount_cents": request.amount_cents,
            "payload": request.payload,
            "reversible": request.reversible,
            "remediation": request.remediation,
            "remediation_generation_id": request.remediation_generation_id,
        }
    )


class TenantRuntime:
    """All mutable state for one tenant. Instances never share registries."""

    def __init__(
        self,
        tenant_id: str,
        limits: RuntimeLimits | None = None,
        clock_ms: float = 0.0,
        gateway: ExternalSideEffectGateway | None = None,
    ) -> None:
        self.tenant_id = tenant_id
        self.limits = limits or RuntimeLimits()
        self.clock_ms = clock_ms
        self.lock = RLock()
        self.configs = BoundedMap(
            "config_generations",
            self.limits.config_max_generations,
            self.limits.config_max_bytes,
        )
        self.cohorts = CohortRegistry(self.limits)
        self.idempotency = IdempotencyStore(self.limits)
        self.resources = ResourceRegistry(self.limits)
        self.compensations = CompensationRegistry(self.limits)
        self.waiters = BoundedQueue(
            "waiting_requests",
            self.limits.wait_max_items,
            self.limits.wait_max_bytes,
        )
        self.gateway = gateway or ExternalSideEffectGateway()
        self.kill = KillSwitchState(scope_tenant_id=tenant_id)
        self.tier_pointers: dict[Tier, str | None] = {tier: None for tier in Tier}
        self.workers: dict[str, WorkerState] = {}
        self.events: list[TraceEvent] = []
        self.attribute_updates: list[Any] = []
        self.delivery_jobs: list[DeliveryJob] = []
        self.switch_samples: list[dict[str, Any]] = []
        self.kill_samples: list[dict[str, Any]] = []
        self._config_progress: dict[str, dict[str, Any]] = {}
        self._event_seq = 0
        self._job_seq = 0
        self._ticket_seq = 0
        self._wait_seq = 0

    def emit(self, kind: str, details: dict[str, Any] | None = None, at_ms: float | None = None) -> TraceEvent:
        self._event_seq += 1
        event = TraceEvent(
            seq=self._event_seq,
            at_ms=self.clock_ms if at_ms is None else at_ms,
            tenant_id=self.tenant_id,
            kind=kind,
            details=dict(details or {}),
        )
        self.events.append(event)
        return event

    def advance(self, milliseconds: float) -> None:
        if milliseconds < 0:
            raise ValueError("clock cannot move backwards")
        self.clock_ms += milliseconds
        due = sorted(
            (job for job in self.delivery_jobs if job.due_at_ms <= self.clock_ms),
            key=lambda job: (job.due_at_ms, job.seq),
        )
        self.delivery_jobs = [job for job in self.delivery_jobs if job.due_at_ms > self.clock_ms]
        for job in due:
            self._apply_delivery_job(job)

    def advance_to(self, timestamp_ms: float) -> None:
        if timestamp_ms < self.clock_ms:
            raise ValueError("clock cannot move backwards")
        self.advance(timestamp_ms - self.clock_ms)

    def _apply_delivery_job(self, job: DeliveryJob) -> None:
        if job.kind == "config" and job.tier is not None and job.generation_id is not None:
            self.tier_pointers[job.tier] = job.generation_id
            for worker in self.workers.values():
                if worker.tier == job.tier and worker.auto_receive:
                    worker.generation_id = job.generation_id
            progress = self._config_progress.setdefault(
                job.generation_id,
                {"published_at_ms": job.due_at_ms, "delivered_at_ms": {}},
            )
            progress["delivered_at_ms"][job.tier.value] = job.due_at_ms
            self.emit(
                "config_delivered",
                {
                    "generation_id": job.generation_id,
                    "tier": job.tier.value,
                    "due_at_ms": job.due_at_ms,
                },
                at_ms=job.due_at_ms,
            )
            delivered = progress["delivered_at_ms"]
            if len(delivered) == len(Tier):
                latency = max(delivered.values()) - progress["published_at_ms"]
                sample = {
                    "generation_id": job.generation_id,
                    "published_at_ms": progress["published_at_ms"],
                    "converged_at_ms": max(delivered.values()),
                    "convergence_latency_ms": latency,
                    "tiers": dict(delivered),
                    "deadline_ms": self.limits.convergence_deadline_ms,
                    "passed": latency <= self.limits.convergence_deadline_ms,
                }
                self.switch_samples.append(sample)
        elif job.kind == "kill" and job.fence_seq is not None:
            for worker in self.workers.values():
                if worker.auto_receive:
                    worker.kill_fence_seq = job.fence_seq
            activated = self.kill.activated_at_ms if self.kill.activated_at_ms is not None else job.due_at_ms
            latency = job.due_at_ms - activated
            sample = {
                "fence_seq": job.fence_seq,
                "activated_at_ms": activated,
                "delivered_at_ms": job.due_at_ms,
                "convergence_latency_ms": latency,
                "passed": latency <= self.limits.convergence_deadline_ms,
            }
            self.kill_samples.append(sample)
            self.emit(
                "kill_fence_delivered",
                {"fence_seq": job.fence_seq, "convergence_latency_ms": latency},
                at_ms=job.due_at_ms,
            )

    def publish_generation(
        self,
        generation: ConfigGeneration,
        delays_ms: dict[Tier, int] | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            if generation.tenant_id != self.tenant_id:
                raise TenantIsolationError(
                    f"generation tenant {generation.tenant_id!r} != runtime tenant {self.tenant_id!r}"
                )
            self.configs.put(generation.generation_id, generation)
            self.active_generation_id = generation.generation_id
            delays = delays_ms or generation.delivery_delay_ms or {}
            self._config_progress[generation.generation_id] = {
                "published_at_ms": self.clock_ms,
                "delivered_at_ms": {},
            }
            for tier in Tier:
                delay = int(delays.get(tier, generation.delivery_delay_ms.get(tier, 0)) or 0)
                self._job_seq += 1
                self.delivery_jobs.append(
                    DeliveryJob(
                        seq=self._job_seq,
                        due_at_ms=self.clock_ms + delay,
                        kind="config",
                        tier=tier,
                        generation_id=generation.generation_id,
                    )
                )
            self.emit(
                "config_published",
                {
                    "generation_id": generation.generation_id,
                    "generation_seq": generation.generation_seq,
                    "rollout_id": generation.rollout_id,
                    "digest": generation.digest,
                    "delays_ms": {tier.value: int(delays.get(tier, 0)) for tier in Tier},
                },
            )
            return {
                "generation_id": generation.generation_id,
                "published_at_ms": self.clock_ms,
                "pending_tiers": [tier.value for tier in Tier],
            }

    def converge_config(self, max_step_ms: float = 10.0) -> dict[str, Any]:
        deadline = self.clock_ms + self.limits.convergence_deadline_ms
        while any(job.kind == "config" for job in self.delivery_jobs) and self.clock_ms < deadline:
            self.advance(min(max_step_ms, max(0.0, deadline - self.clock_ms)))
        pending = [
            {"tier": job.tier.value if job.tier else None, "generation_id": job.generation_id}
            for job in self.delivery_jobs
            if job.kind == "config"
        ]
        latest = self.switch_samples[-1] if self.switch_samples else None
        return {"pending": pending, "latest_sample": latest, "converged": not pending}

    def register_worker(
        self,
        worker_id: str,
        tier: Tier,
        generation_id: str | None,
        auto_receive: bool = True,
    ) -> WorkerState:
        worker = WorkerState(
            worker_id=worker_id,
            tier=tier,
            generation_id=generation_id,
            registered_at_ms=self.clock_ms,
            auto_receive=auto_receive,
        )
        self.workers[worker_id] = worker
        self.emit("worker_registered", {"worker_id": worker_id, "tier": tier.value, "generation_id": generation_id})
        return worker

    def activate_kill(self, reason: str = "manual kill switch", fence_delay_ms: int = 120) -> dict[str, Any]:
        with self.lock:
            self.kill.fence_seq += 1
            self.kill.active = True
            self.kill.activated_at_ms = self.clock_ms
            self.kill.reason = reason
            self._job_seq += 1
            self.delivery_jobs.append(
                DeliveryJob(
                    seq=self._job_seq,
                    due_at_ms=self.clock_ms + fence_delay_ms,
                    kind="kill",
                    fence_seq=self.kill.fence_seq,
                )
            )
            self.emit(
                "kill_activated",
                {"fence_seq": self.kill.fence_seq, "reason": reason, "activated_at_ms": self.clock_ms},
            )
            return {
                "fence_seq": self.kill.fence_seq,
                "activated_at_ms": self.clock_ms,
                "fence_delivery_at_ms": self.clock_ms + fence_delay_ms,
            }

    def record_attribute_update(
        self,
        session_id: str,
        attributes: dict[str, Any],
        attribute_version: int,
        at_ms: float | None = None,
        source: str = "profile-service",
    ) -> Any:
        if at_ms is not None:
            self.advance_to(at_ms)
        from .model import AttributeUpdate

        update = AttributeUpdate(
            session_id=session_id,
            attribute_version=attribute_version,
            attributes=dict(attributes),
            updated_at_ms=self.clock_ms,
            source=source,
        )
        self.attribute_updates.append(update)
        self.emit(
            "attribute_updated",
            {
                "session_id": session_id,
                "attribute_version": attribute_version,
                "attributes": dict(attributes),
            },
        )
        return update

    def active_generation(self) -> ConfigGeneration:
        if self.active_generation_id is None:
            raise ConfigurationError("no active configuration generation")
        return self.configs.require(self.active_generation_id)

    def resolve_session(
        self,
        session_id: str,
        attributes: dict[str, Any],
        attribute_version: int = 1,
        force_new_epoch: bool = False,
    ) -> CohortAssignment:
        with self.lock:
            bundle = self.active_generation()
            existing = self.cohorts.get_active(self.tenant_id, bundle.rollout_id, session_id)
            if existing is not None and not force_new_epoch:
                self.emit(
                    "cohort_pin_reused",
                    {
                        "session_id": session_id,
                        "epoch": existing.epoch,
                        "cohort": existing.cohort.value,
                        "generation_id": existing.generation_id,
                        "attribute_version": attribute_version,
                    },
                )
                return existing

            epoch = existing.epoch + 1 if existing is not None else 1
            rule = bundle.rule_for(Tier.INGRESS)
            cohort = rule.resolve(self.tenant_id, bundle.rollout_id, session_id, attributes)
            assignment = CohortAssignment(
                tenant_id=self.tenant_id,
                rollout_id=bundle.rollout_id,
                session_id=session_id,
                epoch=epoch,
                cohort=cohort,
                generation_id=bundle.generation_id,
                bundle_digest=bundle.digest,
                attribute_version=attribute_version,
                rule_digest=digest_value(rule.to_dict()),
                assigned_at_ms=self.clock_ms,
            )
            self.cohorts.store(assignment)
            self.emit(
                "cohort_assigned",
                {
                    "session_id": session_id,
                    "epoch": epoch,
                    "cohort": cohort.value,
                    "generation_id": bundle.generation_id,
                    "bundle_digest": bundle.digest,
                    "attribute_version": attribute_version,
                    "forced_transition": force_new_epoch,
                },
            )
            if existing is not None and force_new_epoch:
                self.emit(
                    "cohort_epoch_transition",
                    {
                        "session_id": session_id,
                        "previous_epoch": existing.epoch,
                        "new_epoch": epoch,
                        "previous_cohort": existing.cohort.value,
                        "new_cohort": cohort.value,
                        "previous_generation_id": existing.generation_id,
                        "new_generation_id": bundle.generation_id,
                    },
                )
            return assignment

    def issue_ticket(
        self,
        session_id: str,
        request_id: str,
        idempotency_key: str,
        attributes: dict[str, Any] | None = None,
        assignment: CohortAssignment | None = None,
    ) -> ExecutionTicket:
        with self.lock:
            if assignment is None:
                assignment = self.resolve_session(session_id, attributes or {})
            self._ticket_seq += 1
            ticket = ExecutionTicket(
                ticket_id=f"ticket-{self.tenant_id}-{self._ticket_seq:06d}",
                tenant_id=self.tenant_id,
                rollout_id=assignment.rollout_id,
                session_id=session_id,
                request_id=request_id,
                idempotency_key=idempotency_key,
                cohort=assignment.cohort,
                generation_id=assignment.generation_id,
                bundle_digest=assignment.bundle_digest,
                issued_at_ms=self.clock_ms,
                kill_fence_seq=self.kill.fence_seq if self.kill.active else 0,
            )
            self.emit("ticket_issued", ticket.to_dict())
            return ticket

    def enqueue_waiter(self, request_id: str, reason: str = "admission-control") -> WaitTicket:
        self._wait_seq += 1
        ticket = WaitTicket(
            wait_id=f"wait-{self.tenant_id}-{self._wait_seq:06d}",
            tenant_id=self.tenant_id,
            request_id=request_id,
            enqueued_at_ms=self.clock_ms,
            reason=reason,
        )
        self.waiters.put(ticket)
        self.emit("waiter_enqueued", ticket.to_dict())
        return ticket

    def admit_waiter(self) -> WaitTicket:
        ticket = self.waiters.get()
        self.emit("waiter_admitted", ticket.to_dict())
        return ticket

    def _validate_path(
        self,
        request: EffectRequest,
        ticket: ExecutionTicket | None,
    ) -> ConfigGeneration:
        if request.tenant_id != self.tenant_id:
            raise TenantIsolationError(
                f"request tenant {request.tenant_id!r} != runtime tenant {self.tenant_id!r}"
            )
        if ticket is not None:
            if ticket.tenant_id != self.tenant_id or ticket.rollout_id != request.rollout_id:
                raise TenantIsolationError("ticket tenant/rollout does not match runtime")
            if (
                ticket.idempotency_key != request.idempotency_key
                or ticket.generation_id != request.generation_id
                or ticket.bundle_digest != request.bundle_digest
                or ticket.cohort != request.cohort
            ):
                raise CohortMismatchError("request does not match its authoritative execution ticket")
        bundle = self.configs.get(request.generation_id)
        if bundle is None:
            raise GenerationMismatchError(f"immutable generation {request.generation_id} is not retained")
        if bundle.digest != request.bundle_digest:
            raise GenerationMismatchError("request bundle digest does not match retained generation")
        return bundle

    def _prepare_resource(
        self,
        request: EffectRequest,
        record: EffectRecord,
    ) -> ResourceOwnership:
        ownership = self.resources.get(request.resource_key)
        if ownership is None:
            if request.kind in {EffectKind.REVOKE, EffectKind.REFUND, EffectKind.COMPENSATE}:
                raise ResourceLineageError(
                    f"remediation effect {request.kind.value} has no resource {request.resource_key}"
                )
            resource_id = "res-" + sha256_hex(
                f"{request.tenant_id}\x1f{request.rollout_id}\x1f{request.resource_key}"
            )[:16]
            ownership = ResourceOwnership(
                resource_id=resource_id,
                resource_key=request.resource_key,
                tenant_id=request.tenant_id,
                rollout_id=request.rollout_id,
                session_id=request.session_id,
                cohort=request.cohort,
                generation_id=request.generation_id,
                bundle_digest=request.bundle_digest,
                owner_request_id=request.request_id,
                resource_type=request.resource_type,
                reversible=request.reversible,
                created_at_ms=self.clock_ms,
                updated_at_ms=self.clock_ms,
                effect_keys=[request.idempotency_key],
                irreversible_action_keys=[request.idempotency_key] if not request.reversible else [],
            )
            self.resources.save(ownership)
        else:
            if ownership.tenant_id != request.tenant_id or ownership.rollout_id != request.rollout_id:
                raise TenantIsolationError("resource ownership crosses tenant/rollout boundary")
            if not request.remediation and (
                ownership.cohort != request.cohort
                or ownership.generation_id != request.generation_id
                or ownership.bundle_digest != request.bundle_digest
            ):
                raise ResourceLineageError(
                    "resource already owned by a different stable cohort/generation"
                )
            if request.idempotency_key not in ownership.effect_keys:
                ownership.effect_keys.append(request.idempotency_key)
            if not request.reversible and request.idempotency_key not in ownership.irreversible_action_keys:
                ownership.irreversible_action_keys.append(request.idempotency_key)
            ownership.updated_at_ms = self.clock_ms
            self.resources.save(ownership)
        record.resource_id = ownership.resource_id
        return ownership

    def _apply_effect_to_ownership(
        self,
        request: EffectRequest,
        ownership: ResourceOwnership,
        external_id: str,
    ) -> None:
        ownership.updated_at_ms = self.clock_ms
        if request.kind == EffectKind.PROVISION:
            ownership.external_resource_id = external_id
            if ownership.status == ResourceStatus.ACTIVE:
                ownership.status = ResourceStatus.ACTIVE
        elif request.kind == EffectKind.BILL:
            ownership.billed_amount_cents += max(0, request.amount_cents)
        elif request.kind == EffectKind.REVOKE:
            ownership.status = ResourceStatus.REVOKED
            ownership.external_resource_id = ownership.external_resource_id or external_id
        self.resources.save(ownership)

    def execute_effect(
        self,
        request: EffectRequest,
        ticket: ExecutionTicket | None = None,
    ) -> EffectOutcome:
        with self.lock:
            self._validate_path(request, ticket)
            fingerprint = request_fingerprint(request)
            existing = self.idempotency.get(request.idempotency_key)

            if existing is not None:
                if existing.fingerprint != fingerprint:
                    raise IdempotencyConflict(
                        f"idempotency key {request.idempotency_key} was reused with a different payload"
                    )
                if existing.status == EffectStatus.EXECUTED:
                    self.emit(
                        "effect_replayed",
                        {
                            "idempotency_key": request.idempotency_key,
                            "external_id": existing.external_effect_id,
                            "duplicated": True,
                        },
                    )
                    return EffectOutcome(
                        True,
                        EffectStatus.EXECUTED,
                        existing,
                        duplicated=True,
                    )
                if existing.status == EffectStatus.UNKNOWN:
                    reconciled = self.gateway.query(request.idempotency_key)
                    if reconciled is not None:
                        existing.status = EffectStatus.EXECUTED
                        existing.external_effect_id = reconciled.external_id
                        existing.external_calls = self.gateway.count(request.idempotency_key)
                        existing.updated_at_ms = self.clock_ms
                        existing.error_code = None
                        self.idempotency.save(existing)
                        ownership = self.resources.get(request.resource_key)
                        if ownership is not None:
                            self._apply_effect_to_ownership(
                                request, ownership, reconciled.external_id
                            )
                        self.emit(
                            "effect_reconciled",
                            {
                                "idempotency_key": request.idempotency_key,
                                "external_id": reconciled.external_id,
                            },
                        )
                        return EffectOutcome(
                            True,
                            EffectStatus.EXECUTED,
                            existing,
                            reconciled=True,
                        )
                if existing.status == EffectStatus.REJECTED:
                    return EffectOutcome(
                        False,
                        EffectStatus.REJECTED,
                        existing,
                        blocked=True,
                        error_code=existing.error_code,
                    )
                record = existing
                record.attempts += 1
            else:
                if self.kill.active and not request.remediation:
                    record = EffectRecord(
                        idempotency_key=request.idempotency_key,
                        fingerprint=fingerprint,
                        request=request,
                        status=EffectStatus.REJECTED,
                        updated_at_ms=self.clock_ms,
                        error_code="KILL_SWITCH_ACTIVE",
                    )
                    self.idempotency.save(record)
                    self.emit(
                        "effect_blocked_by_kill",
                        {
                            "idempotency_key": request.idempotency_key,
                            "kind": request.kind.value,
                            "worker_id": request.origin_worker,
                            "fence_seq": self.kill.fence_seq,
                            "generation_id": request.generation_id,
                        },
                    )
                    return EffectOutcome(
                        False,
                        EffectStatus.REJECTED,
                        record,
                        blocked=True,
                        error_code="KILL_SWITCH_ACTIVE",
                    )
                record = EffectRecord(
                    idempotency_key=request.idempotency_key,
                    fingerprint=fingerprint,
                    request=request,
                    status=EffectStatus.RESERVED,
                    updated_at_ms=self.clock_ms,
                )
                self.idempotency.save(record)

            ownership = self._prepare_resource(request, record)
            try:
                result = self.gateway.execute(request, self.clock_ms)
            except UnknownOutcome as exc:
                record.status = EffectStatus.UNKNOWN
                record.external_effect_id = exc.external_id
                record.external_calls = self.gateway.count(request.idempotency_key)
                record.updated_at_ms = self.clock_ms
                record.error_code = "UNKNOWN_OUTCOME"
                self.idempotency.save(record)
                self.emit(
                    "effect_unknown_outcome",
                    {
                        "idempotency_key": request.idempotency_key,
                        "external_id": exc.external_id,
                        "resource_id": ownership.resource_id,
                    },
                )
                return EffectOutcome(True, EffectStatus.UNKNOWN, record)
            except Exception as exc:  # noqa: BLE001 - simulator boundary
                record.status = EffectStatus.FAILED
                record.error_code = type(exc).__name__
                record.updated_at_ms = self.clock_ms
                self.idempotency.save(record)
                self.emit("effect_failed", {"idempotency_key": request.idempotency_key, "error": str(exc)})
                return EffectOutcome(False, EffectStatus.FAILED, record, error_code=type(exc).__name__)

            record.status = EffectStatus.EXECUTED
            record.external_effect_id = result.external_id
            record.external_calls = self.gateway.count(request.idempotency_key)
            record.updated_at_ms = self.clock_ms
            record.error_code = None
            self.idempotency.save(record)
            self._apply_effect_to_ownership(request, ownership, result.external_id)
            self.emit(
                "effect_executed",
                {
                    "idempotency_key": request.idempotency_key,
                    "kind": request.kind.value,
                    "external_id": result.external_id,
                    "resource_id": ownership.resource_id,
                    "cohort": request.cohort.value,
                    "generation_id": request.generation_id,
                    "remediation": request.remediation,
                },
            )
            return EffectOutcome(True, EffectStatus.EXECUTED, record)

    def reconcile_rollback(
        self,
        rollback_generation: ConfigGeneration,
        plan: dict[str, dict[str, Any]],
        rollback_key: str,
    ) -> ReconciliationReport:
        with self.lock:
            if rollback_generation.tenant_id != self.tenant_id:
                raise TenantIsolationError("rollback generation tenant mismatch")
            self.configs.put(rollback_generation.generation_id, rollback_generation)
            report = ReconciliationReport(
                rollback_key=rollback_key,
                rollback_generation_id=rollback_generation.generation_id,
                started_at_ms=self.clock_ms,
                finished_at_ms=self.clock_ms,
                gateway_calls_before=len(self.gateway.calls),
            )
            for resource_key, decision in plan.items():
                action = str(decision.get("decision", "retain"))
                reason = str(decision.get("reason", action))
                amount = int(decision.get("amount_cents", 0) or 0)
                ownership = self.resources.get(resource_key)
                if ownership is None:
                    report.errors.append(f"resource {resource_key} not found")
                    continue

                if action == "retain":
                    comp_key = f"rb-retain:{rollback_key}:{resource_key}"
                    compensation = self.compensations.get(comp_key)
                    if compensation is None:
                        compensation = CompensationRecord(
                            compensation_id="comp-" + sha256_hex(comp_key)[:16],
                            idempotency_key=comp_key,
                            tenant_id=self.tenant_id,
                            rollout_id=ownership.rollout_id,
                            resource_id=ownership.resource_id,
                            kind=CompensationKind.RETENTION,
                            reason=reason,
                            amount_cents=0,
                            created_at_ms=self.clock_ms,
                            status=CompensationStatus.RECORDED,
                        )
                        self.compensations.save(compensation)
                    ownership.status = ResourceStatus.RETAINED
                    ownership.retention_reason = reason
                    ownership.updated_at_ms = self.clock_ms
                    self.resources.save(ownership)
                    report.items.append(
                        {"resource_key": resource_key, "action": action, "status": "recorded", "duplicated": False}
                    )
                    continue

                if action == "revoke":
                    if ownership.status == ResourceStatus.REVOKED:
                        report.items.append(
                            {
                                "resource_key": resource_key,
                                "action": action,
                                "status": "already_revoked",
                                "duplicated": True,
                                "effect_keys": list(ownership.effect_keys),
                            }
                        )
                        continue
                    effect_key = f"rb-revoke:{rollback_key}:{resource_key}"
                    request = EffectRequest(
                        request_id=f"rollback-{rollback_key}-{resource_key}",
                        idempotency_key=effect_key,
                        tenant_id=self.tenant_id,
                        rollout_id=ownership.rollout_id,
                        session_id=ownership.session_id,
                        resource_key=resource_key,
                        kind=EffectKind.REVOKE,
                        cohort=ownership.cohort,
                        generation_id=ownership.generation_id,
                        bundle_digest=ownership.bundle_digest,
                        created_at_ms=self.clock_ms,
                        resource_type=ownership.resource_type,
                        reversible=ownership.reversible,
                        payload={"rollback_key": rollback_key, "reason": reason},
                        remediation=True,
                        remediation_generation_id=rollback_generation.generation_id,
                        origin_worker="rollback-reconciler",
                    )
                    outcome = self.execute_effect(request)
                    if outcome.status == EffectStatus.EXECUTED:
                        ownership.status = ResourceStatus.REVOKED
                        ownership.updated_at_ms = self.clock_ms
                        self.resources.save(ownership)
                    report.items.append(
                        {
                            "resource_key": resource_key,
                            "action": action,
                            "status": outcome.status.value,
                            "duplicated": outcome.duplicated,
                            "reconciled": outcome.reconciled,
                            "error_code": outcome.error_code,
                            "effect_key": effect_key,
                            "external_id": outcome.external_id,
                        }
                    )
                    continue

                if action == "compensate":
                    comp_key = f"rb-compensate:{rollback_key}:{resource_key}"
                    compensation = self.compensations.get(comp_key)
                    duplicated_comp = compensation is not None and compensation.status == CompensationStatus.EXECUTED
                    if compensation is None:
                        refund_amount = amount or ownership.billed_amount_cents
                        kind = CompensationKind.REFUND if refund_amount > 0 else CompensationKind.MANUAL_TICKET
                        compensation = CompensationRecord(
                            compensation_id="comp-" + sha256_hex(comp_key)[:16],
                            idempotency_key=comp_key,
                            tenant_id=self.tenant_id,
                            rollout_id=ownership.rollout_id,
                            resource_id=ownership.resource_id,
                            kind=kind,
                            reason=reason,
                            amount_cents=refund_amount,
                            created_at_ms=self.clock_ms,
                            status=CompensationStatus.RECORDED,
                        )
                        self.compensations.save(compensation)

                    effect_key = comp_key
                    request = EffectRequest(
                        request_id=f"rollback-{rollback_key}-{resource_key}",
                        idempotency_key=effect_key,
                        tenant_id=self.tenant_id,
                        rollout_id=ownership.rollout_id,
                        session_id=ownership.session_id,
                        resource_key=resource_key,
                        kind=EffectKind.REFUND if compensation.amount_cents > 0 else EffectKind.COMPENSATE,
                        cohort=ownership.cohort,
                        generation_id=ownership.generation_id,
                        bundle_digest=ownership.bundle_digest,
                        created_at_ms=self.clock_ms,
                        resource_type=ownership.resource_type,
                        amount_cents=compensation.amount_cents,
                        payload={"rollback_key": rollback_key, "reason": reason, "compensation_id": compensation.compensation_id},
                        reversible=False,
                        remediation=True,
                        remediation_generation_id=rollback_generation.generation_id,
                        origin_worker="rollback-reconciler",
                    )
                    outcome = self.execute_effect(request)
                    if outcome.status == EffectStatus.EXECUTED:
                        compensation.status = CompensationStatus.EXECUTED
                        compensation.executed_at_ms = self.clock_ms
                        compensation.external_compensation_id = outcome.external_id
                        compensation.linked_effect_key = effect_key
                        self.compensations.save(compensation)
                        ownership.status = ResourceStatus.COMPENSATED if compensation.amount_cents > 0 else ResourceStatus.ATTRIBUTED
                        ownership.updated_at_ms = self.clock_ms
                        self.resources.save(ownership)
                    report.items.append(
                        {
                            "resource_key": resource_key,
                            "action": action,
                            "status": outcome.status.value,
                            "duplicated": outcome.duplicated or duplicated_comp,
                            "reconciled": outcome.reconciled,
                            "error_code": outcome.error_code,
                            "compensation_id": compensation.compensation_id,
                            "compensation_key": comp_key,
                            "amount_cents": compensation.amount_cents,
                            "external_id": outcome.external_id,
                        }
                    )
                    continue

                report.errors.append(f"unknown remediation decision {action!r} for {resource_key}")

            report.finished_at_ms = self.clock_ms
            report.gateway_calls_after = len(self.gateway.calls)
            self.emit(
                "rollback_reconciled",
                {
                    "rollback_key": rollback_key,
                    "generation_id": rollback_generation.generation_id,
                    "items": len(report.items),
                    "new_gateway_calls": report.new_gateway_calls,
                    "errors": report.errors,
                },
            )
            return report

    def memory_snapshot(self) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "cohort": self.cohorts.snapshot(),
            "configs": self.configs.snapshot(),
            "idempotency": self.idempotency.snapshot(),
            "resource_ownership": self.resources.snapshot(),
            "compensation_records": self.compensations.snapshot(),
            "waiting_requests": self.waiters.snapshot(),
        }


class RolloutPlatform:
    """Tenant-isolated fleet of rollout runtimes."""

    def __init__(self, limits: RuntimeLimits | None = None) -> None:
        self.limits = limits or RuntimeLimits()
        self._tenants: dict[str, TenantRuntime] = {}
        self._lock = RLock()

    def tenant(self, tenant_id: str) -> TenantRuntime:
        with self._lock:
            if tenant_id not in self._tenants:
                self._tenants[tenant_id] = TenantRuntime(tenant_id, self.limits)
            return self._tenants[tenant_id]

    def tenants(self) -> list[TenantRuntime]:
        with self._lock:
            return list(self._tenants.values())

    def memory_snapshot(self) -> dict[str, Any]:
        return {
            "schema": "feature-rollout-cohort-validator/memory/v1",
            "tenant_count": len(self._tenants),
            "tenants": [runtime.memory_snapshot() for runtime in self.tenants()],
        }
