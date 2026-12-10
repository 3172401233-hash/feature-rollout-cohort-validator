"""Deterministic in-process external side-effect adapters.

These adapters simulate resource provisioning, billing, delayed writes,
revocation, and compensation. They intentionally do not touch real systems.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .hashing import sha256_hex
from .model import EffectCall, EffectKind, EffectRequest


class UnknownOutcome(Exception):
    """The external action may have committed, but the response was lost."""

    def __init__(self, message: str, external_id: str | None = None) -> None:
        super().__init__(message)
        self.external_id = external_id


@dataclass
class ExternalResult:
    external_id: str
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"external_id": self.external_id, "details": self.details}


class ExternalSideEffectGateway:
    """Count every adapter invocation and retain deterministic external state."""

    def __init__(self) -> None:
        self.calls: list[EffectCall] = []
        self.external_resources: dict[str, dict[str, Any]] = {}
        self.billing_charges: list[dict[str, Any]] = []
        self.delayed_events: list[dict[str, Any]] = []
        self.revocations: list[dict[str, Any]] = []
        self.refunds: list[dict[str, Any]] = []
        self._unknown_once: set[str] = set()
        self._sequence = 0

    def inject_unknown_once(self, idempotency_key: str) -> None:
        self._unknown_once.add(idempotency_key)

    @staticmethod
    def stable_external_id(prefix: str, idempotency_key: str) -> str:
        return f"{prefix}-{sha256_hex(idempotency_key)[:16]}"

    def execute(self, request: EffectRequest, at_ms: float) -> ExternalResult:
        self._sequence += 1
        external_id = self.stable_external_id(request.kind.value, request.idempotency_key)
        call = EffectCall(
            seq=self._sequence,
            at_ms=at_ms,
            tenant_id=request.tenant_id,
            idempotency_key=request.idempotency_key,
            kind=request.kind,
            worker_id=request.origin_worker,
            generation_id=request.generation_id,
            external_id=external_id,
            detail={"resource_key": request.resource_key, "amount_cents": request.amount_cents},
        )

        if request.kind == EffectKind.PROVISION:
            self.external_resources[request.resource_key] = {
                "external_id": external_id,
                "resource_key": request.resource_key,
                "tenant_id": request.tenant_id,
                "generation_id": request.generation_id,
                "cohort": request.cohort.value,
                "payload": request.payload,
            }
        elif request.kind == EffectKind.BILL:
            self.billing_charges.append(
                {
                    "external_id": external_id,
                    "idempotency_key": request.idempotency_key,
                    "resource_key": request.resource_key,
                    "amount_cents": request.amount_cents,
                    "tenant_id": request.tenant_id,
                    "generation_id": request.generation_id,
                }
            )
        elif request.kind == EffectKind.DELAYED_WRITE:
            self.delayed_events.append(
                {
                    "external_id": external_id,
                    "idempotency_key": request.idempotency_key,
                    "resource_key": request.resource_key,
                    "payload": request.payload,
                    "tenant_id": request.tenant_id,
                    "generation_id": request.generation_id,
                }
            )
        elif request.kind == EffectKind.REVOKE:
            self.revocations.append(
                {
                    "external_id": external_id,
                    "idempotency_key": request.idempotency_key,
                    "resource_key": request.resource_key,
                    "tenant_id": request.tenant_id,
                    "generation_id": request.generation_id,
                }
            )
            resource = self.external_resources.get(request.resource_key)
            if resource is not None:
                resource["revoked"] = True
                resource["revocation_id"] = external_id
        elif request.kind == EffectKind.REFUND:
            self.refunds.append(
                {
                    "external_id": external_id,
                    "idempotency_key": request.idempotency_key,
                    "resource_key": request.resource_key,
                    "amount_cents": request.amount_cents,
                    "tenant_id": request.tenant_id,
                    "generation_id": request.generation_id,
                }
            )
        elif request.kind == EffectKind.COMPENSATE:
            self.refunds.append(
                {
                    "external_id": external_id,
                    "idempotency_key": request.idempotency_key,
                    "resource_key": request.resource_key,
                    "amount_cents": request.amount_cents,
                    "tenant_id": request.tenant_id,
                    "generation_id": request.generation_id,
                    "kind": "compensation",
                }
            )

        self.calls.append(call)
        if request.idempotency_key in self._unknown_once:
            self._unknown_once.remove(request.idempotency_key)
            raise UnknownOutcome(
                f"response lost after external commit for {request.idempotency_key}",
                external_id=external_id,
            )
        return ExternalResult(external_id=external_id)

    def calls_for(self, idempotency_key: str) -> list[EffectCall]:
        return [call for call in self.calls if call.idempotency_key == idempotency_key]

    def count(self, idempotency_key: str | None = None, kind: EffectKind | None = None) -> int:
        return sum(
            1
            for call in self.calls
            if (idempotency_key is None or call.idempotency_key == idempotency_key)
            and (kind is None or call.kind == kind)
        )

    def query(self, idempotency_key: str) -> ExternalResult | None:
        calls = self.calls_for(idempotency_key)
        if not calls:
            return None
        last = calls[-1]
        return ExternalResult(
            external_id=last.external_id or self.stable_external_id(last.kind.value, idempotency_key),
            details={"reconciled_from_call_seq": last.seq},
        )
