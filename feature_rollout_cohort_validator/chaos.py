"""Deterministic chaos campaign over attribute changes, retries, kill, and rollback."""

from __future__ import annotations

import random
from typing import Any

from .model import EffectKind, RuntimeLimits
from .runtime import RolloutPlatform
from .scenario import _request, make_generation
from .verifier import verify_platform


def run_chaos_seed(seed: int, steps: int = 120, limits: RuntimeLimits | None = None) -> dict[str, Any]:
    rng = random.Random(seed)
    platform = RolloutPlatform(limits or RuntimeLimits())
    runtime = platform.tenant(f"chaos-tenant-{seed}")

    g0 = make_generation(sequence=1, tenant_id=runtime.tenant_id, phase="g0")
    runtime.publish_generation(g0)
    runtime.converge_config()

    pins: dict[str, Any] = {}
    stored_requests: list[Any] = []
    attribute_versions: dict[str, int] = {}
    executed = 0
    blocked = 0
    retries = 0
    kill_activated = False

    for step in range(steps):
        runtime.advance(rng.randint(1, 8))
        if step == max(1, steps // 4):
            generation = make_generation(
                sequence=2,
                tenant_id=runtime.tenant_id,
                phase="g1",
                parent_generation_id=g0.generation_id,
            )
            runtime.publish_generation(generation)
            runtime.converge_config()
        if step == max(2, steps // 2):
            generation = make_generation(
                sequence=3,
                tenant_id=runtime.tenant_id,
                phase="g2",
                parent_generation_id=g0.generation_id,
            )
            runtime.publish_generation(generation)
            runtime.converge_config()
        if step == steps // 2 + 10 and not kill_activated:
            runtime.activate_kill(reason=f"chaos kill seed {seed}", fence_delay_ms=80)
            runtime.advance(500)
            kill_activated = True

        session_index = rng.randrange(24)
        session_id = f"chaos-session-{session_index:02d}"
        if session_id not in pins:
            attributes = {"beta": rng.choice(["true", "false"]), "plan": rng.choice(["pro", "free"])}
            pins[session_id] = runtime.resolve_session(session_id, attributes, attribute_version=1)
            attribute_versions[session_id] = 1
        elif rng.random() < 0.25:
            attribute_versions[session_id] += 1
            runtime.record_attribute_update(
                session_id,
                {"beta": rng.choice(["true", "false"]), "plan": rng.choice(["pro", "free"])},
                attribute_version=attribute_versions[session_id],
            )

        assignment = pins[session_id]
        generation = runtime.configs.require(assignment.generation_id)
        resource_key = f"chaos-resource-{seed}-{session_index:02d}"

        if stored_requests and rng.random() < 0.35:
            request = rng.choice(stored_requests)
            outcome = runtime.execute_effect(request)
            retries += 1
            if outcome.blocked:
                blocked += 1
            continue

        kind = rng.choices(
            [EffectKind.PROVISION, EffectKind.BILL, EffectKind.DELAYED_WRITE],
            weights=[5, 3, 2],
            k=1,
        )[0]
        key = f"chaos-key-{seed}-{step:04d}"
        request = _request(
            runtime,
            key=key,
            request_id=f"chaos-request-{seed}-{step:04d}",
            resource_key=resource_key,
            kind=kind,
            assignment=assignment,
            generation=generation,
            amount_cents=rng.randint(1, 5_000),
            reversible=rng.choice([True, True, False]),
            payload={"seed": seed, "step": step},
            worker_id=f"worker-{rng.randrange(6)}",
        )
        stored_requests.append(request)
        outcome = runtime.execute_effect(request)
        if outcome.status.value == "executed":
            executed += 1
        elif outcome.blocked:
            blocked += 1

    rollback_generation = make_generation(
        sequence=4,
        tenant_id=runtime.tenant_id,
        phase="rollback",
        parent_generation_id=g0.generation_id,
    )
    runtime.publish_generation(rollback_generation)
    runtime.converge_config()
    plan: dict[str, dict[str, Any]] = {}
    for ownership in runtime.resources.all():
        if ownership.reversible:
            plan[ownership.resource_key] = {"decision": "revoke", "reason": "chaos rollback"}
        else:
            plan[ownership.resource_key] = {
                "decision": "compensate",
                "reason": "chaos irreversible action compensation",
                "amount_cents": max(1, ownership.billed_amount_cents),
            }
    rollback = runtime.reconcile_rollback(rollback_generation, plan, f"chaos-rollback-{seed}")
    verification = verify_platform(platform)
    return {
        "seed": seed,
        "steps": steps,
        "sessions": len(pins),
        "new_effect_outcomes_executed": executed,
        "blocked_after_kill": blocked,
        "retries": retries,
        "resources": len(runtime.resources.resources),
        "compensation_records": len(runtime.compensations.records),
        "gateway_calls": len(runtime.gateway.calls),
        "rollback_new_calls": rollback.new_gateway_calls,
        "rollback_ok": rollback.ok,
        "verification_ok": verification.ok,
        "violation_count": len(verification.violations),
        "violations": verification.violations,
        "switch_max_latency_ms": max(
            [sample["convergence_latency_ms"] for sample in runtime.switch_samples] or [0.0]
        ),
    }


def run_chaos_campaign(seeds: tuple[int, ...] = (7, 42, 101), steps: int = 120) -> list[dict[str, Any]]:
    return [run_chaos_seed(seed, steps=steps) for seed in seeds]
