# Design: Feature Rollout Cohort Safety Protocol

## 1. Problem model

A feature flag is not only a branch selector. A cohort decision can gate
provisioning, billing, delayed writes, revocation, and compensation. During a
rolling release, ingress, backend, and SDK may be on different rule versions.
Profile updates can re-evaluate a session. Retries can arrive after the active
configuration changes. A kill switch can be observed at different times by old
workers. Rollback can leave some services revoked and others active.

The reference model treats every side effect as part of a lineage:

```text
tenant
  └─ rollout
      └─ ConfigGeneration (immutable complete bundle + digest)
          └─ CohortAssignment / SessionPin (one stable cohort + generation)
              └─ ExecutionTicket
                  └─ EffectRequest (idempotency key + fingerprint)
                      ├─ EffectRecord
                      └─ ResourceOwnership
                          ├─ provision / billing / delayed-write effects
                          ├─ revoke effect
                          └─ CompensationRecord / retention attribution
```

The invariant is not that a session can never change cohort. It is that every
request, resource, and side-effect lineage has one explicit cohort and complete
generation at each consistency boundary, and any later transition is audited
and does not rewrite existing ownership.

## 2. Generation publication

`ConfigGeneration` contains all tier rules, flags, resource policy, delivery
delays, parent lineage, and a canonical SHA-256 digest. Publication stores the
immutable object in a tenant-local bounded registry and atomically replaces the
active pointer.

Delivery is modeled with deterministic jobs:

1. publish at virtual time `t0`;
2. schedule ingress/backend/SDK delivery at `t0 + delay`;
3. advance the clock and apply due jobs;
4. update tier pointers and auto-receiving workers;
5. record convergence latency when all three tiers have received the bundle.

The scenario uses at most 420 ms of simulated propagation; the gate is 3,000
ms. In production, the same role is played by config-center watch/ACK, worker
version health, and a convergence deadline.

Old bundles remain available for tickets and retries. A request carrying an
old digest is valid only if its retained bundle matches; it cannot combine an
old cohort with a new rule set.

## 3. Cohort resolution and attribute updates

The ingress rule is the authoritative cohort decision for a request. Tier rule
objects remain present in the complete generation so rolling differences are
represented and testable, but backend and SDK do not independently choose the
cohort for a side effect.

Cohort buckets use SHA-256 over tenant, rollout, session, rule ID, and salt.
Python's randomized `hash()` is intentionally not used.

A session's first assignment becomes an epoch-1 pin. Later profile updates are
stored as `AttributeUpdate` events and do not mutate the pin. A new cohort is
allowed through `force_new_epoch=True`; the runtime creates epoch 2, updates the
active session index, and emits `cohort_epoch_transition`. Existing resources
continue to reference epoch 1.

This models two safe product choices:

- sticky session for the lifetime of a workflow; or
- explicit migration at a boundary with draining, new epoch, and resource
  ownership/remediation.

Silent re-evaluation on every attribute event is the legacy negative control and
is detected as `COHORT_FLIP_WITHOUT_EPOCH`.

## 4. Ticket and path validation

An `ExecutionTicket` binds the logical operation to tenant, rollout, session,
idempotency key, cohort, generation, bundle digest, issue time, and kill fence.
Before executing an effect, `TenantRuntime._validate_path` checks:

- request tenant equals runtime tenant;
- ticket tenant/rollout and key match the request;
- ticket cohort/generation/digest match the request;
- the generation exists in the tenant registry;
- the retained generation digest matches the request digest.

This prevents a request from entering one tier under G1 and another tier under
G2.

## 5. Exactly-once-ish side effects and uncertain outcomes

The model does not claim distributed exactly-once across arbitrary external
systems. It implements the standard idempotent-outbox pattern that makes retries
safe:

- the caller supplies a stable `idempotency_key`;
- the first request stores a fingerprint of the logical operation;
- reuse with a different fingerprint raises `IdempotencyConflict`;
- a committed record returns its original external ID without calling the
  adapter;
- a reserved/in-doubt record is reconciled through the external gateway query;
- an `UNKNOWN` outcome is simulated when the external action committed but the
  response was lost.

The fake gateway counts every adapter invocation and stores deterministic
external IDs derived from the idempotency key. Tests assert that an unknown
commit followed by retry produces one adapter call and one billing amount.

## 6. Resource ownership and rollback

`ResourceOwnership` is the authoritative attribution record for a logical
resource. Its resource ID is deterministic from tenant, rollout, and resource
key. Every effect key for that resource is linked.

Rollback reconciliation is a state machine over explicit per-resource
decisions:

```text
ACTIVE
  ├─ revoke request ──> REVOKED (idempotent; already REVOKED is skipped)
  ├─ compensate ─────> COMPENSATED / ATTRIBUTED + CompensationRecord
  └─ retain ─────────> RETAINED + retention reason record
```

Remediation requests keep the original resource cohort/generation as their
business lineage and record the rollback generation as
`remediation_generation_id`. This avoids treating cleanup as a second feature
path.

The reconciler key is `rollback_key + resource_key + decision`, so repeating a
rollback after a timeout cannot create a second revocation or refund.

## 7. Kill switch fencing

Kill activation increments a monotonic fence sequence and marks the tenant
runtime active. The authoritative execution path checks the kill state after
idempotency lookup and before creating/running a new forward effect.

Ordering matters:

- a committed retry returns its original result and creates no new call;
- an in-doubt retry reconciles first;
- a new forward key after activation is rejected and recorded;
- revocation/refund/compensation are allowed because they are remediation.

A delivery job propagates the fence to auto-receiving workers for timing
evidence. The central ledger is the safety boundary; worker-local cached kill
flags are only an optimization.

## 8. Tenant isolation

`RolloutPlatform.tenant(tenant_id)` creates a separate `TenantRuntime` with its
own maps, queue, gateway, kill state, events, and clock. Rule objects are
constructed per tenant and hash inputs include tenant ID. The verifier checks
registry object identities, tenant fields on every record/call, and
`(tenant, resource_key)` uniqueness.

The same session ID and resource key in two tenants produce different
deterministic resource IDs and cannot cross the runtime boundary.

## 9. Memory bounds

`BoundedMap` and `BoundedQueue` account for both entry count and
`deep_size` bytes, with current and peak counters. Reject-style registries are
used for safety-critical cohort, idempotency, ownership, and compensation
state; LRU is available for caches that may safely evict.

The tight-limit acceptance check proves that limits are enforced rather than
configured only as constants. In production these in-process containers map to
database quotas, TTLs, pagination, and admission control.

## 10. Verification and SLO

`verifier.py` scans the complete runtime and emits named checks and violation
codes. `naive.py` executes the unsafe counterpart and proves the detector can
reproduce all eight pathology classes. `chaos.py` runs seeded attribute, retry,
kill, and rollback sequences.

Performance is measured with paired in-process calls:

- throughput uses batched `perf_counter_ns` rounds and reports best/median;
- P99 uses per-call samples;
- gates are `throughput_ratio >= 0.80` and P99 budget `<= 2,000,000 ns`.

The numbers validate the reference guard cost. Production SLO validation should
replace the in-memory adapter and benchmark with real config/ledger/external
dependencies while retaining the same gates and report schema.
