import unittest

from feature_rollout_cohort_validator.bounded import CapacityExceeded
from feature_rollout_cohort_validator.errors import IdempotencyConflict
from feature_rollout_cohort_validator.model import EffectKind, EffectStatus, RuntimeLimits
from feature_rollout_cohort_validator.runtime import RolloutPlatform
from feature_rollout_cohort_validator.scenario import _request, make_generation


class IdempotencyAndKillTests(unittest.TestCase):
    def setUp(self) -> None:
        self.platform = RolloutPlatform(RuntimeLimits())
        self.runtime = self.platform.tenant("tenant-a")
        self.generation = make_generation(sequence=1, tenant_id="tenant-a", phase="g1")
        self.runtime.publish_generation(self.generation)
        self.runtime.converge_config()
        self.pin = self.runtime.resolve_session("sess-1", {"beta": "true"}, 1)

    def request(self, key: str, *, kind: EffectKind = EffectKind.PROVISION, resource: str = "res-1", **kwargs):
        return _request(
            self.runtime,
            key=key,
            request_id=key,
            resource_key=resource,
            kind=kind,
            assignment=self.pin,
            generation=self.generation,
            **kwargs,
        )

    def test_same_key_retry_does_not_execute_twice(self) -> None:
        request = self.request("idem-1")
        first = self.runtime.execute_effect(request)
        second = self.runtime.execute_effect(request)

        self.assertEqual(first.status, EffectStatus.EXECUTED)
        self.assertTrue(second.duplicated)
        self.assertEqual(self.runtime.gateway.count("idem-1"), 1)
        self.assertEqual(len(self.runtime.resources.resources), 1)

    def test_unknown_outcome_is_reconciled_without_second_call(self) -> None:
        key = "idem-billing-unknown"
        request = self.request(key, kind=EffectKind.BILL, amount_cents=1299)
        self.runtime.gateway.inject_unknown_once(key)

        first = self.runtime.execute_effect(request)
        self.assertEqual(first.status, EffectStatus.UNKNOWN)
        self.assertEqual(self.runtime.gateway.count(key), 1)

        second = self.runtime.execute_effect(request)
        self.assertTrue(second.reconciled)
        self.assertEqual(second.status, EffectStatus.EXECUTED)
        self.assertEqual(self.runtime.gateway.count(key), 1)
        self.assertEqual(self.runtime.resources.require("res-1").billed_amount_cents, 1299)

    def test_same_key_different_fingerprint_conflicts(self) -> None:
        first = self.request("idem-conflict", amount_cents=100)
        self.runtime.execute_effect(first)
        second = self.request("idem-conflict", amount_cents=200)
        with self.assertRaises(IdempotencyConflict):
            self.runtime.execute_effect(second)

    def test_kill_switch_blocks_new_forward_effect_from_old_worker(self) -> None:
        self.runtime.activate_kill(reason="test kill", fence_delay_ms=10)
        self.runtime.advance(50)
        request = self.request(
            "post-kill-new",
            resource="res-after-kill",
            worker_id="worker-old-g1",
        )
        outcome = self.runtime.execute_effect(request)

        self.assertTrue(outcome.blocked)
        self.assertEqual(outcome.error_code, "KILL_SWITCH_ACTIVE")
        self.assertEqual(self.runtime.gateway.count("post-kill-new"), 0)
        self.assertIsNone(self.runtime.resources.get("res-after-kill"))

    def test_kill_switch_allows_idempotent_remediation(self) -> None:
        provision = self.request("provision-before-kill", resource="res-revoke")
        self.runtime.execute_effect(provision)
        self.runtime.activate_kill(reason="rollback kill", fence_delay_ms=10)
        self.runtime.advance(50)

        revoke = self.request(
            "revoke-after-kill",
            kind=EffectKind.REVOKE,
            resource="res-revoke",
            remediation=True,
            worker_id="rollback-worker",
        )
        outcome = self.runtime.execute_effect(revoke)
        self.assertEqual(outcome.status, EffectStatus.EXECUTED)
        self.assertEqual(self.runtime.resources.require("res-revoke").status.value, "revoked")
        self.assertEqual(self.runtime.gateway.count("revoke-after-kill"), 1)

    def test_committed_replay_after_kill_returns_original(self) -> None:
        request = self.request("committed-before-kill")
        self.runtime.execute_effect(request)
        self.runtime.activate_kill()
        replay = self.runtime.execute_effect(request)
        self.assertTrue(replay.duplicated)
        self.assertEqual(self.runtime.gateway.count("committed-before-kill"), 1)

    def test_wait_queue_hard_cap_rejects_overflow(self) -> None:
        platform = RolloutPlatform(RuntimeLimits.tight())
        runtime = platform.tenant("wait-tenant")
        for index in range(RuntimeLimits.tight().wait_max_items):
            runtime.enqueue_waiter(f"wait-{index}")
        with self.assertRaises(CapacityExceeded):
            runtime.enqueue_waiter("wait-overflow")


if __name__ == "__main__":
    unittest.main()
