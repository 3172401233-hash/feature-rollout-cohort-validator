import unittest

from feature_rollout_cohort_validator.model import EffectKind, ResourceStatus, RuntimeLimits
from feature_rollout_cohort_validator.runtime import RolloutPlatform
from feature_rollout_cohort_validator.scenario import _request, make_generation
from feature_rollout_cohort_validator.verifier import verify_runtime


class RollbackCompensationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.platform = RolloutPlatform(RuntimeLimits())
        self.runtime = self.platform.tenant("tenant-a")
        self.generation = make_generation(sequence=1, tenant_id="tenant-a", phase="g1")
        self.runtime.publish_generation(self.generation)
        self.runtime.converge_config()
        self.pin = self.runtime.resolve_session("sess-rollback", {"beta": "true"}, 1)
        self.rollback_generation = make_generation(
            sequence=2, tenant_id="tenant-a", phase="rollback"
        )

    def provision(self, resource_key: str, key: str, reversible: bool = True):
        request = _request(
            self.runtime,
            key=key,
            request_id=key,
            resource_key=resource_key,
            kind=EffectKind.PROVISION,
            assignment=self.pin,
            generation=self.generation,
            reversible=reversible,
        )
        outcome = self.runtime.execute_effect(request)
        self.assertEqual(outcome.status.value, "executed")
        return outcome

    def test_revocation_reconciliation_is_idempotent(self) -> None:
        self.provision("res-revoke", "prov-revoke")
        plan = {"res-revoke": {"decision": "revoke", "reason": "rollback"}}

        first = self.runtime.reconcile_rollback(
            self.rollback_generation, plan, "rollback-key-1"
        )
        second = self.runtime.reconcile_rollback(
            self.rollback_generation, plan, "rollback-key-1"
        )

        self.assertTrue(first.ok)
        self.assertTrue(second.ok)
        self.assertEqual(first.new_gateway_calls, 1)
        self.assertEqual(second.new_gateway_calls, 0)
        self.assertEqual(
            self.runtime.resources.require("res-revoke").status,
            ResourceStatus.REVOKED,
        )
        self.assertEqual(self.runtime.gateway.count("rb-revoke:rollback-key-1:res-revoke"), 1)
        self.assertTrue(verify_runtime(self.runtime).ok)

    def test_already_revoked_partial_service_is_not_revoked_again(self) -> None:
        self.provision("res-partial", "prov-partial")
        pre_revoke = _request(
            self.runtime,
            key="pre-revoke-partial",
            request_id="pre-revoke-partial",
            resource_key="res-partial",
            kind=EffectKind.REVOKE,
            assignment=self.pin,
            generation=self.generation,
            remediation=True,
            worker_id="partial-worker",
        )
        self.runtime.execute_effect(pre_revoke)
        plan = {"res-partial": {"decision": "revoke", "reason": "continue rollback"}}

        report = self.runtime.reconcile_rollback(
            self.rollback_generation, plan, "rollback-key-partial"
        )

        self.assertEqual(report.items[0]["status"], "already_revoked")
        self.assertEqual(report.new_gateway_calls, 0)
        self.assertEqual(self.runtime.gateway.count("pre-revoke-partial"), 1)
        self.assertEqual(
            self.runtime.gateway.count(
                "rb-revoke:rollback-key-partial:res-partial"
            ),
            0,
        )

    def test_irreversible_action_gets_idempotent_compensation(self) -> None:
        self.provision("res-irreversible", "prov-irreversible", reversible=False)
        billing = _request(
            self.runtime,
            key="bill-irreversible",
            request_id="bill-irreversible",
            resource_key="res-irreversible",
            kind=EffectKind.BILL,
            assignment=self.pin,
            generation=self.generation,
            amount_cents=4_200,
            reversible=False,
        )
        self.runtime.execute_effect(billing)
        plan = {
            "res-irreversible": {
                "decision": "compensate",
                "reason": "settled charge requires refund",
                "amount_cents": 4_200,
            }
        }

        first = self.runtime.reconcile_rollback(
            self.rollback_generation, plan, "rollback-comp-1"
        )
        second = self.runtime.reconcile_rollback(
            self.rollback_generation, plan, "rollback-comp-1"
        )

        self.assertTrue(first.ok)
        self.assertTrue(second.ok)
        self.assertEqual(first.new_gateway_calls, 1)
        self.assertEqual(second.new_gateway_calls, 0)
        ownership = self.runtime.resources.require("res-irreversible")
        self.assertEqual(ownership.status, ResourceStatus.COMPENSATED)
        compensations = self.runtime.compensations.all()
        self.assertEqual(len(compensations), 1)
        self.assertEqual(compensations[0].amount_cents, 4_200)
        self.assertTrue(verify_runtime(self.runtime).ok)

    def test_explicit_retention_is_recorded(self) -> None:
        self.provision("res-retained", "prov-retained")
        plan = {
            "res-retained": {
                "decision": "retain",
                "reason": "contractual data retention",
            }
        }
        report = self.runtime.reconcile_rollback(
            self.rollback_generation, plan, "rollback-retain-1"
        )

        self.assertTrue(report.ok)
        self.assertEqual(report.new_gateway_calls, 0)
        ownership = self.runtime.resources.require("res-retained")
        self.assertEqual(ownership.status, ResourceStatus.RETAINED)
        self.assertEqual(ownership.retention_reason, "contractual data retention")
        self.assertEqual(len(self.runtime.compensations.all()), 1)
        self.assertTrue(verify_runtime(self.runtime).ok)


if __name__ == "__main__":
    unittest.main()
