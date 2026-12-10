import dataclasses
import unittest

from feature_rollout_cohort_validator.errors import CohortMismatchError, TenantIsolationError
from feature_rollout_cohort_validator.model import Cohort, EffectKind, RuntimeLimits, Tier
from feature_rollout_cohort_validator.runtime import RolloutPlatform
from feature_rollout_cohort_validator.scenario import _request, make_generation


class CohortGenerationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.platform = RolloutPlatform(RuntimeLimits())
        self.runtime = self.platform.tenant("tenant-a")
        self.generation = make_generation(sequence=1, tenant_id="tenant-a", phase="g1")
        self.runtime.publish_generation(self.generation)
        self.runtime.converge_config()
        self.pin = self.runtime.resolve_session("sess-main", {"beta": "true"}, 1)

    def test_cohort_bucket_is_deterministic(self) -> None:
        rule = self.generation.rule_for(Tier.INGRESS)
        first = rule.resolve("tenant-a", "rollout-cohort-1", "sess-main", {"beta": "true"})
        second = rule.resolve("tenant-a", "rollout-cohort-1", "sess-main", {"beta": "true"})
        self.assertEqual(first, Cohort.EXPERIMENT)
        self.assertEqual(first, second)

    def test_generation_bundle_is_complete_and_digest_stable(self) -> None:
        self.assertEqual(set(self.generation.rules), set(Tier))
        self.assertEqual(len(self.generation.digest), 64)
        duplicate = make_generation(sequence=1, tenant_id="tenant-a", phase="g1")
        self.assertEqual(duplicate.digest, self.generation.digest)
        changed = make_generation(sequence=2, tenant_id="tenant-a", phase="g2")
        self.assertNotEqual(changed.digest, self.generation.digest)

    def test_attribute_update_does_not_flip_pinned_session(self) -> None:
        self.runtime.record_attribute_update(
            "sess-main", {"beta": "false", "plan": "control"}, attribute_version=2
        )
        refreshed = self.runtime.resolve_session(
            "sess-main", {"beta": "false", "plan": "control"}, attribute_version=2
        )
        self.assertEqual(refreshed.epoch, 1)
        self.assertEqual(refreshed.cohort, Cohort.EXPERIMENT)
        self.assertEqual(refreshed.generation_id, self.generation.generation_id)

    def test_explicit_epoch_transition_is_audited(self) -> None:
        g2 = make_generation(sequence=2, tenant_id="tenant-a", phase="g2")
        self.runtime.publish_generation(g2)
        self.runtime.converge_config()
        transitioned = self.runtime.resolve_session(
            "sess-main", {"beta": "false"}, attribute_version=2, force_new_epoch=True
        )
        self.assertEqual(transitioned.epoch, 2)
        self.assertEqual(transitioned.cohort, Cohort.CONTROL)
        self.assertEqual(transitioned.generation_id, g2.generation_id)
        self.assertTrue(
            any(event.kind == "cohort_epoch_transition" for event in self.runtime.events)
        )

    def test_tampered_request_fails_ticket_validation(self) -> None:
        ticket = self.runtime.issue_ticket(
            "sess-main", "request-1", "key-1", {"beta": "true"}, self.pin
        )
        request = _request(
            self.runtime,
            key="key-1",
            request_id="request-1",
            resource_key="resource-1",
            kind=EffectKind.PROVISION,
            assignment=self.pin,
            generation=self.generation,
        )
        tampered = dataclasses.replace(request, cohort=Cohort.CONTROL)
        with self.assertRaises(CohortMismatchError):
            self.runtime.execute_effect(tampered, ticket)

    def test_tenants_have_independent_cohort_and_resource_identity(self) -> None:
        tenant_b = self.platform.tenant("tenant-b")
        generation_b = make_generation(sequence=1, tenant_id="tenant-b", phase="g1")
        tenant_b.publish_generation(generation_b)
        tenant_b.converge_config()
        pin_b = tenant_b.resolve_session("sess-main", {"beta": "true"}, 1)

        self.assertNotEqual(self.pin.assignment_key, pin_b.assignment_key)
        request_a = _request(
            self.runtime,
            key="key-a",
            request_id="req-a",
            resource_key="same-resource-key",
            kind=EffectKind.PROVISION,
            assignment=self.pin,
            generation=self.generation,
        )
        request_b = _request(
            tenant_b,
            key="key-b",
            request_id="req-b",
            resource_key="same-resource-key",
            kind=EffectKind.PROVISION,
            assignment=pin_b,
            generation=generation_b,
        )
        self.runtime.execute_effect(request_a)
        tenant_b.execute_effect(request_b)
        resource_a = self.runtime.resources.require("same-resource-key")
        resource_b = tenant_b.resources.require("same-resource-key")
        self.assertNotEqual(resource_a.resource_id, resource_b.resource_id)

        with self.assertRaises(TenantIsolationError):
            tenant_b.execute_effect(request_a)


if __name__ == "__main__":
    unittest.main()
