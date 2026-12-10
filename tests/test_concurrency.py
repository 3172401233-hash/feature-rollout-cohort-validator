import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from feature_rollout_cohort_validator.model import EffectKind, RuntimeLimits
from feature_rollout_cohort_validator.runtime import RolloutPlatform
from feature_rollout_cohort_validator.scenario import _request, make_generation
from feature_rollout_cohort_validator.verifier import verify_runtime


class ConcurrencyTests(unittest.TestCase):
    def build_runtime(self) -> tuple[RolloutPlatform, object, object]:
        platform = RolloutPlatform(RuntimeLimits())
        runtime = platform.tenant("concurrency-tenant")
        generation = make_generation(sequence=1, tenant_id="concurrency-tenant", phase="g1")
        runtime.publish_generation(generation)
        runtime.converge_config()
        pin = runtime.resolve_session("concurrency-session", {"beta": "true"}, 1)
        return platform, runtime, (generation, pin)

    def test_concurrent_same_idempotency_key_executes_once(self) -> None:
        _, runtime, (generation, pin) = self.build_runtime()
        request = _request(
            runtime,
            key="concurrent-same-key",
            request_id="concurrent-request",
            resource_key="concurrent-resource",
            kind=EffectKind.PROVISION,
            assignment=pin,
            generation=generation,
        )
        barrier = threading.Barrier(16)
        outcomes: list[object] = []

        def worker() -> None:
            barrier.wait()
            outcomes.append(runtime.execute_effect(request))

        threads = [threading.Thread(target=worker) for _ in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)

        self.assertEqual(len(outcomes), 16)
        self.assertTrue(all(outcome.status.value == "executed" for outcome in outcomes))
        self.assertEqual(runtime.gateway.count("concurrent-same-key"), 1)
        self.assertEqual(sum(outcome.duplicated for outcome in outcomes), 15)
        self.assertTrue(verify_runtime(runtime).ok)

    def test_concurrent_unique_requests_preserve_invariants(self) -> None:
        _, runtime, (generation, pin) = self.build_runtime()

        def submit(index: int) -> bool:
            request = _request(
                runtime,
                key=f"concurrent-unique-{index}",
                request_id=f"concurrent-request-{index}",
                resource_key=f"concurrent-resource-{index % 8}",
                kind=EffectKind.PROVISION,
                assignment=pin,
                generation=generation,
            )
            outcome = runtime.execute_effect(request)
            return outcome.status.value == "executed"

        with ThreadPoolExecutor(max_workers=8) as executor:
            results = list(executor.map(submit, range(64)))

        self.assertTrue(all(results))
        self.assertEqual(len(runtime.gateway.calls), 64)
        report = verify_runtime(runtime)
        self.assertTrue(report.ok, report.violations)


if __name__ == "__main__":
    unittest.main()
