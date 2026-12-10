import unittest

from feature_rollout_cohort_validator.acceptance import run_memory_bound_check
from feature_rollout_cohort_validator.chaos import run_chaos_seed
from feature_rollout_cohort_validator.naive import EXPECTED_NAIVE_CODES, run_naive_incident
from feature_rollout_cohort_validator.scenario import run_safe_incident


class ScenarioAcceptanceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.result = run_safe_incident(seed=7)

    def test_safe_incident_all_checks_pass(self) -> None:
        self.assertTrue(self.result.ok)
        failed = [check["name"] for check in self.result.checks if not check["passed"]]
        self.assertEqual(failed, [])
        self.assertTrue(self.result.verification.ok)
        self.assertEqual(len(self.result.verification.violations), 0)

    def test_slo_and_convergence_requirements(self) -> None:
        metrics = self.result.metrics
        self.assertLessEqual(metrics["switch_max_convergence_ms"], 3_000.0)
        self.assertLessEqual(metrics["kill_max_convergence_ms"], 3_000.0)
        self.assertEqual(metrics["rollback_first_new_calls"], 2)
        self.assertEqual(metrics["rollback_second_new_calls"], 0)

    def test_naive_negative_control_detects_every_pathology(self) -> None:
        naive = run_naive_incident(seed=7)
        self.assertTrue(naive.all_pathologies_detected)
        for code in EXPECTED_NAIVE_CODES:
            self.assertIn(code, naive.detected_codes)

    def test_memory_bound_check_rejects_overflow(self) -> None:
        report = run_memory_bound_check()
        self.assertTrue(report["passed"])
        self.assertGreater(report["cohort_rejected"], 0)
        self.assertEqual(report["wait_added"], 3)
        self.assertGreater(report["wait_rejected"], 0)

    def test_chaos_seed_remains_invariant_clean(self) -> None:
        result = run_chaos_seed(seed=42, steps=40)
        self.assertTrue(result["verification_ok"], result["violations"])
        self.assertTrue(result["rollback_ok"])
        self.assertEqual(result["violation_count"], 0)
        self.assertLessEqual(result["switch_max_latency_ms"], 3_000.0)


if __name__ == "__main__":
    unittest.main()
