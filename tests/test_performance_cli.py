import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from feature_rollout_cohort_validator.cli import main
from feature_rollout_cohort_validator.performance import run_benchmark


class PerformanceAndCliTests(unittest.TestCase):
    def test_small_benchmark_meets_budget(self) -> None:
        report = run_benchmark(iterations=1_000, latency_samples=500, rounds=2)
        self.assertTrue(report.throughput_passed, report.to_dict())
        self.assertTrue(report.p99_passed, report.to_dict())
        self.assertGreaterEqual(report.throughput_ratio_best, 0.80)
        self.assertLessEqual(report.safe_p99_ns, 2_000_000)
        self.assertLessEqual(report.added_p99_ns, 2_000_000)

    def test_demo_cli_emits_valid_json(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "demo.json"
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                exit_code = main(["demo", "--json", "--output", str(output)])
            self.assertEqual(exit_code, 0)
            payload = json.loads(stdout.getvalue())
            self.assertTrue(payload["ok"])
            self.assertTrue(output.exists())
            file_payload = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(file_payload["ok"])

    def test_quick_acceptance_cli_strict(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "acceptance.json"
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                exit_code = main(
                    ["acceptance", "--quick", "--strict", "--output", str(output)]
                )
            self.assertEqual(exit_code, 0)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(report["ok"])
            self.assertIn("Feature Rollout Cohort Validator 验收报告", stdout.getvalue())


if __name__ == "__main__":
    unittest.main()
