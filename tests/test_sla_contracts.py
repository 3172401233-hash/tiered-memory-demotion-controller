"""Quantitative SLA regression tests (throughput and P99 bounds)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from tiered_memory_demotion_controller.benchmark import main as validator_main
from tiered_memory_demotion_controller.config import Config
from tiered_memory_demotion_controller.model import percentile
from tiered_memory_demotion_controller.policy import LRUBaselinePolicy, UtilityTracker
from tiered_memory_demotion_controller.simulator import Simulation
from tiered_memory_demotion_controller.workload import normal_workload


class PercentileTests(unittest.TestCase):
    def test_percentile_nearest_rank(self) -> None:
        self.assertEqual(percentile([1.0], 0.99), 1.0)
        self.assertEqual(percentile([1.0, 2.0, 3.0, 4.0], 0.5), 2.5)
        self.assertEqual(percentile([], 0.99), 0.0)


class SLAContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.cfg = Config()
        cls.spec = normal_workload(cls.cfg)
        cls.smart = Simulation(cls.cfg, cls.spec).run()
        cls.baseline = Simulation(
            cls.cfg,
            cls.spec,
            policy_factory=lambda c: LRUBaselinePolicy(c, UtilityTracker(c)),
        ).run()

    def test_all_operations_complete_without_integrity_errors(self) -> None:
        self.assertEqual(self.smart.metrics.operations, len(self.spec.operations))
        self.assertEqual(self.smart.metrics.failed, 0)
        self.assertEqual(self.smart.integrity_errors, [])
        self.assertEqual(self.baseline.integrity_errors, [])

    def test_throughput_is_at_least_85_percent_of_baseline(self) -> None:
        ratio = self.smart.throughput / self.baseline.throughput
        self.assertGreaterEqual(ratio, self.cfg.sla_throughput_ratio)
        self.assertGreater(self.smart.throughput, 0.0)

    def test_p99_increase_is_at_most_15_percent(self) -> None:
        ratio = self.smart.p99 / self.baseline.p99
        self.assertLessEqual(ratio, self.cfg.sla_p99_ratio)
        self.assertGreater(self.smart.p99, 0.0)

    def test_smart_policy_keeps_majority_traffic_on_hot_tier(self) -> None:
        served = self.smart.metrics.hot_served + self.smart.metrics.cold_served
        cold_fraction = self.smart.metrics.cold_served / max(1, served)
        # The concentrated working set must stay mostly hot; the long tail is
        # allowed to live on the low-speed tier.
        self.assertLess(cold_fraction, 0.35)


class ValidatorCLITests(unittest.TestCase):
    def test_validator_writes_report_and_exits_zero(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            report_path = Path(tmp) / "report.json"
            exit_code = validator_main(["--output", str(report_path)])
            self.assertEqual(exit_code, 0)
            data = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertTrue(data["ok"])
            self.assertEqual(data["passed"], data["total"])
            self.assertGreaterEqual(data["total"], 30)
            self.assertIn("sla", data["sections"])
            self.assertIn("crash_matrix", data["sections"])


if __name__ == "__main__":
    unittest.main()
