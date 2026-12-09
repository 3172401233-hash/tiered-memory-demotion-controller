"""Fixed-seed randomized chaos: random crash subsets and workload seeds."""

from __future__ import annotations

import random
import unittest

from tiered_memory_demotion_controller.config import Config
from tiered_memory_demotion_controller.protocol import CrashHook
from tiered_memory_demotion_controller.simulator import Simulation
from tiered_memory_demotion_controller.workload import (
    maintenance_workload,
    normal_workload,
)


class RandomizedChaosTests(unittest.TestCase):
    def test_maintenance_random_crash_subsets(self) -> None:
        cfg = Config()
        for seed in range(8):
            rng = random.Random(seed)
            spec = maintenance_workload(cfg, seed=1000 + seed)
            points = [p for p in CrashHook.ALL_POINTS if rng.random() < 0.5]
            with self.subTest(seed=seed, points=points):
                result = Simulation(cfg, spec, crash_points=points).run()
                self.assertEqual(result.metrics.failed, 0)
                self.assertEqual(result.integrity_errors, [])
                self.assertEqual(result.controller.invariant_violations(), [])
                self.assertTrue(result.deadline_met)
                self.assertLessEqual(
                    result.metrics.peak_tick_bandwidth,
                    cfg.bandwidth_bytes_per_tick,
                )
                self.assertLessEqual(
                    result.metrics.peak_metadata_bytes,
                    cfg.metadata_budget_bytes,
                )

    def test_normal_workload_random_crashes(self) -> None:
        cfg = Config()
        for seed in range(4):
            rng = random.Random(500 + seed)
            spec = normal_workload(cfg, seed=2000 + seed)
            points = [p for p in CrashHook.ALL_POINTS if rng.random() < 0.35]
            with self.subTest(seed=seed, points=points):
                result = Simulation(cfg, spec, crash_points=points).run()
                self.assertEqual(result.metrics.failed, 0)
                self.assertEqual(result.integrity_errors, [])
                self.assertEqual(result.controller.invariant_violations(), [])


if __name__ == "__main__":
    unittest.main()
