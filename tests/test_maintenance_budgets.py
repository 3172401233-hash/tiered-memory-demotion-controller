"""Maintenance-window drain and fixed resource budget tests."""

from __future__ import annotations

import unittest

from tiered_memory_demotion_controller.config import Config
from tiered_memory_demotion_controller.controller import DemotionController
from tiered_memory_demotion_controller.model import BudgetExceeded, Tier
from tiered_memory_demotion_controller.simulator import Simulation
from tiered_memory_demotion_controller.workload import maintenance_workload


class MaintenanceWindowTests(unittest.TestCase):
    def test_all_low_value_pages_drain_before_deadline(self) -> None:
        cfg = Config()
        spec = maintenance_workload(cfg)
        result = Simulation(cfg, spec).run()

        self.assertTrue(result.deadline_met)
        self.assertEqual(result.deadline_tick, spec.maintenance_tick + spec.maintenance_window)
        for page_id in spec.drain_set:
            self.assertIs(
                result.controller.registry.get(page_id).tier, Tier.COLD,
                f"drain page {page_id} still hot at deadline",
            )
        self.assertEqual(result.metrics.demotions, len(spec.drain_set))
        self.assertEqual(result.metrics.promotions, 0)
        self.assertEqual(result.metrics.thrash_cycles, 0)
        self.assertEqual(result.integrity_errors, [])
        self.assertEqual(result.controller.invariant_violations(), [])

    def test_drain_survives_all_crash_points_within_window(self) -> None:
        cfg = Config()
        spec = maintenance_workload(cfg)
        result = Simulation(
            cfg, spec, crash_points=["after_commit_journal", "after_invalidate"]
        ).run()
        self.assertEqual(result.metrics.crashes, 2)
        self.assertTrue(result.deadline_met)
        self.assertEqual(result.integrity_errors, [])
        self.assertEqual(result.controller.invariant_violations(), [])

    def test_rate_budget_is_honoured_with_longer_window(self) -> None:
        cfg = Config(
            bandwidth_bytes_per_tick=1024,  # quarter of a page per tick
            maintenance_window_ticks=420,
            max_pages_per_tick=8,
        )
        spec = maintenance_workload(cfg)
        result = Simulation(cfg, spec).run()
        self.assertLessEqual(
            result.metrics.peak_tick_bandwidth, cfg.bandwidth_bytes_per_tick
        )
        self.assertTrue(result.deadline_met)
        self.assertEqual(result.integrity_errors, [])


class MetadataBudgetTests(unittest.TestCase):
    def test_metadata_hard_cap_raises(self) -> None:
        cfg = Config(metadata_budget_bytes=1024)
        controller = DemotionController(cfg)
        # Each page charges authority_record_bytes (96) + utility_state_bytes (128).
        for page_id in range(4):
            controller.register_page(page_id)
        with self.assertRaises(BudgetExceeded):
            controller.register_page(4)
        self.assertLessEqual(controller.accountant.used_bytes, cfg.metadata_budget_bytes)

    def test_metadata_footprint_is_linear_and_bounded(self) -> None:
        cfg = Config(metadata_budget_bytes=2_000_000)
        controller = DemotionController(cfg)
        page_count = 2000
        for page_id in range(page_count):
            controller.register_page(page_id)
        expected = page_count * (cfg.authority_record_bytes + cfg.utility_state_bytes)
        self.assertEqual(controller.accountant.used_bytes, expected)
        self.assertLessEqual(controller.accountant.peak, cfg.metadata_budget_bytes)
        self.assertTrue(controller.accountant.within_budget())

    def test_acceptance_run_stays_inside_metadata_budget(self) -> None:
        cfg = Config()
        result = Simulation(cfg, maintenance_workload(cfg)).run()
        self.assertLessEqual(result.metrics.peak_metadata_bytes, cfg.metadata_budget_bytes)


if __name__ == "__main__":
    unittest.main()
