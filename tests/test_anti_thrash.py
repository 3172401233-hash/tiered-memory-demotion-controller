"""Anti-thrashing policy and naive-controller contrast tests."""

from __future__ import annotations

import unittest

from tiered_memory_demotion_controller.config import Config
from tiered_memory_demotion_controller.model import Direction, MigrationPhase, Metrics
from tiered_memory_demotion_controller.naive import run_naive_workload
from tiered_memory_demotion_controller.policy import SmartPolicy, UtilityTracker
from tiered_memory_demotion_controller.protocol import Migration
from tiered_memory_demotion_controller.simulator import Simulation
from tiered_memory_demotion_controller.workload import thrash_workload


class AntiThrashSimulationTests(unittest.TestCase):
    def test_smart_policy_does_not_oscillate_on_flapping_pages(self) -> None:
        spec = thrash_workload(seed=11)
        result = Simulation(Config(hot_capacity_pages=24), spec).run()

        self.assertEqual(result.metrics.failed, 0)
        self.assertEqual(result.integrity_errors, [])
        self.assertEqual(result.metrics.promotions, 0)
        self.assertEqual(result.metrics.thrash_cycles, 0)
        # The sparse flapper set contains eight pages; hysteresis reclamation
        # moves at least six of them out before settling at the low watermark.
        self.assertGreaterEqual(result.metrics.demotions, 6)
        # Every page still has exactly one authoritative copy.
        self.assertEqual(result.controller.invariant_violations(), [])

    def test_naive_controller_reproduces_the_jitter(self) -> None:
        spec = thrash_workload(seed=11)
        naive = run_naive_workload(spec, hot_capacity=24)
        self.assertGreaterEqual(naive.thrash_cycles, 10)
        self.assertGreater(len(naive.dual_authority_after_crash), 0)

    def test_hysteresis_thresholds_are_separated(self) -> None:
        cfg = Config()
        self.assertLess(cfg.demote_score_threshold, cfg.promote_score_threshold)
        self.assertLess(cfg.low_watermark, cfg.high_watermark)
        self.assertGreater(cfg.cold_dwell_ticks, 0)
        self.assertGreaterEqual(cfg.sustain_access_count, 2)

    def test_adaptive_cooldown_escalates_after_cycles(self) -> None:
        cfg = Config()
        tracker = UtilityTracker(cfg)
        policy = SmartPolicy(cfg, tracker)

        class FakeMetrics:
            thrash_cycles = 0

        class FakeController:
            metrics = FakeMetrics()

        def migration(direction: Direction) -> Migration:
            return Migration(
                mid=1, page_id=5, direction=direction, phase=MigrationPhase.DONE,
                epoch_from=0, epoch_to=1, base_version=0, digest="d",
                snapshot=b"", created_tick=0,
            )

        fake = FakeController()
        policy.on_migration_completed(fake, migration(Direction.DEMOTE), tick=10)
        policy.on_migration_completed(fake, migration(Direction.PROMOTE), tick=11)
        state = tracker.states[5]
        self.assertEqual(state.cycle_count, 1)
        self.assertEqual(state.cooldown_until_tick, 11 + int(cfg.redemote_cooldown_ticks * 2))

        policy.on_migration_completed(fake, migration(Direction.DEMOTE), tick=40)
        policy.on_migration_completed(fake, migration(Direction.PROMOTE), tick=41)
        self.assertEqual(state.cycle_count, 2)
        expected = min(
            cfg.max_demote_cooldown_ticks,
            int(cfg.redemote_cooldown_ticks * cfg.cooldown_growth_factor ** 2),
        )
        self.assertEqual(state.cooldown_until_tick, 41 + expected)
        self.assertGreater(expected, cfg.redemote_cooldown_ticks)


if __name__ == "__main__":
    unittest.main()
