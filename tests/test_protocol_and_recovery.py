"""Migration state machine, fencing and crash-recovery tests."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from tiered_memory_demotion_controller.budget import (
    BandwidthBudget,
    MetadataAccountant,
)
from tiered_memory_demotion_controller.config import Config
from tiered_memory_demotion_controller.controller import DemotionController
from tiered_memory_demotion_controller.journal import Journal
from tiered_memory_demotion_controller.model import (
    Direction,
    FencedAccessError,
    Metrics,
    Tier,
)
from tiered_memory_demotion_controller.protocol import (
    CrashHook,
    CrashInjected,
    recover_system,
)
from tiered_memory_demotion_controller.registry import AuthorityRegistry
from tiered_memory_demotion_controller.tiers import TierStore
from tiered_memory_demotion_controller.simulator import Simulation
from tiered_memory_demotion_controller.workload import maintenance_workload


def make_controller(cfg: Config | None = None, hook: CrashHook | None = None,
                    journal: Journal | None = None) -> DemotionController:
    cfg = cfg or Config()
    return DemotionController(
        cfg,
        journal=journal or Journal(),
        hot=TierStore(Tier.HOT),
        cold=TierStore(Tier.COLD),
        bandwidth=BandwidthBudget(cfg),
        accountant=MetadataAccountant(cfg),
        metrics=Metrics(),
        crash_hook=hook or CrashHook(),
    )


class MigrationProtocolTests(unittest.TestCase):
    def test_demotion_switch_is_atomic_and_fences_old_replica(self) -> None:
        controller = make_controller()
        controller.register_page(0, b"page-zero-data", Tier.HOT)
        old_mapping = controller.current_mapping(0)

        migration = controller.migrations.start(0, Direction.DEMOTE, tick=0)
        controller.migrations.advance(tick=0)

        self.assertEqual(migration.epoch_to, old_mapping.epoch + 1)
        auth = controller.registry.get(0)
        self.assertIs(auth.tier, Tier.COLD)
        self.assertEqual(auth.epoch, 1)
        self.assertFalse(controller.hot.has(0))
        self.assertTrue(controller.cold.has(0))
        self.assertEqual(controller.metrics.demotions, 1)

        with self.assertRaises(FencedAccessError):
            controller.hot.read(0, token_epoch=old_mapping.epoch)
        served = controller.read(0, mapping=old_mapping, tick=1)
        self.assertTrue(served.refreshed)
        self.assertIs(served.tier_served, Tier.COLD)
        self.assertEqual(served.data, b"page-zero-data")

    def test_promotion_is_symmetric(self) -> None:
        controller = make_controller()
        controller.register_page(3, b"cold-page", Tier.COLD)
        mapping = controller.current_mapping(3)
        controller.migrations.start(3, Direction.PROMOTE, tick=0)
        controller.migrations.advance(tick=0)

        auth = controller.registry.get(3)
        self.assertIs(auth.tier, Tier.HOT)
        self.assertEqual(auth.epoch, mapping.epoch + 1)
        self.assertFalse(controller.cold.has(3))
        self.assertTrue(controller.hot.has(3))
        with self.assertRaises(FencedAccessError):
            controller.cold.read(3, token_epoch=mapping.epoch)

    def test_write_during_copy_is_caught_up_before_commit(self) -> None:
        cfg = Config(bandwidth_bytes_per_tick=4096, migration_chunk_bytes=256)
        controller = make_controller(cfg)
        controller.register_page(5, b"v0", Tier.HOT)
        controller.migrations.start(5, Direction.DEMOTE, tick=0)
        # Advance only part of the chunked copy.
        controller.migrations.advance(tick=0)
        # A committed write lands on the authoritative hot tier while copy is
        # in flight.
        write = controller.write(5, b"v1-after-copy-start", tick=1)
        self.assertEqual(write.version, 1)
        # Finish the migration over subsequent ticks; delta catch-up must carry
        # the new payload to cold before the commit.
        for tick in range(1, 12):
            controller.bandwidth.begin_tick()
            controller.migrations.advance(tick)
            if not controller.migrations.active:
                break
        self.assertNotIn(5, controller.migrations.active)
        auth = controller.registry.get(5)
        self.assertIs(auth.tier, Tier.COLD)
        self.assertEqual(auth.version, 1)
        self.assertEqual(controller.cold.get_copy(5).payload, b"v1-after-copy-start")
        self.assertEqual(controller.invariant_violations(), [])

    def test_journal_file_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "wal.jsonl"
            journal = Journal(path)
            journal.append("page_registered", page=1, tier="hot", epoch=0,
                           version=0, digest="d", payload_hex=b"abc".hex())
            journal.append("write_committed", page=1, version=1, digest="e",
                            payload_hex=b"abcd".hex())
            journal.close()

            reopened = Journal(path)
            kinds = [r["kind"] for r in reopened.records()]
            self.assertEqual(kinds, ["page_registered", "write_committed"])
            lines = path.read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(len(lines), 2)
            self.assertTrue(all(json.loads(line)["seq"] == i
                                for i, line in enumerate(lines)))
            reopened.close()


class CrashRecoveryTests(unittest.TestCase):
    def _crash_controller(self, point: str):
        cfg = Config()
        journal = Journal()
        hot = TierStore(Tier.HOT)
        cold = TierStore(Tier.COLD)
        bandwidth = BandwidthBudget(cfg)
        metrics = Metrics()
        hook = CrashHook([point])
        accountant = MetadataAccountant(cfg)
        registry = AuthorityRegistry(accountant)
        controller = DemotionController(
            cfg, journal=journal, registry=registry, hot=hot, cold=cold,
            bandwidth=bandwidth, accountant=accountant, metrics=metrics,
            crash_hook=hook,
        )
        controller.register_page(7, b"crash-page-data", Tier.HOT)
        return cfg, journal, hot, cold, bandwidth, metrics, hook, controller

    def test_crash_before_commit_aborts_and_keeps_hot_authority(self) -> None:
        cfg, journal, hot, cold, _bw, metrics, hook, controller = self._crash_controller(
            "after_begin"
        )
        with self.assertRaises(CrashInjected):
            controller.migrations.start(7, Direction.DEMOTE, tick=0)

        fresh_registry = AuthorityRegistry(MetadataAccountant(cfg))
        outcome = recover_system(cfg, journal, fresh_registry, hot, cold)
        self.assertEqual(len(outcome.unresolved_migrations), 1)
        auth = fresh_registry.get(7)
        self.assertIs(auth.tier, Tier.HOT)
        self.assertEqual(auth.epoch, 0)
        self.assertTrue(hot.has(7))
        self.assertFalse(cold.has(7))
        self.assertEqual(metrics.migrations_completed, 0)

    def test_crash_after_commit_leaves_dual_copies_then_recovery_single_authority(
        self,
    ) -> None:
        cfg, journal, hot, cold, _bw, metrics, _hook, controller = self._crash_controller(
            "after_commit_journal"
        )
        controller.migrations.start(7, Direction.DEMOTE, tick=0)
        with self.assertRaises(CrashInjected):
            controller.migrations.advance(tick=0)

        # The exact interruption state from the task: commit durable, but the
        # registry projection and old-replica invalidation have not happened.
        self.assertTrue(journal.of_kind("migration_commit"))
        self.assertTrue(hot.has(7))
        self.assertTrue(cold.has(7))
        self.assertIs(controller.registry.get(7).tier, Tier.HOT)

        fresh_registry = AuthorityRegistry(MetadataAccountant(cfg))
        outcome = recover_system(cfg, journal, fresh_registry, hot, cold)
        self.assertEqual(len(outcome.committed_migrations), 1)
        auth = fresh_registry.get(7)
        self.assertIs(auth.tier, Tier.COLD)
        self.assertEqual(auth.epoch, 1)
        self.assertFalse(hot.has(7))  # retired replica fenced and deleted
        self.assertTrue(cold.has(7))

        restarted = DemotionController(
            cfg, journal=journal, registry=fresh_registry, hot=hot, cold=cold,
            bandwidth=BandwidthBudget(cfg), accountant=MetadataAccountant(cfg),
            metrics=Metrics(), crash_hook=CrashHook(),
        )
        result = restarted.read(7, mapping=fresh_registry.current_mapping(7), tick=1)
        self.assertEqual(result.data, b"crash-page-data")
        self.assertIs(result.tier_served, Tier.COLD)
        self.assertEqual(restarted.invariant_violations(), [])

    def test_every_crash_point_in_full_maintenance_simulation(self) -> None:
        spec = maintenance_workload(Config())
        for point in CrashHook.ALL_POINTS:
            with self.subTest(crash_point=point):
                result = Simulation(Config(), spec, crash_points=[point]).run()
                self.assertEqual(result.crash_points_fired, [point])
                self.assertEqual(result.metrics.failed, 0)
                self.assertEqual(result.integrity_errors, [])
                self.assertTrue(result.deadline_met)
                self.assertEqual(result.controller.invariant_violations(), [])

    def test_all_crash_points_in_one_chaos_run(self) -> None:
        spec = maintenance_workload(Config())
        result = Simulation(
            Config(), spec, crash_points=list(CrashHook.ALL_POINTS)
        ).run()
        self.assertEqual(
            set(result.crash_points_fired), set(CrashHook.ALL_POINTS)
        )
        self.assertEqual(result.metrics.recoveries, len(CrashHook.ALL_POINTS))
        self.assertEqual(result.integrity_errors, [])
        self.assertTrue(result.deadline_met)
        self.assertEqual(result.controller.invariant_violations(), [])

    def test_wal_only_restart_rebuilds_authority_from_log(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal_path = Path(tmp) / "authority.wal.jsonl"
            cfg = Config()
            journal = Journal(wal_path)
            hot = TierStore(Tier.HOT)
            cold = TierStore(Tier.COLD)
            controller = DemotionController(
                cfg, journal=journal, hot=hot, cold=cold,
                bandwidth=BandwidthBudget(cfg),
                accountant=MetadataAccountant(cfg), metrics=Metrics(),
            )
            controller.register_page(42, b"survives-restart", Tier.HOT)
            controller.migrations.start(42, Direction.DEMOTE, tick=0)
            controller.migrations.advance(tick=0)
            journal.close()

            # Simulate a process restart: fresh tier objects, reopen the WAL.
            restarted_journal = Journal(wal_path)
            fresh_hot = TierStore(Tier.HOT)
            fresh_cold = TierStore(Tier.COLD)
            registry = AuthorityRegistry(MetadataAccountant(cfg))
            outcome = recover_system(
                cfg, restarted_journal, registry, fresh_hot, fresh_cold
            )
            self.assertEqual(len(outcome.committed_migrations), 1)
            self.assertIs(registry.get(42).tier, Tier.COLD)
            copy = fresh_cold.get_copy(42)
            self.assertIsNotNone(copy)
            self.assertEqual(copy.payload, b"survives-restart")
            restarted_journal.close()


if __name__ == "__main__":
    unittest.main()
