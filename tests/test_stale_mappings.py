"""Stale page mappings, fencing and old-process retry semantics."""

from __future__ import annotations

import unittest

from tiered_memory_demotion_controller.config import Config
from tiered_memory_demotion_controller.controller import DemotionController
from tiered_memory_demotion_controller.model import (
    AccessKind,
    Direction,
    FencedAccessError,
    Operation,
    StaleMappingError,
    Tier,
)
from tiered_memory_demotion_controller.workload import Client


class StaleMappingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = Config()
        self.controller = DemotionController(self.cfg)
        self.controller.register_page(0, b"original", Tier.HOT)
        self.old_mapping = self.controller.current_mapping(0)
        self.controller.migrations.start(0, Direction.DEMOTE, tick=0)
        self.controller.migrations.advance(tick=0)

    def test_stale_read_is_redirected_to_new_authority(self) -> None:
        fresh = self.controller.current_mapping(0)
        write = self.controller.write(0, b"newest-committed", mapping=fresh, tick=2)
        self.assertEqual(write.version, 1)

        result = self.controller.read(0, mapping=self.old_mapping, tick=3)
        self.assertTrue(result.ok)
        self.assertTrue(result.refreshed)
        self.assertIs(result.tier_served, Tier.COLD)
        self.assertEqual(result.data, b"newest-committed")
        self.assertEqual(result.mapping.epoch, self.old_mapping.epoch + 1)
        self.assertEqual(self.controller.metrics.stale_refreshes, 1)

    def test_stale_write_is_fenced(self) -> None:
        with self.assertRaises(StaleMappingError):
            self.controller.write(0, b"old-epoch-write", mapping=self.old_mapping, tick=2)
        self.assertEqual(self.controller.metrics.stale_write_rejections, 1)
        # The rejected write never reached any tier.
        self.assertEqual(self.controller.cold.get_copy(0).version, 0)

    def test_client_refreshes_and_retries_without_losing_write(self) -> None:
        client = Client(client_id=0, controller=self.controller)
        # The client cached the pre-migration mapping before the move.
        client.mappings[0] = self.old_mapping

        op = Operation(
            seq=1,
            arrival_tick=5,
            client_id=0,
            page_id=0,
            kind=AccessKind.WRITE,
            payload=b"client-final-value",
        )
        result = client.write(op)
        self.assertTrue(result.ok)
        self.assertEqual(client.stale_write_retries, 1)
        self.assertEqual(self.controller.audit_data(0), b"client-final-value")
        # The cached mapping is now current.
        self.assertEqual(client.mappings[0].epoch, self.old_mapping.epoch + 1)

        follow = client.read(Operation(
            seq=2, arrival_tick=6, client_id=0, page_id=0, kind=AccessKind.READ
        ))
        self.assertEqual(follow.data, b"client-final-value")
        self.assertFalse(follow.refreshed)

    def test_old_token_cannot_dereference_retired_hot_copy(self) -> None:
        with self.assertRaises(FencedAccessError):
            self.controller.hot.read(0, token_epoch=self.old_mapping.epoch)
        self.assertIsNone(self.controller.hot.raw_read(0))

    def test_each_mapping_epoch_is_unique_per_authority_change(self) -> None:
        mapping_e0 = self.controller.current_mapping(0)  # cold epoch 1 after demote
        # Promote back to hot.
        self.controller.migrations.start(0, Direction.PROMOTE, tick=4)
        self.controller.migrations.advance(tick=4)
        mapping_e2 = self.controller.current_mapping(0)
        self.assertIs(mapping_e2.tier, Tier.HOT)
        self.assertEqual(mapping_e2.epoch, mapping_e0.epoch + 1)
        # The epoch-1 cold mapping is now stale and its replica fenced.
        result = self.controller.read(0, mapping=mapping_e0, tick=5)
        self.assertTrue(result.refreshed)
        self.assertIs(result.tier_served, Tier.HOT)
        with self.assertRaises(FencedAccessError):
            self.controller.cold.read(0, token_epoch=mapping_e0.epoch)


if __name__ == "__main__":
    unittest.main()
