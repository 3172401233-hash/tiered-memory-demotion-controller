"""Two-phase migration protocol with a durable commit point and recovery.

Transfer sequence (symmetric for demote and promote):

.. code-block:: text
   begin (WAL intent) -> copy snapshot in bandwidth-sized chunks
   -> copy durable record -> switch barrier -> delta catch-up
   -> migration_commit (linearization point, epoch bump)
   -> registry projection -> invalidate/fence old replica -> done

A crash at any point is recovered by replaying the WAL.  A migration without
a commit record is aborted (authority never moved); a migration with a commit
record is reconciled to the new authority and the retired replica is fenced
and deleted.  Consequently exactly one tier is authoritative per page after
recovery, and every acknowledged write is reconstructable from the journal.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from .budget import BandwidthBudget, MetadataAccountant
from .config import Config
from .model import Direction, MigrationPhase, Tier
from .registry import AuthorityRegistry, ReplayOutcome
from .tiers import TierStore


class CrashInjected(RuntimeError):
    def __init__(self, point: str):
        super().__init__(f"simulated crash at protocol point: {point}")
        self.point = point


class CrashHook:
    """Deterministic crash injector; each configured point fires at most once."""

    ALL_POINTS = (
        "after_begin",
        "during_copy",
        "after_copy_record",
        "after_commit_journal",
        "after_registry_update",
        "after_invalidate",
    )

    def __init__(self, points: tuple[str, ...] | list[str] | None = None):
        self.points = set(points or ())
        self.fired: set[str] = set()
        self.crash_count = 0

    def maybe(self, point: str) -> None:
        if point in self.points and point not in self.fired:
            self.fired.add(point)
            self.crash_count += 1
            raise CrashInjected(point)


@dataclass
class Migration:
    mid: int
    page_id: int
    direction: Direction
    phase: MigrationPhase
    epoch_from: int
    epoch_to: int
    base_version: int
    digest: str
    snapshot: bytes
    created_tick: int
    copied_bytes: int = 0
    transfer_bytes: int = 0


CompletionListener = Callable[[Migration, int], None]


class MigrationManager:
    def __init__(
        self,
        config: Config,
        journal: Any,
        registry: AuthorityRegistry,
        hot: TierStore,
        cold: TierStore,
        bandwidth: BandwidthBudget,
        metrics: Any | None = None,
        crash_hook: CrashHook | None = None,
    ):
        self.config = config
        self.journal = journal
        self.registry = registry
        self.hot = hot
        self.cold = cold
        self.bandwidth = bandwidth
        self.metrics = metrics
        self.crash_hook = crash_hook if crash_hook is not None else CrashHook()
        self.active: dict[int, Migration] = {}
        self.on_completed: CompletionListener | None = None
        self._mid_seq = self._max_existing_mid(journal)

    @staticmethod
    def _max_existing_mid(journal: Any) -> int:
        max_mid = 0
        for rec in journal.records():
            if "mid" in rec:
                max_mid = max(max_mid, int(rec["mid"]))
        return max_mid

    def stores_for(self, direction: Direction) -> tuple[TierStore, TierStore]:
        if direction is Direction.DEMOTE:
            return self.hot, self.cold
        return self.cold, self.hot

    # ---- lifecycle ------------------------------------------------------
    def start(self, page_id: int, direction: Direction, tick: int) -> Migration:
        if page_id in self.active:
            return self.active[page_id]
        auth = self.registry.get(page_id)
        source, _destination = self.stores_for(direction)
        source_copy = source.get_copy(page_id)
        if source_copy is None:
            raise KeyError(
                f"cannot migrate page {page_id}: no copy on authoritative "
                f"{direction.source.value} tier"
            )
        self._mid_seq += 1
        mid = self._mid_seq
        epoch_to = auth.epoch + 1
        record = self.journal.append(
            "migration_begin",
            mid=mid,
            page=page_id,
            direction=direction.value,
            epoch_from=auth.epoch,
            epoch_to=epoch_to,
            base_version=source_copy.version,
            base_digest=source_copy.digest,
            tick=tick,
        )
        self.registry.begin_migration(record)
        migration = Migration(
            mid=mid,
            page_id=page_id,
            direction=direction,
            phase=MigrationPhase.COPYING,
            epoch_from=auth.epoch,
            epoch_to=epoch_to,
            base_version=source_copy.version,
            digest=source_copy.digest,
            snapshot=source_copy.payload,
            created_tick=tick,
        )
        self.active[page_id] = migration
        if self.metrics is not None:
            self.metrics.migrations_started += 1
        self.crash_hook.maybe("after_begin")
        return migration

    def advance(self, tick: int) -> None:
        for migration in list(self.active.values()):
            if migration.phase is MigrationPhase.COPYING:
                self._advance_copy(migration)
            if migration.phase is MigrationPhase.SWITCHING and migration.page_id in self.active:
                self._complete_switch(migration, tick)

    # ---- copy phase -----------------------------------------------------
    def _advance_copy(self, migration: Migration) -> None:
        cfg = self.config
        destination = self.stores_for(migration.direction)[1]
        while migration.copied_bytes < cfg.page_bytes:
            chunk = min(
                cfg.migration_chunk_bytes, cfg.page_bytes - migration.copied_bytes
            )
            if not self.bandwidth.charge(chunk):
                return
            migration.copied_bytes += chunk
            migration.transfer_bytes += chunk
            if self.metrics is not None:
                self.metrics.bytes_transferred += chunk
                self.metrics.window_bandwidth_used = self.bandwidth.window_used
                self.metrics.peak_tick_bandwidth = max(
                    self.metrics.peak_tick_bandwidth, self.bandwidth.tick_used
                )
            if migration.copied_bytes >= cfg.page_bytes:
                destination.put(
                    migration.page_id,
                    migration.snapshot,
                    migration.base_version,
                    epoch_tag=migration.epoch_from,
                )
                self.journal.append(
                    "migration_copy",
                    mid=migration.mid,
                    page=migration.page_id,
                    version=migration.base_version,
                    digest=migration.digest,
                    bytes=cfg.page_bytes,
                )
                migration.phase = MigrationPhase.SWITCHING
                self.crash_hook.maybe("after_copy_record")
                return
            self.crash_hook.maybe("during_copy")

    # ---- switch / commit phase -----------------------------------------
    def _complete_switch(self, migration: Migration, tick: int) -> None:
        cfg = self.config
        source, destination = self.stores_for(migration.direction)
        auth = self.registry.get(migration.page_id)
        self.registry.set_barrier(migration.page_id, True)

        latest = source.read(migration.page_id, token_epoch=None)
        # Delta catch-up: writes may have advanced the source while the
        # chunked snapshot copy was in flight.  Full-page model -> re-copy.
        if latest.version != migration.base_version or latest.digest != migration.digest:
            if not self.bandwidth.charge(cfg.page_bytes):
                return  # bandwidth cap binds; retry switch next tick
            migration.transfer_bytes += cfg.page_bytes
            if self.metrics is not None:
                self.metrics.bytes_transferred += cfg.page_bytes
            destination.put(
                migration.page_id, latest.payload, latest.version,
                epoch_tag=migration.epoch_from,
            )
            migration.base_version = latest.version
            migration.digest = latest.digest

        verified = destination.get_copy(migration.page_id)
        if verified is None or verified.digest != latest.digest:
            raise RuntimeError(
                f"migration {migration.mid}: destination digest mismatch before commit"
            )

        # The commit record is the atomic linearization point.
        self.journal.append(
            "migration_commit",
            mid=migration.mid,
            page=migration.page_id,
            tier_new=migration.direction.destination.value,
            epoch_new=migration.epoch_to,
            version=latest.version,
            digest=latest.digest,
            tick=tick,
        )
        self.crash_hook.maybe("after_commit_journal")

        self.registry.commit_migration(
            migration.mid,
            migration.page_id,
            migration.direction.destination,
            migration.epoch_to,
            latest.version,
            latest.digest,
        )
        self.crash_hook.maybe("after_registry_update")

        # Revoke the old replica and fence every mapping carrying epoch_from.
        source.invalidate(migration.page_id, fence_epoch=migration.epoch_to)
        destination.tag_epoch(migration.page_id, migration.epoch_to)
        self.journal.append(
            "migration_finalize", mid=migration.mid, page=migration.page_id
        )
        self.crash_hook.maybe("after_invalidate")

        migration.phase = MigrationPhase.DONE
        self.active.pop(migration.page_id, None)
        if self.metrics is not None:
            self.metrics.migrations_completed += 1
            if migration.direction is Direction.DEMOTE:
                self.metrics.demotions += 1
            else:
                self.metrics.promotions += 1
        if self.on_completed is not None:
            self.on_completed(migration, tick)


def recover_system(
    config: Config,
    journal: Any,
    registry: AuthorityRegistry,
    hot: TierStore,
    cold: TierStore,
) -> ReplayOutcome:
    """Replay the WAL and reconcile both tiers to a single authority."""
    records = journal.records()
    outcome = registry.replay(records)

    # 1) Migrations that never reached a commit: abort them durably and drop
    #    the non-authoritative destination replica.  Authority is unchanged.
    for begin in outcome.unresolved_migrations:
        mid = int(begin["mid"])
        page = int(begin["page"])
        direction = Direction(begin["direction"])
        source = hot if direction.source is Tier.HOT else cold
        destination = hot if direction.destination is Tier.HOT else cold
        journal.append(
            "recovery_abort", mid=mid, page=page, reason="crash_before_commit"
        )
        aborted_auth = registry.get(page)
        aborted_auth.active_migration = None
        aborted_auth.barrier = False
        authoritative = source.get_copy(page)
        if authoritative is None:
            payload = registry.latest_payload_for(page, records)
            auth = registry.get(page)
            source.put(page, payload, auth.version, epoch_tag=auth.epoch)
        destination.invalidate(page, fence_epoch=int(begin["epoch_from"]))

    # 2) Committed migrations: the replayed registry already names the new
    #    authority; restore its bytes if needed and retire the old replica.
    for commit in outcome.committed_migrations:
        page = int(commit["page"])
        new_tier = Tier(commit["tier_new"])
        epoch_new = int(commit["epoch_new"])
        authority_store = hot if new_tier is Tier.HOT else cold
        old_store = cold if new_tier is Tier.HOT else hot
        auth = registry.get(page)
        copy = authority_store.get_copy(page)
        if copy is None or copy.digest != auth.digest or copy.version != auth.version:
            payload = registry.latest_payload_for(page, records)
            authority_store.put(page, payload, auth.version, epoch_tag=epoch_new)
        else:
            authority_store.tag_epoch(page, epoch_new)
        old_store.invalidate(page, fence_epoch=epoch_new)

    return outcome
