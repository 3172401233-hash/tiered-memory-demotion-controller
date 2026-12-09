"""The demotion controller: data-path fencing plus placement scheduling."""

from __future__ import annotations

from typing import Any

from .budget import BandwidthBudget, MetadataAccountant
from .config import Config
from .journal import Journal, encode_payload
from .model import (
    AccessKind,
    AccessResult,
    Mapping,
    Metrics,
    StaleMappingError,
    Tier,
)
from .policy import LRUBaselinePolicy, PlacementPolicy, SmartPolicy, UtilityTracker
from .protocol import CrashHook, MigrationManager
from .registry import AuthorityRegistry
from .tiers import TierStore, digest_payload


class DemotionController:
    def __init__(
        self,
        config: Config | None = None,
        *,
        journal: Journal | None = None,
        registry: AuthorityRegistry | None = None,
        hot: TierStore | None = None,
        cold: TierStore | None = None,
        bandwidth: BandwidthBudget | None = None,
        accountant: MetadataAccountant | None = None,
        metrics: Metrics | None = None,
        policy: PlacementPolicy | None = None,
        crash_hook: CrashHook | None = None,
    ):
        self.config = config or Config()
        self.journal = journal if journal is not None else Journal()
        self.hot = hot if hot is not None else TierStore(Tier.HOT)
        self.cold = cold if cold is not None else TierStore(Tier.COLD)
        self.bandwidth = bandwidth if bandwidth is not None else BandwidthBudget(self.config)
        self.accountant = accountant if accountant is not None else MetadataAccountant(self.config)
        self.metrics = metrics if metrics is not None else Metrics()
        self.registry = registry if registry is not None else AuthorityRegistry(self.accountant)
        if policy is None:
            policy = SmartPolicy(self.config, UtilityTracker(self.config))
        self.policy = policy
        self.crash_hook = crash_hook if crash_hook is not None else CrashHook()
        self.migrations = MigrationManager(
            self.config,
            self.journal,
            self.registry,
            self.hot,
            self.cold,
            self.bandwidth,
            self.metrics,
            self.crash_hook,
        )
        self.migrations.on_completed = self._on_migration_completed
        self.accessed_this_tick: set[int] = set()
        self.maintenance_active = False
        self.maintenance_start_tick = -1
        self.maintenance_end_tick = -1
        self.maintenance_drain_set: set[int] = set()

    # ---- setup ----------------------------------------------------------
    def register_page(
        self,
        page_id: int,
        payload: bytes | None = None,
        tier: Tier = Tier.HOT,
    ) -> None:
        if payload is None:
            payload = f"page-{page_id:05d}-initial".encode("ascii")
        digest = digest_payload(payload)
        store = self.hot if tier is Tier.HOT else self.cold
        store.put(page_id, payload, version=0, epoch_tag=0)
        self.journal.append(
            "page_registered",
            page=page_id,
            tier=tier.value,
            epoch=0,
            version=0,
            digest=digest,
            payload_hex=encode_payload(payload),
        )
        self.registry.register(page_id, tier=tier, epoch=0, version=0, digest=digest)
        self.policy.tracker.ensure(page_id)

    def current_mapping(self, page_id: int) -> Mapping:
        return self.registry.current_mapping(page_id)

    # ---- data plane -----------------------------------------------------
    def read(
        self,
        page_id: int,
        mapping: Mapping | None = None,
        tick: int = 0,
    ) -> AccessResult:
        cfg = self.config
        auth = self.registry.get(page_id)
        stale = mapping is not None and not self.registry.is_current(mapping, page_id)
        if stale:
            self.metrics.stale_refreshes += 1
        served_tier = auth.tier
        store = self.hot if served_tier is Tier.HOT else self.cold
        copy = store.read(page_id)
        latency = (
            cfg.latency_for(served_tier.value, False)
            + cfg.metadata_check_latency
            + (cfg.mapping_refresh_latency if stale else 0.0)
            + (cfg.barrier_wait_latency if auth.barrier else 0.0)
        )
        self._note_access(page_id, tick, AccessKind.READ)
        if served_tier is Tier.HOT:
            self.metrics.hot_served += 1
        else:
            self.metrics.cold_served += 1
        new_mapping = self.registry.current_mapping(page_id)
        return AccessResult(
            page_id=page_id,
            kind=AccessKind.READ,
            ok=True,
            version=copy.version,
            digest=copy.digest,
            data=copy.payload,
            tier_served=served_tier,
            latency=latency,
            refreshed=stale,
            mapping=new_mapping,
        )

    def write(
        self,
        page_id: int,
        payload: bytes,
        mapping: Mapping | None = None,
        tick: int = 0,
    ) -> AccessResult:
        cfg = self.config
        auth = self.registry.get(page_id)
        if mapping is not None:
            try:
                self.registry.validate_mapping(mapping, page_id)
            except StaleMappingError:
                self.metrics.stale_write_rejections += 1
                raise
        version = auth.version + 1
        digest = digest_payload(payload)
        store = self.hot if auth.tier is Tier.HOT else self.cold
        store.put(page_id, payload, version=version, epoch_tag=auth.epoch)
        self.journal.append(
            "write_committed",
            page=page_id,
            version=version,
            digest=digest,
            payload_hex=encode_payload(payload),
            tick=tick,
        )
        self.registry.apply_write(page_id, version, digest, tick)
        latency = (
            cfg.latency_for(auth.tier.value, True)
            + cfg.metadata_check_latency
            + cfg.journal_append_latency
            + (cfg.barrier_wait_latency if auth.barrier else 0.0)
        )
        self._note_access(page_id, tick, AccessKind.WRITE)
        if auth.tier is Tier.HOT:
            self.metrics.hot_served += 1
        else:
            self.metrics.cold_served += 1
        return AccessResult(
            page_id=page_id,
            kind=AccessKind.WRITE,
            ok=True,
            version=version,
            digest=digest,
            data=bytes(payload),
            tier_served=auth.tier,
            latency=latency,
            mapping=self.registry.current_mapping(page_id),
        )

    def _note_access(self, page_id: int, tick: int, kind: AccessKind) -> None:
        self.registry.note_access(page_id, tick)
        self.accessed_this_tick.add(page_id)
        self.policy.note_access(self, page_id, tick, kind)

    # ---- maintenance window --------------------------------------------
    def open_maintenance(
        self,
        tick: int,
        drain_pages: list[int] | set[int],
        window_ticks: int | None = None,
    ) -> None:
        window = window_ticks or self.config.maintenance_window_ticks
        self.maintenance_active = True
        self.maintenance_start_tick = tick
        self.maintenance_end_tick = tick + window
        self.maintenance_drain_set = set(drain_pages)
        self.bandwidth.open_window(self.config.window_bandwidth_bytes or None)
        self.policy.on_maintenance_open(self, tick)

    def close_maintenance(self) -> None:
        self.maintenance_active = False

    def restore_maintenance(
        self,
        active: bool,
        start_tick: int,
        end_tick: int,
        drain_set: set[int],
    ) -> None:
        self.maintenance_active = active
        self.maintenance_start_tick = start_tick
        self.maintenance_end_tick = end_tick
        self.maintenance_drain_set = set(drain_set)
        if active and hasattr(self.policy, "on_maintenance_open"):
            self.policy.on_maintenance_open(self, start_tick)

    def drain_complete(self) -> bool:
        return all(
            self.registry.has(p) and self.registry.get(p).tier is Tier.COLD
            for p in self.maintenance_drain_set
        )

    # ---- periodic scheduling -------------------------------------------
    def tick(self, tick: int) -> None:
        self.bandwidth.begin_tick()
        tracker = getattr(self.policy, "tracker", None)
        if tracker is not None:
            tracker.decay_all(tick)

        # Progress in-flight transfers and switch state machines first.
        self.migrations.advance(tick)

        demote_pages, promote_pages = self.policy.plan(self, tick)
        for page_id in demote_pages:
            if page_id not in self.migrations.active:
                self.migrations.start(page_id, _direction_for_demotion(self, page_id), tick)
        for page_id in promote_pages:
            if page_id not in self.migrations.active:
                self.migrations.start(page_id, _direction_for_promotion(self, page_id), tick)

        # Let newly started copies consume this tick's remaining bandwidth.
        self.migrations.advance(tick)

        self.accessed_this_tick.clear()
        self.metrics.hot_residency_series.append(self.registry.hot_count())
        self.metrics.peak_metadata_bytes = max(
            self.metrics.peak_metadata_bytes, self.accountant.peak
        )

    def run_until_settled(self, start_tick: int = 0, max_ticks: int = 500) -> int:
        tick = start_tick
        while tick < start_tick + max_ticks:
            self.tick(tick)
            tick += 1
            if not self.migrations.active:
                break
        return tick - start_tick

    def _on_migration_completed(self, migration: Any, tick: int) -> None:
        self.policy.on_migration_completed(self, migration, tick)

    # ---- inspection helpers --------------------------------------------
    def audit_data(self, page_id: int) -> bytes | None:
        """Side-effect-free read of the current authoritative payload."""
        auth = self.registry.get(page_id)
        store = self.hot if auth.tier is Tier.HOT else self.cold
        copy = store.get_copy(page_id)
        return copy.payload if copy is not None else None

    def authority_map(self) -> dict[int, Tier]:
        return {p: a.tier for p, a in self.registry._auth.items()}

    def invariant_violations(self) -> list[str]:
        """Oracle used by tests/validator: exactly one authority per page."""
        violations: list[str] = []
        for page_id in self.registry.all_pages():
            auth = self.registry.get(page_id)
            authority_store = self.hot if auth.tier is Tier.HOT else self.cold
            other_store = self.cold if auth.tier is Tier.HOT else self.hot
            copy = authority_store.get_copy(page_id)
            if copy is None:
                violations.append(f"page {page_id}: authority {auth.tier.value} has no data copy")
            elif copy.digest != auth.digest or copy.version != auth.version:
                violations.append(f"page {page_id}: authoritative copy version/digest mismatch")
            stale = other_store.get_copy(page_id)
            if stale is not None:
                violations.append(
                    f"page {page_id}: non-authoritative {other_store.tier.value} "
                    f"replica still present (epoch tag {stale.epoch_tag})"
                )
        if self.accountant.used_bytes > self.accountant.budget_bytes:
            violations.append("metadata budget exceeded")
        if self.bandwidth.peak_tick_used > self.config.bandwidth_bytes_per_tick:
            violations.append("per-tick bandwidth cap exceeded")
        return violations


def _direction_for_demotion(controller: DemotionController, page_id: int):
    from .model import Direction

    auth = controller.registry.get(page_id)
    if auth.tier is not Tier.HOT:
        raise ValueError(f"demotion candidate page {page_id} is not hot")
    return Direction.DEMOTE


def _direction_for_promotion(controller: DemotionController, page_id: int):
    from .model import Direction

    auth = controller.registry.get(page_id)
    if auth.tier is not Tier.COLD:
        raise ValueError(f"promotion candidate page {page_id} is not cold")
    return Direction.PROMOTE


def build_lru_baseline(config: Config, **kwargs: Any) -> DemotionController:
    """Construct the conventional LRU baseline controller (same protocol)."""
    policy = LRUBaselinePolicy(config, UtilityTracker(config))
    return DemotionController(config, policy=policy, **kwargs)
