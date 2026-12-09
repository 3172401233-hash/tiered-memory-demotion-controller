"""Placement policies: the anti-thrashing smart policy and the LRU baseline."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Protocol

from .config import Config
from .model import AccessKind, Direction, Tier

if TYPE_CHECKING:
    from .controller import DemotionController
    from .protocol import Migration


@dataclass
class UtilityState:
    score: float = 0.0
    last_access_tick: int = -10**9
    born_tick: int = 0
    recent_ticks: deque[int] = field(default_factory=lambda: deque(maxlen=64))
    last_demoted_tick: int | None = None
    cold_since_tick: int | None = None
    cycle_count: int = 0
    cooldown_until_tick: int = 0


class UtilityTracker:
    """Fixed-per-page bounded utility state (no per-event unbounded growth)."""

    def __init__(self, config: Config):
        self.config = config
        self.states: dict[int, UtilityState] = {}

    def ensure(self, page_id: int) -> UtilityState:
        state = self.states.get(page_id)
        if state is None:
            state = UtilityState()
            self.states[page_id] = state
        return state

    def note_access(self, page_id: int, tick: int, kind: AccessKind) -> None:
        cfg = self.config
        state = self.ensure(page_id)
        weight = cfg.write_score_weight if kind is AccessKind.WRITE else cfg.read_score_weight
        gain = 0.18 * weight
        state.score = min(1.0, state.score + gain)
        state.last_access_tick = tick
        state.recent_ticks.append(tick)

    def decay_all(self, tick: int) -> None:
        factor = self.config.score_decay_per_tick
        for state in self.states.values():
            state.score *= factor
            while state.recent_ticks and tick - state.recent_ticks[0] > self.config.sustain_window_ticks:
                state.recent_ticks.popleft()

    def recent_access_count(self, page_id: int, tick: int) -> int:
        state = self.ensure(page_id)
        window = self.config.sustain_window_ticks
        while state.recent_ticks and tick - state.recent_ticks[0] > window:
            state.recent_ticks.popleft()
        return sum(1 for t in state.recent_ticks if tick - t <= window)

    def estimated_memory_bytes(self, record_bytes: int, state_bytes: int) -> int:
        return len(self.states) * state_bytes


class PlacementPolicy(Protocol):
    name: str

    def note_access(self, controller: "DemotionController", page_id: int, tick: int, kind: AccessKind) -> None: ...

    def plan(
        self, controller: "DemotionController", tick: int
    ) -> tuple[list[int], list[int]]:
        """Return ``(demote_pages, promote_pages)`` for this tick."""
        ...

    def on_migration_completed(
        self, controller: "DemotionController", migration: "Migration", tick: int
    ) -> None: ...

    def on_maintenance_open(self, controller: "DemotionController", tick: int) -> None: ...


class SmartPolicy:
    """Hysteresis + dwell + sustained-access promotion + adaptive cooldown.

    This is the proposed controller policy.  A single sparse access to a page
    that was just demoted cannot promote it back: promotion needs a high
    EWMA score *and* several accesses inside a short window *and* a minimum
    cold dwell.  Repeated demote/promote cycles escalate the re-demotion
    cooldown, so oscillation is self-limiting.
    """

    name = "smart-hysteresis"

    def __init__(self, config: Config, tracker: UtilityTracker):
        self.config = config
        self.tracker = tracker
        self.reclaim_mode = False

    def note_access(self, controller: "DemotionController", page_id: int, tick: int, kind: AccessKind) -> None:
        self.tracker.note_access(page_id, tick, kind)

    def on_maintenance_open(self, controller: "DemotionController", tick: int) -> None:
        self.reclaim_mode = True

    def on_migration_completed(
        self, controller: "DemotionController", migration: "Migration", tick: int
    ) -> None:
        state = self.tracker.ensure(migration.page_id)
        if migration.direction is Direction.DEMOTE:
            state.last_demoted_tick = tick
            state.cold_since_tick = tick
        else:
            if (
                state.last_demoted_tick is not None
                and tick - state.last_demoted_tick <= self.config.thrash_cycle_window_ticks
            ):
                state.cycle_count += 1
                controller.metrics.thrash_cycles += 1
                growth = self.config.cooldown_growth_factor ** state.cycle_count
                cooldown = min(
                    self.config.max_demote_cooldown_ticks,
                    int(self.config.redemote_cooldown_ticks * growth),
                )
                state.cooldown_until_tick = tick + cooldown
            state.last_demoted_tick = None
            state.cold_since_tick = None

    def plan(
        self, controller: "DemotionController", tick: int
    ) -> tuple[list[int], list[int]]:
        cfg = self.config
        registry = controller.registry
        hot_count = registry.hot_count()
        cap = cfg.hot_capacity_pages
        occupancy = hot_count / cap
        low_target = int(cap * cfg.low_watermark)
        high_target = int(cap * cfg.high_watermark)

        if self.reclaim_mode and hot_count <= low_target:
            self.reclaim_mode = False
        if occupancy >= cfg.high_watermark:
            self.reclaim_mode = True

        demote: list[int] = []
        promote: list[int] = []
        active_pages = {m.page_id for m in controller.migrations.active.values()}
        concurrency_room = cfg.max_concurrent_migrations - len(
            controller.migrations.active
        )
        per_tick_room = cfg.max_pages_per_tick

        # ---- Demotion candidates ----------------------------------------
        drain_set = controller.maintenance_drain_set if controller.maintenance_active else set()
        if (
            controller.maintenance_active
            and controller.maintenance_start_tick <= tick <= controller.maintenance_end_tick
        ):
            drain_hot = [
                p
                for p in drain_set
                if registry.has(p)
                and registry.get(p).tier is Tier.HOT
                and p not in active_pages
            ]
            drain_hot.sort(key=lambda p: (self.tracker.states.get(p).score if p in self.tracker.states else 0.0,
                                          registry.get(p).last_access_tick))
            for p in drain_hot:
                if len(demote) >= min(per_tick_room, concurrency_room):
                    break
                state = self.tracker.ensure(p)
                if tick - registry.get(p).last_access_tick < cfg.dwell_ticks_before_demote:
                    continue
                demote.append(p)

        if self.reclaim_mode and len(demote) < min(per_tick_room, concurrency_room):
            candidates = []
            for p in registry.authorities_on(Tier.HOT):
                if p in active_pages or p in demote:
                    continue
                auth = registry.get(p)
                state = self.tracker.ensure(p)
                if tick - state.born_tick < cfg.observation_ticks:
                    continue
                if state.score > cfg.demote_score_threshold:
                    continue
                if tick - auth.last_access_tick < cfg.dwell_ticks_before_demote:
                    continue
                if tick < state.cooldown_until_tick:
                    continue
                candidates.append((state.score, auth.last_access_tick, p))
            candidates.sort(key=lambda item: (item[0], item[1]))
            for _score, _last, p in candidates:
                if len(demote) >= min(per_tick_room, concurrency_room):
                    break
                demote.append(p)

        # ---- Promotion candidates --------------------------------------
        room_for_hot = hot_count + len(demote) < cap or hot_count < high_target
        # Promotions need free hot capacity; demotions planned this tick create
        # room only after their commit, so be conservative with strict room.
        if hot_count < cap and not self.reclaim_mode:
            candidates = []
            for p in registry.authorities_on(Tier.COLD):
                if p in active_pages:
                    continue
                auth = registry.get(p)
                state = self.tracker.ensure(p)
                if state.score < cfg.promote_score_threshold:
                    continue
                if state.cold_since_tick is None:
                    state.cold_since_tick = auth.last_write_tick
                if tick - state.cold_since_tick < cfg.cold_dwell_ticks:
                    continue
                if self.tracker.recent_access_count(p, tick) < cfg.sustain_access_count:
                    continue
                if tick < state.cooldown_until_tick:
                    continue
                if p in drain_set:
                    continue  # maintenance commitment keeps drain pages cold
                candidates.append((state.score, -auth.last_access_tick, p))
            candidates.sort(key=lambda item: (-item[0], item[1]))
            for _score, _neg_last, p in candidates:
                if len(promote) >= min(per_tick_room, concurrency_room):
                    break
                promote.append(p)

        return demote, promote


class LRUBaselinePolicy:
    """Conventional baseline: strict LRU eviction and promote-on-access.

    It shares the exact same safe migration protocol (fences + WAL recovery)
    so the SLA comparison isolates the placement policy rather than safety
    machinery.  It deliberately has no hysteresis, dwell or sustain check,
    which reproduces the demote/promote thrash under flapping access.
    """

    name = "lru-baseline"

    def __init__(self, config: Config, tracker: UtilityTracker | None = None):
        self.config = config
        self.tracker = tracker or UtilityTracker(config)

    def note_access(self, controller: "DemotionController", page_id: int, tick: int, kind: AccessKind) -> None:
        self.tracker.note_access(page_id, tick, kind)

    def on_maintenance_open(self, controller: "DemotionController", tick: int) -> None:
        return None

    def on_migration_completed(
        self, controller: "DemotionController", migration: "Migration", tick: int
    ) -> None:
        return None

    def plan(
        self, controller: "DemotionController", tick: int
    ) -> tuple[list[int], list[int]]:
        cfg = self.config
        registry = controller.registry
        active_pages = {m.page_id for m in controller.migrations.active.values()}
        concurrency_room = cfg.max_concurrent_migrations - len(controller.migrations.active)
        limit = min(cfg.max_pages_per_tick, concurrency_room)
        demote: list[int] = []
        promote: list[int] = []

        hot = registry.authorities_on(Tier.HOT)
        if registry.hot_count() >= cfg.hot_capacity_pages:
            victims = [
                p for p in hot if p not in active_pages
            ]
            victims.sort(key=lambda p: registry.get(p).last_access_tick)
            demote = victims[:limit]

        if registry.hot_count() < cfg.hot_capacity_pages:
            accessed = [
                p for p in controller.accessed_this_tick
                if registry.has(p)
                and registry.get(p).tier is Tier.COLD
                and p not in active_pages
            ]
            accessed.sort(key=lambda p: -registry.get(p).last_access_tick)
            promote = accessed[:limit]

        return demote, promote
