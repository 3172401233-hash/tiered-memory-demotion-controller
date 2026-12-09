"""The naive tiering design described in the task statement (contrast only).

This system intentionally lacks the three safety mechanisms of the proposed
controller:

* no hysteresis/dwell: a cold access promotes the page immediately, so the
  demote/promote loop thrashes;
* no epoch fencing or mapping revocation: long-lived clients keep cached
  locations and can read the retired copy (old data);
* no durable commit/recovery reconciliation: after an interruption a page can
  exist as an authoritative-looking copy in both tiers.

The validator and tests use it to reproduce every failure mode and to show
the proposed controller eliminates them.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .model import Tier


@dataclass
class CachedLocation:
    page_id: int
    tier: Tier


class NaiveSystem:
    def __init__(self, hot_capacity: int = 24):
        self.hot_capacity = hot_capacity
        self.hot: dict[int, bytes] = {}          # current hot residency
        self.cold: dict[int, bytes] = {}         # cold copies (never revoked)
        self.stale_frames: dict[int, bytes] = {}  # unreclaimed old hot frames
        self.authority: dict[int, Tier] = {}
        self.versions: dict[int, int] = {}
        self.last_access: dict[int, int] = {}
        self.demotions = 0
        self.promotions = 0
        self.thrash_cycles = 0
        self.dual_authority_after_crash: list[int] = []
        self.stale_reads = 0

    def put_initial(self, page_id: int, payload: bytes, tier: Tier) -> None:
        self.versions[page_id] = 0
        self.authority[page_id] = tier
        if tier is Tier.HOT:
            self.hot[page_id] = payload
        else:
            self.cold[page_id] = payload

    def _payload_at_authority(self, page_id: int) -> bytes:
        tier = self.authority[page_id]
        if tier is Tier.HOT:
            return self.hot[page_id]
        return self.cold[page_id]

    def write(self, page_id: int, payload: bytes, tick: int) -> int:
        version = self.versions.get(page_id, 0) + 1
        self.versions[page_id] = version
        tier = self.authority.get(page_id, Tier.HOT)
        if tier is Tier.HOT:
            self.hot[page_id] = payload
        else:
            self.cold[page_id] = payload
        self.last_access[page_id] = tick
        return version

    def demote(self, page_id: int, tick: int) -> None:
        """Copy hot -> cold and flip the metadata; the old hot frame is not
        revoked, exactly like the broken migration in the prompt."""
        payload = self.hot.pop(page_id)
        self.stale_frames[page_id] = payload
        self.cold[page_id] = payload
        self.authority[page_id] = Tier.COLD
        self.last_access[page_id] = tick
        self.demotions += 1

    def promote(self, page_id: int, tick: int) -> None:
        """Immediate promotion on access; the cold copy is retained."""
        payload = self.cold.get(page_id)
        if payload is None:
            payload = self.stale_frames.get(page_id, b"")
        self.hot[page_id] = payload
        self.authority[page_id] = Tier.HOT
        self.last_access[page_id] = tick
        self.promotions += 1
        self.thrash_cycles += 1

    def access(self, page_id: int, tick: int) -> bytes:
        self.last_access[page_id] = tick
        if self.authority.get(page_id) is Tier.COLD:
            self.promote(page_id, tick)
        return self._payload_at_authority(page_id)

    def reclaim_pressure(self, tick: int) -> None:
        """Evict least-recently-used hot pages until capacity is respected."""
        while len(self.hot) > self.hot_capacity:
            victim = min(self.hot, key=lambda p: self.last_access.get(p, -1))
            self.demote(victim, tick)

    def read_cached(self, location: CachedLocation) -> bytes:
        """A long-lived process dereferences its cached mapping with no
        validation.  A retired hot frame still yields the old bytes."""
        if location.tier is Tier.HOT:
            if location.page_id in self.hot:
                return self.hot[location.page_id]
            if location.page_id in self.stale_frames:
                self.stale_reads += 1
                return self.stale_frames[location.page_id]
        if location.page_id in self.cold:
            return self.cold[location.page_id]
        raise KeyError(location.page_id)

    def crash_recover(self) -> list[int]:
        """Naive recovery that trusts every copy it can find."""
        dual = sorted(p for p in self.hot if p in self.cold)
        self.dual_authority_after_crash = dual
        return dual


def run_naive_workload(spec, hot_capacity: int) -> NaiveSystem:
    """Replay a WorkloadSpec against the naive system.

    The naive driver performs proactive LRU reclamation in batches every tick
    (the "hot tier ran out of space" pressure), and business access to a cold
    page promotes it immediately with no cooldown.  A crash is simulated at
    the midpoint and naive recovery trusts every surviving copy.
    """
    system = NaiveSystem(hot_capacity=hot_capacity)
    for page in spec.initial_hot:
        payload = f"page-{page:05d}-initial".encode()
        system.put_initial(page, payload, Tier.HOT)
    for page in spec.initial_cold:
        payload = f"page-{page:05d}-initial".encode()
        system.put_initial(page, payload, Tier.COLD)

    ops_by_tick: dict[int, list] = {}
    for op in spec.operations:
        ops_by_tick.setdefault(op.arrival_tick, []).append(op)

    crash_tick = spec.max_tick() // 2
    for tick in range(spec.max_tick() + 1):
        for op in ops_by_tick.get(tick, []):
            page = op.page_id
            if op.kind.value == "write":
                system.write(page, op.payload, tick)
            else:
                system.access(page, tick)
        # Proactive batch reclamation under hot-tier pressure.
        for _ in range(4):
            if len(system.hot) < hot_capacity:
                break
            victim = min(system.hot, key=lambda p: system.last_access.get(p, -1))
            system.demote(victim, tick)
        if tick == crash_tick:
            system.crash_recover()
    if not system.dual_authority_after_crash:
        system.crash_recover()
    return system
