"""Deterministic workloads and the mapping-caching business clients."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from itertools import count

from .config import Config
from .model import AccessKind, AccessResult, Operation, StaleMappingError


@dataclass
class WorkloadSpec:
    name: str
    operations: list[Operation]
    n_pages: int
    initial_hot: list[int]
    initial_cold: list[int]
    drain_set: list[int] = field(default_factory=list)
    maintenance_tick: int = -1
    maintenance_window: int = 0
    client_count: int = 8
    description: str = ""

    def ops_at(self, tick: int) -> list[Operation]:
        return [op for op in self.operations if op.arrival_tick == tick]

    def max_tick(self) -> int:
        return max((op.arrival_tick for op in self.operations), default=0)


def _make_ops(
    *,
    name: str,
    ticks: int,
    ops_per_tick: int,
    seed: int,
    page_selector,
    write_probability: float,
    client_count: int,
    extra_ops: list[Operation] | None = None,
) -> list[Operation]:
    rng = random.Random(seed)
    ops: list[Operation] = []
    seq = 0
    for tick in range(ticks):
        for _ in range(ops_per_tick):
            page_id = page_selector(rng, tick)
            kind = AccessKind.WRITE if rng.random() < write_probability else AccessKind.READ
            payload = f"write-op-{seq:06d}".encode() if kind is AccessKind.WRITE else b""
            ops.append(
                Operation(
                    seq=seq,
                    arrival_tick=tick,
                    client_id=seq % client_count,
                    page_id=page_id,
                    kind=kind,
                    payload=payload,
                )
            )
            seq += 1
    for op in extra_ops or []:
        op.seq = seq
        ops.append(op)
        seq += 1
    ops.sort(key=lambda op: (op.arrival_tick, op.seq))
    return ops


def normal_workload(config: Config | None = None, seed: int | None = None) -> WorkloadSpec:
    """Stable concentrated working set: 80 core + 40 warm pages in the hot
    capacity, 120 sparse tail pages.  This is the SLA baseline workload."""
    cfg = config or Config()
    seed = cfg.benchmark_seed if seed is None else seed
    n_pages = cfg.benchmark_pages
    ticks = cfg.benchmark_ticks
    per_tick = cfg.benchmark_ops_per_tick

    core_end = 80
    warm_end = 120

    def select(rng: random.Random, _tick: int) -> int:
        draw = rng.random()
        if draw < 0.72:
            return int(rng.random() ** 2 * core_end)
        if draw < 0.92:
            return core_end + int(rng.random() ** 1.5 * (warm_end - core_end))
        return warm_end + int(rng.random() * (n_pages - warm_end))

    ops = _make_ops(
        name="normal",
        ticks=ticks,
        ops_per_tick=per_tick,
        seed=seed,
        page_selector=select,
        write_probability=0.22,
        client_count=8,
    )
    return WorkloadSpec(
        name="normal",
        operations=ops,
        n_pages=n_pages,
        initial_hot=list(range(cfg.hot_capacity_pages)),
        initial_cold=list(range(cfg.hot_capacity_pages, n_pages)),
        description="Concentrated hot working set with a sparse long tail.",
    )


def thrash_workload(seed: int = 11) -> WorkloadSpec:
    """The prompt's thrashing pattern: 16 dense pages plus 8 flapper pages
    that are accessed sparsely, shortly after they would be demoted."""
    n_pages = 48
    hot_cap = 24
    ticks = 140
    per_tick = 6

    # Deterministic round-robin over the dense core so every core page keeps
    # a fresh access and a high utility score; the flapper pages receive only
    # the scripted sparse accesses below, i.e. the exact pattern that makes a
    # naive controller oscillate.
    core_counter = count()

    def select(_rng: random.Random, _tick: int) -> int:
        return next(core_counter) % 16

    extra: list[Operation] = []
    seq_base = 10_000
    for index, page in enumerate(range(16, 24)):
        for k in range(3):
            tick = 8 + index * 3 + k * 24
            extra.append(
                Operation(
                    seq=seq_base + index * 10 + k,
                    arrival_tick=min(tick, ticks - 1),
                    client_id=(index + k) % 8,
                    page_id=page,
                    kind=AccessKind.READ,
                )
            )
    ops = _make_ops(
        name="thrash",
        ticks=ticks,
        ops_per_tick=per_tick,
        seed=seed,
        page_selector=select,
        write_probability=0.15,
        client_count=8,
        extra_ops=extra,
    )
    return WorkloadSpec(
        name="thrash",
        operations=ops,
        n_pages=n_pages,
        initial_hot=list(range(hot_cap)),
        initial_cold=list(range(hot_cap, n_pages)),
        description="Dense core plus sparsely-accessed flapper pages.",
    )


def maintenance_workload(config: Config | None = None, seed: int = 4242) -> WorkloadSpec:
    """Full hot tier: 80 high-value pages + 40 designated low-value drain
    pages.  A maintenance window must move all 40 drain pages to cold and
    keep them there despite sparse adversarial access."""
    cfg = config or Config()
    n_pages = 200
    hot_cap = cfg.hot_capacity_pages  # 120
    high_value = list(range(0, 80))
    drain = list(range(80, 120))
    tail = list(range(hot_cap, n_pages))
    window_start = 5
    window = cfg.maintenance_window_ticks
    horizon = window_start + window + 30
    per_tick = 12

    def select(rng: random.Random, _tick: int) -> int:
        draw = rng.random()
        if draw < 0.90:
            return int(rng.random() ** 2 * len(high_value))
        return hot_cap + int(rng.random() * len(tail))

    extra: list[Operation] = []
    seq_base = 20_000
    for index, page in enumerate(drain):
        tick_a = 12 + (index * 7) % 55
        extra.append(
            Operation(
                seq=seq_base + index * 2,
                arrival_tick=tick_a,
                client_id=index % 8,
                page_id=page,
                kind=AccessKind.READ,
            )
        )
        if index % 2 == 0:
            tick_b = min(window_start + window - 6, tick_a + 26 + (index % 5))
            extra.append(
                Operation(
                    seq=seq_base + index * 2 + 1,
                    arrival_tick=tick_b,
                    client_id=(index + 3) % 8,
                    page_id=page,
                    kind=AccessKind.READ,
                )
            )
    ops = _make_ops(
        name="maintenance",
        ticks=horizon,
        ops_per_tick=per_tick,
        seed=seed,
        page_selector=select,
        write_probability=0.2,
        client_count=8,
        extra_ops=extra,
    )
    return WorkloadSpec(
        name="maintenance",
        operations=ops,
        n_pages=n_pages,
        initial_hot=list(range(hot_cap)),
        initial_cold=tail,
        drain_set=drain,
        maintenance_tick=window_start,
        maintenance_window=window,
        client_count=8,
        description="40 low-value pages must drain within the maintenance window.",
    )


class Client:
    """A business process with cached page mappings.

    Reads through a stale mapping are transparently redirected by the
    controller and the client refreshes its cache.  Writes carrying a stale
    epoch are fenced; the client refreshes and retries exactly once, so a
    long-lived old process never writes through a retired mapping.
    """

    def __init__(self, client_id: int, controller):
        self.client_id = client_id
        self.controller = controller
        self.mappings: dict[int, object] = {}
        self.stale_write_retries = 0

    def read(self, op: Operation) -> AccessResult:
        mapping = self.mappings.get(op.page_id)
        result = self.controller.read(op.page_id, mapping=mapping, tick=op.arrival_tick)
        if result.mapping is not None:
            self.mappings[op.page_id] = result.mapping
        return result

    def write(self, op: Operation) -> AccessResult:
        mapping = self.mappings.get(op.page_id)
        try:
            result = self.controller.write(
                op.page_id, op.payload, mapping=mapping, tick=op.arrival_tick
            )
        except StaleMappingError:
            self.stale_write_retries += 1
            self.mappings[op.page_id] = self.controller.current_mapping(op.page_id)
            result = self.controller.write(
                op.page_id,
                op.payload,
                mapping=self.mappings[op.page_id],
                tick=op.arrival_tick,
            )
            result.latency += self.controller.config.metadata_check_latency
        if result.mapping is not None:
            self.mappings[op.page_id] = result.mapping
        return result

    def execute(self, op: Operation) -> AccessResult:
        if op.kind is AccessKind.READ:
            return self.read(op)
        return self.write(op)
