"""Core domain types for the tiered-memory demotion controller."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Iterable


class Tier(str, Enum):
    HOT = "hot"
    COLD = "cold"

    @property
    def other(self) -> "Tier":
        return Tier.COLD if self is Tier.HOT else Tier.HOT


class Direction(str, Enum):
    DEMOTE = "hot_to_cold"   # hot -> low-speed tier
    PROMOTE = "cold_to_hot"  # low-speed -> hot tier

    @property
    def source(self) -> Tier:
        return Tier.HOT if self is Direction.DEMOTE else Tier.COLD

    @property
    def destination(self) -> Tier:
        return Tier.COLD if self is Direction.DEMOTE else Tier.HOT


class MigrationPhase(str, Enum):
    COPYING = "copying"
    SWITCHING = "switching"
    DONE = "done"
    ABORTED = "aborted"


class AccessKind(str, Enum):
    READ = "read"
    WRITE = "write"


class StaleMappingError(RuntimeError):
    """Raised when a client presents a mapping from an old authority epoch."""

    def __init__(self, page_id: int, presented_epoch: int, current_epoch: int):
        super().__init__(
            f"stale mapping for page {page_id}: epoch {presented_epoch} "
            f"!= current epoch {current_epoch}"
        )
        self.page_id = page_id
        self.presented_epoch = presented_epoch
        self.current_epoch = current_epoch


class FencedAccessError(RuntimeError):
    """Raised when a revoked replica is accessed with an old fencing token."""


class BudgetExceeded(RuntimeError):
    """Raised when a fixed metadata-memory budget would be exceeded."""


@dataclass(frozen=True)
class Mapping:
    """A client-cached page-table entry / handle.

    A mapping is a *fencing token*, not a trusted location: the controller
    validates ``epoch`` against the durable authority record on every use and
    redirects/refreshes when the page moved.
    """

    page_id: int
    epoch: int
    tier: Tier

    def to_dict(self) -> dict[str, Any]:
        return {"page_id": self.page_id, "epoch": self.epoch, "tier": self.tier.value}


@dataclass
class AccessResult:
    page_id: int
    kind: AccessKind
    ok: bool
    version: int = 0
    digest: str = ""
    data: bytes | None = None
    tier_served: Tier | None = None
    latency: float = 0.0
    refreshed: bool = False
    attempts: int = 1
    error: str | None = None
    mapping: Mapping | None = None


@dataclass
class Operation:
    """A single business request in a deterministic workload."""

    seq: int
    arrival_tick: int
    client_id: int
    page_id: int
    kind: AccessKind
    payload: bytes = b""


@dataclass
class LatencySample:
    seq: int
    arrival_tick: int
    latency: float
    service: float
    page_id: int
    tier_served: str
    refreshed: bool
    ok: bool


def percentile(samples: Iterable[float], q: float) -> float:
    """Nearest-rank percentile (q in [0, 1]); deterministic, no dependencies."""
    values = sorted(samples)
    if not values:
        return 0.0
    if len(values) == 1:
        return values[0]
    rank = q * (len(values) - 1)
    low = int(rank)
    high = min(low + 1, len(values) - 1)
    frac = rank - low
    return values[low] * (1.0 - frac) + values[high] * frac


@dataclass
class Metrics:
    operations: int = 0
    successful: int = 0
    failed: int = 0
    hot_served: int = 0
    cold_served: int = 0
    stale_refreshes: int = 0
    stale_write_rejections: int = 0
    fenced_raw_reads: int = 0
    migrations_started: int = 0
    migrations_completed: int = 0
    migrations_aborted: int = 0
    demotions: int = 0
    promotions: int = 0
    thrash_cycles: int = 0
    crashes: int = 0
    recoveries: int = 0
    bytes_transferred: int = 0
    peak_metadata_bytes: int = 0
    peak_tick_bandwidth: int = 0
    window_bandwidth_used: int = 0
    latency_samples: list[float] = field(default_factory=list)
    response_samples: list[float] = field(default_factory=list)
    hot_residency_series: list[int] = field(default_factory=list)
    check_events: list[str] = field(default_factory=list)

    def record_latency(self, response: float, service: float) -> None:
        self.latency_samples.append(service)
        self.response_samples.append(response)

    def p50(self) -> float:
        return percentile(self.response_samples, 0.50)

    def p99(self) -> float:
        return percentile(self.response_samples, 0.99)

    def p999(self) -> float:
        return percentile(self.response_samples, 0.999)

    def throughput(self, makespan: float) -> float:
        return self.operations / makespan if makespan > 0 else 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "operations": self.operations,
            "successful": self.successful,
            "failed": self.failed,
            "hot_served": self.hot_served,
            "cold_served": self.cold_served,
            "cold_fraction": (
                self.cold_served / max(1, self.hot_served + self.cold_served)
            ),
            "stale_refreshes": self.stale_refreshes,
            "stale_write_rejections": self.stale_write_rejections,
            "fenced_raw_reads": self.fenced_raw_reads,
            "migrations_started": self.migrations_started,
            "migrations_completed": self.migrations_completed,
            "migrations_aborted": self.migrations_aborted,
            "demotions": self.demotions,
            "promotions": self.promotions,
            "thrash_cycles": self.thrash_cycles,
            "crashes": self.crashes,
            "recoveries": self.recoveries,
            "bytes_transferred": self.bytes_transferred,
            "peak_metadata_bytes": self.peak_metadata_bytes,
            "peak_tick_bandwidth": self.peak_tick_bandwidth,
            "p50_response": self.p50(),
            "p99_response": self.p99(),
            "p999_response": self.p999(),
        }
