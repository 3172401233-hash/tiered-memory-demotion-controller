"""Fixed resource budgets: metadata memory and migration bandwidth."""

from __future__ import annotations

from .config import Config
from .model import BudgetExceeded


class MetadataAccountant:
    """Bounded accounting for controller metadata memory.

    Every long-lived metadata structure (one authority record + one utility
    state per page, plus at most ``max_concurrent_migrations`` migration
    states) is charged a fixed estimated size.  The hard budget is enforced
    on every charge so a runaway table cannot silently grow past it.
    """

    def __init__(self, config: Config):
        self.config = config
        self.budget_bytes = config.metadata_budget_bytes
        self._used = 0
        self.peak = 0
        self._charges: dict[str, int] = {}

    @property
    def used_bytes(self) -> int:
        return self._used

    def charge(self, kind: str, bytes_: int, count: int = 1) -> None:
        cost = bytes_ * count
        if self._used + cost > self.budget_bytes:
            raise BudgetExceeded(
                f"metadata budget exhausted: {self._used} + {cost} > "
                f"{self.budget_bytes} (kind={kind}, count={count})"
            )
        self._used += cost
        self.peak = max(self.peak, self._used)
        self._charges[kind] = self._charges.get(kind, 0) + count

    def release(self, kind: str, bytes_: int, count: int = 1) -> None:
        cost = bytes_ * count
        self._used = max(0, self._used - cost)
        self._charges[kind] = max(0, self._charges.get(kind, 0) - count)

    def charge_page(self) -> None:
        self.charge("authority", self.config.authority_record_bytes)
        self.charge("utility", self.config.utility_state_bytes)

    def charge_migration(self) -> None:
        self.charge("migration", self.config.migration_state_bytes)

    def release_migration(self) -> None:
        self.release("migration", self.config.migration_state_bytes)

    def breakdown(self) -> dict[str, int]:
        return dict(self._charges)

    def within_budget(self) -> bool:
        return self._used <= self.budget_bytes


class BandwidthBudget:
    """Per-tick rate cap plus an optional per-maintenance-window quota."""

    def __init__(self, config: Config):
        self.config = config
        self.per_tick_cap = config.bandwidth_bytes_per_tick
        self.window_cap = config.window_bandwidth_bytes or 0
        self.tick_used = 0
        self.window_used = 0
        self.total_used = 0
        self.peak_tick_used = 0

    def begin_tick(self) -> None:
        self.tick_used = 0

    def open_window(self, quota_bytes: int | None = None) -> None:
        if quota_bytes is not None:
            self.window_cap = quota_bytes
        self.window_used = 0

    def can_charge(self, bytes_: int) -> bool:
        if self.tick_used + bytes_ > self.per_tick_cap:
            return False
        if self.window_cap and self.window_used + bytes_ > self.window_cap:
            return False
        return True

    def charge(self, bytes_: int) -> bool:
        """Charge ``bytes_``; return False (without charging) if a cap binds."""
        if not self.can_charge(bytes_):
            return False
        self.tick_used += bytes_
        self.window_used += bytes_
        self.total_used += bytes_
        self.peak_tick_used = max(self.peak_tick_used, self.tick_used)
        return True

    def remaining_tick(self) -> int:
        return max(0, self.per_tick_cap - self.tick_used)

    def remaining_window(self) -> int:
        if not self.window_cap:
            return 10**18
        return max(0, self.window_cap - self.window_used)
