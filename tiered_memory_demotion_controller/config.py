"""Fixed configuration and resource budgets for the tiered-memory controller.

Every numeric contract from the task lives here so that the validator and the
test suite can audit the exact limits the implementation is held to.  The
defaults are sized for the deterministic simulator: they are small enough to
run thousands of scenarios in seconds but leave deliberate margins for crash
retries and for the maintenance-window deadline.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    # ---- Page / tier topology -------------------------------------------
    page_bytes: int = 4096
    hot_capacity_pages: int = 120
    cold_capacity_pages: int = 100_000

    # ---- Simulated service-time model (abstract time units) --------------
    # The low-speed tier is modelled as ~8x slower than the hot tier.
    hot_read_latency: float = 1.0
    hot_write_latency: float = 1.2
    cold_read_latency: float = 8.0
    cold_write_latency: float = 9.0
    metadata_check_latency: float = 0.05
    mapping_refresh_latency: float = 0.15
    journal_append_latency: float = 0.02
    commit_fsync_latency: float = 0.50
    barrier_wait_latency: float = 0.50

    # ---- Migration bandwidth budget (bytes) ------------------------------
    # A page is 4 KiB; the per-tick rate cap allows two full pages per tick.
    bandwidth_bytes_per_tick: int = 2 * 4096
    migration_chunk_bytes: int = 1024
    # Optional total quota for one maintenance window (0 = unlimited).
    window_bandwidth_bytes: int = 0

    # ---- Metadata memory budget (bytes, hard cap) -----------------------
    metadata_budget_bytes: int = 512 * 1024
    authority_record_bytes: int = 96
    utility_state_bytes: int = 128
    migration_state_bytes: int = 256

    # ---- Anti-thrashing policy ------------------------------------------
    high_watermark: float = 0.92       # start reclamation at 92% occupancy
    low_watermark: float = 0.78        # reclaim down to 78% (hysteresis)
    demote_score_threshold: float = 0.16
    promote_score_threshold: float = 0.55
    score_decay_per_tick: float = 0.965
    read_score_weight: float = 1.0
    write_score_weight: float = 2.5
    dwell_ticks_before_demote: int = 6
    observation_ticks: int = 12  # never-demote pages with no observed history
    redemote_cooldown_ticks: int = 12  # after a promotion, no quick re-demote
    cold_dwell_ticks: int = 8          # min time a page stays cold
    sustain_window_ticks: int = 12
    sustain_access_count: int = 3      # >=3 accesses in window to promote
    max_pages_per_tick: int = 4
    max_concurrent_migrations: int = 8
    thrash_cycle_window_ticks: int = 120
    cooldown_growth_factor: float = 2.0
    max_demote_cooldown_ticks: int = 64

    # ---- Maintenance window ---------------------------------------------
    maintenance_window_ticks: int = 80
    maintenance_hot_target_ratio: float = 0.70

    # ---- Performance contracts ------------------------------------------
    sla_throughput_ratio: float = 0.85   # proposed / baseline >= 0.85
    sla_p99_ratio: float = 1.15          # proposed_p99 / baseline_p99 <= 1.15
    worker_count: int = 32

    # ---- Benchmark workload ---------------------------------------------
    benchmark_pages: int = 240
    benchmark_ticks: int = 240
    benchmark_ops_per_tick: int = 10
    benchmark_seed: int = 76305

    def page_transfer_cost(self) -> int:
        return self.page_bytes

    def latency_for(self, tier: str, is_write: bool) -> float:
        if tier == "hot":
            return self.hot_write_latency if is_write else self.hot_read_latency
        return self.cold_write_latency if is_write else self.cold_read_latency

    def maintenance_hot_capacity(self) -> int:
        return int(self.hot_capacity_pages * self.maintenance_hot_target_ratio)
