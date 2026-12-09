"""Deterministic discrete-time simulation harness.

The engine replays a :class:`WorkloadSpec` tick by tick.  Business operations
are executed through :class:`Client` (cached mappings + retry), and their
service cost comes from the config latency model.  A small worker pool turns
service costs into queueing-inclusive response times for P99 and throughput.

Migration control runs once per tick after the tick's operations, so policy
decisions observe the tick's accesses and placement changes take effect on the
next tick.  Crash points raise :class:`CrashInjected`; the engine then replays
the WAL through :func:`recover_system` and continues with a fresh controller
while clients keep their (now stale) mappings.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

from .budget import BandwidthBudget, MetadataAccountant
from .config import Config
from .controller import DemotionController
from .journal import Journal
from .model import Metrics, Tier
from .policy import SmartPolicy, UtilityTracker
from .protocol import CrashHook, CrashInjected, recover_system
from .registry import AuthorityRegistry
from .tiers import TierStore
from .workload import Client, WorkloadSpec, normal_workload


PolicyFactory = Callable[[Config], Any]


@dataclass
class SimulationResult:
    spec_name: str
    metrics: Metrics
    makespan: float
    throughput: float
    controller: DemotionController
    expected_final: dict[int, bytes]
    integrity_errors: list[str] = field(default_factory=list)
    crash_points_fired: list[str] = field(default_factory=list)
    recovery_outcomes: list[dict[str, int]] = field(default_factory=list)
    deadline_met: bool | None = None
    deadline_tick: int | None = None
    drain_set: list[int] = field(default_factory=list)
    baseline_throughput: float | None = None
    baseline_p99: float | None = None

    @property
    def p99(self) -> float:
        return self.metrics.p99()

    def summary(self) -> dict[str, Any]:
        return {
            "scenario": self.spec_name,
            "throughput_ops_per_tu": round(self.throughput, 4),
            "makespan": round(self.makespan, 2),
            "p50": round(self.metrics.p50(), 3),
            "p99": round(self.metrics.p99(), 3),
            "p999": round(self.metrics.p999(), 3),
            "operations": self.metrics.operations,
            "successful": self.metrics.successful,
            "failed": self.metrics.failed,
            "cold_fraction": round(
                self.metrics.cold_served
                / max(1, self.metrics.hot_served + self.metrics.cold_served),
                4,
            ),
            "stale_refreshes": self.metrics.stale_refreshes,
            "stale_write_rejections": self.metrics.stale_write_rejections,
            "demotions": self.metrics.demotions,
            "promotions": self.metrics.promotions,
            "thrash_cycles": self.metrics.thrash_cycles,
            "migrations_aborted": self.metrics.migrations_aborted,
            "crashes": self.metrics.crashes,
            "recoveries": self.metrics.recoveries,
            "crash_points_fired": self.crash_points_fired,
            "bytes_transferred": self.metrics.bytes_transferred,
            "peak_metadata_bytes": self.metrics.peak_metadata_bytes,
            "peak_tick_bandwidth": self.metrics.peak_tick_bandwidth,
            "deadline_met": self.deadline_met,
            "integrity_errors": self.integrity_errors,
            "invariant_violations": self.controller.invariant_violations(),
        }


class Simulation:
    def __init__(
        self,
        config: Config | None = None,
        spec: WorkloadSpec | None = None,
        *,
        policy_factory: PolicyFactory | None = None,
        crash_points: tuple[str, ...] | list[str] | None = None,
        settle_ticks: int = 200,
    ):
        self.config = config or Config()
        self.spec = spec or normal_workload(self.config)
        self.policy_factory = policy_factory
        self.crash_points = crash_points
        self.settle_ticks = settle_ticks

    def _make_policy(self, cfg: Config):
        if self.policy_factory is not None:
            return self.policy_factory(cfg)
        return SmartPolicy(cfg, UtilityTracker(cfg))

    def _build_controller(
        self,
        journal: Journal,
        hot: TierStore,
        cold: TierStore,
        bandwidth: BandwidthBudget,
        metrics: Metrics,
        hook: CrashHook,
        policy: Any,
        accountant: MetadataAccountant | None = None,
        registry: AuthorityRegistry | None = None,
    ) -> DemotionController:
        cfg = self.config
        accountant = accountant or MetadataAccountant(cfg)
        registry = registry or AuthorityRegistry(accountant)
        return DemotionController(
            cfg,
            journal=journal,
            registry=registry,
            hot=hot,
            cold=cold,
            bandwidth=bandwidth,
            accountant=accountant,
            metrics=metrics,
            policy=policy,
            crash_hook=hook,
        )

    def run(self) -> SimulationResult:
        cfg = self.config
        spec = self.spec
        journal = Journal()
        hot = TierStore(Tier.HOT)
        cold = TierStore(Tier.COLD)
        bandwidth = BandwidthBudget(cfg)
        metrics = Metrics()
        hook = CrashHook(self.crash_points)
        policy = self._make_policy(cfg)
        controller = self._build_controller(
            journal, hot, cold, bandwidth, metrics, hook, policy
        )

        initial_hot = set(spec.initial_hot)
        for page_id in range(spec.n_pages):
            tier = Tier.HOT if page_id in initial_hot else Tier.COLD
            controller.register_page(
                page_id, f"page-{page_id:05d}-initial".encode("ascii"), tier=tier
            )

        clients = {
            cid: Client(cid, controller) for cid in range(spec.client_count)
        }
        expected_final = {
            page_id: f"page-{page_id:05d}-initial".encode("ascii")
            for page_id in range(spec.n_pages)
        }

        maintenance = None
        if spec.maintenance_tick >= 0 and spec.drain_set:
            controller.open_maintenance(
                spec.maintenance_tick,
                list(spec.drain_set),
                spec.maintenance_window or cfg.maintenance_window_ticks,
            )
            maintenance = (
                True,
                spec.maintenance_tick,
                spec.maintenance_tick + (
                    spec.maintenance_window or cfg.maintenance_window_ticks
                ),
                set(spec.drain_set),
            )

        ops_by_tick: dict[int, list] = {}
        for op in spec.operations:
            ops_by_tick.setdefault(op.arrival_tick, []).append(op)

        worker_free = [0.0] * cfg.worker_count
        fired: list[str] = []
        recovery_outcomes: list[dict[str, int]] = []
        deadline_met: bool | None = None
        deadline_tick: int | None = None
        deadline_end = maintenance[2] if maintenance else None
        max_tick = spec.max_tick()

        for tick in range(max_tick + 1):
            for op in ops_by_tick.get(tick, []):
                client = clients[op.client_id % len(clients)]
                result = client.execute(op)
                metrics.operations += 1
                if result.ok:
                    metrics.successful += 1
                else:
                    metrics.failed += 1
                if op.kind.value == "write" and result.ok:
                    expected_final[op.page_id] = op.payload

                worker_index = min(
                    range(cfg.worker_count), key=lambda i: worker_free[i]
                )
                start = max(float(tick), worker_free[worker_index])
                finish = start + result.latency
                worker_free[worker_index] = finish
                metrics.record_latency(
                    response=finish - float(tick), service=result.latency
                )

            try:
                controller.tick(tick)
            except CrashInjected as crash:
                fired.append(crash.point)
                metrics.crashes += 1
                accountant = MetadataAccountant(cfg)
                registry = AuthorityRegistry(accountant)
                outcome = recover_system(cfg, journal, registry, hot, cold)
                for page_id in registry.all_pages():
                    accountant.charge_page()
                recovery_outcomes.append(
                    {
                        "committed_reconciled": len(outcome.committed_migrations),
                        "unresolved_aborted": len(outcome.unresolved_migrations),
                        "aborted_seen": len(outcome.aborted_migrations),
                    }
                )
                metrics.recoveries += 1
                metrics.peak_metadata_bytes = max(
                    metrics.peak_metadata_bytes, accountant.peak
                )
                controller = self._build_controller(
                    journal,
                    hot,
                    cold,
                    bandwidth,
                    metrics,
                    hook,
                    policy,
                    accountant=accountant,
                    registry=registry,
                )
                if maintenance is not None:
                    controller.restore_maintenance(*maintenance)
                for client in clients.values():
                    client.controller = controller

            if deadline_end is not None and tick == deadline_end:
                deadline_tick = tick
                deadline_met = controller.drain_complete()

        # Drain remaining migrations after the workload horizon.
        controller.run_until_settled(start_tick=max_tick + 1, max_ticks=self.settle_ticks)
        if deadline_met is None and maintenance is not None:
            deadline_met = controller.drain_complete()
            deadline_tick = deadline_end

        integrity_errors = self._verify_integrity(controller, expected_final)
        makespan = max(worker_free) if worker_free else 0.0
        throughput = metrics.operations / makespan if makespan > 0 else 0.0
        metrics.peak_metadata_bytes = max(
            metrics.peak_metadata_bytes, controller.accountant.peak
        )

        return SimulationResult(
            spec_name=spec.name,
            metrics=metrics,
            makespan=makespan,
            throughput=throughput,
            controller=controller,
            expected_final=expected_final,
            integrity_errors=integrity_errors,
            crash_points_fired=fired,
            recovery_outcomes=recovery_outcomes,
            deadline_met=deadline_met,
            deadline_tick=deadline_tick,
            drain_set=list(spec.drain_set),
        )

    @staticmethod
    def _verify_integrity(
        controller: DemotionController, expected_final: dict[int, bytes]
    ) -> list[str]:
        errors: list[str] = []
        for page_id, expected in expected_final.items():
            try:
                actual = controller.audit_data(page_id)
            except Exception as exc:  # pragma: no cover - defensive reporting
                errors.append(f"page {page_id}: audit failed after run: {exc}")
                continue
            if actual != expected:
                errors.append(
                    f"page {page_id}: final data mismatch "
                    f"(expected {len(expected)} bytes, got {None if actual is None else len(actual)})"
                )
        errors.extend(controller.invariant_violations())
        return errors
