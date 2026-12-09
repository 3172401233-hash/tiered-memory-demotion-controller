"""End-to-end acceptance validator and quantitative contract report.

Run with ``python3 run_validator.py`` or ``python3 -m
tiered_memory_demotion_controller``.  Every check is deterministic and the
process exits non-zero if any invariant or SLA bound is violated.
"""

from __future__ import annotations

import argparse
import json
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any

from .config import Config
from .model import (
    BudgetExceeded,
    Direction,
    FencedAccessError,
    StaleMappingError,
    Tier,
)
from .naive import CachedLocation, NaiveSystem, run_naive_workload
from .policy import LRUBaselinePolicy, UtilityTracker
from .protocol import CrashHook
from .controller import DemotionController
from .simulator import Simulation
from .workload import maintenance_workload, normal_workload, thrash_workload

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_REPORT = REPO_ROOT / "artifacts" / "validation-report.json"


class Report:
    def __init__(self) -> None:
        self.checks: list[tuple[bool, str, str]] = []
        self.sections: dict[str, Any] = {}
        self.started = time.time()

    def check(self, ok: bool, name: str, detail: str = "") -> None:
        self.checks.append((bool(ok), name, detail))
        mark = "PASS" if ok else "FAIL"
        print(f"[{mark}] {name}" + (f" -- {detail}" if detail else ""))

    def section(self, name: str, payload: Any) -> None:
        self.sections[name] = payload

    @property
    def passed(self) -> int:
        return sum(1 for ok, _n, _d in self.checks if ok)

    def exit_code(self) -> int:
        return 0 if all(ok for ok, _n, _d in self.checks) else 1

    def render(self) -> str:
        lines = ["", "=" * 78]
        for ok, name, detail in self.checks:
            lines.append(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")
        lines.append("=" * 78)
        lines.append(
            f"{self.passed}/{len(self.checks)} checks passed "
            f"in {time.time() - self.started:.2f}s"
        )
        return "\n".join(lines)

    def to_json(self) -> dict[str, Any]:
        return {
            "ok": self.exit_code() == 0,
            "passed": self.passed,
            "total": len(self.checks),
            "elapsed_seconds": round(time.time() - self.started, 3),
            "checks": [
                {"ok": ok, "name": name, "detail": detail}
                for ok, name, detail in self.checks
            ],
            "sections": self.sections,
        }


def _run_sla(report: Report, cfg: Config) -> None:
    print("\n## SLA benchmark: smart controller vs conventional LRU baseline")
    spec = normal_workload(cfg)
    smart = Simulation(cfg, spec).run()
    baseline = Simulation(
        cfg,
        spec,
        policy_factory=lambda c: LRUBaselinePolicy(c, UtilityTracker(c)),
    ).run()

    throughput_ratio = smart.throughput / baseline.throughput
    p99_ratio = smart.p99 / baseline.p99 if baseline.p99 > 0 else 1.0
    report.section(
        "sla",
        {
            "smart": smart.summary(),
            "lru_baseline": baseline.summary(),
            "throughput_ratio": round(throughput_ratio, 4),
            "p99_ratio": round(p99_ratio, 4),
            "thresholds": {
                "throughput_min_ratio": cfg.sla_throughput_ratio,
                "p99_max_ratio": cfg.sla_p99_ratio,
            },
        },
    )
    report.check(
        not smart.integrity_errors,
        "sla/smart-data-integrity",
        f"{smart.metrics.successful}/{smart.metrics.operations} ops ok; "
        f"{len(smart.integrity_errors)} integrity errors",
    )
    report.check(
        smart.metrics.failed == 0,
        "sla/no-failed-operations",
        f"failed={smart.metrics.failed}",
    )
    report.check(
        throughput_ratio >= cfg.sla_throughput_ratio,
        "sla/throughput>=85%-of-baseline",
        f"smart={smart.throughput:.3f} baseline={baseline.throughput:.3f} "
        f"ratio={throughput_ratio:.3f} (floor {cfg.sla_throughput_ratio})",
    )
    report.check(
        p99_ratio <= cfg.sla_p99_ratio,
        "sla/p99<=115%-of-baseline",
        f"smart_p99={smart.p99:.3f} baseline_p99={baseline.p99:.3f} "
        f"ratio={p99_ratio:.3f} (ceiling {cfg.sla_p99_ratio})",
    )


def _run_maintenance(report: Report, cfg: Config) -> SimulationResult:
    print("\n## Maintenance window drain (40 low-value pages, flapping reads)")
    spec = maintenance_workload(cfg)
    result = Simulation(cfg, spec).run()
    report.section("maintenance", result.summary())
    drain_ok = all(
        result.controller.registry.get(p).tier is Tier.COLD
        for p in spec.drain_set
    )
    report.check(result.deadline_met is True, "maintenance/deadline",
                f"deadline tick={result.deadline_tick} met={result.deadline_met}")
    report.check(drain_ok, "maintenance/all-drain-pages-cold",
                f"drain_set={len(spec.drain_set)}")
    report.check(result.metrics.demotions == len(spec.drain_set),
                 "maintenance/demoted-exactly-once",
                 f"demotions={result.metrics.demotions} expected={len(spec.drain_set)}")
    report.check(result.metrics.promotions == 0,
                 "maintenance/no-promote-back",
                 f"promotions={result.metrics.promotions} thrash_cycles={result.metrics.thrash_cycles}")
    report.check(not result.integrity_errors, "maintenance/data-integrity",
                 "; ".join(result.integrity_errors[:3]) or "all pages match last committed write")
    report.check(result.metrics.peak_tick_bandwidth <= cfg.bandwidth_bytes_per_tick,
                 "budget/bandwidth-per-tick",
                 f"peak={result.metrics.peak_tick_bandwidth} cap={cfg.bandwidth_bytes_per_tick}")
    report.check(result.metrics.bytes_transferred == len(spec.drain_set) * cfg.page_bytes,
                 "budget/bandwidth-accounting",
                 f"transferred={result.metrics.bytes_transferred} "
                 f"expected={len(spec.drain_set) * cfg.page_bytes}")
    report.check(result.metrics.peak_metadata_bytes <= cfg.metadata_budget_bytes,
                 "budget/metadata-memory",
                 f"peak={result.metrics.peak_metadata_bytes} budget={cfg.metadata_budget_bytes}")
    return result


def _run_thrash_contrast(report: Report) -> None:
    print("\n## Thrashing contrast: smart policy vs naive immediate promote")
    spec = thrash_workload()
    cfg = Config(hot_capacity_pages=24)
    smart = Simulation(cfg, spec).run()
    naive = run_naive_workload(spec, hot_capacity=24)
    report.section(
        "thrash_contrast",
        {
            "smart": smart.summary(),
            "naive": {
                "demotions": naive.demotions,
                "promotions": naive.promotions,
                "thrash_cycles": naive.thrash_cycles,
                "stale_reads": naive.stale_reads,
                "dual_authority_pages": naive.dual_authority_after_crash,
            },
        },
    )
    report.check(smart.metrics.thrash_cycles == 0 and smart.metrics.promotions == 0,
                 "thrash/smart-no-oscillation",
                 f"cycles={smart.metrics.thrash_cycles} promotions={smart.metrics.promotions} "
                 f"demotions={smart.metrics.demotions}")
    report.check(not smart.integrity_errors, "thrash/smart-integrity",
                 "; ".join(smart.integrity_errors[:3]) or "clean")
    report.check(naive.thrash_cycles >= 10, "thrash/naive-reproduces-jitter",
                 f"naive demote/promote cycles={naive.thrash_cycles}")
    report.check(len(naive.dual_authority_after_crash) > 0,
                 "recovery/naive-dual-authority-reproduced",
                 f"dual-authority pages={naive.dual_authority_after_crash[:8]}")

    # Explicit stale-read reproduction on the naive design.
    system = NaiveSystem(hot_capacity=4)
    system.put_initial(0, b"committed-v0", Tier.HOT)
    stale_location = CachedLocation(0, Tier.HOT)
    system.demote(0, 0)
    system.write(0, b"committed-v1", 1)
    old_view = system.read_cached(stale_location)
    report.check(old_view == b"committed-v0", "stale/naive-old-read-reproduced",
                 f"legacy mapping reads {old_view!r} after newer commit")

    dual_system = NaiveSystem(hot_capacity=4)
    dual_system.put_initial(1, b"dual-page", Tier.HOT)
    dual_system.demote(1, 0)   # cold copy + stale hot frame
    dual_system.promote(1, 1)  # immediate promote keeps the cold copy
    dual_pages = dual_system.crash_recover()
    report.check(dual_pages == [1], "recovery/naive-dual-authority-explicit",
                 f"naive recovery treats page {dual_pages} as authoritative in both tiers")


def _run_crash_matrix(report: Report, cfg: Config, mspec) -> None:
    print("\n## Crash matrix: inject a crash at every protocol point")
    matrix: dict[str, Any] = {}
    for point in CrashHook.ALL_POINTS:
        result = Simulation(cfg, mspec, crash_points=[point]).run()
        matrix[point] = result.summary()
        ok = (
            result.crash_points_fired == [point]
            and not result.integrity_errors
            and result.deadline_met is True
            and result.metrics.failed == 0
            and not result.controller.invariant_violations()
        )
        report.check(
            ok,
            f"crash/{point}",
            f"fired={result.crash_points_fired} integrity_errors="
            f"{len(result.integrity_errors)} deadline={result.deadline_met} "
            f"recoveries={result.metrics.recoveries}",
        )
    chaos = Simulation(cfg, mspec, crash_points=list(CrashHook.ALL_POINTS)).run()
    matrix["all_points_chaos"] = chaos.summary()
    report.section("crash_matrix", matrix)
    report.check(
        set(chaos.crash_points_fired) == set(CrashHook.ALL_POINTS),
        "crash/all-points-in-one-run",
        f"fired={chaos.crash_points_fired}",
    )
    report.check(not chaos.integrity_errors, "crash/chaos-integrity",
                 "; ".join(chaos.integrity_errors[:3]) or "all committed data intact")
    report.check(chaos.deadline_met is True, "crash/chaos-deadline",
                 f"deadline_met={chaos.deadline_met}")
    report.check(chaos.metrics.recoveries == len(CrashHook.ALL_POINTS),
                 "crash/chaos-recovery-count",
                 f"recoveries={chaos.metrics.recoveries}")
    report.check(not chaos.controller.invariant_violations(),
                 "crash/chaos-single-authority",
                 "; ".join(chaos.controller.invariant_violations()) or "one authority per page")


def _run_protocol_smoke(report: Report) -> None:
    print("\n## Stale mappings, fencing and metadata cap (direct protocol)")
    cfg = Config()
    controller = DemotionController(cfg)
    controller.register_page(0, b"initial-page-data", Tier.HOT)
    old_mapping = controller.current_mapping(0)
    manager = controller.migrations
    manager.start(0, Direction.DEMOTE, 0)
    manager.advance(0)

    read_result = controller.read(0, mapping=old_mapping, tick=1)
    report.check(
        read_result.ok and read_result.refreshed and read_result.tier_served is Tier.COLD
        and read_result.data == b"initial-page-data" and read_result.mapping is not None
        and read_result.mapping.epoch == old_mapping.epoch + 1,
        "mapping/stale-read-redirected-to-new-authority",
        f"served={read_result.tier_served.value} refreshed={read_result.refreshed} "
        f"version={read_result.version}",
    )

    rejected = False
    try:
        controller.write(0, b"through-stale-mapping", mapping=old_mapping, tick=1)
    except StaleMappingError:
        rejected = True
    report.check(rejected and controller.metrics.stale_write_rejections == 1,
                 "mapping/stale-write-fenced", "old-epoch write rejected before commit")

    fresh = controller.current_mapping(0)
    write_result = controller.write(0, b"new-committed-data", mapping=fresh, tick=2)
    follow = controller.read(0, mapping=fresh, tick=3)
    report.check(
        write_result.version == 1 and follow.data == b"new-committed-data"
        and follow.version == 1,
        "write/committed-update-visible",
        f"version={write_result.version} data={follow.data!r}",
    )

    fenced = False
    try:
        controller.hot.read(0, token_epoch=old_mapping.epoch)
    except FencedAccessError:
        fenced = True
    report.check(fenced, "fence/retired-hot-replica-rejects-old-token",
                 "old mapping token cannot dereference invalidated hot copy")

    tight = Config(metadata_budget_bytes=2048)
    tight_controller = DemotionController(tight)
    cap_hit = False
    cap_detail = ""
    try:
        for page_id in range(200):
            tight_controller.register_page(page_id)
    except BudgetExceeded as exc:
        cap_hit = True
        cap_detail = str(exc)
    report.check(cap_hit, "budget/metadata-hard-cap-enforced", cap_detail[:120])


def run_validation(output_path: str | Path | None = None) -> int:
    report = Report()
    cfg = Config()
    _run_sla(report, cfg)
    maintenance_result = _run_maintenance(report, cfg)
    _run_thrash_contrast(report)
    _run_crash_matrix(report, cfg, maintenance_workload(cfg))
    _run_protocol_smoke(report)

    print(report.render())
    output = Path(output_path) if output_path else DEFAULT_REPORT
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report.to_json(), ensure_ascii=False, indent=2),
                      encoding="utf-8")
    print(f"\nJSON report written to {output}")
    return report.exit_code()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tiered memory demotion validator")
    parser.add_argument("--output", default=str(DEFAULT_REPORT),
                        help="path for the JSON validation report")
    args = parser.parse_args(argv)
    return run_validation(args.output)


if __name__ == "__main__":
    raise SystemExit(main())
