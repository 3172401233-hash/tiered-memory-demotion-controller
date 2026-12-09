# tiered-memory-demotion-controller

Crash-safe, anti-thrashing controller for a hot/fast tier and a low-speed
(cold) tier. It guarantees exactly one authoritative location per page, no
lost committed writes, no stale reads through old mappings, and drains
low-value pages inside a maintenance window while holding the throughput /
P99 / bandwidth / metadata-memory contracts.

## Why this exists

The naive demotion loop described in the task fails in three ways:

- **Thrashing** — a page demoted under hot-tier pressure is accessed again and
  immediately promoted back, repeating forever.
- **Stale reads** — long-lived processes keep pre-migration mappings and
  dereference retired copies containing old data.
- **Dual authority after interruption** — a crash between copy, commit and
  cleanup leaves authoritative-looking copies in both tiers.

This repository implements the controller plus a deterministic simulator,
adversarial workloads, a crash matrix and a quantitative acceptance validator.
Design rationale and the requirement traceability matrix are in
[`docs/DESIGN.md`](docs/DESIGN.md).

## Guarantees

- One authority per page via a single registry projection rebuilt from a
  durable WAL; `migration_commit` is the atomic linearization point with a
  monotonic epoch.
- Committed writes are persisted to the authoritative tier and journaled
  before acknowledgment; recovery replays and reconciles both tiers.
- Stale mappings are validated by epoch: reads redirect to the current
  authority and refresh; stale writes are fenced and retried; retired replicas
  are deleted and fenced against old tokens.
- Anti-thrash scheduling uses EWMA utility, hysteresis watermarks, dwell /
  observation windows, sustained-access promotion confirmation and adaptive
  cooldown.
- Fixed budgets are enforced: per-tick migration bandwidth (plus optional
  window quota) and a hard metadata-memory cap.
- Measured contracts on the deterministic benchmark: throughput ratio
  1.000 vs the LRU baseline (floor 0.85), P99 ratio 1.006 (ceiling 1.15),
  40/40 low-value pages drained by the maintenance deadline, all six crash
  points and randomized chaos runs clean.

## Run

```bash
# Full check pipeline: compile + 32 unittest tests + 34 acceptance checks
./run_checks.sh

# End-to-end validator with JSON report
python3 run_validator.py --output artifacts/validation-report.json

# Unit / invariant / crash / SLA test suite (stdlib unittest, pytest-compatible)
python3 -m unittest discover -s tests -v

# CLI entry point
python3 -m tiered_memory_demotion_controller
```

Python 3.10+ standard library only; no third-party dependencies.

## Layout

- `tiered_memory_demotion_controller/` — config, WAL journal, budgets, tier
  stores, authority registry, migration state machine + recovery, policies,
  controller data plane, workloads, naive contrast system, simulator and
  benchmark/validator.
- `tests/` — protocol/recovery, stale mappings, anti-thrash, maintenance and
  budgets, SLA contracts, randomized chaos, CLI.
- `run_validator.py` — standalone acceptance entry point.
- `run_checks.sh` — one-command verification.
- `docs/DESIGN.md` — architecture, failure-mode mapping, budget derivation and
  measured results.
