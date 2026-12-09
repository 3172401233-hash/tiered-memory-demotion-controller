"""Single-authority metadata registry with epoch fencing and WAL replay.

The registry is the only component that decides *where a page is
authoritative*.  Its in-memory projection is rebuilt from the durable journal
after a restart, so an interruption can never leave two competing authority
records: the commit record is the unique linearization point for a transfer.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .journal import decode_payload
from .model import Mapping, StaleMappingError, Tier


@dataclass
class Authority:
    page_id: int
    tier: Tier
    epoch: int
    version: int
    digest: str
    active_migration: int | None = None
    barrier: bool = False
    last_access_tick: int = -1
    last_write_tick: int = -1


@dataclass
class ReplayOutcome:
    pages: int = 0
    committed_migrations: list[dict[str, Any]] = field(default_factory=list)
    unresolved_migrations: list[dict[str, Any]] = field(default_factory=list)
    aborted_migrations: list[dict[str, Any]] = field(default_factory=list)
    write_records: int = 0

    @property
    def needs_reconciliation(self) -> bool:
        return bool(self.committed_migrations or self.unresolved_migrations)


class AuthorityRegistry:
    def __init__(self, accountant: Any | None = None):
        self._auth: dict[int, Authority] = {}
        self._accountant = accountant
        self._migration_intents: dict[int, dict[str, Any]] = {}

    # ---- basic access ---------------------------------------------------
    def register(
        self,
        page_id: int,
        tier: Tier = Tier.HOT,
        epoch: int = 0,
        version: int = 0,
        digest: str = "",
        charge: bool = True,
    ) -> Authority:
        if page_id in self._auth:
            return self._auth[page_id]
        auth = Authority(
            page_id=page_id, tier=tier, epoch=epoch, version=version, digest=digest
        )
        self._auth[page_id] = auth
        if charge and self._accountant is not None:
            self._accountant.charge_page()
        return auth

    def get(self, page_id: int) -> Authority:
        if page_id not in self._auth:
            raise KeyError(f"unknown page {page_id}")
        return self._auth[page_id]

    def has(self, page_id: int) -> bool:
        return page_id in self._auth

    def all_pages(self) -> tuple[int, ...]:
        return tuple(sorted(self._auth))

    def authorities_on(self, tier: Tier) -> tuple[int, ...]:
        return tuple(pid for pid, a in self._auth.items() if a.tier is tier)

    def hot_count(self) -> int:
        return sum(1 for a in self._auth.values() if a.tier is Tier.HOT)

    def cold_count(self) -> int:
        return sum(1 for a in self._auth.values() if a.tier is Tier.COLD)

    def current_mapping(self, page_id: int) -> Mapping:
        auth = self.get(page_id)
        return Mapping(page_id=page_id, epoch=auth.epoch, tier=auth.tier)

    def validate_mapping(self, mapping: Mapping | None, page_id: int) -> Authority:
        """Validate a client mapping; raise :class:`StaleMappingError` if old."""
        auth = self.get(page_id)
        if mapping is None:
            return auth
        if mapping.page_id != page_id:
            raise StaleMappingError(page_id, mapping.epoch, auth.epoch)
        if mapping.epoch != auth.epoch or mapping.tier is not auth.tier:
            raise StaleMappingError(page_id, mapping.epoch, auth.epoch)
        return auth

    def is_current(self, mapping: Mapping | None, page_id: int) -> bool:
        if mapping is None:
            return True
        auth = self._auth.get(page_id)
        return (
            auth is not None
            and mapping.epoch == auth.epoch
            and mapping.tier is auth.tier
        )

    # ---- state transitions (called by the protocol/controller) ----------
    def apply_write(self, page_id: int, version: int, digest: str, tick: int) -> None:
        auth = self.get(page_id)
        if version >= auth.version:
            auth.version = version
            auth.digest = digest
        auth.last_write_tick = tick

    def note_access(self, page_id: int, tick: int) -> None:
        self.get(page_id).last_access_tick = tick

    def begin_migration(self, record: dict[str, Any]) -> None:
        mid = record["mid"]
        page_id = record["page"]
        auth = self.get(page_id)
        auth.active_migration = mid
        auth.barrier = False
        self._migration_intents[mid] = dict(record)
        if self._accountant is not None:
            self._accountant.charge_migration()

    def set_barrier(self, page_id: int, barrier: bool) -> None:
        self.get(page_id).barrier = barrier

    def commit_migration(
        self,
        mid: int,
        page_id: int,
        tier_new: Tier,
        epoch_new: int,
        version: int,
        digest: str,
    ) -> None:
        auth = self.get(page_id)
        auth.tier = tier_new
        auth.epoch = epoch_new
        auth.version = version
        auth.digest = digest
        auth.active_migration = None
        auth.barrier = False
        self._migration_intents.pop(mid, None)
        if self._accountant is not None:
            self._accountant.release_migration()

    def abort_migration(self, mid: int, page_id: int) -> None:
        auth = self.get(page_id)
        if auth.active_migration == mid:
            auth.active_migration = None
            auth.barrier = False
        self._migration_intents.pop(mid, None)
        if self._accountant is not None:
            self._accountant.release_migration()

    def active_migration_for(self, page_id: int) -> int | None:
        return self.get(page_id).active_migration

    # ---- recovery: rebuild projection from the durable journal ---------
    def replay(self, journal_records: tuple[dict[str, Any], ...]) -> ReplayOutcome:
        self._auth.clear()
        self._migration_intents.clear()
        outcome = ReplayOutcome()
        begins: dict[int, dict[str, Any]] = {}
        copies: dict[int, dict[str, Any]] = {}
        commits: dict[int, dict[str, Any]] = {}
        aborts: dict[int, dict[str, Any]] = {}

        for rec in journal_records:
            kind = rec["kind"]
            if kind == "page_registered":
                self.register(
                    rec["page"],
                    Tier(rec["tier"]),
                    rec.get("epoch", 0),
                    rec.get("version", 0),
                    rec.get("digest", ""),
                    charge=False,
                )
                outcome.pages += 1
            elif kind == "write_committed":
                outcome.write_records += 1
                if self.has(rec["page"]):
                    self.apply_write(
                        rec["page"], rec["version"], rec["digest"], tick=-1
                    )
            elif kind == "migration_begin":
                begins[rec["mid"]] = rec
                if self.has(rec["page"]):
                    self.get(rec["page"]).active_migration = rec["mid"]
            elif kind == "migration_copy":
                copies[rec["mid"]] = rec
            elif kind == "migration_commit":
                commits[rec["mid"]] = rec
                if self.has(rec["page"]):
                    auth = self.get(rec["page"])
                    auth.tier = Tier(rec["tier_new"])
                    auth.epoch = rec["epoch_new"]
                    auth.version = rec["version"]
                    auth.digest = rec["digest"]
                    auth.active_migration = None
                    auth.barrier = False
            elif kind in ("migration_abort", "recovery_abort"):
                aborts[rec["mid"]] = rec
                if self.has(rec["page"]):
                    auth = self.get(rec["page"])
                    if auth.active_migration == rec["mid"]:
                        auth.active_migration = None
                        auth.barrier = False

        for mid, begin in begins.items():
            if mid in commits:
                outcome.committed_migrations.append(commits[mid])
            elif mid in aborts:
                outcome.aborted_migrations.append(aborts[mid])
            else:
                outcome.unresolved_migrations.append(begin)
        return outcome

    def latest_payload_for(self, page_id: int, journal_records: tuple[dict[str, Any], ...]) -> bytes:
        """Reconstruct the latest committed payload for a page from the WAL."""
        payload = b""
        for rec in journal_records:
            if rec.get("page") != page_id:
                continue
            if rec["kind"] == "page_registered":
                payload = decode_payload(rec.get("payload_hex"))
            elif rec["kind"] == "write_committed":
                payload = decode_payload(rec.get("payload_hex"))
        return payload
