"""The two physical tiers.

``TierStore`` is a dumb byte store with two safety features used by the
protocol:

* every copy carries the authority epoch at which it was written/tagged;
* when a replica loses authority it is invalidated (data deleted) and a
  fencing watermark is installed.  A read presenting a token older than the
  fence is rejected with :class:`FencedAccessError`, modelling mapping
  revocation / TLB shootdown so a stale cached mapping can never dereference
  the retired replica.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from .model import FencedAccessError, Tier


def digest_payload(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()[:16]


@dataclass
class Copy:
    payload: bytes
    version: int
    digest: str
    epoch_tag: int


class TierStore:
    def __init__(self, tier: Tier):
        self.tier = tier
        self._copies: dict[int, Copy] = {}
        self.fence_epoch: dict[int, int] = {}
        self.read_ops = 0
        self.write_ops = 0
        self.bytes_read = 0
        self.bytes_written = 0
        self.fenced_rejects = 0

    # ---- mutations ------------------------------------------------------
    def put(self, page_id: int, payload: bytes, version: int, epoch_tag: int) -> None:
        self._copies[page_id] = Copy(
            payload=bytes(payload),
            version=version,
            digest=digest_payload(payload),
            epoch_tag=epoch_tag,
        )
        self.write_ops += 1
        self.bytes_written += len(payload)

    def tag_epoch(self, page_id: int, epoch: int) -> None:
        copy = self._copies.get(page_id)
        if copy is not None:
            copy.epoch_tag = epoch

    def invalidate(self, page_id: int, fence_epoch: int) -> None:
        """Retire a replica: drop its bytes and fence old tokens."""
        self._copies.pop(page_id, None)
        self.fence_epoch[page_id] = max(self.fence_epoch.get(page_id, 0), fence_epoch)

    # ---- reads ----------------------------------------------------------
    def get_copy(self, page_id: int) -> Copy | None:
        return self._copies.get(page_id)

    def has(self, page_id: int) -> bool:
        return page_id in self._copies

    def read(self, page_id: int, token_epoch: int | None = None) -> Copy:
        if token_epoch is not None:
            fence = self.fence_epoch.get(page_id, 0)
            if token_epoch < fence:
                self.fenced_rejects += 1
                raise FencedAccessError(
                    f"{self.tier.value} tier page {page_id} fenced at epoch "
                    f"{fence}; presented epoch {token_epoch}"
                )
        copy = self._copies.get(page_id)
        if copy is None:
            raise KeyError(f"page {page_id} not present on {self.tier.value} tier")
        self.read_ops += 1
        self.bytes_read += len(copy.payload)
        return copy

    def raw_read(self, page_id: int) -> Copy | None:
        """Bypass fencing (used by the naive/legacy contrast harness only)."""
        return self._copies.get(page_id)

    def resident_pages(self) -> set[int]:
        return set(self._copies.keys())

    def resident_count(self) -> int:
        return len(self._copies)
