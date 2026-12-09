"""Durable append-only authority journal (write-ahead log).

The journal is the linearization and recovery source of truth for authority
changes.  Every migration phase boundary and every committed data write is
appended before the corresponding in-memory projection is updated, mirroring a
real WAL + fsync.  With ``path=None`` the journal is an in-memory simulation;
when a path is given records are also flushed as JSONL so a crashed controller
can reopen and replay them.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Iterator


class Journal:
    def __init__(self, path: str | Path | None = None):
        self.path = Path(path) if path is not None else None
        self._records: list[dict[str, Any]] = []
        self._seq = 0
        self._fh = None
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            if self.path.exists():
                for line in self.path.read_text(encoding="utf-8").splitlines():
                    line = line.strip()
                    if line:
                        rec = json.loads(line)
                        self._records.append(rec)
                        self._seq = max(self._seq, rec["seq"] + 1)
            self._fh = self.path.open("a", encoding="utf-8")

    def append(self, kind: str, **fields: Any) -> dict[str, Any]:
        record = {"seq": self._seq, "kind": kind, **fields}
        self._seq += 1
        self._records.append(record)
        if self._fh is not None:
            self._fh.write(json.dumps(record, sort_keys=True, default=_json_default))
            self._fh.write("\n")
            self._fh.flush()
            os.fsync(self._fh.fileno())
        return record

    def close(self) -> None:
        if self._fh is not None:
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._fh.close()
            self._fh = None

    def records(self) -> tuple[dict[str, Any], ...]:
        return tuple(self._records)

    def of_kind(self, kind: str) -> tuple[dict[str, Any], ...]:
        return tuple(r for r in self._records if r["kind"] == kind)

    def replay(self) -> Iterator[dict[str, Any]]:
        yield from self._records

    def __len__(self) -> int:
        return len(self._records)


def _json_default(value: Any) -> Any:
    if isinstance(value, bytes):
        return {"__bytes__": value.hex()}
    raise TypeError(f"journal cannot serialize {type(value)!r}")


def encode_payload(payload: bytes) -> str:
    return payload.hex()


def decode_payload(hexed: str | None) -> bytes:
    if not hexed:
        return b""
    return bytes.fromhex(hexed)
