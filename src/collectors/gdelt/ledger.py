"""Crash-safe atomic JSON day-level checkpoint ledger for GDELT ingestion (ADR-00011 Stage 11g)."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Dict, Literal, Optional, Tuple

from pydantic import Field, model_validator

from collectors.contracts.base import DiodeModel, NonEmptyStr, UtcDatetime
from collectors.contracts.staging import atomic_write_bytes


GDELT_LEDGER_SCHEMA_VERSION: Literal["gdelt_ledger.v1"] = "gdelt_ledger.v1"
GdeltLedgerStatus = Literal["completed", "failed"]


def make_gdelt_ledger_key(event_day: date, *, stream_kind: str = "gdelt_events") -> str:
    """Build deterministic idempotency key `<stream_kind>:<YYYY-MM-DD>`."""
    kind = stream_kind.strip().lower()
    if not kind:
        raise ValueError("stream_kind must be a non-empty string")
    return f"{kind}:{event_day.isoformat()}"


class GdeltLedgerEntry(DiodeModel):
    """Per-day ingestion checkpoint record stored inside `GdeltIngestLedger`."""

    source_key: NonEmptyStr
    event_day: date
    status: GdeltLedgerStatus
    files_processed: int = Field(default=0, ge=0)
    events_written: int = Field(default=0, ge=0)
    updated_at_utc: UtcDatetime
    error: Optional[str] = None

    @model_validator(mode="after")
    def _validate_status_invariants(self) -> GdeltLedgerEntry:
        if self.status == "completed" and self.error is not None:
            raise ValueError("Completed GDELT ledger entry must not carry an error message")
        return self


class GdeltIngestLedger(DiodeModel):
    """Atomic JSON backfill state ledger (`gdelt_ledger.v1`, zero database drivers)."""

    schema_version: Literal["gdelt_ledger.v1"] = GDELT_LEDGER_SCHEMA_VERSION
    entries: Dict[str, GdeltLedgerEntry] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_entry_keys(self) -> GdeltIngestLedger:
        for key, entry in self.entries.items():
            if key != entry.source_key:
                raise ValueError(
                    f"Ledger dict key {key!r} does not match entry.source_key {entry.source_key!r}"
                )
        return self

    def is_completed(self, source_key: str) -> bool:
        """Return True iff `source_key` exists with status `'completed'`."""
        entry = self.entries.get(source_key)
        return entry is not None and entry.status == "completed"

    def with_entry(self, entry: GdeltLedgerEntry) -> GdeltIngestLedger:
        """Return a new `GdeltIngestLedger` with `entry` inserted or updated."""
        updated = dict(self.entries)
        updated[entry.source_key] = entry
        return GdeltIngestLedger(entries=updated)


def load_gdelt_ledger(path: Path | str) -> GdeltIngestLedger:
    """Load and validate a `GdeltIngestLedger` JSON file, or return an empty ledger if absent."""
    target = Path(path)
    if not target.exists():
        return GdeltIngestLedger()
    return GdeltIngestLedger.model_validate_json(target.read_text(encoding="utf-8"))


def save_gdelt_ledger(path: Path | str, ledger: GdeltIngestLedger) -> Tuple[str, int]:
    """Atomically write `ledger` to `path` via temp-file -> fsync -> replace."""
    return atomic_write_bytes(Path(path), ledger.to_canonical_bytes())


__all__ = [
    "GDELT_LEDGER_SCHEMA_VERSION",
    "GdeltIngestLedger",
    "GdeltLedgerEntry",
    "GdeltLedgerStatus",
    "load_gdelt_ledger",
    "make_gdelt_ledger_key",
    "save_gdelt_ledger",
]
