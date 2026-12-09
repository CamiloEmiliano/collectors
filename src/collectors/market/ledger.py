"""Crash-safe atomic JSON backfill ledger (ADR-00006 Stage 6c, zero SQL engines)."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Dict, Literal, Optional, Tuple

from pydantic import Field, model_validator

from collectors.contracts.base import DiodeModel, NonEmptyStr, SHA256Hex, UtcDatetime
from collectors.contracts.market import BarInterval
from collectors.contracts.staging import atomic_write_bytes


MARKET_LEDGER_SCHEMA_VERSION: Literal["market_ledger.v1"] = "market_ledger.v1"
LedgerStatus = Literal["completed", "failed"]


def make_ledger_key(feed_venue: str, trading_date: date, bar_interval: BarInterval) -> str:
    """Build deterministic idempotency key `<feed_venue>:<YYYY-MM-DD>:<bar_interval>`."""
    venue_clean = feed_venue.strip().lower()
    if not venue_clean:
        raise ValueError("feed_venue must be a non-empty string")
    return f"{venue_clean}:{trading_date.isoformat()}:{bar_interval}"


class IngestLedgerEntry(DiodeModel):
    """Per-partition ingestion state entry stored inside `MarketIngestLedger`."""

    source_key: NonEmptyStr
    feed_venue: NonEmptyStr
    trading_date: date
    bar_interval: BarInterval
    status: LedgerStatus
    artifact_relative_path: Optional[str] = None
    artifact_sha256: Optional[SHA256Hex] = None
    row_count: int = Field(default=0, ge=0)
    updated_at_utc: UtcDatetime
    error: Optional[str] = None

    @model_validator(mode="after")
    def _validate_source_key_and_status(self) -> IngestLedgerEntry:
        expected_key = make_ledger_key(self.feed_venue, self.trading_date, self.bar_interval)
        if self.source_key != expected_key:
            raise ValueError(
                f"source_key {self.source_key!r} must match canonical key {expected_key!r}"
            )
        if self.status == "completed" and self.error is not None:
            raise ValueError("Completed ledger entry must not carry an error message")
        return self


class MarketIngestLedger(DiodeModel):
    """Atomic JSON backfill state ledger (`market_ledger.v1`, zero SQLite/database drivers)."""

    schema_version: Literal["market_ledger.v1"] = MARKET_LEDGER_SCHEMA_VERSION
    entries: Dict[str, IngestLedgerEntry] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_entry_keys(self) -> MarketIngestLedger:
        for key, entry in self.entries.items():
            if key != entry.source_key:
                raise ValueError(f"Ledger dict key {key!r} does not match entry.source_key {entry.source_key!r}")
        return self

    def is_completed(self, source_key: str) -> bool:
        """Return True iff `source_key` exists with status `'completed'`."""
        entry = self.entries.get(source_key)
        return entry is not None and entry.status == "completed"

    def with_entry(self, entry: IngestLedgerEntry) -> MarketIngestLedger:
        """Return a new `MarketIngestLedger` with `entry` inserted or updated."""
        updated = dict(self.entries)
        updated[entry.source_key] = entry
        return MarketIngestLedger(entries=updated)


def load_market_ledger(path: Path | str) -> MarketIngestLedger:
    """Load and validate a `MarketIngestLedger` JSON file, or return empty if absent."""
    target = Path(path)
    if not target.exists():
        return MarketIngestLedger()
    raw_text = target.read_text(encoding="utf-8")
    return MarketIngestLedger.model_validate_json(raw_text)


def save_market_ledger(path: Path | str, ledger: MarketIngestLedger) -> Tuple[str, int]:
    """Atomically write `ledger` to `path` via write-temp -> fsync -> replace."""
    target = Path(path)
    return atomic_write_bytes(target, ledger.to_canonical_bytes())


__all__ = [
    "IngestLedgerEntry",
    "LedgerStatus",
    "MARKET_LEDGER_SCHEMA_VERSION",
    "MarketIngestLedger",
    "load_market_ledger",
    "make_ledger_key",
    "save_market_ledger",
]
