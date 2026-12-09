"""Unit tests for crash-safe atomic JSON market backfill ledger (ADR-00006 Stage 6c)."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

from pydantic import ValidationError
import pytest

from collectors.market.ledger import (
    MARKET_LEDGER_SCHEMA_VERSION,
    IngestLedgerEntry,
    MarketIngestLedger,
    load_market_ledger,
    make_ledger_key,
    save_market_ledger,
)


def test_market_ledger_missing_save_reload_and_idempotency(tmp_path: Path) -> None:
    ledger_path = tmp_path / "state" / "iex_ingest_ledger.json"
    empty = load_market_ledger(ledger_path)
    assert empty.schema_version == MARKET_LEDGER_SCHEMA_VERSION
    assert empty.entries == {}

    key = make_ledger_key("IEX_TOPS", date(2026, 1, 15), "1m")
    assert key == "iex_tops:2026-01-15:1m"
    assert empty.is_completed(key) is False

    entry = IngestLedgerEntry(
        source_key=key,
        feed_venue="iex_tops",
        trading_date=date(2026, 1, 15),
        bar_interval="1m",
        status="completed",
        artifact_relative_path="bars_1m/batch01_iex_tops.parquet",
        artifact_sha256="a" * 64,
        row_count=128,
        updated_at_utc=datetime(2026, 1, 15, 22, 10, tzinfo=timezone.utc),
    )
    updated = empty.with_entry(entry)
    assert updated.is_completed(key) is True
    assert empty.is_completed(key) is False  # immutable

    digest, size = save_market_ledger(ledger_path, updated)
    assert len(digest) == 64 and size > 0

    reloaded = load_market_ledger(ledger_path)
    assert reloaded == updated
    assert reloaded.is_completed(key) is True


def test_market_ledger_rejects_mismatched_keys_and_completed_error() -> None:
    now = datetime(2026, 1, 15, 22, 10, tzinfo=timezone.utc)
    with pytest.raises(ValidationError, match="canonical key"):
        IngestLedgerEntry(
            source_key="wrong:key:1m",
            feed_venue="iex_tops",
            trading_date=date(2026, 1, 15),
            bar_interval="1m",
            status="completed",
            updated_at_utc=now,
        )

    with pytest.raises(ValidationError, match="must not carry an error"):
        IngestLedgerEntry(
            source_key=make_ledger_key("iex_tops", date(2026, 1, 15), "1m"),
            feed_venue="iex_tops",
            trading_date=date(2026, 1, 15),
            bar_interval="1m",
            status="completed",
            error="unexpected",
            updated_at_utc=now,
        )
