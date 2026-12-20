"""Offline unit tests for daily reference OHLCV adapter (ADR-00006 Stage 6c)."""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import List, Tuple

import pytest

from collectors.market.yfinance_ref import (
    DEFAULT_YFINANCE_FEED_VENUE,
    RawDailyOhlcvRow,
    fetch_yfinance_daily_bars,
)


def test_fetch_yfinance_daily_bars_unadjusted_and_dst_bounds() -> None:
    calls: List[Tuple[Tuple[str, ...], date, date, bool]] = []

    def fake_fetcher(symbols, start_dt: date, end_dt: date, auto_adjust: bool):  # type: ignore[no-untyped-def]
        calls.append((tuple(symbols), start_dt, end_dt, auto_adjust))
        return [
            # Out of symbol order + duplicate + out-of-range + NaN malformed row
            RawDailyOhlcvRow("MSFT", date(2026, 7, 15), 400.0, 405.0, 399.0, 402.0, 10_000),
            RawDailyOhlcvRow("AAPL", date(2026, 1, 15), 185.0, 187.0, 184.5, 186.2, 20_000),
            RawDailyOhlcvRow("AAPL", date(2026, 1, 15), 185.0, 187.5, 184.5, 186.8, 25_000),
            RawDailyOhlcvRow("AAPL", date(2026, 1, 16), float("nan"), 188.0, 184.0, 187.0, 1_000),
            RawDailyOhlcvRow("TSLA", date(2026, 1, 15), 250.0, 255.0, 249.0, 251.0, 5_000),
            RawDailyOhlcvRow("MSFT", date(2025, 12, 31), 390.0, 395.0, 389.0, 392.0, 5_000),
        ]

    ingest_ts = datetime(2026, 7, 16, 1, 0, tzinfo=timezone.utc)
    bars = fetch_yfinance_daily_bars(
        [" aapl ", "MSFT"],
        start_date=date(2026, 1, 1),
        end_date=date(2026, 7, 31),
        ingested_at_utc=ingest_ts,
        fetcher=fake_fetcher,
    )

    assert calls == [(("AAPL", "MSFT"), date(2026, 1, 1), date(2026, 7, 31), False)]
    assert len(bars) == 2

    aapl, msft = bars
    assert aapl.symbol == "AAPL"
    assert aapl.bar_interval == "1d"
    assert aapl.feed_venue == DEFAULT_YFINANCE_FEED_VENUE
    assert aapl.adjustment_basis == "unadjusted"
    assert aapl.volume == 25_000  # dedup keeps latest
    # Jan 15 (EST -05:00): 09:30 ET == 14:30 UTC, 16:00 ET == 21:00 UTC
    assert aapl.ts_utc == datetime(2026, 1, 15, 14, 30, tzinfo=timezone.utc)
    assert aapl.ts_close_utc == datetime(2026, 1, 15, 21, 0, tzinfo=timezone.utc)

    assert msft.symbol == "MSFT"
    # Jul 15 (EDT -04:00): 09:30 ET == 13:30 UTC, 16:00 ET == 20:00 UTC
    assert msft.ts_utc == datetime(2026, 7, 15, 13, 30, tzinfo=timezone.utc)
    assert msft.ts_close_utc == datetime(2026, 7, 15, 20, 0, tzinfo=timezone.utc)


def test_fetch_yfinance_daily_bars_auto_adjust_and_validation() -> None:
    def fake_fetcher(symbols, start_dt: date, end_dt: date, auto_adjust: bool):  # type: ignore[no-untyped-def]
        return [RawDailyOhlcvRow("AAPL", date(2026, 1, 15), 185.0, 187.0, 184.5, 186.0, 100)]

    bars = fetch_yfinance_daily_bars(
        ["AAPL"],
        start_date=date(2026, 1, 15),
        end_date=date(2026, 1, 15),
        auto_adjust=True,
        fetcher=fake_fetcher,
    )
    assert bars[0].adjustment_basis == "total_return"

    with pytest.raises(ValueError, match="symbols must contain"):
        fetch_yfinance_daily_bars([], start_date=date(2026, 1, 1), end_date=date(2026, 1, 2), fetcher=fake_fetcher)

    with pytest.raises(ValueError, match="end_date"):
        fetch_yfinance_daily_bars(["AAPL"], start_date=date(2026, 1, 5), end_date=date(2026, 1, 2), fetcher=fake_fetcher)


def test_fetch_yfinance_daily_bars_early_close_timestamps() -> None:
    def fake_fetcher(symbols, start_dt: date, end_dt: date, auto_adjust: bool):  # type: ignore[no-untyped-def]
        return [
            RawDailyOhlcvRow("AAPL", date(2026, 11, 27), 220.0, 222.0, 219.5, 221.0, 15_000),
            RawDailyOhlcvRow("AAPL", date(2026, 12, 24), 225.0, 226.0, 224.0, 225.5, 12_000),
        ]

    bars = fetch_yfinance_daily_bars(
        ["AAPL"],
        start_date=date(2026, 11, 1),
        end_date=date(2026, 12, 31),
        fetcher=fake_fetcher,
    )
    assert len(bars) == 2
    # Black Friday 2026-11-27 (EST -05:00): 09:30 ET == 14:30 UTC, 13:00 ET == 18:00 UTC
    assert bars[0].ts_utc == datetime(2026, 11, 27, 14, 30, tzinfo=timezone.utc)
    assert bars[0].ts_close_utc == datetime(2026, 11, 27, 18, 0, tzinfo=timezone.utc)
    # Christmas Eve 2026-12-24 (EST -05:00): 09:30 ET == 14:30 UTC, 13:00 ET == 18:00 UTC
    assert bars[1].ts_utc == datetime(2026, 12, 24, 14, 30, tzinfo=timezone.utc)
    assert bars[1].ts_close_utc == datetime(2026, 12, 24, 18, 0, tzinfo=timezone.utc)
