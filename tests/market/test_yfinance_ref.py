"""Offline unit tests for daily reference OHLCV adapter (ADR-00006 Stage 6c)."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
import sys
import types
from typing import Any, List, Tuple

import pytest

from collectors.contracts.staging import verify_staging_manifest
from collectors.market.runner import stage_yfinance_reference
from collectors.market.yfinance_ref import (
    DEFAULT_YFINANCE_FEED_VENUE,
    RawDailyOhlcvRow,
    _safe_int_volume,
    fetch_yfinance_daily_bars,
    to_yfinance_symbol,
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


def test_to_yfinance_symbol_and_safe_int_volume() -> None:
    assert to_yfinance_symbol(" brk.b ") == "BRK-B"
    assert to_yfinance_symbol("BF.B") == "BF-B"
    assert to_yfinance_symbol("AAPL") == "AAPL"

    assert _safe_int_volume(float("nan")) == -1
    assert _safe_int_volume(float("inf")) == -1
    assert _safe_int_volume(-5) == -1
    assert _safe_int_volume(None) == -1
    assert _safe_int_volume(True) == -1
    assert _safe_int_volume("bad") == -1
    assert _safe_int_volume(1200.0) == 1200
    assert _safe_int_volume("4500") == 4500


def test_default_yfinance_fetcher_handles_class_shares_and_nan_volume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen_tickers: List[Any] = []

    class _FakeColumns:
        nlevels = 1

    class _FakeFrame:
        empty = False
        columns = _FakeColumns()

        def iterrows(self) -> Any:
            return iter(
                [
                    (date(2026, 1, 15), {"Open": 450.0, "High": 455.0, "Low": 449.0, "Close": 454.0, "Volume": 1000.0}),
                    (date(2026, 1, 16), {"Open": 454.0, "High": 456.0, "Low": 453.0, "Close": 455.0, "Volume": float("nan")}),
                ]
            )

    fake_yf = types.ModuleType("yfinance")

    def _fake_download(**kwargs: Any) -> _FakeFrame:
        seen_tickers.append(kwargs["tickers"])
        return _FakeFrame()

    fake_yf.download = _fake_download  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "yfinance", fake_yf)

    bars = fetch_yfinance_daily_bars(
        ["BRK.B"],
        start_date=date(2026, 1, 15),
        end_date=date(2026, 1, 16),
    )
    assert seen_tickers == ["BRK-B"]
    assert len(bars) == 1  # NaN volume row cleanly skipped
    assert bars[0].symbol == "BRK.B"
    assert bars[0].volume == 1000


def test_stage_yfinance_reference_lake_layout(tmp_path: Path) -> None:
    res = stage_yfinance_reference(
        tmp_path,
        symbols=("BRK.B",),
        start_date=date(2026, 1, 15),
        end_date=date(2026, 1, 15),
        batch_id="yf-lake",
        layout="lake",
        fetcher=lambda syms, s, e, adj: [
            RawDailyOhlcvRow("BRK.B", date(2026, 1, 15), 450.0, 455.0, 449.0, 454.0, 10_000)
        ],
    )
    assert res.total_bars == 1
    manifest = verify_staging_manifest(res.manifest_path, staging_root=tmp_path)
    assert [a.relative_path for a in manifest.artifacts] == [
        "bars/feed=yfinance/interval=1d/year=2026/part.parquet"
    ]
