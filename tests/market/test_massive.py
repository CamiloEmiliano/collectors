"""Offline unit tests for Massive Consolidated SIP flat-file parser & S3 client (ADR-00010 Stage 10c)."""

from __future__ import annotations

from datetime import date, datetime, timezone
import gzip
import io
from pathlib import Path
from typing import Any, List, Mapping, Tuple
import urllib.error

import pytest

from collectors.market.massive import (
    DEFAULT_MASSIVE_FEED_VENUE,
    MASSIVE_API_BASE_URL,
    MASSIVE_S3_BUCKET,
    MASSIVE_S3_ENDPOINT,
    MassiveRestClient,
    MassiveS3FlatFileClient,
    build_massive_flatfile_key,
    parse_massive_flatfile_bars,
)


def _ns_epoch(dt: datetime) -> int:
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta = dt - epoch
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


def test_build_massive_flatfile_key() -> None:
    assert (
        build_massive_flatfile_key("minute_aggs_v1", date(2008, 9, 15))
        == "us_stocks_sip/minute_aggs_v1/2008/09/2008-09-15.csv.gz"
    )
    assert (
        build_massive_flatfile_key("day_aggs_v1", date(2026, 12, 24))
        == "us_stocks_sip/day_aggs_v1/2026/12/2026-12-24.csv.gz"
    )


def test_parse_massive_flatfile_bars_gzipped_minute_aggs_and_filtering(tmp_path: Path) -> None:
    t0 = _ns_epoch(datetime(2008, 9, 15, 13, 30, tzinfo=timezone.utc))
    t1 = _ns_epoch(datetime(2008, 9, 15, 13, 31, tzinfo=timezone.utc))
    csv_text = "\n".join(
        [
            "ticker,volume,open,close,high,low,window_start,transactions",
            f"LEH,12500.0,0.25,0.22,0.26,0.21,{t0},42",
            f"AAPL,8000,145.10,145.30,145.50,145.00,{t1},95",
            f"AAPL,7500,145.00,145.20,145.40,144.90,{t0},88",
            f"MSFT,5000,27.00,27.10,27.15,26.95,{t0},30",  # excluded by allowlist
            f"AAPL,nan,145.0,145.1,145.2,144.9,{t0},10",  # malformed volume skipped
            f"AAPL,1000,145.0,145.5,145.2,144.9,{t0},5",  # inconsistent high < close skipped
            f"AAPL,1000,145.0,145.1,145.2,144.9,{t0},bad",  # malformed tx skipped
        ]
    ) + "\n"
    gz_path = tmp_path / "2008-09-15.csv.gz"
    gz_path.write_bytes(gzip.compress(csv_text.encode("utf-8")))

    ingest_ts = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)
    bars = parse_massive_flatfile_bars(
        gz_path,
        bar_interval="1m",
        symbols={"leh", "AAPL"},
        ingested_at_utc=ingest_ts,
    )
    assert len(bars) == 3
    assert [(b.symbol, b.ts_utc.minute) for b in bars] == [
        ("AAPL", 30),
        ("AAPL", 31),
        ("LEH", 30),
    ]
    leh = bars[2]
    assert leh.feed_venue == DEFAULT_MASSIVE_FEED_VENUE
    assert leh.adjustment_basis == "unadjusted"
    assert leh.volume == 12_500
    assert leh.trade_count == 42
    assert leh.ts_close_utc == datetime(2008, 9, 15, 13, 31, tzinfo=timezone.utc)


def test_parse_massive_flatfile_bars_plain_csv_early_close_daily_and_header_error(
    tmp_path: Path,
) -> None:
    t_early = _ns_epoch(datetime(2026, 11, 27, 5, 0, tzinfo=timezone.utc))  # Black Friday EST
    csv_path = tmp_path / "2026-11-27.csv"
    csv_path.write_text(
        "ticker,volume,open,close,high,low,window_start,transactions\n"
        f"AAPL,1500000,220.0,221.0,222.0,219.5,{t_early},12345\n",
        encoding="utf-8",
    )
    bars = parse_massive_flatfile_bars(csv_path, bar_interval="1d")
    assert len(bars) == 1
    assert bars[0].ts_utc == datetime(2026, 11, 27, 14, 30, tzinfo=timezone.utc)
    assert bars[0].ts_close_utc == datetime(2026, 11, 27, 18, 0, tzinfo=timezone.utc)

    bad_csv = tmp_path / "bad.csv"
    bad_csv.write_text("symbol,open,close\nAAPL,1,2\n", encoding="utf-8")
    with pytest.raises(ValueError, match="missing required columns"):
        parse_massive_flatfile_bars(bad_csv, bar_interval="1d")


def test_massive_s3_client_atomic_download_and_cleanup_on_error(tmp_path: Path) -> None:
    calls: List[Tuple[str, str]] = []

    def ok_dl(bucket: str, key: str, dest: Path) -> None:
        calls.append((bucket, key))
        dest.write_bytes(b"gz-payload")

    client = MassiveS3FlatFileClient(downloader=ok_dl)
    assert client.endpoint_url == MASSIVE_S3_ENDPOINT
    assert client.bucket == MASSIVE_S3_BUCKET

    target = tmp_path / "scratch" / "2026-01-15.csv.gz"
    out = client.download_flatfile("minute_aggs_v1", date(2026, 1, 15), target)
    assert out == target
    assert target.read_bytes() == b"gz-payload"
    assert calls == [
        ("flatfiles", "us_stocks_sip/minute_aggs_v1/2026/01/2026-01-15.csv.gz")
    ]

    def fail_dl(bucket: str, key: str, dest: Path) -> None:
        dest.write_bytes(b"partial")
        raise RuntimeError("network reset")

    failing_client = MassiveS3FlatFileClient(downloader=fail_dl)
    bad_target = tmp_path / "scratch" / "fail.csv.gz"
    with pytest.raises(RuntimeError, match="network reset"):
        failing_client.download_flatfile("day_aggs_v1", date(2026, 1, 16), bad_target)

    assert not bad_target.exists()
    leftovers = list((tmp_path / "scratch").glob(".tmp-*"))
    assert leftovers == []


def test_massive_rest_fetch_aggs_pagination_unadjusted_and_retry() -> None:
    seen_urls: List[str] = []
    seen_headers: List[Mapping[str, str]] = []
    sleeps: List[float] = []
    attempt_counter = 0

    t0_ms = int(datetime(2026, 11, 27, 14, 30, tzinfo=timezone.utc).timestamp() * 1000)
    t1_ms = int(datetime(2026, 11, 27, 14, 31, tzinfo=timezone.utc).timestamp() * 1000)

    def fake_get(url: str, headers: Mapping[str, str], timeout: float) -> Any:
        nonlocal attempt_counter
        seen_urls.append(url)
        seen_headers.append(headers)
        if attempt_counter == 0:
            attempt_counter += 1
            raise urllib.error.HTTPError(url, 429, "rate limited", {}, io.BytesIO(b""))  # type: ignore[arg-type]
        if attempt_counter == 1:
            attempt_counter += 1
            return {
                "results": [
                    {"t": t0_ms, "o": 220.0, "h": 220.5, "l": 219.8, "c": 220.2, "v": 1000, "vw": 220.1, "n": 15}
                ],
                "next_url": f"{MASSIVE_API_BASE_URL}/v2/aggs/page2",
            }
        return {
            "results": [
                {"t": t1_ms, "o": 220.2, "h": 220.8, "l": 220.1, "c": 220.6, "v": 2000, "vw": 220.4, "n": 25}
            ]
        }

    client = MassiveRestClient(
        api_key="test-key",
        backoff_seconds=0.5,
        http_get=fake_get,
        sleep_fn=sleeps.append,
    )
    assert client.base_url == MASSIVE_API_BASE_URL
    bars = client.fetch_aggs(
        "aapl",
        start_date=date(2026, 11, 27),
        end_date=date(2026, 11, 27),
        bar_interval="1m",
    )
    assert len(bars) == 2
    assert sleeps == [0.5]
    assert "adjusted=false" in seen_urls[0]
    assert all(h["Authorization"] == "Bearer test-key" for h in seen_headers)
    assert bars[0].feed_venue == "sip"
    assert bars[0].adjustment_basis == "unadjusted"
    assert bars[0].vwap == pytest.approx(220.1)
    assert bars[0].trade_count == 15
    assert bars[1].vwap == pytest.approx(220.4)
    assert bars[1].trade_count == 25

    # Daily early-close bounds normalized on 1d REST fetches
    t_day_ms = int(datetime(2026, 11, 27, 5, 0, tzinfo=timezone.utc).timestamp() * 1000)

    def fake_daily_get(url: str, headers: Mapping[str, str], timeout: float) -> Any:
        return {
            "results": [
                {"t": t_day_ms, "o": 220.0, "h": 222.0, "l": 219.5, "c": 221.0, "v": 50000, "n": 300}
            ]
        }

    daily_client = MassiveRestClient(api_key="test-key", http_get=fake_daily_get)
    daily_bars = daily_client.fetch_aggs(
        "AAPL",
        start_date=date(2026, 11, 27),
        end_date=date(2026, 11, 27),
        bar_interval="1d",
    )
    assert len(daily_bars) == 1
    assert daily_bars[0].ts_utc == datetime(2026, 11, 27, 14, 30, tzinfo=timezone.utc)
    assert daily_bars[0].ts_close_utc == datetime(2026, 11, 27, 18, 0, tzinfo=timezone.utc)


def test_massive_rest_fetch_splits_forward_reverse_fractional_and_pagination() -> None:
    calls: List[str] = []

    def fake_get(url: str, headers: Mapping[str, str], timeout: float) -> Any:
        calls.append(url)
        if len(calls) == 1:
            return {
                "results": [
                    {"ticker": "AAPL", "execution_date": "2020-08-31", "split_from": 1, "split_to": 4},
                    {"ticker": "LEH", "execution_date": "2008-09-10", "split_from": 1, "split_to": 1},  # no-op skipped
                    {"ticker": "GE", "execution_date": "2021-08-02", "split_from": 8, "split_to": 1},
                ],
                "next_url": "/v3/reference/splits?cursor=abc",
            }
        return {
            "results": [
                {"ticker": "XYZ", "execution_date": "2015-05-01", "split_from": 1, "split_to": 3.5},
            ]
        }

    ingest_ts = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)
    client = MassiveRestClient(api_key="test-key", http_get=fake_get)
    splits = client.fetch_splits(
        start_date=date(2008, 1, 1),
        end_date=date(2026, 12, 31),
        cik_by_symbol={"AAPL": "320193", "GE": "40545"},
        ingested_at_utc=ingest_ts,
    )
    assert len(calls) == 2
    assert calls[1] == f"{MASSIVE_API_BASE_URL}/v3/reference/splits?cursor=abc"
    assert len(splits) == 3

    aapl, ge, xyz = splits
    assert aapl.symbol == "AAPL" and aapl.cik == "0000320193"
    assert (aapl.split_numerator, aapl.split_denominator) == (4, 1)
    assert aapl.split_type == "FORWARD_SPLIT"
    assert aapl.source_provider == "massive_splits"

    assert ge.symbol == "GE" and ge.cik == "0000040545"
    assert (ge.split_numerator, ge.split_denominator) == (1, 8)
    assert ge.split_type == "REVERSE_SPLIT"
    assert ge.source_provider == "massive_splits"

    assert xyz.symbol == "XYZ"
    assert (xyz.split_numerator, xyz.split_denominator) == (7, 2)
    assert xyz.split_factor == pytest.approx(3.5)
    assert xyz.source_provider == "massive_splits"
