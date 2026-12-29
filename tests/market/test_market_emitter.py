"""Unit tests for canonical Zstd Parquet staging emitter & Kafka publisher (ADR-00006 Stage 6c)."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from collectors.contracts.kafka import InMemoryPublisher
from collectors.contracts.market import (
    EQUITY_SPLIT_SCHEMA_VERSION,
    MARKET_BAR_PARQUET_COLUMNS,
    MARKET_BAR_SCHEMA_VERSION,
    EquitySplitEnvelope,
    MarketBarEnvelope,
)
from collectors.contracts.staging import verify_staging_manifest
from collectors.market.emitter import (
    bars_to_arrow_table,
    emit_equity_splits_staging_drop,
    emit_market_lake_drop,
    emit_market_staging_drop,
    market_bar_hive_relative_path,
    publish_market_bars_to_kafka,
    write_market_bars_parquet,
)


def _sample_bars() -> list[MarketBarEnvelope]:
    ingest = datetime(2026, 1, 15, 22, 5, tzinfo=timezone.utc)
    return [
        # Deliberately unsorted order (MSFT before AAPL, later ts before earlier ts)
        MarketBarEnvelope(
            symbol="MSFT",
            bar_interval="1m",
            ts_utc=datetime(2026, 1, 15, 14, 31, tzinfo=timezone.utc),
            ts_close_utc=datetime(2026, 1, 15, 14, 32, tzinfo=timezone.utc),
            volume=0,
            trade_count=0,
            twap_bid=400.1,
            twap_ask=400.2,
            mean_spread_bps=2.499,
            halt_count=0,
            feed_venue="iex_tops",
            ingested_at_utc=ingest,
        ),
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1m",
            ts_utc=datetime(2026, 1, 15, 14, 31, tzinfo=timezone.utc),
            ts_close_utc=datetime(2026, 1, 15, 14, 32, tzinfo=timezone.utc),
            open=185.2,
            high=185.6,
            low=185.1,
            close=185.5,
            volume=300,
            vwap=185.4,
            trade_count=3,
            twap_bid=185.45,
            twap_ask=185.55,
            mean_spread_bps=5.39,
            halt_count=0,
            feed_venue="iex_tops",
            ingested_at_utc=ingest,
        ),
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1m",
            ts_utc=datetime(2026, 1, 15, 14, 30, tzinfo=timezone.utc),
            ts_close_utc=datetime(2026, 1, 15, 14, 31, tzinfo=timezone.utc),
            open=185.0,
            high=185.3,
            low=184.9,
            close=185.2,
            volume=200,
            vwap=185.1,
            trade_count=2,
            feed_venue="iex_tops",
            ingested_at_utc=ingest,
        ),
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1d",
            ts_utc=datetime(2026, 1, 15, 14, 30, tzinfo=timezone.utc),
            ts_close_utc=datetime(2026, 1, 15, 21, 0, tzinfo=timezone.utc),
            open=185.0,
            high=186.0,
            low=184.9,
            close=185.8,
            volume=1_000_000,
            feed_venue="yfinance",
            ingested_at_utc=ingest,
        ),
    ]


def test_bars_to_arrow_table_schema_and_physical_sort_order(tmp_path: Path) -> None:
    bars = _sample_bars()[:3]
    table = bars_to_arrow_table(bars)
    assert tuple(table.schema.names) == tuple(name for name, _ in MARKET_BAR_PARQUET_COLUMNS)

    out_parquet = tmp_path / "bars.parquet"
    digest, byte_size, row_count = write_market_bars_parquet(out_parquet, bars)
    assert len(digest) == 64 and byte_size > 0 and row_count == 3

    read_back = pq.read_table(out_parquet)
    syms = read_back.column("symbol").to_pylist()
    timestamps = read_back.column("ts_utc").to_pylist()
    opens = read_back.column("open").to_pylist()

    # Physically sorted by (symbol, ts_utc)
    assert syms == ["AAPL", "AAPL", "MSFT"]
    assert timestamps[0] < timestamps[1]
    assert opens[0] == 185.0 and opens[1] == 185.2 and opens[2] is None


def test_emit_market_staging_drop_commits_verified_manifest(tmp_path: Path) -> None:
    bars = _sample_bars()
    manifest_path, total_rows = emit_market_staging_drop(
        tmp_path,
        bars,
        batch_id="2026-01-15 market drop",
    )
    assert total_rows == 4
    manifest = verify_staging_manifest(manifest_path, staging_root=tmp_path)
    assert manifest.stream == "market"
    assert len(manifest.artifacts) == 2

    rel_paths = [a.relative_path for a in manifest.artifacts]
    assert rel_paths == [
        "bars_1d/2026-01-15_market_drop_yfinance.parquet",
        "bars_1m/2026-01-15_market_drop_iex_tops.parquet",
    ]
    assert all(a.envelope_schema_version == MARKET_BAR_SCHEMA_VERSION for a in manifest.artifacts)
    assert [a.record_count for a in manifest.artifacts] == [1, 3]


def test_publish_market_bars_to_kafka_keys_by_symbol_and_flushes() -> None:
    bars = _sample_bars()[:2]
    pub = InMemoryPublisher()
    msgs = publish_market_bars_to_kafka(bars, pub)
    assert len(msgs) == 2
    assert pub.flushed == 1
    assert msgs[0].topic == "market_bars_raw"
    assert msgs[0].key == b"MSFT"
    assert msgs[1].key == b"AAPL"
    header_map = dict(msgs[0].headers)
    assert header_map["schema_version"] == b"market_bar.v1"


def test_emit_market_lake_drop_hive_paths_cumulative_manifest_and_yearly_upsert(
    tmp_path: Path,
) -> None:
    ingest = datetime(2026, 1, 20, 22, 0, tzinfo=timezone.utc)
    assert (
        market_bar_hive_relative_path("sip", "1m", date(2026, 1, 15))
        == "bars/feed=sip/interval=1m/year=2026/month=01/date=2026-01-15.parquet"
    )
    assert (
        market_bar_hive_relative_path("sip", "1d", date(2026, 1, 15))
        == "bars/feed=sip/interval=1d/year=2026/part.parquet"
    )

    day1_bars = [
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1m",
            ts_utc=datetime(2026, 1, 15, 14, 30, tzinfo=timezone.utc),
            ts_close_utc=datetime(2026, 1, 15, 14, 31, tzinfo=timezone.utc),
            open=185.0,
            high=185.5,
            low=184.9,
            close=185.4,
            volume=1000,
            trade_count=10,
            feed_venue="sip",
            ingested_at_utc=ingest,
        ),
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1d",
            ts_utc=datetime(2026, 1, 15, 14, 30, tzinfo=timezone.utc),
            ts_close_utc=datetime(2026, 1, 15, 21, 0, tzinfo=timezone.utc),
            open=185.0,
            high=186.0,
            low=184.8,
            close=185.9,
            volume=1_000_000,
            feed_venue="sip",
            ingested_at_utc=ingest,
        ),
    ]
    m1, rows1 = emit_market_lake_drop(tmp_path, day1_bars, batch_id="sip-day1")
    assert rows1 == 2

    # Day 2 adds new intraday partition, appends Jan 16 daily bar, and updates Jan 15 AAPL volume
    day2_bars = [
        MarketBarEnvelope(
            symbol="MSFT",
            bar_interval="1m",
            ts_utc=datetime(2026, 1, 16, 14, 30, tzinfo=timezone.utc),
            ts_close_utc=datetime(2026, 1, 16, 14, 31, tzinfo=timezone.utc),
            open=410.0,
            high=410.5,
            low=409.8,
            close=410.2,
            volume=500,
            trade_count=5,
            feed_venue="sip",
            ingested_at_utc=ingest,
        ),
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1d",
            ts_utc=datetime(2026, 1, 15, 14, 30, tzinfo=timezone.utc),
            ts_close_utc=datetime(2026, 1, 15, 21, 0, tzinfo=timezone.utc),
            open=185.0,
            high=186.0,
            low=184.8,
            close=185.9,
            volume=1_250_000,  # updated upsert
            feed_venue="sip",
            ingested_at_utc=ingest,
        ),
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1d",
            ts_utc=datetime(2026, 1, 16, 14, 30, tzinfo=timezone.utc),
            ts_close_utc=datetime(2026, 1, 16, 21, 0, tzinfo=timezone.utc),
            open=186.0,
            high=187.0,
            low=185.5,
            close=186.8,
            volume=900_000,
            feed_venue="sip",
            ingested_at_utc=ingest,
        ),
    ]
    m2, rows2 = emit_market_lake_drop(tmp_path, day2_bars, batch_id="sip-day2")
    assert m2 == m1
    assert rows2 == 3  # 1 new 1m row + 2 merged 1d rows in year=2026

    # Merge equity splits into same lake manifest without dropping bar partitions
    split = EquitySplitEnvelope.from_ratio(
        symbol="NVDA",
        ex_date=date(2024, 6, 10),
        ratio=10.0,
        source_provider="massive_splits",
        ingested_at_utc=ingest,
    )
    emit_equity_splits_staging_drop(
        tmp_path,
        [split],
        batch_id="massive-splits",
        merge_existing_manifest=True,
    )

    manifest = verify_staging_manifest(m2, staging_root=tmp_path)
    rel_paths = [a.relative_path for a in manifest.artifacts]
    assert rel_paths == [
        "bars/feed=sip/interval=1d/year=2026/part.parquet",
        "bars/feed=sip/interval=1m/year=2026/month=01/date=2026-01-15.parquet",
        "bars/feed=sip/interval=1m/year=2026/month=01/date=2026-01-16.parquet",
        "splits/massive-splits_massive_splits.parquet",
    ]
    assert manifest.artifacts[0].record_count == 2
    assert manifest.artifacts[3].envelope_schema_version == EQUITY_SPLIT_SCHEMA_VERSION

    # Verify yearly 1d upsert preserved Jan 16 and updated Jan 15 volume
    yearly = pq.read_table(tmp_path / rel_paths[0]).to_pylist()
    assert [row["volume"] for row in yearly] == [1_250_000, 900_000]

    # Verify Hive-partitioned intraday dataset round-trip via PyArrow
    intraday_ds = pq.read_table(tmp_path / "bars" / "feed=sip" / "interval=1m")
    assert intraday_ds.num_rows == 2
    assert sorted(intraday_ds.column("symbol").to_pylist()) == ["AAPL", "MSFT"]
