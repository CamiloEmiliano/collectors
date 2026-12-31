"""Contract unit tests for SEC, News, and MarketBar diode envelopes (ADR-00003 Stage 3b)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any

from pydantic import ValidationError
import pytest

from collectors.contracts.base import sha256_bytes
from collectors.contracts.gdelt import (
    GDELT_EVENT_PARQUET_COLUMNS,
    GDELT_EVENT_SCHEMA_VERSION,
    GdeltEventEnvelope,
)
from collectors.contracts.market import (
    BAR_INTERVAL_SECONDS,
    EQUITY_SPLIT_PARQUET_COLUMNS,
    EQUITY_SPLIT_SCHEMA_VERSION,
    MARKET_BAR_PARQUET_COLUMNS,
    MARKET_BAR_SCHEMA_VERSION,
    EquitySplitEnvelope,
    MarketBarEnvelope,
    bar_interval_duration,
    ratio_to_split_fraction,
)
from collectors.contracts.news import (
    NEWS_PARQUET_COLUMNS,
    NEWS_SCHEMA_VERSION,
    NewsEnvelope,
)
from collectors.contracts.sec import (
    SEC_SCHEMA_VERSION,
    SecExhibitRecord,
    SecFilingEnvelope,
)


def _utc(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 1, 15, hour, minute, 0, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Stream 1: SecFilingEnvelope
# ---------------------------------------------------------------------------


def test_sec_envelope_build_normalizes_and_hashes_deterministically() -> None:
    exhibit = SecExhibitRecord(
        exhibit_type=" ex-99.1 ",
        description="  Press Release  ",
        filename="ex99_1.htm",
        sha256=sha256_bytes(b"Factory outage notice"),
        inline_text="Factory outage notice",
    )
    env_a = SecFilingEnvelope.build(
        accession_number="0000320193-26-000012",
        cik="320193",
        ticker=" aapl ",
        company_name="  Apple Inc. ",
        form_type=" 8-k ",
        filing_date=date(2026, 1, 15),
        accepted_at_utc=datetime(2026, 1, 15, 16, 5, 0, tzinfo=timezone(timedelta(hours=-5))),
        ingested_at_utc=_utc(21, 10),
        items=("Item 8.01", "Item 9.01", "Item 8.01", "  "),
        headline="  Supply disruption notice ",
        raw_sections={"body": "Item 8.01 Other Events..."},
        exhibits=(exhibit,),
    )
    env_b = SecFilingEnvelope.build(
        accession_number="0000320193-26-000012",
        cik=320193,
        ticker="AAPL",
        company_name="Apple Inc.",
        form_type="8-K",
        filing_date=date(2026, 1, 15),
        accepted_at_utc=_utc(21, 5),
        ingested_at_utc=_utc(23, 0),  # later re-ingestion timestamp
        items=("Item 8.01", "Item 9.01"),
        headline="Supply disruption notice",
        raw_sections={"body": "Item 8.01 Other Events..."},
        exhibits=(exhibit,),
    )

    assert env_a.schema_version == SEC_SCHEMA_VERSION
    assert env_a.cik == "0000320193"
    assert env_a.ticker == "AAPL"
    assert env_a.form_type == "8-K"
    assert env_a.items == ("Item 8.01", "Item 9.01")
    assert env_a.exhibits[0].exhibit_type == "EX-99.1"
    assert env_a.verify_payload_sha256() is True
    assert env_a.payload_sha256 == env_b.payload_sha256

    tampered = env_a.model_copy(update={"headline": "Altered headline"})
    assert tampered.verify_payload_sha256() is False


def test_sec_envelope_allows_unlisted_filer_and_sidecar_exhibits() -> None:
    sidecar = SecExhibitRecord(
        exhibit_type="EX-10.1",
        sha256="b" * 64,
        artifact_relative_path="exhibits/ex10_1.txt",
    )
    env = SecFilingEnvelope.build(
        accession_number="0001234567-26-000001",
        cik="1234567",
        ticker=None,
        company_name="Private Foreign Issuer Ltd.",
        form_type="20-F",
        filing_date=date(2026, 1, 15),
        accepted_at_utc=_utc(14, 0),
        ingested_at_utc=_utc(14, 1),
        exhibits=(sidecar,),
    )
    assert env.ticker is None
    assert env.exhibits[0].artifact_relative_path == "exhibits/ex10_1.txt"
    assert env.verify_payload_sha256() is True


def test_sec_envelope_rejects_invalid_accession_cik_and_exhibit_paths() -> None:
    with pytest.raises(ValidationError, match="accession"):
        SecFilingEnvelope.build(
            accession_number="BAD-ACCESSION",
            cik="320193",
            company_name="Apple Inc.",
            form_type="8-K",
            filing_date=date(2026, 1, 15),
            accepted_at_utc=_utc(14, 0),
            ingested_at_utc=_utc(14, 1),
        )

    with pytest.raises(ValueError, match="Invalid SEC CIK"):
        SecFilingEnvelope.build(
            accession_number="0000320193-26-000012",
            cik="ABC",
            company_name="Apple Inc.",
            form_type="8-K",
            filing_date=date(2026, 1, 15),
            accepted_at_utc=_utc(14, 0),
            ingested_at_utc=_utc(14, 1),
        )

    with pytest.raises(ValidationError, match="inline_text"):
        SecExhibitRecord(exhibit_type="EX-10.1", sha256="c" * 64)

    for unsafe in ("../escape.txt", "/etc/passwd", "sub/../../escape.txt", r"a\b.txt"):
        with pytest.raises(ValidationError):
            SecExhibitRecord(
                exhibit_type="EX-10.1",
                sha256="c" * 64,
                artifact_relative_path=unsafe,
            )


# ---------------------------------------------------------------------------
# Stream 2: NewsEnvelope
# ---------------------------------------------------------------------------


def test_news_envelope_build_dedup_hash_and_ticker_normalization() -> None:
    env_a = NewsEnvelope.build(
        source_provider=" Finnhub ",
        external_id="  fh-9981  ",
        published_at_utc=datetime(2026, 1, 15, 9, 30, 0, tzinfo=timezone(timedelta(hours=-5))),
        ingested_at_utc=_utc(14, 30),
        tickers=(" aapl ", "msft", "AAPL", ""),
        headline="  Supplier halts wafer production  ",
        body="Regional power outage halted fab lines.",
    )
    env_b = NewsEnvelope.build(
        source_provider="finnhub",
        published_at_utc=_utc(14, 30),
        ingested_at_utc=_utc(15, 0),
        tickers=("AAPL", "MSFT"),
        headline="Supplier halts wafer production",
        body="Regional power outage halted fab lines.",
    )

    assert env_a.schema_version == NEWS_SCHEMA_VERSION
    assert env_a.source_provider == "finnhub"
    assert env_a.tickers == ("AAPL", "MSFT")
    assert env_a.external_id == "fh-9981"
    assert env_a.source_hash == env_b.source_hash
    assert env_a.verify_source_hash() is True

    tampered = env_a.model_copy(update={"body": "Modified body"})
    assert tampered.verify_source_hash() is False


def test_news_envelope_headline_only_and_naive_rejection() -> None:
    env = NewsEnvelope.build(
        source_provider="fnspid",
        published_at_utc=_utc(14, 0),
        ingested_at_utc=_utc(14, 5),
        headline="Headline only archive row",
    )
    assert env.body == ""
    assert env.verify_source_hash() is True

    with pytest.raises(ValueError, match="naive datetimes are forbidden"):
        NewsEnvelope.build(
            source_provider="fnspid",
            published_at_utc=datetime(2026, 1, 15, 14, 0, 0),
            ingested_at_utc=_utc(14, 5),
            headline="Naive timestamp",
        )


# ---------------------------------------------------------------------------
# Stream 3: MarketBarEnvelope
# ---------------------------------------------------------------------------


def _valid_bar_kwargs() -> dict[str, Any]:
    return {
        "symbol": " aapl ",
        "bar_interval": "1m",
        "ts_utc": _utc(14, 30),
        "ts_close_utc": _utc(14, 31),
        "open": 185.0,
        "high": 186.5,
        "low": 184.5,
        "close": 186.0,
        "volume": 12_500,
        "vwap": 185.75,
        "trade_count": 94,
        "twap_bid": 185.70,
        "twap_ask": 185.80,
        "mean_spread_bps": 5.38,
        "halt_count": 1,
        "feed_venue": " IEX_TOPS ",
        "adjustment_basis": "unadjusted",
        "ingested_at_utc": _utc(14, 32),
    }


def test_market_bar_envelope_validates_and_preserves_crossed_quotes() -> None:
    bar = MarketBarEnvelope(**_valid_bar_kwargs())
    assert bar.schema_version == MARKET_BAR_SCHEMA_VERSION
    assert bar.symbol == "AAPL"
    assert bar.feed_venue == "iex_tops"
    assert bar.halt_count == 1
    assert bar.adjustment_basis == "unadjusted"

    # Crossed-book quote anomaly (twap_ask < twap_bid, negative spread) must be preserved
    crossed = _valid_bar_kwargs()
    crossed["twap_bid"] = 185.82
    crossed["twap_ask"] = 185.78
    crossed["mean_spread_bps"] = -2.15
    crossed_bar = MarketBarEnvelope(**crossed)
    assert crossed_bar.twap_ask is not None and crossed_bar.twap_bid is not None
    assert crossed_bar.twap_ask < crossed_bar.twap_bid
    assert crossed_bar.mean_spread_bps == -2.15


def test_market_bar_envelope_rejects_bad_ohlc_window_or_counts() -> None:
    bad_low = _valid_bar_kwargs()
    bad_low["low"] = 185.5  # exceeds open=185.0
    with pytest.raises(ValidationError, match="Bar low"):
        MarketBarEnvelope(**bad_low)

    bad_high = _valid_bar_kwargs()
    bad_high["high"] = 185.5  # below close=186.0
    with pytest.raises(ValidationError, match="Bar high"):
        MarketBarEnvelope(**bad_high)

    bad_window = _valid_bar_kwargs()
    bad_window["ts_close_utc"] = _utc(14, 30)  # equal to ts_utc
    with pytest.raises(ValidationError, match="ts_close_utc"):
        MarketBarEnvelope(**bad_window)

    bad_vol = _valid_bar_kwargs()
    bad_vol["volume"] = -1
    with pytest.raises(ValidationError):
        MarketBarEnvelope(**bad_vol)

    bad_halt = _valid_bar_kwargs()
    bad_halt["halt_count"] = -1
    with pytest.raises(ValidationError):
        MarketBarEnvelope(**bad_halt)


def test_market_bar_parquet_columns_match_model_fields_exact_order() -> None:
    parquet_names = tuple(name for name, _ in MARKET_BAR_PARQUET_COLUMNS)
    model_names = tuple(MarketBarEnvelope.model_fields.keys())
    assert parquet_names == model_names


def test_market_bar_widened_intervals_and_duration_helper() -> None:
    expected = {
        "1s": 1,
        "5s": 5,
        "10s": 10,
        "30s": 30,
        "1m": 60,
        "5m": 300,
        "15m": 900,
        "30m": 1800,
        "1h": 3600,
        "1d": 86400,
    }
    assert dict(BAR_INTERVAL_SECONDS) == expected
    for interval_name, seconds in expected.items():
        kw = _valid_bar_kwargs()
        kw["bar_interval"] = interval_name
        kw["ts_close_utc"] = _utc(14, 30) + timedelta(seconds=seconds)
        bar = MarketBarEnvelope(**kw)
        assert bar.bar_interval == interval_name
        assert bar_interval_duration(bar.bar_interval) == timedelta(seconds=seconds)


def test_market_bar_quote_and_halt_only_null_ohlc_invariants() -> None:
    quote_only = MarketBarEnvelope(
        symbol="AAPL",
        bar_interval="1m",
        ts_utc=_utc(14, 30),
        ts_close_utc=_utc(14, 31),
        volume=0,
        trade_count=0,
        twap_bid=185.70,
        twap_ask=185.80,
        mean_spread_bps=5.38,
        halt_count=0,
        feed_venue="iex_tops",
        ingested_at_utc=_utc(14, 32),
    )
    assert quote_only.open is None
    assert quote_only.close is None

    halt_only = MarketBarEnvelope(
        symbol="AAPL",
        bar_interval="1s",
        ts_utc=_utc(14, 30),
        ts_close_utc=_utc(14, 30) + timedelta(seconds=1),
        volume=0,
        trade_count=0,
        halt_count=1,
        feed_venue="iex_tops",
        ingested_at_utc=_utc(14, 32),
    )
    assert halt_only.open is None
    assert halt_only.halt_count == 1

    # Partial OHLC rejected
    with pytest.raises(ValidationError, match="either all be present or all be None"):
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1m",
            ts_utc=_utc(14, 30),
            open=185.0,
            volume=0,
            trade_count=0,
            twap_bid=184.9,
            feed_venue="iex_tops",
            ingested_at_utc=_utc(14, 32),
        )

    # Null OHLC with trade_count > 0 / volume > 0 / vwap rejected
    with pytest.raises(ValidationError, match="trade_count == 0"):
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1m",
            ts_utc=_utc(14, 30),
            volume=0,
            trade_count=1,
            twap_bid=185.0,
            feed_venue="iex_tops",
            ingested_at_utc=_utc(14, 32),
        )

    with pytest.raises(ValidationError, match="trade_count == 0"):
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1m",
            ts_utc=_utc(14, 30),
            volume=100,
            trade_count=0,
            twap_bid=185.0,
            feed_venue="iex_tops",
            ingested_at_utc=_utc(14, 32),
        )

    with pytest.raises(ValidationError, match="trade_count == 0"):
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1m",
            ts_utc=_utc(14, 30),
            volume=0,
            trade_count=0,
            vwap=185.0,
            twap_bid=185.0,
            feed_venue="iex_tops",
            ingested_at_utc=_utc(14, 32),
        )

    # Completely empty null bar rejected
    with pytest.raises(ValidationError, match="twap_bid, twap_ask, or halt_count > 0"):
        MarketBarEnvelope(
            symbol="AAPL",
            bar_interval="1m",
            ts_utc=_utc(14, 30),
            volume=0,
            trade_count=0,
            halt_count=0,
            feed_venue="iex_tops",
            ingested_at_utc=_utc(14, 32),
        )


# ---------------------------------------------------------------------------
# Stream 3b: EquitySplitEnvelope (equity_split.v1, ADR-00007 Stage 7a)
# ---------------------------------------------------------------------------


def test_ratio_to_split_fraction_exact_and_rejected_cases() -> None:
    assert ratio_to_split_fraction(10.0) == (10, 1)
    assert ratio_to_split_fraction(4) == (4, 1)
    assert ratio_to_split_fraction(1.5) == (3, 2)
    assert ratio_to_split_fraction(0.125) == (1, 8)
    assert ratio_to_split_fraction(0.3333333) == (1, 3)
    assert ratio_to_split_fraction(1.05) == (21, 20)

    for bad_val in (0.0, -2.0, 1.0, float("nan"), float("inf")):
        with pytest.raises(ValueError):
            ratio_to_split_fraction(bad_val)

    with pytest.raises(ValueError):
        ratio_to_split_fraction(True)


def test_equity_split_envelope_forward_reverse_and_parquet_column_alignment() -> None:
    parquet_names = tuple(name for name, _ in EQUITY_SPLIT_PARQUET_COLUMNS)
    model_names = tuple(EquitySplitEnvelope.model_fields.keys())
    assert parquet_names == model_names

    fwd = EquitySplitEnvelope.from_ratio(
        symbol=" nvda ",
        cik="1045810",
        ex_date=date(2024, 6, 10),
        ratio=10.0,
        declared_date=date(2024, 5, 22),
        accepted_at_utc=_utc(20, 15),
        accession_number="0001045810-24-000123",
        source_provider="yfinance_actions",
        ingested_at_utc=_utc(21, 0),
    )
    assert fwd.schema_version == EQUITY_SPLIT_SCHEMA_VERSION
    assert fwd.symbol == "NVDA"
    assert fwd.cik == "0001045810"
    assert (fwd.split_numerator, fwd.split_denominator) == (10, 1)
    assert fwd.split_factor == pytest.approx(10.0)
    assert fwd.split_type == "FORWARD_SPLIT"

    # Unreduced fraction input auto-reduces via from_fraction; retrospective declared_date > ex_date allowed
    rev = EquitySplitEnvelope.from_fraction(
        symbol="ge",
        cik=40545,
        ex_date=date(2021, 8, 2),
        split_numerator=2,
        split_denominator=16,
        declared_date=date(2022, 2, 11),  # retrospective 10-K XBRL filing date
        source_provider="sec_edgar_xbrl",
        ingested_at_utc=_utc(21, 5),
    )
    assert rev.symbol == "GE"
    assert rev.cik == "0000040545"
    assert (rev.split_numerator, rev.split_denominator) == (1, 8)
    assert rev.split_factor == pytest.approx(0.125)
    assert rev.split_type == "REVERSE_SPLIT"


def test_equity_split_envelope_rejects_unreduced_unity_or_mismatched_invariants() -> None:
    # Direct construction with unreduced 2:16 rejected
    with pytest.raises(ValidationError, match="reduced coprime"):
        EquitySplitEnvelope(
            symbol="GE",
            ex_date=date(2021, 8, 2),
            split_numerator=2,
            split_denominator=16,
            split_factor=0.125,
            split_type="REVERSE_SPLIT",
            source_provider="reference_table",
            ingested_at_utc=_utc(12, 0),
        )

    # 1:1 no-op rejected
    with pytest.raises(ValidationError, match="no-op"):
        EquitySplitEnvelope(
            symbol="AAPL",
            ex_date=date(2020, 8, 31),
            split_numerator=1,
            split_denominator=1,
            split_factor=1.0,
            split_type="FORWARD_SPLIT",
            source_provider="yfinance_actions",
            ingested_at_utc=_utc(12, 0),
        )

    # Mismatched split_type vs ratio rejected
    with pytest.raises(ValidationError, match="contradicts ratio"):
        EquitySplitEnvelope(
            symbol="AAPL",
            ex_date=date(2020, 8, 31),
            split_numerator=4,
            split_denominator=1,
            split_factor=4.0,
            split_type="REVERSE_SPLIT",
            source_provider="yfinance_actions",
            ingested_at_utc=_utc(12, 0),
        )

    # Mismatched split_factor rejected
    with pytest.raises(ValidationError, match="split_factor"):
        EquitySplitEnvelope(
            symbol="AAPL",
            ex_date=date(2020, 8, 31),
            split_numerator=4,
            split_denominator=1,
            split_factor=3.5,
            split_type="FORWARD_SPLIT",
            source_provider="yfinance_actions",
            ingested_at_utc=_utc(12, 0),
        )

    # Malformed accession_number rejected
    with pytest.raises(ValidationError, match="accession"):
        EquitySplitEnvelope.from_ratio(
            symbol="AAPL",
            ex_date=date(2020, 8, 31),
            ratio=4.0,
            accession_number="not-an-accession",
            source_provider="sec_edgar_8k",
            ingested_at_utc=_utc(12, 0),
        )


def test_massive_splits_provider_and_frozen_market_bar_v1_columns() -> None:
    assert len(MARKET_BAR_PARQUET_COLUMNS) == 19

    fwd = EquitySplitEnvelope.from_fraction(
        symbol="nvda",
        ex_date=date(2024, 6, 10),
        split_numerator=10,
        split_denominator=1,
        source_provider="massive_splits",
        ingested_at_utc=_utc(12, 0),
    )
    assert fwd.source_provider == "massive_splits"
    assert fwd.split_type == "FORWARD_SPLIT"
    assert (fwd.split_numerator, fwd.split_denominator) == (10, 1)

    rev = EquitySplitEnvelope.from_ratio(
        symbol="ge",
        ex_date=date(2021, 8, 2),
        ratio=0.125,
        source_provider="massive_splits",
        ingested_at_utc=_utc(12, 0),
    )
    assert rev.source_provider == "massive_splits"
    assert rev.split_type == "REVERSE_SPLIT"
    assert (rev.split_numerator, rev.split_denominator) == (1, 8)


# ---------------------------------------------------------------------------
# Stream 4: NEWS_PARQUET_COLUMNS & GdeltEventEnvelope (ADR-00011 Stage 11a)
# ---------------------------------------------------------------------------


def test_news_parquet_columns_match_model_fields_exact_order() -> None:
    parquet_names = tuple(name for name, _ in NEWS_PARQUET_COLUMNS)
    model_names = tuple(NewsEnvelope.model_fields.keys())
    assert len(NEWS_PARQUET_COLUMNS) == 10
    assert parquet_names == model_names


def test_gdelt_event_envelope_validation_normalization_and_columns() -> None:
    parquet_names = tuple(name for name, _ in GDELT_EVENT_PARQUET_COLUMNS)
    model_names = tuple(GdeltEventEnvelope.model_fields.keys())
    assert len(GDELT_EVENT_PARQUET_COLUMNS) == 30
    assert parquet_names == model_names

    evt = GdeltEventEnvelope(
        global_event_id=1084920011,
        event_date="2022-10-07",
        added_at_utc=_utc(14, 15),
        ingested_at_utc=_utc(14, 20),
        actor1_code=" usa ",
        actor1_name=" United States ",
        actor1_country_code=" usa ",
        actor1_type_code=" gov ",
        actor2_code=" chn ",
        actor2_name=" China ",
        actor2_country_code=" chn ",
        actor2_type_code=" bus ",
        is_root_event=True,
        event_code=" 163 ",
        event_base_code=" 163 ",
        event_root_code=" 16 ",
        quad_class=4,
        goldstein_scale=-8.0,
        num_mentions=42,
        num_sources=11,
        num_articles=38,
        avg_tone=-4.25,
        action_geo_type=1,
        action_geo_fullname=" China ",
        action_geo_country_code=" ch ",
        action_geo_adm1_code=" ch22 ",
        action_geo_lat=39.9042,
        action_geo_lon=116.4074,
        source_url=" https://example.org/export-controls ",
    )

    assert evt.schema_version == GDELT_EVENT_SCHEMA_VERSION
    assert evt.actor1_code == "USA"
    assert evt.actor1_name == "United States"
    assert evt.actor2_type_code == "BUS"
    assert evt.event_code == "163"
    assert evt.event_root_code == "16"
    assert evt.action_geo_country_code == "CH"
    assert evt.action_geo_adm1_code == "CH22"
    assert evt.source_url == "https://example.org/export-controls"


def test_gdelt_event_envelope_rejects_out_of_range_fields() -> None:
    base: dict[str, Any] = {
        "global_event_id": 12345,
        "event_date": "2022-10-07",
        "added_at_utc": _utc(14, 15),
        "ingested_at_utc": _utc(14, 20),
        "is_root_event": True,
        "event_code": "163",
        "event_root_code": "16",
        "quad_class": 4,
        "num_mentions": 10,
        "num_sources": 3,
        "num_articles": 8,
    }

    with pytest.raises(ValidationError, match="event_date"):
        GdeltEventEnvelope(**{**base, "event_date": "20221007"})

    with pytest.raises(ValidationError):
        GdeltEventEnvelope(**{**base, "quad_class": 5})

    with pytest.raises(ValidationError, match="goldstein_scale"):
        GdeltEventEnvelope(**{**base, "goldstein_scale": -12.0})

    with pytest.raises(ValidationError, match="avg_tone"):
        GdeltEventEnvelope(**{**base, "avg_tone": 105.0})

    with pytest.raises(ValidationError, match="action_geo_lat"):
        GdeltEventEnvelope(**{**base, "action_geo_lat": 95.0})

    with pytest.raises(ValidationError, match="action_geo_lon"):
        GdeltEventEnvelope(**{**base, "action_geo_lon": -190.0})

    with pytest.raises(ValidationError):
        GdeltEventEnvelope(**{**base, "global_event_id": 0})
