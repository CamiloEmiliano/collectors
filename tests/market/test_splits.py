"""Offline unit tests for multi-source equity split adapters & reconciler (ADR-00007 Stage 7b)."""

from __future__ import annotations

from datetime import date, datetime, timezone
import json
from pathlib import Path
import sys
import types
from typing import Iterable, List, Sequence

import pytest

from collectors.contracts.market import EquitySplitEnvelope
from collectors.contracts.sec import SecFilingEnvelope
from collectors.market.splits import (
    RawSplitActionRow,
    extract_sec_8k_splits,
    extract_sec_xbrl_splits,
    fetch_yfinance_splits,
    load_reference_splits,
    reconcile_equity_splits,
)
from collectors.sec.client import RawSecFiling


def _utc(year: int, month: int, day: int, hour: int = 20, minute: int = 30) -> datetime:
    return datetime(year, month, day, hour, minute, 0, tzinfo=timezone.utc)


def test_fetch_yfinance_splits_normalizes_filters_and_attaches_ciks() -> None:
    def _stub_fetcher(symbols: Sequence[str]) -> Iterable[RawSplitActionRow]:
        assert symbols == ("NVDA", "GE")
        return [
            RawSplitActionRow("NVDA", date(2021, 7, 20), 4.0),
            RawSplitActionRow("NVDA", date(2024, 6, 10), 10.0),
            RawSplitActionRow("NVDA", date(2024, 7, 1), 1.0),  # 1:1 no-op skipped
            RawSplitActionRow("GE", date(2021, 8, 2), 0.125),
            RawSplitActionRow("OTHER", date(2024, 1, 1), 2.0),  # excluded symbol
        ]

    splits = fetch_yfinance_splits(
        ["nvda", "GE", "nvda"],
        start_date=date(2021, 8, 1),
        end_date=date(2024, 12, 31),
        cik_by_symbol={"nvda": 1045810, "GE": "0000040545"},
        ingested_at_utc=_utc(2026, 1, 15),
        fetcher=_stub_fetcher,
    )
    assert len(splits) == 2
    ge_split, nvda_split = splits
    assert ge_split.symbol == "GE"
    assert ge_split.cik == "0000040545"
    assert (ge_split.split_numerator, ge_split.split_denominator) == (1, 8)
    assert ge_split.split_type == "REVERSE_SPLIT"

    assert nvda_split.symbol == "NVDA"
    assert nvda_split.cik == "0001045810"
    assert (nvda_split.split_numerator, nvda_split.split_denominator) == (10, 1)
    assert nvda_split.split_type == "FORWARD_SPLIT"

    with pytest.raises(ValueError, match="symbols must contain"):
        fetch_yfinance_splits([], fetcher=_stub_fetcher)

    with pytest.raises(ValueError, match="end_date"):
        fetch_yfinance_splits(
            ["NVDA"],
            start_date=date(2024, 6, 1),
            end_date=date(2024, 5, 1),
            fetcher=_stub_fetcher,
        )


def test_extract_sec_xbrl_splits_keeps_earliest_comparative_footnote() -> None:
    companyfacts = {
        "cik": 1045810,
        "entityName": "NVIDIA CORP",
        "facts": {
            "us-gaap": {
                "StockholdersEquityNoteStockSplitConversionRatio1": {
                    "units": {
                        "pure": [
                            {
                                "end": "2024-06-07",
                                "val": 10.0,
                                "accn": "0001045810-25-000014",
                                "fy": 2025,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2025-02-26",
                            },
                            {
                                "end": "2024-06-07",
                                "val": 10.0,
                                "accn": "0001045810-24-000145",
                                "fy": 2025,
                                "fp": "Q2",
                                "form": "10-Q",
                                "filed": "2024-08-28",
                            },
                            {
                                "end": "2023-01-01",
                                "val": 1.0,
                                "accn": "0001045810-23-000001",
                                "filed": "2023-02-20",
                            },
                        ]
                    }
                }
            }
        },
    }
    raw_bytes = json.dumps(companyfacts).encode("utf-8")
    extracted = extract_sec_xbrl_splits(
        raw_bytes,
        symbol="NVDA",
        ingested_at_utc=_utc(2026, 1, 15),
    )
    assert len(extracted) == 1
    rec = extracted[0]
    assert rec.symbol == "NVDA"
    assert rec.cik == "0001045810"
    assert rec.ex_date == date(2024, 6, 7)
    assert rec.declared_date == date(2024, 8, 28)
    assert rec.accession_number == "0001045810-24-000145"
    assert rec.source_provider == "sec_edgar_xbrl"


def test_extract_sec_8k_splits_forward_word_and_reverse_numeric() -> None:
    fwd_8k = RawSecFiling(
        accession_number="0001045810-24-000110",
        cik="0001045810",
        ticker="NVDA",
        company_name="NVIDIA CORP",
        form_type="8-K",
        filing_date=date(2024, 5, 22),
        accepted_at_utc=_utc(2024, 5, 22, 20, 20),
        items=("Item 8.01",),
        headline="NVIDIA Announces Ten-for-One Forward Stock Split",
        full_text=(
            "NVIDIA announced a ten-for-one forward stock split of NVIDIA's issued common stock, "
            "with trading on a split-adjusted basis commencing June 10, 2024."
        ),
        raw_sections={},
        exhibits=(),
        source_url=None,
    )
    rev_8k = SecFilingEnvelope.build(
        accession_number="0000040545-21-000055",
        cik="40545",
        ticker="GE",
        company_name="GENERAL ELECTRIC CO",
        form_type="8-K",
        filing_date=date(2021, 7, 30),
        accepted_at_utc=_utc(2021, 7, 30, 21, 0),
        ingested_at_utc=_utc(2026, 1, 15),
        items=("5.03",),
        headline="GE Completes 1-for-8 Reverse Stock Split",
        raw_sections={
            "Item 5.03": (
                "General Electric filed a charter amendment to effect a 1-for-8 reverse stock split, "
                "effective as of 2021-08-02."
            )
        },
    )
    # Non-split 8-K and ambiguous split without effective date must be skipped cleanly
    no_date_8k = RawSecFiling(
        accession_number="0000320193-24-000001",
        cik="0000320193",
        ticker="AAPL",
        company_name="APPLE INC",
        form_type="8-K",
        filing_date=date(2024, 5, 1),
        accepted_at_utc=_utc(2024, 5, 1),
        items=("8.01",),
        headline="Board evaluates potential 2-for-1 stock split",
        full_text="The Board discussed a potential 2-for-1 stock split subject to future approval.",
        raw_sections={},
        exhibits=(),
        source_url=None,
    )

    results = extract_sec_8k_splits(
        [fwd_8k, rev_8k, no_date_8k],
        ingested_at_utc=_utc(2026, 1, 15),
    )
    assert len(results) == 2
    ge_rec, nvda_rec = results
    assert ge_rec.symbol == "GE"
    assert (ge_rec.split_numerator, ge_rec.split_denominator) == (1, 8)
    assert ge_rec.split_type == "REVERSE_SPLIT"
    assert ge_rec.ex_date == date(2021, 8, 2)
    assert ge_rec.declared_date == date(2021, 7, 30)

    assert nvda_rec.symbol == "NVDA"
    assert (nvda_rec.split_numerator, nvda_rec.split_denominator) == (10, 1)
    assert nvda_rec.ex_date == date(2024, 6, 10)
    assert nvda_rec.declared_date == date(2024, 5, 22)
    assert nvda_rec.accepted_at_utc == _utc(2024, 5, 22, 20, 20)


def test_load_reference_splits_and_reconcile_preserves_dual_class_and_enriches_sec(
    tmp_path: Path,
) -> None:
    ingest_ts = _utc(2026, 1, 15)
    ref_jsonl = tmp_path / "delisted_splits.jsonl"
    ref_rows = [
        {
            "symbol": "AIG",
            "cik": "5272",
            "ex_date": "2009-07-01",
            "split_numerator": 1,
            "split_denominator": 20,
            "declared_date": "2009-06-30",
        },
        {
            "symbol": "CIT",
            "ex_date": "2009-12-10",
            "ratio": 0.25,
        },
    ]
    ref_jsonl.write_text("\n".join(json.dumps(r) for r in ref_rows) + "\n", encoding="utf-8")
    loaded_ref = load_reference_splits(ref_jsonl, ingested_at_utc=ingest_ts)
    assert len(loaded_ref) == 2
    assert loaded_ref[0].symbol == "AIG"
    assert loaded_ref[0].cik == "0000005272"
    assert loaded_ref[1].split_numerator == 1 and loaded_ref[1].split_denominator == 4

    # Reconcile:
    # 1. NVDA yfinance ex_date=2024-06-10 + XBRL period instant 2024-06-07 + 8-K 2024-06-10 -> 1 enriched record!
    # 2. Alphabet dual-class GOOGL and GOOG sharing CIK 0001652044 on 2022-07-18 -> 2 DISTINCT records!
    yf_nvda = EquitySplitEnvelope.from_ratio(
        symbol="NVDA",
        ex_date=date(2024, 6, 10),
        ratio=10.0,
        source_provider="yfinance_actions",
        ingested_at_utc=ingest_ts,
    )
    sec_8k_nvda = EquitySplitEnvelope.from_ratio(
        symbol="NVDA",
        cik="0001045810",
        ex_date=date(2024, 6, 10),
        ratio=10.0,
        declared_date=date(2024, 5, 22),
        accepted_at_utc=_utc(2024, 5, 22, 20, 20),
        accession_number="0001045810-24-000110",
        source_provider="sec_edgar_8k",
        ingested_at_utc=ingest_ts,
    )
    sec_xbrl_nvda = EquitySplitEnvelope.from_ratio(
        symbol="NVDA",
        cik="0001045810",
        ex_date=date(2024, 6, 7),
        ratio=10.0,
        declared_date=date(2024, 8, 28),
        accession_number="0001045810-24-000145",
        source_provider="sec_edgar_xbrl",
        ingested_at_utc=ingest_ts,
    )
    googl = EquitySplitEnvelope.from_ratio(
        symbol="GOOGL",
        cik="0001652044",
        ex_date=date(2022, 7, 18),
        ratio=20.0,
        source_provider="yfinance_actions",
        ingested_at_utc=ingest_ts,
    )
    goog = EquitySplitEnvelope.from_ratio(
        symbol="GOOG",
        cik="0001652044",
        ex_date=date(2022, 7, 18),
        ratio=20.0,
        source_provider="yfinance_actions",
        ingested_at_utc=ingest_ts,
    )

    merged = reconcile_equity_splits([sec_xbrl_nvda, yf_nvda, sec_8k_nvda, goog, googl])
    assert [m.symbol for m in merged] == ["GOOG", "GOOGL", "NVDA"]
    nvda_merged = merged[2]
    assert nvda_merged.ex_date == date(2024, 6, 10)
    assert nvda_merged.source_provider == "yfinance_actions"
    assert nvda_merged.cik == "0001045810"
    assert nvda_merged.declared_date == date(2024, 5, 22)
    assert nvda_merged.accepted_at_utc == _utc(2024, 5, 22, 20, 20)
    assert nvda_merged.accession_number == "0001045810-24-000110"


def test_extract_sec_xbrl_splits_collapses_quarterly_restatement_echoes_and_reconcile_filters_orphans() -> None:
    ingest_ts = _utc(2026, 1, 15)
    # Simulate TSLA 3:1 split in Aug 2022 echoed across Q3 2022..Q2 2023 XBRL period ends
    companyfacts_tsla = {
        "cik": 1318605,
        "facts": {
            "us-gaap": {
                "StockholdersEquityNoteStockSplitConversionRatio1": {
                    "units": {
                        "pure": [
                            {"end": "2022-09-30", "val": 3.0, "accn": "0000950170-22-001001", "filed": "2022-10-24"},
                            {"end": "2022-12-31", "val": 3.0, "accn": "0000950170-23-001002", "filed": "2023-01-31"},
                            {"end": "2023-03-31", "val": 3.0, "accn": "0000950170-23-001003", "filed": "2023-04-24"},
                        ]
                    }
                }
            }
        },
    }
    xbrl_tsla = extract_sec_xbrl_splits(
        companyfacts_tsla,
        symbol="TSLA",
        start_date=date(2022, 9, 1),
        end_date=date(2025, 12, 31),
        ingested_at_utc=ingest_ts,
    )
    assert len(xbrl_tsla) == 1
    assert xbrl_tsla[0].ex_date == date(2022, 9, 30)

    # Quarter-end XBRL fact 20 days after yfinance ex_date merges into yfinance anchor;
    # orphan SEC echo for an authoritative symbol (TSLA) is suppressed.
    yf_nvda = EquitySplitEnvelope.from_ratio(
        symbol="NVDA",
        ex_date=date(2024, 6, 10),
        ratio=10.0,
        source_provider="yfinance_actions",
        ingested_at_utc=ingest_ts,
    )
    xbrl_nvda_qtr = EquitySplitEnvelope.from_ratio(
        symbol="NVDA",
        cik="0001045810",
        ex_date=date(2024, 6, 30),
        ratio=10.0,
        declared_date=date(2024, 8, 28),
        accession_number="0001045810-24-000145",
        source_provider="sec_edgar_xbrl",
        ingested_at_utc=ingest_ts,
    )
    merged = reconcile_equity_splits(
        [yf_nvda, xbrl_nvda_qtr, *xbrl_tsla],
        authoritative_symbols=("NVDA", "TSLA"),
    )
    assert len(merged) == 1
    assert merged[0].symbol == "NVDA"
    assert merged[0].ex_date == date(2024, 6, 10)
    assert merged[0].accession_number == "0001045810-24-000145"


def test_reconcile_massive_splits_priority_and_reference_table_loading(tmp_path: Path) -> None:
    ingest_ts = _utc(2026, 1, 15)
    massive_nvda = EquitySplitEnvelope.from_ratio(
        symbol="NVDA",
        ex_date=date(2024, 6, 10),
        ratio=10.0,
        source_provider="massive_splits",
        ingested_at_utc=ingest_ts,
    )
    yf_nvda = EquitySplitEnvelope.from_ratio(
        symbol="NVDA",
        ex_date=date(2024, 6, 10),
        ratio=10.0,
        source_provider="yfinance_actions",
        ingested_at_utc=ingest_ts,
    )
    sec_8k_nvda = EquitySplitEnvelope.from_ratio(
        symbol="NVDA",
        cik="0001045810",
        ex_date=date(2024, 6, 10),
        ratio=10.0,
        declared_date=date(2024, 5, 22),
        accepted_at_utc=_utc(2024, 5, 22, 20, 20),
        accession_number="0001045810-24-000110",
        source_provider="sec_edgar_8k",
        ingested_at_utc=ingest_ts,
    )
    sec_xbrl_nvda = EquitySplitEnvelope.from_ratio(
        symbol="NVDA",
        cik="0001045810",
        ex_date=date(2024, 6, 30),
        ratio=10.0,
        declared_date=date(2024, 8, 28),
        accession_number="0001045810-24-000145",
        source_provider="sec_edgar_xbrl",
        ingested_at_utc=ingest_ts,
    )

    merged = reconcile_equity_splits([sec_xbrl_nvda, yf_nvda, sec_8k_nvda, massive_nvda])
    assert len(merged) == 1
    assert merged[0].source_provider == "massive_splits"
    assert merged[0].ex_date == date(2024, 6, 10)
    assert merged[0].cik == "0001045810"
    assert merged[0].declared_date == date(2024, 5, 22)
    assert merged[0].accepted_at_utc == _utc(2024, 5, 22, 20, 20)
    assert merged[0].accession_number == "0001045810-24-000110"

    # Explicit reference_table override still outranks massive_splits on the same split
    ref_nvda = EquitySplitEnvelope.from_ratio(
        symbol="NVDA",
        ex_date=date(2024, 6, 10),
        ratio=10.0,
        source_provider="reference_table",
        ingested_at_utc=ingest_ts,
    )
    merged_with_ref = reconcile_equity_splits([massive_nvda, ref_nvda, yf_nvda])
    assert len(merged_with_ref) == 1
    assert merged_with_ref[0].source_provider == "reference_table"

    # load_reference_splits accepts records tagged source_provider="massive_splits"
    ref_file = tmp_path / "massive_splits.json"
    ref_file.write_text(
        json.dumps(
            [
                {
                    "symbol": "NVDA",
                    "ex_date": "2024-06-10",
                    "split_numerator": 10,
                    "split_denominator": 1,
                    "source_provider": "massive_splits",
                }
            ]
        ),
        encoding="utf-8",
    )
    loaded = load_reference_splits(ref_file, ingested_at_utc=ingest_ts)
    assert len(loaded) == 1
    assert loaded[0].source_provider == "massive_splits"
    assert loaded[0].symbol == "NVDA"
    assert (loaded[0].split_numerator, loaded[0].split_denominator) == (10, 1)


def test_default_yfinance_splits_fetcher_translates_class_share_symbol(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queried: List[str] = []

    class _FakeSeries:
        empty = False

        def items(self) -> Iterable[tuple[date, float]]:
            return [(date(2010, 1, 21), 50.0)]

    class _FakeTicker:
        def __init__(self, sym: str) -> None:
            queried.append(sym)
            self.splits = _FakeSeries()

    fake_yf = types.ModuleType("yfinance")
    fake_yf.Ticker = _FakeTicker  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "yfinance", fake_yf)

    splits = fetch_yfinance_splits(["BRK.B"])
    assert queried == ["BRK-B"]
    assert len(splits) == 1
    assert splits[0].symbol == "BRK.B"
    assert (splits[0].split_numerator, splits[0].split_denominator) == (50, 1)
