"""Offline unit tests for lossless historical news archive normalizers (ADR-00005 Stage 5b)."""

from __future__ import annotations

from contextlib import contextmanager
import csv
from datetime import date, datetime, timezone
import io
import json
from pathlib import Path
from typing import Iterator, List, TextIO

import pytest

from collectors.contracts.news import NEWS_SCHEMA_VERSION
from collectors.news import (
    DEFAULT_FNSPID_PROVIDER,
    DEFAULT_SEC_8K_PROVIDER,
    NewsArchiveFilter,
    iter_csv_news_envelopes,
    iter_fnspid_parquet_envelopes,
    iter_http_csv_news_envelopes,
    iter_jsonl_news_envelopes,
    iter_staged_8k_news_envelopes,
    normalize_archive_record,
)


def _utc(year: int = 2026, month: int = 1, day: int = 15, hour: int = 12) -> datetime:
    return datetime(year, month, day, hour, 0, 0, tzinfo=timezone.utc)


def test_normalize_archive_record_supports_fnspid_aliases_without_editorial_filtering() -> None:
    ingested = _utc()
    fnspid_row = {
        "Date": "2020-03-16 14:30:00 UTC",
        "Article_title": "Motley Fool: Tiny Stub Headline",
        "Article": "Short 5 word stub. Disclosure: Motley Fool recommends BUY.",
        "Stock_symbol": "aapl, tsm",
        "Url": "https://example.com/fnspid/1",
        "Publisher": "Motley Fool",
    }

    env = normalize_archive_record(fnspid_row, default_provider=DEFAULT_FNSPID_PROVIDER, ingested_at_utc=ingested)
    assert env is not None
    assert env.schema_version == NEWS_SCHEMA_VERSION
    assert env.source_provider == "motley fool"
    assert env.published_at_utc == datetime(2020, 3, 16, 14, 30, 0, tzinfo=timezone.utc)
    assert env.headline == "Motley Fool: Tiny Stub Headline"
    assert env.body == fnspid_row["Article"]  # Lossless: zero clickbait/word-count/disclaimer filtering
    assert env.tickers == ("AAPL", "TSM")
    assert env.source_url == "https://example.com/fnspid/1"
    assert env.verify_source_hash() is True

    # Date-only string stamps 00:00:00Z cleanly
    date_only = normalize_archive_record(
        {"title": "Supply disruption", "date": "2022-07-04", "ticker": "NVDA"},
        default_provider=DEFAULT_FNSPID_PROVIDER,
        ingested_at_utc=ingested,
    )
    assert date_only is not None
    assert date_only.published_at_utc == datetime(2022, 7, 4, 0, 0, 0, tzinfo=timezone.utc)
    assert date_only.source_provider == DEFAULT_FNSPID_PROVIDER
    assert date_only.body == ""

    # Strictly invalid records missing headline or timestamp return None
    assert normalize_archive_record({"title": "", "date": "2022-07-04"}, ingested_at_utc=ingested) is None
    assert normalize_archive_record({"title": "No Date"}, ingested_at_utc=ingested) is None
    assert normalize_archive_record({"title": "Bad Date", "date": "not-a-date"}, ingested_at_utc=ingested) is None


def test_iter_jsonl_and_csv_news_envelopes(tmp_path: Path) -> None:
    ingested = _utc()
    jsonl_path = tmp_path / "fnspid.jsonl"
    jsonl_path.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "title": "Wafer fab expansion announced",
                        "text": "Capex raised to $40B.",
                        "published_at": "2023-05-10T09:15:00-04:00",
                        "ticker_symbols": ["TSM", "AAPL"],
                        "id": "rec-1",
                    }
                ),
                "",
                json.dumps({"title": "Missing date skipped"}),
                json.dumps(
                    {
                        "headline": "Port strike halts container shipments",
                        "body": "West coast terminals closed for 72 hours.",
                        "published": 1700000000,
                        "ticker": "WMT",
                        "source": "Reuters",
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    jsonl_envs = list(iter_jsonl_news_envelopes(jsonl_path, ingested_at_utc=ingested))
    assert len(jsonl_envs) == 2
    assert jsonl_envs[0].external_id == "rec-1"
    assert jsonl_envs[0].published_at_utc == datetime(2023, 5, 10, 13, 15, 0, tzinfo=timezone.utc)
    assert jsonl_envs[0].tickers == ("TSM", "AAPL")
    assert jsonl_envs[1].source_provider == "reuters"

    csv_path = tmp_path / "fnspid.csv"
    with csv_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["Date", "Article_title", "Article", "Stock_symbol", "Url"])
        writer.writeheader()
        writer.writerow(
            {
                "Date": "2021-11-01",
                "Article_title": "Auto chip shortage persists",
                "Article": "Foundries operating at 100% capacity.",
                "Stock_symbol": "F",
                "Url": "https://example.com/auto",
            }
        )
    csv_envs = list(iter_csv_news_envelopes(csv_path, ingested_at_utc=ingested))
    assert len(csv_envs) == 1
    assert csv_envs[0].tickers == ("F",)
    assert csv_envs[0].source_provider == DEFAULT_FNSPID_PROVIDER


def test_iter_staged_8k_news_envelopes_handles_single_array_and_directory(tmp_path: Path) -> None:
    ingested = _utc()
    dir_8k = tmp_path / "8k_catalog"
    dir_8k.mkdir()

    (dir_8k / "a_single.json").write_text(
        json.dumps(
            {
                "doc_id": "0000320193-24-000101",
                "ticker": "AAPL",
                "headline": "Form 8-K Item 8.01 Supply Update",
                "content": "Assembly plant temporarily paused.",
                "filing_timestamp": "2024-09-05T16:20:00-04:00",
            }
        ),
        encoding="utf-8",
    )
    (dir_8k / "b_catalog.json").write_text(
        json.dumps(
            {
                "records": [
                    {
                        "accession_number": "0001045810-24-000202",
                        "ticker": "NVDA",
                        "headline": "Form 8-K Item 1.01 Material Agreement",
                        "content": "Long-term packaging substrate supply contract.",
                        "filing_date": "2024-10-12",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    envelopes = list(iter_staged_8k_news_envelopes(dir_8k, ingested_at_utc=ingested))
    assert len(envelopes) == 2
    assert all(e.source_provider == DEFAULT_SEC_8K_PROVIDER for e in envelopes)
    assert envelopes[0].external_id == "0000320193-24-000101"
    assert envelopes[0].published_at_utc == datetime(2024, 9, 5, 20, 20, 0, tzinfo=timezone.utc)
    assert envelopes[1].external_id == "0001045810-24-000202"
    assert envelopes[1].tickers == ("NVDA",)


def test_iter_fnspid_parquet_envelopes_streams_real_parquet(tmp_path: Path) -> None:
    pyarrow = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    parquet_path = tmp_path / "fnspid_sample.parquet"
    table = pyarrow.table(
        {
            "Date": ["2020-04-01 10:00:00 UTC", "2020-04-02"],
            "Article_title": ["Refinery outage reported", "Pipeline capacity restored"],
            "Article": ["Gulf Coast unit shut down.", "Full flow resumed."],
            "Stock_symbol": ["XOM", "CVX"],
            "Publisher": ["WireA", "WireB"],
            "Url": ["https://example.com/1", "https://example.com/2"],
        }
    )
    pq.write_table(table, parquet_path)

    envelopes = list(iter_fnspid_parquet_envelopes(parquet_path, batch_size=1, ingested_at_utc=_utc()))
    assert len(envelopes) == 2
    assert [e.tickers for e in envelopes] == [("XOM",), ("CVX",)]
    assert [e.source_provider for e in envelopes] == ["wirea", "wireb"]
    assert all(e.verify_source_hash() for e in envelopes)

    with pytest.raises(ValueError, match="batch_size"):
        list(iter_fnspid_parquet_envelopes(parquet_path, batch_size=0))
    with pytest.raises(FileNotFoundError):
        list(iter_fnspid_parquet_envelopes(tmp_path / "missing.parquet"))


def test_news_archive_filter_clips_dates_symbols_and_ignores_redundant_summaries(
    tmp_path: Path,
) -> None:
    ingested = _utc()
    archive_filter = NewsArchiveFilter.build(
        start_date=date(2019, 1, 1),
        end_date=date(2023, 12, 31),
        symbols=("aapl", "nvda"),
    )

    csv_path = tmp_path / "nasdaq_exteral_data.csv"
    fieldnames = [
        "Date",
        "Article_title",
        "Stock_symbol",
        "Url",
        "Publisher",
        "Article",
        "Lsa_summary",
        "Luhn_summary",
        "Textrank_summary",
        "Lexrank_summary",
    ]
    with csv_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        # Out-of-window date (2017)
        writer.writerow(
            {
                "Date": "2017-12-31 00:00:00 UTC",
                "Article_title": "Too early",
                "Stock_symbol": "AAPL",
                "Url": "https://example.com/old",
                "Publisher": "Nasdaq",
                "Article": "Old article body.",
                "Lsa_summary": "Redundant LSA summary",
                "Luhn_summary": "Redundant Luhn summary",
                "Textrank_summary": "Redundant TextRank summary",
                "Lexrank_summary": "Redundant LexRank summary",
            }
        )
        # Non-matching symbol
        writer.writerow(
            {
                "Date": "2022-05-01 00:00:00 UTC",
                "Article_title": "Wrong ticker",
                "Stock_symbol": "ZZZZ",
                "Url": "https://example.com/other",
                "Publisher": "Nasdaq",
                "Article": "Other company body.",
                "Lsa_summary": "Redundant",
            }
        )
        # Matching row with co-mentioned ticker (must preserve full tickers tuple & drop summary bloat)
        writer.writerow(
            {
                "Date": "2022-10-07 00:00:00 UTC",
                "Article_title": "Chip export controls hit GPU supply",
                "Stock_symbol": "nvda, tsm",
                "Url": "https://example.com/match",
                "Publisher": "Benzinga",
                "Article": "Export rules restrict high-end accelerators.",
                "Lsa_summary": "LSA noise",
                "Luhn_summary": "Luhn noise",
                "Textrank_summary": "TextRank noise",
                "Lexrank_summary": "LexRank noise",
            }
        )

    envs = list(
        iter_csv_news_envelopes(
            csv_path,
            ingested_at_utc=ingested,
            archive_filter=archive_filter,
        )
    )
    assert len(envs) == 1
    assert envs[0].headline == "Chip export controls hit GPU supply"
    assert envs[0].body == "Export rules restrict high-end accelerators."
    assert envs[0].tickers == ("NVDA", "TSM")
    assert envs[0].source_provider == "benzinga"

    with pytest.raises(ValueError, match="start_date"):
        NewsArchiveFilter.build(start_date=date(2024, 1, 1), end_date=date(2023, 1, 1))
    with pytest.raises(ValueError, match="non-empty ticker"):
        NewsArchiveFilter.build(symbols=("  ", ""))


def test_iter_http_csv_news_envelopes_streams_via_injectable_opener() -> None:
    csv_payload = (
        "Date,Article_title,Stock_symbol,Url,Publisher,Article\n"
        "2018-07-06 00:00:00 UTC,Tariffs take effect,CAT,https://example.com/1,Nasdaq,Section 301 tariffs begin.\n"
        "2024-02-01 00:00:00 UTC,Post-window row,CAT,https://example.com/2,Nasdaq,After cutoff.\n"
    )
    requested: List[tuple[str, float]] = []

    @contextmanager
    def _stub_opener(url: str, timeout_seconds: float) -> Iterator[TextIO]:
        requested.append((url, timeout_seconds))
        yield io.StringIO(csv_payload)

    flt = NewsArchiveFilter.build(
        start_date=date(2018, 1, 1),
        end_date=date(2023, 12, 31),
        symbols=("CAT",),
    )
    envs = list(
        iter_http_csv_news_envelopes(
            "https://example.org/fnspid/All_external.csv",
            ingested_at_utc=_utc(),
            archive_filter=flt,
            timeout_seconds=15.0,
            stream_opener=_stub_opener,
        )
    )
    assert requested == [("https://example.org/fnspid/All_external.csv", 15.0)]
    assert len(envs) == 1
    assert envs[0].tickers == ("CAT",)
    assert envs[0].published_at_utc == datetime(2018, 7, 6, 0, 0, 0, tzinfo=timezone.utc)

    with pytest.raises(ValueError, match="http://"):
        list(iter_http_csv_news_envelopes("ftp://example.org/bad.csv", stream_opener=_stub_opener))
    with pytest.raises(ValueError, match="timeout_seconds"):
        list(
            iter_http_csv_news_envelopes(
                "https://example.org/ok.csv",
                timeout_seconds=0.0,
                stream_opener=_stub_opener,
            )
        )
