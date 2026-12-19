"""End-to-end offline tests for equity split Parquet emission, Kafka, & CLI runner (ADR-00007 Stage 7c)."""

from __future__ import annotations

from datetime import date, datetime, timezone
import json
from pathlib import Path
from typing import Iterable, List, Mapping, Optional, Sequence

import pyarrow.parquet as pq
import pytest

from collectors.contracts import (
    EQUITY_SPLIT_PARQUET_COLUMNS,
    EQUITY_SPLIT_SCHEMA_VERSION,
    EquitySplitEnvelope,
    InMemoryPublisher,
    verify_staging_manifest,
)
from collectors.market import (
    RawSplitActionRow,
    emit_equity_splits_staging_drop,
    load_cik_map_file,
    publish_equity_splits_to_kafka,
    stage_equity_splits,
)
from collectors.market.runner import main as runner_main
from collectors.sec.canon import SECFormType
from collectors.sec.client import EdgarClient, RawSecFiling


def _utc(year: int, month: int, day: int, hour: int = 20, minute: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, 0, tzinfo=timezone.utc)


def test_emit_equity_splits_parquet_manifest_and_kafka_round_trip(tmp_path: Path) -> None:
    ingest_ts = _utc(2026, 1, 15)
    splits = [
        EquitySplitEnvelope.from_ratio(
            symbol="NVDA",
            cik="0001045810",
            ex_date=date(2024, 6, 10),
            ratio=10.0,
            declared_date=date(2024, 5, 22),
            accepted_at_utc=_utc(2024, 5, 22, 20, 20),
            accession_number="0001045810-24-000110",
            source_provider="yfinance_actions",
            ingested_at_utc=ingest_ts,
        ),
        EquitySplitEnvelope.from_fraction(
            symbol="GE",
            cik="0000040545",
            ex_date=date(2021, 8, 2),
            split_numerator=1,
            split_denominator=8,
            source_provider="reference_table",
            ingested_at_utc=ingest_ts,
        ),
    ]

    staging_root = tmp_path / "drop"
    manifest_path, total = emit_equity_splits_staging_drop(
        staging_root,
        splits,
        batch_id="splits_batch_01",
        created_at_utc=ingest_ts,
    )
    assert total == 2
    manifest = verify_staging_manifest(manifest_path, staging_root=staging_root)
    assert manifest.stream == "market"
    assert len(manifest.artifacts) == 2

    expected_cols = tuple(name for name, _ in EQUITY_SPLIT_PARQUET_COLUMNS)
    read_back: List[EquitySplitEnvelope] = []
    for art in manifest.artifacts:
        assert art.envelope_schema_version == EQUITY_SPLIT_SCHEMA_VERSION
        table = pq.read_table(staging_root / art.relative_path)
        assert tuple(table.schema.names) == expected_cols
        assert table.num_rows == art.record_count
        for row in table.to_pylist():
            read_back.append(EquitySplitEnvelope.model_validate(row))

    assert [r.symbol for r in read_back] == ["GE", "NVDA"]
    assert read_back[1].accession_number == "0001045810-24-000110"

    pub = InMemoryPublisher()
    msgs = publish_equity_splits_to_kafka(splits, pub)
    assert len(msgs) == 2
    assert msgs[0].topic == "equity_splits_raw"
    assert msgs[0].key == b"NVDA"
    assert dict(msgs[0].headers)["schema_version"] == b"equity_split.v1"


def test_stage_equity_splits_orchestrates_yfinance_sec_and_reference(tmp_path: Path) -> None:
    def _stub_yf(symbols: Sequence[str]) -> Iterable[RawSplitActionRow]:
        assert "NVDA" in symbols
        return [RawSplitActionRow("NVDA", date(2024, 6, 10), 10.0)]

    companyfacts_nvda = {
        "cik": 1045810,
        "facts": {
            "us-gaap": {
                "StockholdersEquityNoteStockSplitConversionRatio1": {
                    "units": {
                        "pure": [
                            {
                                "end": "2024-06-07",
                                "val": 10.0,
                                "accn": "0001045810-24-000145",
                                "filed": "2024-08-28",
                            }
                        ]
                    }
                }
            }
        },
    }

    def _fake_http_get(
        url: str,
        headers: Mapping[str, str],
        timeout_seconds: float,
    ) -> bytes:
        assert "CIK0001045810.json" in url
        assert "User-Agent" in headers
        assert timeout_seconds > 0.0
        return json.dumps(companyfacts_nvda).encode("utf-8")

    class _StubEdgarBackend:
        def configure(self, *, user_agent: str, local_data_dir: Optional[Path]) -> None:
            pass

        def fetch_company_filings(
            self,
            identifier: str,
            forms: tuple[str, ...],
            *,
            start_date: Optional[date],
            end_date: Optional[date],
            limit: Optional[int],
        ) -> Sequence[object]:
            return ()

    class _StubEdgarWith8K(EdgarClient):
        def fetch_filings(
            self,
            identifier: str | int,
            forms: Sequence[str | SECFormType],
            *,
            start_date: Optional[date] = None,
            end_date: Optional[date] = None,
            limit: Optional[int] = None,
            include_exhibits: bool = True,
        ) -> List[RawSecFiling]:
            if str(identifier) == "0001045810":
                return [
                    RawSecFiling(
                        accession_number="0001045810-24-000110",
                        cik="0001045810",
                        ticker="NVDA",
                        company_name="NVIDIA CORP",
                        form_type="8-K",
                        filing_date=date(2024, 5, 22),
                        accepted_at_utc=_utc(2024, 5, 22, 20, 20),
                        items=("8.01",),
                        headline="NVIDIA 10-for-1 forward stock split",
                        full_text="10-for-1 forward stock split commencing June 10, 2024.",
                        raw_sections={},
                        exhibits=(),
                        source_url=None,
                    )
                ]
            return []

    edgar_with_8k = _StubEdgarWith8K(
        user_agent="CollectorsTest/0.1 (test@example.org)",
        http_get=_fake_http_get,
        backend=_StubEdgarBackend(),
    )

    ref_file = tmp_path / "ref.json"
    ref_file.write_text(
        json.dumps([{"symbol": "GE", "ex_date": "2021-08-02", "split_numerator": 1, "split_denominator": 8}]),
        encoding="utf-8",
    )

    pub = InMemoryPublisher()
    staging_root = tmp_path / "staged_splits"
    res = stage_equity_splits(
        staging_root,
        batch_id="combined_01",
        symbols=["NVDA"],
        cik_by_symbol={"NVDA": "1045810", "GE": "40545"},
        reference_path=ref_file,
        include_yfinance=True,
        include_sec_xbrl=True,
        include_sec_8k=True,
        split_fetcher=_stub_yf,
        edgar_client=edgar_with_8k,
        publisher=pub,
        ingested_at_utc=_utc(2026, 1, 15),
    )
    assert res.total_splits == 2
    assert len(pub.messages) == 2
    verified = verify_staging_manifest(res.manifest_path, staging_root=staging_root)
    assert sum(a.record_count for a in verified.artifacts) == 2


def test_splits_cli_subcommand_with_sec_company_tickers_cik_map(tmp_path: Path) -> None:
    sec_tickers_file = tmp_path / "company_tickers.json"
    sec_tickers_file.write_text(
        json.dumps(
            {
                "0": {"cik_str": 1045810, "ticker": "NVDA", "title": "NVIDIA CORP"},
                "1": {"cik_str": 40545, "ticker": "GE", "title": "GENERAL ELECTRIC CO"},
            }
        ),
        encoding="utf-8",
    )
    parsed_map = load_cik_map_file(sec_tickers_file)
    assert parsed_map == {"NVDA": "0001045810", "GE": "0000040545"}

    ref_file = tmp_path / "archival.json"
    ref_file.write_text(
        json.dumps([{"symbol": "GE", "ex_date": "2021-08-02", "ratio": 0.125}]),
        encoding="utf-8",
    )
    out_dir = tmp_path / "cli_drop"
    rc = runner_main(
        [
            "splits",
            "--no-yfinance",
            "--reference-path",
            str(ref_file),
            "--cik-map-file",
            str(sec_tickers_file),
            "--staging-root",
            str(out_dir),
            "--batch-id",
            "cli_batch_01",
        ]
    )
    assert rc == 0
    manifest = verify_staging_manifest(out_dir / "manifest.json", staging_root=out_dir)
    table = pq.read_table(out_dir / manifest.artifacts[0].relative_path)
    rows = table.to_pylist()
    assert len(rows) == 1
    assert rows[0]["symbol"] == "GE"
    assert rows[0]["cik"] == "0000040545"

    with pytest.raises(ValueError, match="requires symbols"):
        stage_equity_splits(tmp_path / "empty", batch_id="b", include_yfinance=False)
