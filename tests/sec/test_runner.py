"""Offline unit tests for resumable SEC EDGAR batch staging runner & CLI (ADR-00009)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
import json
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import pytest

from collectors.contracts.kafka import InMemoryPublisher
from collectors.contracts.sec import SEC_SCHEMA_VERSION
from collectors.contracts.staging import verify_staging_manifest
from collectors.sec.client import EdgarClient
from collectors.sec.emitter import (
    SEC_COMPANYFACTS_SCHEMA_VERSION,
    SEC_COMPANY_TICKERS_SCHEMA_VERSION,
    SEC_EXHIBIT_SIDECAR_SCHEMA_VERSION,
)
from collectors.sec.runner import (
    main,
    resolve_forms_list,
    resolve_identifier_list,
    stage_companyfacts,
    stage_sec_filings,
)


@dataclass
class _StubAttachment:
    document_type: str
    description: str
    document: str
    raw_text: str
    should_fail: bool = False

    def text(self) -> str:
        if self.should_fail:
            raise RuntimeError("corrupted binary attachment")
        return self.raw_text


@dataclass
class _StubFiling:
    accession_no: str
    cik: str
    ticker: Optional[str]
    company: str
    form: str
    filing_date: str
    acceptance_datetime: Any
    items: Sequence[str]
    raw_html: str
    attachments: Sequence[_StubAttachment]
    filing_url: str

    def html(self) -> str:
        return self.raw_html


class _MultiCompanyBackend:
    def __init__(self, by_ident: Mapping[str, Sequence[_StubFiling]], *, fail_on: Sequence[str] = ()) -> None:
        self._by_ident = dict(by_ident)
        self._fail_on = set(fail_on)
        self.calls: List[str] = []

    def configure(self, *, user_agent: str, local_data_dir: Optional[Path]) -> None:
        pass

    def fetch_company_filings(
        self,
        identifier: str,
        forms: Tuple[str, ...],
        *,
        start_date: Optional[date],
        end_date: Optional[date],
        limit: Optional[int],
    ) -> Sequence[Any]:
        self.calls.append(identifier)
        if identifier in self._fail_on:
            raise RuntimeError(f"EDGAR error for {identifier}")
        return list(self._by_ident.get(identifier, ()))


def _make_stub_client(
    by_ident: Mapping[str, Sequence[_StubFiling]],
    *,
    fail_on: Sequence[str] = (),
) -> Tuple[EdgarClient, _MultiCompanyBackend]:
    backend = _MultiCompanyBackend(by_ident, fail_on=fail_on)

    def _fake_http(url: str, headers: Mapping[str, str], timeout_seconds: float) -> bytes:
        if "company_tickers.json" in url:
            return b'{"0":{"cik_str":320193,"ticker":"AAPL","title":"Apple Inc."}}'
        return b'{"cik":320193,"entityName":"Apple Inc.","facts":{}}'

    client = EdgarClient(
        user_agent="TestSuite contact@example.org",
        backend=backend,
        http_get=_fake_http,
    )
    return client, backend


def test_resolve_identifier_and_forms_lists(tmp_path: Path) -> None:
    sym_file = tmp_path / "symbols.txt"
    sym_file.write_text("aapl, brk.b # comment\n320193\nTSM\n", encoding="utf-8")
    resolved = resolve_identifier_list(["nvda, AAPL"], sym_file)
    assert resolved == ("NVDA", "AAPL", "BRK-B", "0000320193", "TSM")

    forms = resolve_forms_list(["10-k, 20-f; 8-K", "6-K, 10-K"])
    assert forms == ("10-K", "20-F", "8-K", "6-K")

    with pytest.raises(ValueError, match="at least one"):
        resolve_identifier_list(["   "])


def test_stage_sec_filings_unified_manifest_resume_and_tamper_invalidation(tmp_path: Path) -> None:
    big_exhibit = "Long supply agreement clause. " * 4_500  # > 100 KiB sidecar spill
    aapl_filing = _StubFiling(
        accession_no="0000320193-25-000010",
        cik="320193",
        ticker=None,  # Exercises symbol-query ticker fallback -> "AAPL"
        company="Apple Inc.",
        form="10-K",
        filing_date="2025-11-01",
        acceptance_datetime=datetime(2025, 11, 1, 16, 30, 0),
        items=(),
        raw_html="<p>ITEM 1. BUSINESS</p><p>Global hardware design and manufacturing.</p>",
        attachments=(
            _StubAttachment("EX-10.1", "Supply Agreement", "ex10_1.htm", big_exhibit),
            _StubAttachment("EX-99.1", "Corrupted Exhibit", "bad.htm", "", should_fail=True),
        ),
        filing_url="https://www.sec.gov/Archives/edgar/data/320193/000032019325000010/aapl-10k.htm",
    )
    tsm_filing = _StubFiling(
        accession_no="0001046179-25-000004",
        cik="1046179",
        ticker=None,  # Exercises symbol-query ticker fallback -> "TSM"
        company="Taiwan Semiconductor Manufacturing Co., Ltd.",
        form="20-F",
        filing_date="2025-04-18",
        acceptance_datetime=datetime(2025, 4, 18, 6, 15, 0),
        items=(),
        raw_html="<p>ITEM 4. INFORMATION ON THE COMPANY</p><p>Dedicated semiconductor foundry.</p>",
        attachments=(),
        filing_url="https://www.sec.gov/Archives/edgar/data/1046179/000104617925000004/tsm-20f.htm",
    )

    client, backend = _make_stub_client({"AAPL": [aapl_filing], "TSM": [tsm_filing]})
    pub = InMemoryPublisher()
    staging_root = tmp_path / "staging_sec"
    ts = datetime(2026, 1, 10, 12, 0, tzinfo=timezone.utc)

    res1 = stage_sec_filings(
        staging_root,
        identifiers=("AAPL", "TSM"),
        forms=("10-K", "20-F", "8-K"),
        batch_id="sec-cohort-001",
        start_date=date(2025, 1, 1),
        end_date=date(2025, 12, 31),
        include_company_tickers=True,
        include_companyfacts=True,
        client=client,
        publisher=pub,
        created_at_utc=ts,
    )
    assert res1.manifest_path is not None
    assert res1.total_filings == 2
    assert res1.resumed_identifiers == ()
    assert res1.completed_identifiers == ("AAPL", "TSM")
    assert backend.calls == ["AAPL", "TSM"]
    assert len(pub.messages) == 2

    manifest = verify_staging_manifest(res1.manifest_path, staging_root=staging_root)
    schema_versions = {a.envelope_schema_version for a in manifest.artifacts}
    assert schema_versions == {
        SEC_SCHEMA_VERSION,
        SEC_EXHIBIT_SIDECAR_SCHEMA_VERSION,
        SEC_COMPANY_TICKERS_SCHEMA_VERSION,
        SEC_COMPANYFACTS_SCHEMA_VERSION,
    }

    # Verify ticker fallback stamped "AAPL" and "TSM" despite Filing.ticker=None
    aapl_env = json.loads(
        (staging_root / "filings" / "0000320193" / "0000320193-25-000010.json").read_text(encoding="utf-8")
    )
    assert aapl_env["ticker"] == "AAPL"
    assert len(aapl_env["exhibits"]) == 1  # corrupted EX-99.1 skipped cleanly

    # Second run with resume=True skips both already-verified identifiers (zero backend calls!)
    backend.calls.clear()
    res2 = stage_sec_filings(
        staging_root,
        identifiers=("AAPL", "TSM"),
        forms=("10-K", "20-F", "8-K"),
        batch_id="sec-cohort-002",
        start_date=date(2025, 1, 1),
        end_date=date(2025, 12, 31),
        client=client,
        created_at_utc=ts,
    )
    assert res2.resumed_identifiers == ("AAPL", "TSM")
    assert backend.calls == []

    # Corrupt TSM's staged JSON on disk -> resume detects SHA-256 mismatch and re-fetches ONLY TSM!
    tsm_path = staging_root / "filings" / "0001046179" / "0001046179-25-000004.json"
    tsm_path.write_text('{"tampered": true}', encoding="utf-8")
    backend.calls.clear()
    res3 = stage_sec_filings(
        staging_root,
        identifiers=("AAPL", "TSM"),
        forms=("10-K", "20-F", "8-K"),
        batch_id="sec-cohort-003",
        start_date=date(2025, 1, 1),
        end_date=date(2025, 12, 31),
        client=client,
        created_at_utc=ts,
    )
    assert res3.resumed_identifiers == ("AAPL",)
    assert backend.calls == ["TSM"]
    verify_staging_manifest(res3.manifest_path, staging_root=staging_root)  # type: ignore[arg-type]


def test_stage_sec_filings_continue_on_error_and_cli_subcommands(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ok_filing = _StubFiling(
        accession_no="0000320193-25-000099",
        cik="320193",
        ticker="AAPL",
        company="Apple Inc.",
        form="8-K",
        filing_date="2025-05-01",
        acceptance_datetime=datetime(2025, 5, 1, 16, 10, 0),
        items=("2.02",),
        raw_html="<p>Item 2.02 Results of Operations.</p>",
        attachments=(),
        filing_url="https://www.sec.gov/Archives/edgar/data/320193/000032019325000099/aapl-8k.htm",
    )
    client, _ = _make_stub_client({"AAPL": [ok_filing]}, fail_on=("BADTK",))

    res = stage_sec_filings(
        tmp_path / "err_drop",
        identifiers=("BADTK", "AAPL"),
        forms=("8-K",),
        batch_id="err-tolerant",
        continue_on_error=True,
        client=client,
    )
    assert res.failed_identifiers == ("BADTK",)
    assert res.completed_identifiers == ("AAPL",)
    assert res.total_filings == 1

    facts_manifest = stage_companyfacts(
        tmp_path / "facts_drop",
        ciks=("320193",),
        batch_id="facts-001",
        client=client,
    )
    assert facts_manifest.is_file()

    # Exercise CLI main() via monkeypatched EdgarClient constructor
    monkeypatch.setattr("collectors.sec.runner.EdgarClient", lambda **kwargs: client)
    rc1 = main(
        [
            "stage-filings",
            "--symbols", "AAPL",
            "--forms", "8-K",
            "--staging-root", str(tmp_path / "cli_filings"),
            "--batch-id", "cli-001",
        ]
    )
    assert rc1 == 0
    assert (tmp_path / "cli_filings" / "manifest.json").is_file()

    rc2 = main(
        [
            "stage-company-tickers",
            "--staging-root", str(tmp_path / "cli_tickers"),
            "--batch-id", "cli-002",
        ]
    )
    assert rc2 == 0
    assert (tmp_path / "cli_tickers" / "manifest.json").is_file()

    rc3 = main(
        [
            "stage-companyfacts",
            "--ciks", "320193",
            "--staging-root", str(tmp_path / "cli_facts"),
            "--batch-id", "cli-003",
        ]
    )
    assert rc3 == 0
    assert (tmp_path / "cli_facts" / "manifest.json").is_file()
