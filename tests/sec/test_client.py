"""Offline unit tests for Stage 4c Fair-Access EdgarClient & SEC JSON fetchers (ADR-00004)."""

from __future__ import annotations

import builtins
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, List, Mapping, Optional, Sequence, Tuple

import pytest

from collectors.config import MissingEnvVarError
from collectors.sec.canon import SECFormType
from collectors.sec.client import (
    SEC_COMPANY_TICKERS_URL,
    EdgarClient,
    TokenBucketRateLimiter,
)


class _FakeClock:
    def __init__(self) -> None:
        self.now: float = 100.0
        self.sleeps: List[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def test_rate_limiter_enforces_sec_fair_access_ceiling() -> None:
    with pytest.raises(ValueError, match="max_requests_per_second"):
        TokenBucketRateLimiter(max_requests_per_second=10.5)
    with pytest.raises(ValueError, match="max_requests_per_second"):
        TokenBucketRateLimiter(max_requests_per_second=0.0)

    fake = _FakeClock()
    limiter = TokenBucketRateLimiter(
        max_requests_per_second=5.0,
        burst=1,
        clock=fake.clock,
        sleeper=fake.sleep,
    )
    assert limiter.acquire() == 0.0
    slept = limiter.acquire()
    assert slept == pytest.approx(0.2)
    assert fake.sleeps == [pytest.approx(0.2)]


def test_edgar_client_requires_user_agent_lazily(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SEC_EDGAR_USER_AGENT", raising=False)
    with pytest.raises(MissingEnvVarError, match="SEC_EDGAR_USER_AGENT"):
        EdgarClient()

    monkeypatch.setenv("SEC_EDGAR_USER_AGENT", "ResearchOrg contact@example.org")
    client = EdgarClient()
    assert client.user_agent == "ResearchOrg contact@example.org"


def test_public_sec_json_fetchers_send_fair_access_headers_and_throttle() -> None:
    calls: List[Tuple[str, Mapping[str, str], float]] = []

    def _fake_http_get(url: str, headers: Mapping[str, str], timeout_seconds: float) -> bytes:
        calls.append((url, dict(headers), timeout_seconds))
        return b'{"ok":true}'

    fake = _FakeClock()
    limiter = TokenBucketRateLimiter(
        max_requests_per_second=8.0,
        burst=1,
        clock=fake.clock,
        sleeper=fake.sleep,
    )
    client = EdgarClient(
        user_agent="ResearchOrg contact@example.org",
        rate_limiter=limiter,
        http_get=_fake_http_get,
    )

    tickers_bytes = client.fetch_company_tickers_json()
    facts_bytes = client.fetch_companyfacts_json("320193")

    assert tickers_bytes == b'{"ok":true}'
    assert facts_bytes == b'{"ok":true}'
    assert calls[0][0] == SEC_COMPANY_TICKERS_URL
    assert calls[0][1]["User-Agent"] == "ResearchOrg contact@example.org"
    assert calls[1][0] == "https://data.sec.gov/api/xbrl/companyfacts/CIK0000320193.json"
    assert len(fake.sleeps) == 1
    assert fake.sleeps[0] == pytest.approx(0.125)


@dataclass
class _StubAttachment:
    document_type: str
    description: str
    document: str
    raw_text: str

    def text(self) -> str:
        return self.raw_text


@dataclass
class _StubFiling:
    accession_no: str
    cik: str
    ticker: str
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


class _StubBackend:
    def __init__(self, filings: Sequence[_StubFiling]) -> None:
        self._filings = filings
        self.configured_args: List[Tuple[str, Optional[Path]]] = []
        self.queries: List[Tuple[str, Tuple[str, ...], Optional[date], Optional[date], Optional[int]]] = []

    def configure(self, *, user_agent: str, local_data_dir: Optional[Path]) -> None:
        self.configured_args.append((user_agent, local_data_dir))

    def fetch_company_filings(
        self,
        identifier: str,
        forms: Tuple[str, ...],
        *,
        start_date: Optional[date],
        end_date: Optional[date],
        limit: Optional[int],
    ) -> Sequence[Any]:
        self.queries.append((identifier, forms, start_date, end_date, limit))
        return self._filings


def test_fetch_filings_normalizes_et_to_utc_and_preserves_full_text_and_exhibits() -> None:
    long_contract = "Material supply terms and conditions. " * 2_000  # ~76,000 chars (>50k)
    stub_filing = _StubFiling(
        accession_no="0000320193-26-000012",
        cik="320193",
        ticker="aapl",
        company="Apple Inc.",
        form="8-k",
        filing_date="2026-01-15",
        # Naive EDGAR acceptance datetime in Eastern Time (16:05 EST == 21:05 UTC)
        acceptance_datetime=datetime(2026, 1, 15, 16, 5, 0),
        items=("1.01", "9.01"),
        raw_html="<p>ITEM 1.01 - ENTRY INTO A MATERIAL DEFINITIVE AGREEMENT</p><p>Signed supplier deal.</p>",
        attachments=(
            _StubAttachment("EX-10.1", "Supply Agreement", "ex10_1.htm", long_contract),
            _StubAttachment("GRAPHIC", "Logo", "logo.jpg", "binary"),
            _StubAttachment("EX-101.INS", "XBRL", "aapl.xml", "<xbrl/>"),
        ),
        filing_url="https://www.sec.gov/Archives/edgar/data/320193/000032019326000012/index.htm",
    )
    backend = _StubBackend([stub_filing])
    fake = _FakeClock()
    client = EdgarClient(
        user_agent="ResearchOrg contact@example.org",
        rate_limiter=TokenBucketRateLimiter(max_requests_per_second=8.0, burst=10, clock=fake.clock, sleeper=fake.sleep),
        backend=backend,
    )

    results = client.fetch_filings("AAPL", (SECFormType.FORM_8K,), start_date=date(2026, 1, 1))
    assert len(results) == 1
    filing = results[0]
    assert filing.cik == "0000320193"
    assert filing.ticker == "AAPL"
    assert filing.form_type == "8-K"
    assert filing.accepted_at_utc == datetime(2026, 1, 15, 21, 5, 0, tzinfo=timezone.utc)
    assert filing.items == ("Item 1.01", "Item 9.01")
    assert "Item 1.01 - Entry into Material Agreement" in filing.raw_sections
    assert len(filing.exhibits) == 1
    assert filing.exhibits[0].exhibit_type == "EX-10.1"
    assert len(filing.exhibits[0].text) > 70_000


def test_default_backend_fails_fast_when_edgartools_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_import = builtins.__import__

    def _blocked_edgar_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "edgar" or name.startswith("edgar."):
            raise ImportError("No module named 'edgar'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _blocked_edgar_import)
    client = EdgarClient(user_agent="ResearchOrg contact@example.org")
    with pytest.raises(RuntimeError, match="edgartools is required"):
        client.fetch_filings("AAPL", ("10-K",))
