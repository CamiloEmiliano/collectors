"""Deterministic offline unit tests for live Finnhub client (ADR-00005 Stage 5a)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, List, Mapping

import pytest

from collectors.config import MissingEnvVarError
from collectors.contracts.news import NEWS_SCHEMA_VERSION
from collectors.news import (
    FINNHUB_COMPANY_NEWS_URL,
    MAX_LIVE_LOOKBACK_DAYS,
    FinnhubAPIError,
    FinnhubNewsClient,
    FinnhubTokenBucket,
    normalize_finnhub_item,
)


class _FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self.now: float = start
        self.sleeps: List[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def test_token_bucket_burst_refill_and_sleep() -> None:
    clock = _FakeClock(start=100.0)
    bucket = FinnhubTokenBucket(capacity=2, refill_seconds=2.0, clock=clock, sleeper=clock.sleep)

    assert bucket.try_acquire() is True
    assert bucket.try_acquire() is True
    assert bucket.try_acquire() is False

    slept = bucket.acquire()
    assert slept == pytest.approx(1.0)
    assert clock.sleeps == [pytest.approx(1.0)]

    # Advance clock by 2.0s -> full capacity restored (capped at 2.0)
    clock.now += 5.0
    assert bucket.acquire() == pytest.approx(0.0)
    assert bucket.acquire() == pytest.approx(0.0)

    with pytest.raises(ValueError, match="capacity"):
        FinnhubTokenBucket(capacity=0)
    with pytest.raises(ValueError, match="refill_seconds"):
        FinnhubTokenBucket(refill_seconds=0.0)
    with pytest.raises(ValueError, match="tokens"):
        bucket.acquire(3.0)


def test_finnhub_client_lazy_env_resolution_and_lookback_ceiling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("FINNHUB_API_KEY", raising=False)

    # Construction must never read FINNHUB_API_KEY eagerly
    client = FinnhubNewsClient(http_get=lambda _u, _p, _t: [])

    # Lookback ceiling prevents multi-year historical backfills via Finnhub
    with pytest.raises(ValueError, match="lookback_days"):
        client.fetch_company_news("AAPL", lookback_days=0)
    with pytest.raises(ValueError, match="historical archives"):
        client.fetch_company_news("AAPL", lookback_days=MAX_LIVE_LOOKBACK_DAYS + 1)
    with pytest.raises(ValueError, match="ticker"):
        client.fetch_company_news("   ")

    # Calling fetch without FINNHUB_API_KEY fails fast with MissingEnvVarError
    with pytest.raises(MissingEnvVarError, match="FINNHUB_API_KEY"):
        client.fetch_company_news("AAPL", lookback_days=3)

    # Setting FINNHUB_API_KEY lazily unblocks requests
    seen_params: List[Mapping[str, str]] = []

    def _capture_get(url: str, params: Mapping[str, str], timeout: float) -> Any:
        assert url == FINNHUB_COMPANY_NEWS_URL
        assert timeout > 0
        seen_params.append(dict(params))
        return []

    monkeypatch.setenv("FINNHUB_API_KEY", "secret-test-key")
    client2 = FinnhubNewsClient(http_get=_capture_get)
    as_of = datetime(2026, 3, 10, 15, 0, 0, tzinfo=timezone.utc)
    result = client2.fetch_company_news("aapl", lookback_days=5, as_of_utc=as_of)

    assert result == ()
    assert seen_params == [
        {
            "symbol": "AAPL",
            "from": "2026-03-05",
            "to": "2026-03-10",
            "token": "secret-test-key",
        }
    ]


def test_normalize_finnhub_item_is_lossless_with_zero_editorial_filtering() -> None:
    ingested = datetime(2026, 3, 10, 15, 5, 0, tzinfo=timezone.utc)
    raw = {
        "id": 987654321,
        "headline": "Motley Fool: 3 Stocks to Buy Now — Subscribe to Continue Reading",
        "summary": "Short stub summary. Disclosure: The Motley Fool owns shares of AAPL.",
        "url": "https://example.com/news/987654321",
        "datetime": 1773151200,  # 2026-03-10T14:00:00Z
        "related": "AAPL, tsm, nvda, AAPL",
    }

    env = normalize_finnhub_item(raw, "aapl", ingested_at_utc=ingested)
    assert env is not None
    assert env.schema_version == NEWS_SCHEMA_VERSION
    assert env.source_provider == "finnhub"
    assert env.external_id == "987654321"
    assert env.headline == raw["headline"]
    assert env.body == raw["summary"]  # No disclaimer/paywall/word-count stripping in Zone A
    assert env.tickers == ("AAPL", "TSM", "NVDA")
    assert env.published_at_utc == datetime.fromtimestamp(1773151200, tz=timezone.utc)
    assert env.ingested_at_utc == ingested
    assert env.source_url == "https://example.com/news/987654321"
    assert env.verify_source_hash() is True

    # Strictly malformed items (missing headline or invalid timestamp) return None
    assert normalize_finnhub_item({"headline": "", "datetime": 1773151200}, "AAPL", ingested_at_utc=ingested) is None
    assert normalize_finnhub_item({"headline": "Valid", "datetime": 0}, "AAPL", ingested_at_utc=ingested) is None
    assert normalize_finnhub_item({"headline": "Valid", "datetime": True}, "AAPL", ingested_at_utc=ingested) is None


def test_finnhub_client_retries_transient_errors_and_never_retries_401() -> None:
    clock = _FakeClock()
    attempts: List[int] = []

    def _flaky_get(_url: str, _params: Mapping[str, str], _timeout: float) -> Any:
        attempts.append(1)
        if len(attempts) == 1:
            raise FinnhubAPIError("rate limited", status_code=429)
        if len(attempts) == 2:
            raise FinnhubAPIError("upstream unavailable", status_code=503)
        return [
            {
                "id": 42,
                "headline": "Factory operations resume after maintenance",
                "summary": "Output returned to normal capacity.",
                "url": "https://example.com/42",
                "datetime": 1773151200,
                "related": "NVDA",
            }
        ]

    limiter = FinnhubTokenBucket(capacity=60, refill_seconds=60.0, clock=clock, sleeper=clock.sleep)
    client = FinnhubNewsClient(
        api_key="test-key",
        rate_limiter=limiter,
        http_get=_flaky_get,
        max_retries=3,
        backoff_base_seconds=0.5,
        sleeper=clock.sleep,
    )
    envelopes = client.fetch_company_news("NVDA", as_of_utc=datetime(2026, 3, 10, 15, 0, 0, tzinfo=timezone.utc))
    assert len(envelopes) == 1
    assert len(attempts) == 3
    assert clock.sleeps == [pytest.approx(0.5), pytest.approx(1.0)]

    # Non-retryable 401 fails immediately without sleeping
    clock2 = _FakeClock()
    client_401 = FinnhubNewsClient(
        api_key="bad-key",
        rate_limiter=FinnhubTokenBucket(clock=clock2, sleeper=clock2.sleep),
        http_get=lambda _u, _p, _t: (_ for _ in ()).throw(FinnhubAPIError("unauthorized", status_code=401)),
        max_retries=3,
        backoff_base_seconds=1.0,
        sleeper=clock2.sleep,
    )
    with pytest.raises(FinnhubAPIError, match="unauthorized"):
        client_401.fetch_company_news("NVDA")
    assert clock2.sleeps == []


def test_fetch_many_tickers_deduplicates_cross_ticker_envelopes() -> None:
    shared_item = {
        "id": 777,
        "headline": "Foundry alliance announced between Apple and TSMC",
        "summary": "Joint 2nm capacity roadmap confirmed.",
        "url": "https://example.com/777",
        "datetime": 1773151200,
        "related": "AAPL,TSM",
    }
    unique_tsm = {
        "id": 778,
        "headline": "TSMC reports quarterly wafer shipment update",
        "summary": "Utilization reached 92%.",
        "url": "https://example.com/778",
        "datetime": 1773154800,
        "related": "TSM",
    }

    def _fake_get(_url: str, params: Mapping[str, str], _timeout: float) -> Any:
        if params["symbol"] == "AAPL":
            return [shared_item, shared_item]
        if params["symbol"] == "TSM":
            return [shared_item, unique_tsm]
        return []

    client = FinnhubNewsClient(api_key="test-key", http_get=_fake_get)
    as_of = datetime(2026, 3, 10, 16, 0, 0, tzinfo=timezone.utc)
    envelopes = client.fetch_many_tickers(["aapl", "TSM", "AAPL"], as_of_utc=as_of)

    assert len(envelopes) == 2
    assert [e.external_id for e in envelopes] == ["777", "778"]
    assert envelopes[0].tickers == ("AAPL", "TSM")
    assert envelopes[1].tickers == ("TSM",)

    # Non-list payload raises FinnhubAPIError
    bad_client = FinnhubNewsClient(api_key="test-key", http_get=lambda _u, _p, _t: {"error": "limit"})
    with pytest.raises(FinnhubAPIError, match="expected list"):
        bad_client.fetch_company_news("AAPL", as_of_utc=as_of)
