"""Live forward Finnhub company-news client & token-bucket rate limiter (ADR-00005 Stage 5a).

Strictly adheres to `.agents/rules/data_sources.md` and the zero-a-priori-decisions invariant:
- Live forward streaming only: enforces `1 <= lookback_days <= MAX_LIVE_LOOKBACK_DAYS` (30 days)
  to prevent multi-year historical backfill queries against Finnhub's free tier.
- API-native lossless normalization: captures Finnhub `headline`, `summary`, `url`, `id`,
  `datetime`, and `related` tickers verbatim into canonical `NewsEnvelope` (`news.v1`) with
  zero third-party HTML scraping, zero editorial/paywall filtering, and zero universe filtering.
- Lazy secret resolution via `collectors.config.require_env("FINNHUB_API_KEY")` (never read at
  import time, never logged or leaked into exception strings).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
import re
from threading import Lock
import time
from typing import Any, Callable, List, Mapping, Optional, Protocol, Sequence, Tuple
import urllib.error
import urllib.parse
import urllib.request

from collectors.config import require_env
from collectors.contracts.base import ensure_utc_datetime
from collectors.contracts.news import NewsEnvelope

logger = logging.getLogger("collectors.news.finnhub")

FINNHUB_COMPANY_NEWS_URL: str = "https://finnhub.io/api/v1/company-news"
FINNHUB_SOURCE_PROVIDER: str = "finnhub"
FINNHUB_DEFAULT_RPM: int = 60
FINNHUB_REFILL_WINDOW_SECONDS: float = 60.0
DEFAULT_LIVE_LOOKBACK_DAYS: int = 7
MAX_LIVE_LOOKBACK_DAYS: int = 30
DEFAULT_HTTP_TIMEOUT_SECONDS: float = 30.0
DEFAULT_MAX_RETRIES: int = 3
DEFAULT_BACKOFF_BASE_SECONDS: float = 1.0

_RETRYABLE_HTTP_STATUS = frozenset({429, 500, 502, 503, 504})
_TICKER_SPLIT_RE = re.compile(r"[\s,;]+")


class FinnhubAPIError(RuntimeError):
    """Raised when a Finnhub HTTP request fails after retries or returns an invalid payload."""

    def __init__(self, message: str, *, status_code: Optional[int] = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class JsonHttpGetter(Protocol):
    """Minimal injectable HTTP GET JSON transport for deterministic offline testing."""

    def __call__(
        self,
        url: str,
        params: Mapping[str, str],
        timeout_seconds: float,
        /,
    ) -> Any: ...


class FinnhubTokenBucket:
    """Thread-safe continuous-refill token bucket honoring Finnhub RPM ceilings.

    Implements $b(t) = \\min(B, b(t_0) + r (t - t_0))$ where $B = \\text{capacity}$
    and $r = \\text{capacity} / \\text{refill\\_seconds}$.
    """

    def __init__(
        self,
        *,
        capacity: int = FINNHUB_DEFAULT_RPM,
        refill_seconds: float = FINNHUB_REFILL_WINDOW_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if capacity < 1:
            raise ValueError(f"capacity must be >= 1, got {capacity}")
        if refill_seconds <= 0.0:
            raise ValueError(f"refill_seconds must be > 0, got {refill_seconds}")

        self._capacity: float = float(capacity)
        self._tokens: float = float(capacity)
        self._rate: float = float(capacity) / float(refill_seconds)
        self._clock: Callable[[], float] = clock
        self._sleeper: Callable[[float], None] = sleeper
        self._last_refill: float = self._clock()
        self._lock = Lock()

    @property
    def capacity(self) -> float:
        return self._capacity

    @property
    def refill_rate(self) -> float:
        return self._rate

    def _refill(self, now: float) -> None:
        elapsed = max(0.0, now - self._last_refill)
        if elapsed > 0.0:
            self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
            self._last_refill = now

    def try_acquire(self, tokens: float = 1.0) -> bool:
        """Attempt non-blocking token consumption; return True if acquired."""
        if tokens <= 0.0 or tokens > self._capacity:
            raise ValueError(f"tokens must be in (0, {self._capacity}], got {tokens}")
        with self._lock:
            self._refill(self._clock())
            if self._tokens >= tokens:
                self._tokens -= tokens
                return True
            return False

    def acquire(self, tokens: float = 1.0) -> float:
        """Consume `tokens`, sleeping until replenished if necessary.

        Returns:
            Total sleep duration in seconds incurred during acquisition.
        """
        if tokens <= 0.0 or tokens > self._capacity:
            raise ValueError(f"tokens must be in (0, {self._capacity}], got {tokens}")

        total_slept = 0.0
        while True:
            wait_seconds = 0.0
            with self._lock:
                self._refill(self._clock())
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return total_slept
                wait_seconds = (tokens - self._tokens) / self._rate
            self._sleeper(wait_seconds)
            total_slept += wait_seconds


def _default_http_get_json(
    url: str,
    params: Mapping[str, str],
    timeout_seconds: float,
) -> Any:
    query = urllib.parse.urlencode(params)
    full_url = f"{url}?{query}" if query else url
    request = urllib.request.Request(
        full_url,
        headers={"Accept": "application/json"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            raw_bytes: bytes = response.read()
    except urllib.error.HTTPError as exc:
        raise FinnhubAPIError(
            f"Finnhub HTTP {exc.code} error on {url}",
            status_code=int(exc.code),
        ) from None
    except urllib.error.URLError as exc:
        raise FinnhubAPIError(
            f"Finnhub network error on {url}: {exc.reason}",
            status_code=None,
        ) from None

    try:
        return json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FinnhubAPIError(f"Finnhub returned malformed JSON from {url}: {exc}") from None


def _parse_unix_timestamp_utc(raw_value: Any) -> Optional[datetime]:
    if isinstance(raw_value, bool) or not isinstance(raw_value, (int, float)):
        return None
    if raw_value <= 0:
        return None
    try:
        return datetime.fromtimestamp(float(raw_value), tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _normalize_related_tickers(queried_ticker: str, raw_related: Any) -> Tuple[str, ...]:
    ordered: List[str] = []
    seen: set[str] = set()

    def _add(token: str) -> None:
        cleaned = token.strip().upper()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            ordered.append(cleaned)

    _add(queried_ticker)
    if isinstance(raw_related, str):
        for part in _TICKER_SPLIT_RE.split(raw_related):
            _add(part)
    elif isinstance(raw_related, (list, tuple)):
        for entry in raw_related:
            if isinstance(entry, str):
                _add(entry)
    return tuple(ordered)


def normalize_finnhub_item(
    item: Mapping[str, Any],
    queried_ticker: str,
    *,
    ingested_at_utc: datetime,
) -> Optional[NewsEnvelope]:
    """Normalize a single raw Finnhub `/company-news` dict into a canonical `NewsEnvelope`.

    Returns `None` only when required structural fields (`headline` or Unix `datetime`)
    are missing or invalid; preserves all valid headlines and summaries losslessly.
    """
    raw_headline = item.get("headline")
    if not isinstance(raw_headline, str) or not raw_headline.strip():
        return None

    published_at = _parse_unix_timestamp_utc(item.get("datetime"))
    if published_at is None:
        return None

    raw_summary = item.get("summary")
    body = raw_summary.strip() if isinstance(raw_summary, str) else ""

    raw_id = item.get("id")
    external_id: Optional[str] = None
    if raw_id is not None and not isinstance(raw_id, bool):
        cleaned_id = str(raw_id).strip()
        if cleaned_id:
            external_id = cleaned_id

    raw_url = item.get("url")
    source_url = raw_url.strip() if isinstance(raw_url, str) and raw_url.strip() else None

    tickers = _normalize_related_tickers(queried_ticker, item.get("related"))
    return NewsEnvelope.build(
        source_provider=FINNHUB_SOURCE_PROVIDER,
        published_at_utc=published_at,
        ingested_at_utc=ensure_utc_datetime(ingested_at_utc),
        headline=raw_headline.strip(),
        body=body,
        tickers=tickers,
        external_id=external_id,
        source_url=source_url,
    )


class FinnhubNewsClient:
    """Stateless live-forward Finnhub company-news collector emitting `NewsEnvelope` (`news.v1`)."""

    def __init__(
        self,
        *,
        api_key: Optional[str] = None,
        base_url: str = FINNHUB_COMPANY_NEWS_URL,
        rate_limiter: Optional[FinnhubTokenBucket] = None,
        http_get: Optional[JsonHttpGetter] = None,
        timeout_seconds: float = DEFAULT_HTTP_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_MAX_RETRIES,
        backoff_base_seconds: float = DEFAULT_BACKOFF_BASE_SECONDS,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if timeout_seconds <= 0.0:
            raise ValueError(f"timeout_seconds must be > 0, got {timeout_seconds}")
        if max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {max_retries}")
        if backoff_base_seconds < 0.0:
            raise ValueError(f"backoff_base_seconds must be >= 0, got {backoff_base_seconds}")

        cleaned_key = api_key.strip() if isinstance(api_key, str) else None
        self._explicit_api_key: Optional[str] = cleaned_key if cleaned_key else None
        self._base_url: str = base_url.strip()
        self._rate_limiter: FinnhubTokenBucket = rate_limiter or FinnhubTokenBucket(sleeper=sleeper)
        self._http_get: JsonHttpGetter = http_get or _default_http_get_json
        self._timeout_seconds: float = float(timeout_seconds)
        self._max_retries: int = max_retries
        self._backoff_base_seconds: float = float(backoff_base_seconds)
        self._sleeper: Callable[[float], None] = sleeper

    def _resolve_api_key(self) -> str:
        if self._explicit_api_key is not None:
            return self._explicit_api_key
        return require_env("FINNHUB_API_KEY")

    def _request_with_retry(self, params: Mapping[str, str]) -> Any:
        last_error: Optional[Exception] = None
        for attempt in range(self._max_retries + 1):
            self._rate_limiter.acquire()
            try:
                return self._http_get(self._base_url, params, self._timeout_seconds)
            except FinnhubAPIError as exc:
                last_error = exc
                retryable = exc.status_code is None or exc.status_code in _RETRYABLE_HTTP_STATUS
                if not retryable or attempt >= self._max_retries:
                    raise
                delay = self._backoff_base_seconds * (2.0**attempt)
                if delay > 0.0:
                    self._sleeper(delay)
        assert last_error is not None  # pragma: no cover
        raise last_error

    def fetch_company_news(
        self,
        ticker: str,
        *,
        lookback_days: int = DEFAULT_LIVE_LOOKBACK_DAYS,
        as_of_utc: Optional[datetime] = None,
        ingested_at_utc: Optional[datetime] = None,
    ) -> Tuple[NewsEnvelope, ...]:
        """Fetch live-window company news for a single ticker as canonical `NewsEnvelope`s.

        Raises:
            ValueError: If `ticker` is blank or `lookback_days` exceeds `MAX_LIVE_LOOKBACK_DAYS` (30).
            MissingEnvVarError: If `api_key` was not supplied and `FINNHUB_API_KEY` is unset.
            FinnhubAPIError: If the Finnhub API fails or returns a non-list payload.
        """
        clean_ticker = ticker.strip().upper()
        if not clean_ticker:
            raise ValueError("ticker must be a non-empty string")
        if lookback_days < 1 or lookback_days > MAX_LIVE_LOOKBACK_DAYS:
            raise ValueError(
                f"lookback_days must be in [1, {MAX_LIVE_LOOKBACK_DAYS}] for live Finnhub streaming "
                f"(got {lookback_days}); use historical archives for multi-year backfills"
            )

        end_utc = ensure_utc_datetime(as_of_utc) if as_of_utc is not None else datetime.now(timezone.utc)
        start_utc = end_utc - timedelta(days=lookback_days)
        ingested_ts = ensure_utc_datetime(ingested_at_utc) if ingested_at_utc is not None else end_utc

        api_key = self._resolve_api_key()
        params = {
            "symbol": clean_ticker,
            "from": start_utc.date().isoformat(),
            "to": end_utc.date().isoformat(),
            "token": api_key,
        }
        payload = self._request_with_retry(params)
        if not isinstance(payload, list):
            raise FinnhubAPIError(
                f"Unexpected Finnhub payload type for {clean_ticker}: expected list, got {type(payload).__name__}"
            )

        envelopes: List[NewsEnvelope] = []
        seen_hashes: set[str] = set()
        for raw_item in payload:
            if not isinstance(raw_item, Mapping):
                continue
            env = normalize_finnhub_item(raw_item, clean_ticker, ingested_at_utc=ingested_ts)
            if env is None or env.source_hash in seen_hashes:
                continue
            seen_hashes.add(env.source_hash)
            envelopes.append(env)

        return tuple(envelopes)

    def fetch_many_tickers(
        self,
        tickers: Sequence[str],
        *,
        lookback_days: int = DEFAULT_LIVE_LOOKBACK_DAYS,
        as_of_utc: Optional[datetime] = None,
        ingested_at_utc: Optional[datetime] = None,
    ) -> Tuple[NewsEnvelope, ...]:
        """Fetch live-window Finnhub news across multiple tickers with cross-ticker deduplication."""
        unique_tickers: List[str] = []
        seen_tickers: set[str] = set()
        for raw in tickers:
            cleaned = raw.strip().upper()
            if cleaned and cleaned not in seen_tickers:
                seen_tickers.add(cleaned)
                unique_tickers.append(cleaned)

        combined: List[NewsEnvelope] = []
        seen_hashes: set[str] = set()
        for ticker in unique_tickers:
            batch = self.fetch_company_news(
                ticker,
                lookback_days=lookback_days,
                as_of_utc=as_of_utc,
                ingested_at_utc=ingested_at_utc,
            )
            for env in batch:
                if env.source_hash not in seen_hashes:
                    seen_hashes.add(env.source_hash)
                    combined.append(env)
        return tuple(combined)


__all__ = [
    "DEFAULT_BACKOFF_BASE_SECONDS",
    "DEFAULT_HTTP_TIMEOUT_SECONDS",
    "DEFAULT_LIVE_LOOKBACK_DAYS",
    "DEFAULT_MAX_RETRIES",
    "FINNHUB_COMPANY_NEWS_URL",
    "FINNHUB_DEFAULT_RPM",
    "FINNHUB_REFILL_WINDOW_SECONDS",
    "FINNHUB_SOURCE_PROVIDER",
    "FinnhubAPIError",
    "FinnhubNewsClient",
    "FinnhubTokenBucket",
    "JsonHttpGetter",
    "MAX_LIVE_LOOKBACK_DAYS",
    "normalize_finnhub_item",
]
