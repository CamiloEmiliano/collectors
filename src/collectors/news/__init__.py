"""Financial news public-ingress collector package (ADR-00005)."""

from __future__ import annotations

from collectors.news.finnhub import (
    DEFAULT_BACKOFF_BASE_SECONDS,
    DEFAULT_HTTP_TIMEOUT_SECONDS,
    DEFAULT_LIVE_LOOKBACK_DAYS,
    DEFAULT_MAX_RETRIES,
    FINNHUB_COMPANY_NEWS_URL,
    FINNHUB_DEFAULT_RPM,
    FINNHUB_REFILL_WINDOW_SECONDS,
    FINNHUB_SOURCE_PROVIDER,
    FinnhubAPIError,
    FinnhubNewsClient,
    FinnhubTokenBucket,
    JsonHttpGetter,
    MAX_LIVE_LOOKBACK_DAYS,
    normalize_finnhub_item,
)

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
