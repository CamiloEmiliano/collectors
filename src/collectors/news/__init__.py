"""Financial news public-ingress collector package (ADR-00005)."""

from __future__ import annotations

from collectors.news.archives import (
    DEFAULT_ARCHIVE_PROVIDER,
    DEFAULT_FNSPID_PROVIDER,
    DEFAULT_PARQUET_BATCH_SIZE,
    DEFAULT_SEC_8K_PROVIDER,
    iter_csv_news_envelopes,
    iter_fnspid_parquet_envelopes,
    iter_jsonl_news_envelopes,
    iter_staged_8k_news_envelopes,
    normalize_archive_record,
)
from collectors.news.emitter import (
    DEFAULT_NEWS_SHARD_RECORDS,
    emit_news_staging_drop,
    publish_news_to_kafka,
)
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
    "DEFAULT_ARCHIVE_PROVIDER",
    "DEFAULT_BACKOFF_BASE_SECONDS",
    "DEFAULT_FNSPID_PROVIDER",
    "DEFAULT_HTTP_TIMEOUT_SECONDS",
    "DEFAULT_LIVE_LOOKBACK_DAYS",
    "DEFAULT_MAX_RETRIES",
    "DEFAULT_NEWS_SHARD_RECORDS",
    "DEFAULT_PARQUET_BATCH_SIZE",
    "DEFAULT_SEC_8K_PROVIDER",
    "FINNHUB_COMPANY_NEWS_URL",
    "FINNHUB_DEFAULT_RPM",
    "FINNHUB_REFILL_WINDOW_SECONDS",
    "FINNHUB_SOURCE_PROVIDER",
    "FinnhubAPIError",
    "FinnhubNewsClient",
    "FinnhubTokenBucket",
    "JsonHttpGetter",
    "MAX_LIVE_LOOKBACK_DAYS",
    "emit_news_staging_drop",
    "iter_csv_news_envelopes",
    "iter_fnspid_parquet_envelopes",
    "iter_jsonl_news_envelopes",
    "iter_staged_8k_news_envelopes",
    "normalize_archive_record",
    "normalize_finnhub_item",
    "publish_news_to_kafka",
]
