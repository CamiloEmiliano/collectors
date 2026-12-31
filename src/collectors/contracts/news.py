"""Canonical financial news diode envelope schema (ADR-00003 Stage 3b)."""

from __future__ import annotations

from datetime import datetime
from typing import Literal, Optional, Sequence, Tuple

from pydantic import field_validator

from collectors.contracts.base import (
    DiodeModel,
    NonEmptyStr,
    SHA256Hex,
    UtcDatetime,
    ensure_utc_datetime,
    sha256_canonical,
)


NEWS_SCHEMA_VERSION: Literal["news.v1"] = "news.v1"

NEWS_PARQUET_COLUMNS: Tuple[Tuple[str, str], ...] = (
    ("schema_version", "string"),
    ("source_provider", "string"),
    ("external_id", "string"),
    ("published_at_utc", "timestamp[ns, tz=UTC]"),
    ("ingested_at_utc", "timestamp[ns, tz=UTC]"),
    ("tickers", "list<string>"),
    ("headline", "string"),
    ("body", "string"),
    ("source_url", "string"),
    ("source_hash", "string"),
)


def compute_news_source_hash(
    *,
    source_provider: str,
    published_at_utc: datetime,
    headline: str,
    body: str = "",
) -> str:
    """Compute canonical deduplication SHA-256 over normalized news content fields."""
    payload = {
        "source_provider": source_provider.strip().lower(),
        "published_at_utc": ensure_utc_datetime(published_at_utc),
        "headline": headline.strip(),
        "body": body,
    }
    return sha256_canonical(payload)


class NewsEnvelope(DiodeModel):
    """Versioned canonical diode envelope for live and archived financial news (`news.v1`)."""

    schema_version: Literal["news.v1"] = NEWS_SCHEMA_VERSION
    source_provider: NonEmptyStr
    external_id: Optional[str] = None
    published_at_utc: UtcDatetime
    ingested_at_utc: UtcDatetime
    tickers: Tuple[str, ...] = ()
    headline: NonEmptyStr
    body: str = ""
    source_url: Optional[str] = None
    source_hash: SHA256Hex

    @field_validator("source_provider")
    @classmethod
    def _lowercase_provider(cls, value: str) -> str:
        return value.lower()

    @field_validator("external_id", "source_url")
    @classmethod
    def _clean_optional_str(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned if cleaned else None

    @field_validator("tickers")
    @classmethod
    def _normalize_tickers(cls, value: Tuple[str, ...]) -> Tuple[str, ...]:
        seen: set[str] = set()
        normalized: list[str] = []
        for raw_ticker in value:
            cleaned = raw_ticker.strip().upper()
            if cleaned and cleaned not in seen:
                seen.add(cleaned)
                normalized.append(cleaned)
        return tuple(normalized)

    def verify_source_hash(self) -> bool:
        """Recompute `source_hash` from canonical news fields and verify integrity."""
        expected = compute_news_source_hash(
            source_provider=self.source_provider,
            published_at_utc=self.published_at_utc,
            headline=self.headline,
            body=self.body,
        )
        return self.source_hash == expected

    @classmethod
    def build(
        cls,
        *,
        source_provider: str,
        published_at_utc: datetime,
        ingested_at_utc: datetime,
        headline: str,
        body: str = "",
        tickers: Sequence[str] = (),
        external_id: Optional[str] = None,
        source_url: Optional[str] = None,
    ) -> NewsEnvelope:
        """Construct a `NewsEnvelope` with deterministic `source_hash` computed automatically."""
        normalized_pub = ensure_utc_datetime(published_at_utc)
        normalized_ing = ensure_utc_datetime(ingested_at_utc)
        digest = compute_news_source_hash(
            source_provider=source_provider,
            published_at_utc=normalized_pub,
            headline=headline,
            body=body,
        )
        return cls(
            source_provider=source_provider,
            external_id=external_id,
            published_at_utc=normalized_pub,
            ingested_at_utc=normalized_ing,
            tickers=tuple(tickers),
            headline=headline,
            body=body,
            source_url=source_url,
            source_hash=digest,
        )
