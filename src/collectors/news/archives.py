"""Lossless historical news archive normalizers (ADR-00005 Stage 5b).

Reads local reproducible historical archives — FNSPID Parquet / CSV / JSONL exports and
staged SEC Form 8-K / 6-K disclosure catalogs — and normalizes valid records into canonical
`NewsEnvelope` (`news.v1`) payloads with zero a priori editorial, clickbait, paywall,
word-count, or equity-universe filtering.
"""

from __future__ import annotations

import csv
from datetime import date, datetime, timezone
import json
from pathlib import Path
import re
from typing import Any, Iterator, List, Mapping, Optional, Sequence, Tuple

from collectors.contracts.base import ensure_utc_datetime
from collectors.contracts.news import NewsEnvelope

DEFAULT_ARCHIVE_PROVIDER: str = "archive"
DEFAULT_FNSPID_PROVIDER: str = "fnspid_archive"
DEFAULT_SEC_8K_PROVIDER: str = "sec_edgar_8k"
DEFAULT_PARQUET_BATCH_SIZE: int = 1024

_HEADLINE_KEYS: Tuple[str, ...] = ("headline", "title", "Article_title", "article_title")
_BODY_KEYS: Tuple[str, ...] = ("body", "text", "article", "Article", "content", "summary")
_TIMESTAMP_KEYS: Tuple[str, ...] = (
    "published_at_utc",
    "published_at",
    "published",
    "Date",
    "date",
    "timestamp",
    "filing_timestamp",
    "filing_date",
)
_PROVIDER_KEYS: Tuple[str, ...] = ("source_provider", "provider", "publisher", "Publisher", "source")
_URL_KEYS: Tuple[str, ...] = ("source_url", "url", "Url", "link")
_EXTERNAL_ID_KEYS: Tuple[str, ...] = ("external_id", "doc_id", "accession_number", "id")
_TICKER_KEYS: Tuple[str, ...] = (
    "tickers",
    "ticker_symbols",
    "ticker",
    "symbol",
    "Stock_symbol",
    "stock_symbol",
)

_TICKER_SPLIT_RE = re.compile(r"[\s,;]+")
_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _extract_first_str(record: Mapping[str, Any], keys: Sequence[str]) -> Optional[str]:
    for key in keys:
        val = record.get(key)
        if isinstance(val, str):
            cleaned = val.strip()
            if cleaned:
                return cleaned
    return None


def _extract_body(record: Mapping[str, Any]) -> str:
    for key in _BODY_KEYS:
        val = record.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return ""


def _extract_external_id(record: Mapping[str, Any]) -> Optional[str]:
    for key in _EXTERNAL_ID_KEYS:
        val = record.get(key)
        if val is None or isinstance(val, bool):
            continue
        cleaned = str(val).strip()
        if cleaned:
            return cleaned
    return None


def _extract_tickers(record: Mapping[str, Any]) -> Tuple[str, ...]:
    ordered: List[str] = []
    seen: set[str] = set()

    def _add(token: str) -> None:
        cleaned = token.strip().upper()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            ordered.append(cleaned)

    for key in _TICKER_KEYS:
        val = record.get(key)
        if val is None:
            continue
        if isinstance(val, str):
            for part in _TICKER_SPLIT_RE.split(val):
                _add(part)
        elif isinstance(val, (list, tuple, set)):
            for entry in val:
                if isinstance(entry, str):
                    _add(entry)
    return tuple(ordered)


def _parse_archive_timestamp_utc(raw_value: Any) -> Optional[datetime]:
    """Parse common ISO-8601, date-only, FNSPID UTC string, or epoch timestamps to UTC."""
    if raw_value is None or isinstance(raw_value, bool):
        return None
    if isinstance(raw_value, datetime):
        if raw_value.tzinfo is None:
            return raw_value.replace(tzinfo=timezone.utc)
        return ensure_utc_datetime(raw_value)
    if isinstance(raw_value, date):
        return datetime(raw_value.year, raw_value.month, raw_value.day, 0, 0, 0, tzinfo=timezone.utc)
    if isinstance(raw_value, (int, float)):
        if raw_value <= 0:
            return None
        try:
            return datetime.fromtimestamp(float(raw_value), tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if isinstance(raw_value, str):
        cleaned = raw_value.strip()
        if not cleaned:
            return None
        if cleaned.upper().endswith(" UTC"):
            cleaned = cleaned[:-4].strip() + "+00:00"
        elif cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        if _DATE_ONLY_RE.match(cleaned):
            try:
                parsed_date = date.fromisoformat(cleaned)
                return datetime(
                    parsed_date.year,
                    parsed_date.month,
                    parsed_date.day,
                    0,
                    0,
                    0,
                    tzinfo=timezone.utc,
                )
            except ValueError:
                return None
        try:
            parsed_dt = datetime.fromisoformat(cleaned)
        except ValueError:
            return None
        if parsed_dt.tzinfo is None:
            return parsed_dt.replace(tzinfo=timezone.utc)
        return ensure_utc_datetime(parsed_dt)
    return None


def _extract_timestamp(record: Mapping[str, Any]) -> Optional[datetime]:
    for key in _TIMESTAMP_KEYS:
        if key in record:
            parsed = _parse_archive_timestamp_utc(record.get(key))
            if parsed is not None:
                return parsed
    return None


def normalize_archive_record(
    record: Mapping[str, Any],
    *,
    default_provider: str = DEFAULT_ARCHIVE_PROVIDER,
    ingested_at_utc: Optional[datetime] = None,
) -> Optional[NewsEnvelope]:
    """Normalize a single FNSPID or Form 8-K/6-K archive record into a canonical `NewsEnvelope`.

    Returns `None` strictly when a non-empty headline or parseable publication timestamp is
    absent. Never drops or mutates valid records based on editorial, word-count, or universe rules.
    """
    headline = _extract_first_str(record, _HEADLINE_KEYS)
    if headline is None:
        return None

    published_at = _extract_timestamp(record)
    if published_at is None:
        return None

    ingested_ts = (
        ensure_utc_datetime(ingested_at_utc)
        if ingested_at_utc is not None
        else datetime.now(timezone.utc)
    )
    provider = _extract_first_str(record, _PROVIDER_KEYS) or default_provider.strip()
    if not provider:
        raise ValueError("default_provider must be a non-empty string")

    return NewsEnvelope.build(
        source_provider=provider,
        published_at_utc=published_at,
        ingested_at_utc=ingested_ts,
        headline=headline,
        body=_extract_body(record),
        tickers=_extract_tickers(record),
        external_id=_extract_external_id(record),
        source_url=_extract_first_str(record, _URL_KEYS),
    )


def iter_jsonl_news_envelopes(
    path: Path | str,
    *,
    default_provider: str = DEFAULT_ARCHIVE_PROVIDER,
    ingested_at_utc: Optional[datetime] = None,
) -> Iterator[NewsEnvelope]:
    """Stream canonical `NewsEnvelope`s from an NDJSON (`.jsonl`) historical news archive."""
    src = Path(path)
    if not src.is_file():
        raise FileNotFoundError(f"News JSONL archive not found: {src}")

    ingested_ts = (
        ensure_utc_datetime(ingested_at_utc)
        if ingested_at_utc is not None
        else datetime.now(timezone.utc)
    )
    with src.open("r", encoding="utf-8") as handle:
        for line_no, raw_line in enumerate(handle, start=1):
            stripped = raw_line.strip()
            if not stripped:
                continue
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Malformed JSON on line {line_no} of {src}: {exc}") from exc
            if not isinstance(parsed, Mapping):
                continue
            env = normalize_archive_record(
                parsed,
                default_provider=default_provider,
                ingested_at_utc=ingested_ts,
            )
            if env is not None:
                yield env


def iter_csv_news_envelopes(
    path: Path | str,
    *,
    default_provider: str = DEFAULT_FNSPID_PROVIDER,
    ingested_at_utc: Optional[datetime] = None,
) -> Iterator[NewsEnvelope]:
    """Stream canonical `NewsEnvelope`s from a UTF-8 CSV news archive (e.g., raw FNSPID CSV)."""
    src = Path(path)
    if not src.is_file():
        raise FileNotFoundError(f"News CSV archive not found: {src}")

    ingested_ts = (
        ensure_utc_datetime(ingested_at_utc)
        if ingested_at_utc is not None
        else datetime.now(timezone.utc)
    )
    with src.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            env = normalize_archive_record(
                row,
                default_provider=default_provider,
                ingested_at_utc=ingested_ts,
            )
            if env is not None:
                yield env


def _iter_records_from_json_file(src: Path) -> Iterator[Mapping[str, Any]]:
    if src.suffix.lower() == ".jsonl":
        with src.open("r", encoding="utf-8") as handle:
            for line_no, raw_line in enumerate(handle, start=1):
                stripped = raw_line.strip()
                if not stripped:
                    continue
                try:
                    parsed = json.loads(stripped)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"Malformed JSON on line {line_no} of {src}: {exc}") from exc
                if isinstance(parsed, Mapping):
                    yield parsed
        return

    parsed_doc = json.loads(src.read_text(encoding="utf-8"))
    if isinstance(parsed_doc, list):
        for item in parsed_doc:
            if isinstance(item, Mapping):
                yield item
    elif isinstance(parsed_doc, Mapping):
        for container_key in ("records", "filings", "events", "items"):
            container = parsed_doc.get(container_key)
            if isinstance(container, list):
                for item in container:
                    if isinstance(item, Mapping):
                        yield item
                return
        yield parsed_doc


def iter_staged_8k_news_envelopes(
    path: Path | str,
    *,
    default_provider: str = DEFAULT_SEC_8K_PROVIDER,
    ingested_at_utc: Optional[datetime] = None,
) -> Iterator[NewsEnvelope]:
    """Normalize local Form 8-K / 6-K JSON or JSONL disclosures (file or directory) to `NewsEnvelope`."""
    target = Path(path)
    if not target.exists():
        raise FileNotFoundError(f"Staged 8-K news path not found: {target}")

    ingested_ts = (
        ensure_utc_datetime(ingested_at_utc)
        if ingested_at_utc is not None
        else datetime.now(timezone.utc)
    )
    files: List[Path]
    if target.is_file():
        files = [target]
    else:
        files = sorted(
            p for p in target.rglob("*") if p.is_file() and p.suffix.lower() in {".json", ".jsonl"}
        )

    for src in files:
        for record in _iter_records_from_json_file(src):
            env = normalize_archive_record(
                record,
                default_provider=default_provider,
                ingested_at_utc=ingested_ts,
            )
            if env is not None:
                yield env


def iter_fnspid_parquet_envelopes(
    path: Path | str,
    *,
    default_provider: str = DEFAULT_FNSPID_PROVIDER,
    batch_size: int = DEFAULT_PARQUET_BATCH_SIZE,
    ingested_at_utc: Optional[datetime] = None,
) -> Iterator[NewsEnvelope]:
    """Stream canonical `NewsEnvelope`s from a local FNSPID Parquet archive in bounded batches."""
    if batch_size < 1:
        raise ValueError(f"batch_size must be >= 1, got {batch_size}")

    src = Path(path)
    if not src.is_file():
        raise FileNotFoundError(f"FNSPID Parquet archive not found: {src}")

    try:
        import pyarrow.parquet as pq
    except ImportError as exc:  # pragma: no cover
        raise RuntimeError(
            "pyarrow is required to read Parquet news archives; install `pyarrow` or export JSONL/CSV."
        ) from exc

    ingested_ts = (
        ensure_utc_datetime(ingested_at_utc)
        if ingested_at_utc is not None
        else datetime.now(timezone.utc)
    )
    parquet_file = pq.ParquetFile(src)
    for batch in parquet_file.iter_batches(batch_size=batch_size):
        for row in batch.to_pylist():
            if not isinstance(row, Mapping):
                continue
            env = normalize_archive_record(
                row,
                default_provider=default_provider,
                ingested_at_utc=ingested_ts,
            )
            if env is not None:
                yield env


__all__ = [
    "DEFAULT_ARCHIVE_PROVIDER",
    "DEFAULT_FNSPID_PROVIDER",
    "DEFAULT_PARQUET_BATCH_SIZE",
    "DEFAULT_SEC_8K_PROVIDER",
    "iter_csv_news_envelopes",
    "iter_fnspid_parquet_envelopes",
    "iter_jsonl_news_envelopes",
    "iter_staged_8k_news_envelopes",
    "normalize_archive_record",
]
