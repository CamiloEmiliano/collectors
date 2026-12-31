"""GDELT 2.0 public-ingress event collector package (ADR-00011)."""

from __future__ import annotations

from collectors.gdelt.emitter import (
    DEFAULT_GDELT_PARQUET_FLUSH_THRESHOLD,
    emit_gdelt_events_parquet_drop,
    gdelt_events_parquet_relative_path,
    gdelt_events_to_arrow_table,
    publish_gdelt_events_to_kafka,
    write_gdelt_events_parquet,
)
from collectors.gdelt.events import (
    DEFAULT_GDELT_BACKOFF_BASE_SECONDS,
    DEFAULT_GDELT_MASTERFILELIST_URL,
    DEFAULT_GDELT_MAX_RETRIES,
    DEFAULT_GDELT_TIMEOUT_SECONDS,
    GDELT_EVENTS_COLUMN_COUNT,
    BytesHttpGetter,
    GdeltChecksumError,
    GdeltEventFilter,
    GdeltFileKind,
    GdeltHttpClient,
    GdeltHttpError,
    GdeltMasterFileEntry,
    parse_gdelt_events_tsv,
    parse_gdelt_events_zip,
    parse_masterfilelist,
    resolve_masterfilelist_url,
)

__all__ = [
    "BytesHttpGetter",
    "DEFAULT_GDELT_BACKOFF_BASE_SECONDS",
    "DEFAULT_GDELT_MASTERFILELIST_URL",
    "DEFAULT_GDELT_MAX_RETRIES",
    "DEFAULT_GDELT_PARQUET_FLUSH_THRESHOLD",
    "DEFAULT_GDELT_TIMEOUT_SECONDS",
    "GDELT_EVENTS_COLUMN_COUNT",
    "GdeltChecksumError",
    "GdeltEventFilter",
    "GdeltFileKind",
    "GdeltHttpClient",
    "GdeltHttpError",
    "GdeltMasterFileEntry",
    "emit_gdelt_events_parquet_drop",
    "gdelt_events_parquet_relative_path",
    "gdelt_events_to_arrow_table",
    "parse_gdelt_events_tsv",
    "parse_gdelt_events_zip",
    "parse_masterfilelist",
    "publish_gdelt_events_to_kafka",
    "resolve_masterfilelist_url",
    "write_gdelt_events_parquet",
]
