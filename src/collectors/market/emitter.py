"""Canonical `market_bar.v1` Zstd Parquet diode emitter & Kafka publisher (ADR-00006 Stage 6c).

Standardizes all market data feeds onto one Zstd Parquet schema aligned 1-to-1 with
`MARKET_BAR_PARQUET_COLUMNS` and sorted deterministically by `(symbol, ts_utc)`, plus
stateless Kafka publishing onto `market_bars_raw` (or `KAFKA_MARKET_TOPIC`).
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import tempfile
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from collectors.contracts.base import ensure_utc_datetime, sha256_file
from collectors.contracts.kafka import (
    EnvelopePublisher,
    PublishedMessage,
    resolve_splits_topic,
    resolve_stream_topic,
)
from collectors.contracts.market import (
    EQUITY_SPLIT_PARQUET_COLUMNS,
    EQUITY_SPLIT_SCHEMA_VERSION,
    MARKET_BAR_PARQUET_COLUMNS,
    MARKET_BAR_SCHEMA_VERSION,
    BarInterval,
    EquitySplitEnvelope,
    MarketBarEnvelope,
    SplitSourceProvider,
)
from collectors.contracts.staging import (
    ArtifactEntry,
    StagingManifest,
    write_staging_manifest,
)


_SAFE_SLUG_RE = re.compile(r"[^A-Za-z0-9_-]+")


def _sanitize_slug(raw: str) -> str:
    cleaned = _SAFE_SLUG_RE.sub("_", raw.strip()).strip("_")
    return cleaned if cleaned else "batch"


def _utc_now(explicit: Optional[datetime]) -> datetime:
    if explicit is not None:
        return ensure_utc_datetime(explicit)
    return datetime.now(timezone.utc)


def _import_pyarrow() -> Tuple[Any, Any]:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError(
            "pyarrow is required for MarketBarEnvelope Parquet serialization; "
            'install it with `pip install "collectors[market]"`'
        ) from exc
    return pa, pq


def _arrow_type_for_spec(pa: Any, type_spec: str) -> Any:
    if type_spec == "string":
        return pa.string()
    if type_spec == "timestamp[ns, tz=UTC]":
        return pa.timestamp("ns", tz="UTC")
    if type_spec == "float64":
        return pa.float64()
    if type_spec == "int64":
        return pa.int64()
    raise ValueError(f"Unsupported Parquet column spec: {type_spec!r}")


def bars_to_arrow_table(bars: Sequence[MarketBarEnvelope]) -> Any:
    """Convert `MarketBarEnvelope`s into a schema-exact PyArrow Table sorted by `(symbol, ts_utc)`."""
    pa, _ = _import_pyarrow()
    ordered = sorted(
        bars,
        key=lambda b: (b.symbol, b.ts_utc, b.bar_interval, b.feed_venue),
    )

    fields = [pa.field(name, _arrow_type_for_spec(pa, spec)) for name, spec in MARKET_BAR_PARQUET_COLUMNS]
    schema = pa.schema(fields)

    columns: Dict[str, List[Any]] = {name: [] for name, _ in MARKET_BAR_PARQUET_COLUMNS}
    for bar in ordered:
        columns["schema_version"].append(bar.schema_version)
        columns["symbol"].append(bar.symbol)
        columns["bar_interval"].append(bar.bar_interval)
        columns["ts_utc"].append(bar.ts_utc)
        columns["ts_close_utc"].append(bar.ts_close_utc)
        columns["open"].append(bar.open)
        columns["high"].append(bar.high)
        columns["low"].append(bar.low)
        columns["close"].append(bar.close)
        columns["volume"].append(bar.volume)
        columns["vwap"].append(bar.vwap)
        columns["trade_count"].append(bar.trade_count)
        columns["twap_bid"].append(bar.twap_bid)
        columns["twap_ask"].append(bar.twap_ask)
        columns["mean_spread_bps"].append(bar.mean_spread_bps)
        columns["halt_count"].append(bar.halt_count)
        columns["feed_venue"].append(bar.feed_venue)
        columns["adjustment_basis"].append(bar.adjustment_basis)
        columns["ingested_at_utc"].append(bar.ingested_at_utc)

    arrays = [
        pa.array(columns[name], type=_arrow_type_for_spec(pa, spec))
        for name, spec in MARKET_BAR_PARQUET_COLUMNS
    ]
    return pa.Table.from_arrays(arrays, schema=schema)


def write_market_bars_parquet(
    dest: Path | str,
    bars: Sequence[MarketBarEnvelope],
    *,
    compression: str = "zstd",
) -> Tuple[str, int, int]:
    """Atomically write `bars` to Parquet, verify row count, and return `(sha256, bytes, rows)`."""
    if not bars:
        raise ValueError("bars must contain at least one MarketBarEnvelope")
    _, pq = _import_pyarrow()
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    table = bars_to_arrow_table(bars)

    tmp_path: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=target.parent,
            prefix=f".tmp-{target.name}-",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            pq.write_table(table, handle, compression=compression)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
        tmp_path = None
    finally:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)

    metadata = pq.read_metadata(target)
    if metadata.num_rows != len(bars):
        raise RuntimeError(
            f"Parquet verification failed for {target.name}: expected {len(bars)} rows, found {metadata.num_rows}"
        )
    return sha256_file(target), target.stat().st_size, len(bars)


def emit_market_staging_drop(
    staging_root: Path | str,
    bars: Iterable[MarketBarEnvelope],
    *,
    batch_id: str,
    compression: str = "zstd",
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
) -> Tuple[Path, int]:
    """Write canonical `market_bar.v1` Parquet artifacts and commit `StagingManifest(stream='market')`."""
    clean_batch_id = batch_id.strip()
    if not clean_batch_id:
        raise ValueError("batch_id must be a non-empty string")

    grouped: Dict[Tuple[BarInterval, str], List[MarketBarEnvelope]] = defaultdict(list)
    for bar in bars:
        grouped[(bar.bar_interval, bar.feed_venue)].append(bar)

    if not grouped:
        raise ValueError("bars must yield at least one MarketBarEnvelope to emit a staging drop")

    root = Path(staging_root)
    slug = _sanitize_slug(clean_batch_id)
    drop_ts = _utc_now(created_at_utc)

    artifacts: List[ArtifactEntry] = []
    total_rows = 0
    for (bar_interval, feed_venue), group_bars in sorted(grouped.items(), key=lambda item: item[0]):
        venue_slug = _sanitize_slug(feed_venue)
        rel_path = f"bars_{bar_interval}/{slug}_{venue_slug}.parquet"
        digest, byte_size, row_count = write_market_bars_parquet(
            root / rel_path,
            group_bars,
            compression=compression,
        )
        artifacts.append(
            ArtifactEntry(
                relative_path=rel_path,
                sha256=digest,
                byte_size=byte_size,
                record_count=row_count,
                envelope_schema_version=MARKET_BAR_SCHEMA_VERSION,
            )
        )
        total_rows += row_count

    manifest = StagingManifest(
        batch_id=clean_batch_id,
        stream="market",
        created_at_utc=drop_ts,
        artifacts=tuple(artifacts),
    )
    manifest_path = write_staging_manifest(root, manifest, manifest_name=manifest_name)
    return manifest_path, total_rows


def publish_market_bars_to_kafka(
    bars: Iterable[MarketBarEnvelope],
    publisher: EnvelopePublisher,
    *,
    topic: Optional[str] = None,
    flush: bool = True,
) -> Tuple[PublishedMessage, ...]:
    """Publish `MarketBarEnvelope`s onto `market_bars_raw` (or `KAFKA_MARKET_TOPIC`) keyed by symbol."""
    resolved_topic = (
        topic.strip() if topic is not None and topic.strip() else resolve_stream_topic("market")
    )
    published: List[PublishedMessage] = []
    for bar in bars:
        published.append(publisher.publish(resolved_topic, bar))

    if flush and published:
        publisher.flush()
    return tuple(published)


def splits_to_arrow_table(splits: Sequence[EquitySplitEnvelope]) -> Any:
    """Convert `EquitySplitEnvelope`s into a schema-exact PyArrow Table sorted by `(symbol, ex_date)`."""
    pa, _ = _import_pyarrow()
    ordered = sorted(
        splits,
        key=lambda s: (s.symbol, s.ex_date.isoformat(), s.cik or "", s.source_provider),
    )

    fields = [
        pa.field(name, _arrow_type_for_spec(pa, spec))
        for name, spec in EQUITY_SPLIT_PARQUET_COLUMNS
    ]
    schema = pa.schema(fields)

    columns: Dict[str, List[Any]] = {name: [] for name, _ in EQUITY_SPLIT_PARQUET_COLUMNS}
    for item in ordered:
        columns["schema_version"].append(item.schema_version)
        columns["symbol"].append(item.symbol)
        columns["cik"].append(item.cik)
        columns["ex_date"].append(item.ex_date.isoformat())
        columns["split_numerator"].append(item.split_numerator)
        columns["split_denominator"].append(item.split_denominator)
        columns["split_factor"].append(item.split_factor)
        columns["split_type"].append(item.split_type)
        columns["declared_date"].append(
            item.declared_date.isoformat() if item.declared_date is not None else None
        )
        columns["accepted_at_utc"].append(item.accepted_at_utc)
        columns["accession_number"].append(item.accession_number)
        columns["source_provider"].append(item.source_provider)
        columns["ingested_at_utc"].append(item.ingested_at_utc)

    arrays = [
        pa.array(columns[name], type=_arrow_type_for_spec(pa, spec))
        for name, spec in EQUITY_SPLIT_PARQUET_COLUMNS
    ]
    return pa.Table.from_arrays(arrays, schema=schema)


def write_equity_splits_parquet(
    dest: Path | str,
    splits: Sequence[EquitySplitEnvelope],
    *,
    compression: str = "zstd",
) -> Tuple[str, int, int]:
    """Atomically write `splits` to Parquet, verify row count, and return `(sha256, bytes, rows)`."""
    if not splits:
        raise ValueError("splits must contain at least one EquitySplitEnvelope")
    _, pq = _import_pyarrow()
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    table = splits_to_arrow_table(splits)

    tmp_path: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=target.parent,
            prefix=f".tmp-{target.name}-",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            pq.write_table(table, handle, compression=compression)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
        tmp_path = None
    finally:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)

    metadata = pq.read_metadata(target)
    if metadata.num_rows != len(splits):
        raise RuntimeError(
            f"Parquet verification failed for {target.name}: expected {len(splits)} rows, found {metadata.num_rows}"
        )
    return sha256_file(target), target.stat().st_size, len(splits)


def emit_equity_splits_staging_drop(
    staging_root: Path | str,
    splits: Iterable[EquitySplitEnvelope],
    *,
    batch_id: str,
    compression: str = "zstd",
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
) -> Tuple[Path, int]:
    """Write canonical `equity_split.v1` Parquet artifacts and commit `StagingManifest(stream='market')`."""
    clean_batch_id = batch_id.strip()
    if not clean_batch_id:
        raise ValueError("batch_id must be a non-empty string")

    grouped: Dict[SplitSourceProvider, List[EquitySplitEnvelope]] = defaultdict(list)
    for item in splits:
        grouped[item.source_provider].append(item)

    if not grouped:
        raise ValueError("splits must yield at least one EquitySplitEnvelope to emit a staging drop")

    root = Path(staging_root)
    slug = _sanitize_slug(clean_batch_id)
    drop_ts = _utc_now(created_at_utc)

    artifacts: List[ArtifactEntry] = []
    total_rows = 0
    for provider, group_splits in sorted(grouped.items(), key=lambda kv: kv[0]):
        provider_slug = _sanitize_slug(provider)
        rel_path = f"splits/{slug}_{provider_slug}.parquet"
        digest, byte_size, row_count = write_equity_splits_parquet(
            root / rel_path,
            group_splits,
            compression=compression,
        )
        artifacts.append(
            ArtifactEntry(
                relative_path=rel_path,
                sha256=digest,
                byte_size=byte_size,
                record_count=row_count,
                envelope_schema_version=EQUITY_SPLIT_SCHEMA_VERSION,
            )
        )
        total_rows += row_count

    manifest = StagingManifest(
        batch_id=clean_batch_id,
        stream="market",
        created_at_utc=drop_ts,
        artifacts=tuple(artifacts),
    )
    manifest_path = write_staging_manifest(root, manifest, manifest_name=manifest_name)
    return manifest_path, total_rows


def publish_equity_splits_to_kafka(
    splits: Iterable[EquitySplitEnvelope],
    publisher: EnvelopePublisher,
    *,
    topic: Optional[str] = None,
    flush: bool = True,
) -> Tuple[PublishedMessage, ...]:
    """Publish `EquitySplitEnvelope`s onto `equity_splits_raw` (or `KAFKA_SPLITS_TOPIC`) keyed by symbol."""
    resolved_topic = (
        topic.strip() if topic is not None and topic.strip() else resolve_splits_topic()
    )
    published: List[PublishedMessage] = []
    for item in splits:
        published.append(publisher.publish(resolved_topic, item))

    if flush and published:
        publisher.flush()
    return tuple(published)


__all__ = [
    "bars_to_arrow_table",
    "emit_equity_splits_staging_drop",
    "emit_market_staging_drop",
    "publish_equity_splits_to_kafka",
    "publish_market_bars_to_kafka",
    "splits_to_arrow_table",
    "write_equity_splits_parquet",
    "write_market_bars_parquet",
]
