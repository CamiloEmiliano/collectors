"""Stateless financial news Kafka ingress publisher & diode emitters (ADR-00005 / ADR-00011).

Bridges `NewsEnvelope` (`news.v1`) records onto `ADR-00003` transport & diode primitives:
- Live forward streams publish via `EnvelopePublisher` onto `financial_news_raw` (or
  `KAFKA_NEWS_TOPIC` override) keyed deterministically by primary ticker or `source_hash`.
- Historical archives emit either atomic chunked NDJSON shards (`emit_news_staging_drop`)
  or monthly Hive-partitioned Zstd Parquet files (`emit_news_parquet_drop`, ADR-00011 11c)
  committed last via an atomic SHA-256 `StagingManifest`.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import tempfile
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from collectors.contracts.base import ensure_utc_datetime, sha256_file
from collectors.contracts.kafka import (
    EnvelopePublisher,
    PublishedMessage,
    resolve_stream_topic,
)
from collectors.contracts.news import (
    NEWS_PARQUET_COLUMNS,
    NEWS_SCHEMA_VERSION,
    NewsEnvelope,
)
from collectors.contracts.staging import (
    ArtifactEntry,
    ManifestIntegrityError,
    StagingManifest,
    atomic_write_ndjson_envelopes,
    verify_staging_manifest,
    write_staging_manifest,
)

DEFAULT_NEWS_SHARD_RECORDS: int = 5_000
DEFAULT_NEWS_PARQUET_FLUSH_THRESHOLD: int = 50_000
_SAFE_SLUG_RE = re.compile(r"[^A-Za-z0-9_-]+")


def _sanitize_slug(raw: str) -> str:
    cleaned = _SAFE_SLUG_RE.sub("_", raw.strip()).strip("_")
    return cleaned if cleaned else "batch"


def _sanitize_provider_slug(provider: str) -> str:
    cleaned = _SAFE_SLUG_RE.sub("_", provider.strip().lower()).strip("_")
    return cleaned if cleaned else "unknown"


def _utc_now(explicit: Optional[datetime]) -> datetime:
    if explicit is not None:
        return ensure_utc_datetime(explicit)
    return datetime.now(timezone.utc)


def _import_pyarrow() -> Tuple[Any, Any]:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:  # pragma: no cover
        raise RuntimeError(
            "pyarrow is required for NewsEnvelope Parquet serialization; "
            'install it with `pip install "collectors[news]"`'
        ) from exc
    return pa, pq


def _arrow_type_for_spec(pa: Any, type_spec: str) -> Any:
    if type_spec == "string":
        return pa.string()
    if type_spec == "timestamp[ns, tz=UTC]":
        return pa.timestamp("ns", tz="UTC")
    if type_spec == "list<string>":
        return pa.list_(pa.string())
    raise ValueError(f"Unsupported news Parquet column spec: {type_spec!r}")


def _coerce_utc_row_ts(raw_value: Any) -> Any:
    if isinstance(raw_value, datetime):
        if raw_value.tzinfo is None:
            return raw_value.replace(tzinfo=timezone.utc)
        return raw_value.astimezone(timezone.utc)
    return raw_value


def news_parquet_relative_path(source_provider: str, published_at_utc: datetime) -> str:
    """Return canonical monthly Hive Parquet path for a `NewsEnvelope`."""
    ts = ensure_utc_datetime(published_at_utc)
    provider_slug = _sanitize_provider_slug(source_provider)
    return f"articles/provider={provider_slug}/year={ts.year:04d}/month={ts.month:02d}/part.parquet"


def news_envelopes_to_arrow_table(envelopes: Sequence[NewsEnvelope]) -> Any:
    """Convert `NewsEnvelope`s into a schema-exact PyArrow Table sorted by `(published_at_utc, source_hash)`."""
    pa, _ = _import_pyarrow()
    ordered = sorted(
        envelopes,
        key=lambda env: (env.published_at_utc, env.source_hash),
    )

    fields = [pa.field(name, _arrow_type_for_spec(pa, spec)) for name, spec in NEWS_PARQUET_COLUMNS]
    schema = pa.schema(fields)

    columns: Dict[str, List[Any]] = {name: [] for name, _ in NEWS_PARQUET_COLUMNS}
    for env in ordered:
        columns["schema_version"].append(env.schema_version)
        columns["source_provider"].append(env.source_provider)
        columns["external_id"].append(env.external_id)
        columns["published_at_utc"].append(env.published_at_utc)
        columns["ingested_at_utc"].append(env.ingested_at_utc)
        columns["tickers"].append(list(env.tickers))
        columns["headline"].append(env.headline)
        columns["body"].append(env.body)
        columns["source_url"].append(env.source_url)
        columns["source_hash"].append(env.source_hash)

    arrays = [
        pa.array(columns[name], type=_arrow_type_for_spec(pa, spec))
        for name, spec in NEWS_PARQUET_COLUMNS
    ]
    return pa.Table.from_arrays(arrays, schema=schema)


def write_news_envelopes_parquet(
    dest: Path | str,
    envelopes: Sequence[NewsEnvelope],
    *,
    compression: str = "zstd",
) -> Tuple[str, int, int]:
    """Atomically write `envelopes` to Parquet, verify row count, and return `(sha256, bytes, rows)`."""
    if not envelopes:
        raise ValueError("envelopes must contain at least one NewsEnvelope")
    _, pq = _import_pyarrow()
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    table = news_envelopes_to_arrow_table(envelopes)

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
    if metadata.num_rows != len(envelopes):
        raise RuntimeError(
            f"Parquet verification failed for {target.name}: "
            f"expected {len(envelopes)} rows, found {metadata.num_rows}"
        )
    return sha256_file(target), target.stat().st_size, len(envelopes)


def _read_news_envelopes_parquet(path: Path) -> List[NewsEnvelope]:
    _, pq = _import_pyarrow()
    table = pq.read_table(path)
    expected_cols = tuple(name for name, _ in NEWS_PARQUET_COLUMNS)
    actual_cols = tuple(table.schema.names)
    if actual_cols != expected_cols:
        raise ManifestIntegrityError(
            f"News Parquet schema mismatch in {path.name}: "
            f"expected {expected_cols}, found {actual_cols}"
        )
    loaded: List[NewsEnvelope] = []
    for row in table.to_pylist():
        row["published_at_utc"] = _coerce_utc_row_ts(row.get("published_at_utc"))
        row["ingested_at_utc"] = _coerce_utc_row_ts(row.get("ingested_at_utc"))
        row["tickers"] = tuple(row.get("tickers") or ())
        loaded.append(NewsEnvelope.model_validate(row))
    return loaded


def _load_existing_news_artifacts(root: Path, manifest_name: str) -> Dict[str, ArtifactEntry]:
    existing_path = root / manifest_name
    if not existing_path.is_file():
        return {}
    existing = verify_staging_manifest(existing_path, staging_root=root)
    if existing.stream != "news":
        raise ManifestIntegrityError(
            f"Cannot merge into non-news staging manifest (stream={existing.stream!r})"
        )
    return {entry.relative_path: entry for entry in existing.artifacts}


def publish_news_to_kafka(
    envelopes: Iterable[NewsEnvelope],
    publisher: EnvelopePublisher,
    *,
    topic: Optional[str] = None,
    dedupe_in_batch: bool = True,
    flush: bool = True,
) -> Tuple[PublishedMessage, ...]:
    """Publish verified `NewsEnvelope` records to Kafka via `EnvelopePublisher`."""
    resolved_topic = topic.strip() if topic is not None and topic.strip() else resolve_stream_topic("news")
    published: List[PublishedMessage] = []
    seen_hashes: set[str] = set()

    for env in envelopes:
        if not env.verify_source_hash():
            raise ValueError(
                f"Refusing to publish NewsEnvelope with mismatched source_hash: {env.source_hash!r}"
            )
        if dedupe_in_batch:
            if env.source_hash in seen_hashes:
                continue
            seen_hashes.add(env.source_hash)
        msg = publisher.publish(resolved_topic, env)
        published.append(msg)

    if flush and published:
        publisher.flush()
    return tuple(published)


def emit_news_staging_drop(
    staging_root: Path | str,
    envelopes: Iterable[NewsEnvelope],
    *,
    batch_id: str,
    max_records_per_shard: int = DEFAULT_NEWS_SHARD_RECORDS,
    dedupe_in_batch: bool = True,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
) -> Tuple[Path, int]:
    """Stream `NewsEnvelope`s into atomic NDJSON shards and commit `StagingManifest` (`stream='news'`).

    Returns:
        `(manifest_path, total_records_written)`
    """
    clean_batch_id = batch_id.strip()
    if not clean_batch_id:
        raise ValueError("batch_id must be a non-empty string")
    if max_records_per_shard < 1:
        raise ValueError(f"max_records_per_shard must be >= 1, got {max_records_per_shard}")

    root = Path(staging_root)
    slug = _sanitize_slug(clean_batch_id)
    drop_ts = _utc_now(created_at_utc)

    artifacts: List[ArtifactEntry] = []
    chunk: List[NewsEnvelope] = []
    seen_hashes: set[str] = set()
    shard_idx = 0
    total_written = 0

    def _flush_chunk() -> None:
        nonlocal shard_idx, total_written
        if not chunk:
            return
        rel_path = f"shards/{slug}_{shard_idx:05d}.jsonl"
        entry = atomic_write_ndjson_envelopes(
            root,
            rel_path,
            chunk,
            envelope_schema_version=NEWS_SCHEMA_VERSION,
        )
        artifacts.append(entry)
        total_written += len(chunk)
        shard_idx += 1
        chunk.clear()

    for env in envelopes:
        if not env.verify_source_hash():
            raise ValueError(
                f"Refusing to stage NewsEnvelope with mismatched source_hash: {env.source_hash!r}"
            )
        if dedupe_in_batch:
            if env.source_hash in seen_hashes:
                continue
            seen_hashes.add(env.source_hash)
        chunk.append(env)
        if len(chunk) >= max_records_per_shard:
            _flush_chunk()

    _flush_chunk()

    if not artifacts:
        raise ValueError("envelopes must yield at least one NewsEnvelope to emit a staging drop")

    manifest = StagingManifest(
        batch_id=clean_batch_id,
        stream="news",
        created_at_utc=drop_ts,
        artifacts=tuple(artifacts),
    )
    manifest_path = write_staging_manifest(root, manifest, manifest_name=manifest_name)
    return manifest_path, total_written


def emit_news_parquet_drop(
    staging_root: Path | str,
    envelopes: Iterable[NewsEnvelope],
    *,
    batch_id: str,
    compression: str = "zstd",
    flush_threshold: int = DEFAULT_NEWS_PARQUET_FLUSH_THRESHOLD,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
    merge_existing_manifest: bool = True,
    merge_existing_monthly: bool = True,
) -> Tuple[Path, int]:
    """Stream `NewsEnvelope`s into monthly Hive Zstd Parquet files and commit a cumulative manifest.

    Uses bounded-memory periodic flushing so multi-million-row historical archives never
    accumulate an unbounded global deduplication set in RAM.
    """
    clean_batch_id = batch_id.strip()
    if not clean_batch_id:
        raise ValueError("batch_id must be a non-empty string")
    if flush_threshold < 1:
        raise ValueError(f"flush_threshold must be >= 1, got {flush_threshold}")

    root = Path(staging_root)
    drop_ts = _utc_now(created_at_utc)
    artifacts_by_path: Dict[str, ArtifactEntry] = (
        _load_existing_news_artifacts(root, manifest_name)
        if merge_existing_manifest
        else {}
    )

    pending_by_path: Dict[str, Dict[str, NewsEnvelope]] = defaultdict(dict)
    touched_paths: Set[str] = set()
    buffered_count = 0

    def _flush_pending() -> None:
        nonlocal buffered_count
        if not pending_by_path:
            return
        for rel_path in sorted(pending_by_path.keys()):
            incoming_map = pending_by_path[rel_path]
            if not incoming_map:
                continue
            target = root / rel_path
            merged: Dict[str, NewsEnvelope] = {}
            should_merge_disk = target.is_file() and (
                merge_existing_monthly or rel_path in touched_paths
            )
            if should_merge_disk:
                for existing_env in _read_news_envelopes_parquet(target):
                    merged[existing_env.source_hash] = existing_env
            merged.update(incoming_map)

            merged_list = list(merged.values())
            digest, byte_size, row_count = write_news_envelopes_parquet(
                target,
                merged_list,
                compression=compression,
            )
            artifacts_by_path[rel_path] = ArtifactEntry(
                relative_path=rel_path,
                sha256=digest,
                byte_size=byte_size,
                record_count=row_count,
                envelope_schema_version=NEWS_SCHEMA_VERSION,
            )
            touched_paths.add(rel_path)

        pending_by_path.clear()
        buffered_count = 0

    for env in envelopes:
        if not env.verify_source_hash():
            raise ValueError(
                f"Refusing to stage NewsEnvelope with mismatched source_hash: {env.source_hash!r}"
            )
        rel_path = news_parquet_relative_path(env.source_provider, env.published_at_utc)
        bucket = pending_by_path[rel_path]
        if env.source_hash not in bucket:
            buffered_count += 1
        bucket[env.source_hash] = env
        if buffered_count >= flush_threshold:
            _flush_pending()

    _flush_pending()

    if not touched_paths:
        raise ValueError("envelopes must yield at least one NewsEnvelope to emit a Parquet drop")

    sorted_artifacts = tuple(artifacts_by_path[k] for k in sorted(artifacts_by_path.keys()))
    manifest = StagingManifest(
        batch_id=clean_batch_id,
        stream="news",
        created_at_utc=drop_ts,
        artifacts=sorted_artifacts,
    )
    manifest_path = write_staging_manifest(root, manifest, manifest_name=manifest_name)
    total_touched_rows = sum(artifacts_by_path[p].record_count for p in touched_paths)
    return manifest_path, total_touched_rows


__all__ = [
    "DEFAULT_NEWS_PARQUET_FLUSH_THRESHOLD",
    "DEFAULT_NEWS_SHARD_RECORDS",
    "emit_news_parquet_drop",
    "emit_news_staging_drop",
    "news_envelopes_to_arrow_table",
    "news_parquet_relative_path",
    "publish_news_to_kafka",
    "write_news_envelopes_parquet",
]
