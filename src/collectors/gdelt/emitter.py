"""GDELT 2.0 Events monthly Hive Zstd Parquet emitter & Kafka publisher (ADR-00011 Stage 11f)."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import os
from pathlib import Path
import tempfile
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from collectors.contracts.base import ensure_utc_datetime, sha256_file
from collectors.contracts.gdelt import (
    GDELT_EVENT_PARQUET_COLUMNS,
    GDELT_EVENT_SCHEMA_VERSION,
    GdeltEventEnvelope,
)
from collectors.contracts.kafka import (
    EnvelopePublisher,
    PublishedMessage,
    resolve_stream_topic,
)
from collectors.contracts.staging import (
    ArtifactEntry,
    ManifestIntegrityError,
    StagingManifest,
    verify_staging_manifest,
    write_staging_manifest,
)

DEFAULT_GDELT_PARQUET_FLUSH_THRESHOLD: int = 50_000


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
            "pyarrow is required for GdeltEventEnvelope Parquet serialization; "
            'install it with `pip install "collectors[gdelt]"`'
        ) from exc
    return pa, pq


def _arrow_type_for_spec(pa: Any, type_spec: str) -> Any:
    if type_spec == "string":
        return pa.string()
    if type_spec == "timestamp[ns, tz=UTC]":
        return pa.timestamp("ns", tz="UTC")
    if type_spec == "int64":
        return pa.int64()
    if type_spec == "float64":
        return pa.float64()
    if type_spec == "bool":
        return pa.bool_()
    raise ValueError(f"Unsupported GDELT Parquet column spec: {type_spec!r}")


def _coerce_utc_row_ts(raw_value: Any) -> Any:
    if isinstance(raw_value, datetime):
        if raw_value.tzinfo is None:
            return raw_value.replace(tzinfo=timezone.utc)
        return raw_value.astimezone(timezone.utc)
    return raw_value


def gdelt_events_parquet_relative_path(added_at_utc: datetime) -> str:
    """Return canonical monthly Hive Parquet path partitioned strictly by `added_at_utc`."""
    ts = ensure_utc_datetime(added_at_utc)
    return f"events/year={ts.year:04d}/month={ts.month:02d}/part.parquet"


def gdelt_events_to_arrow_table(events: Sequence[GdeltEventEnvelope]) -> Any:
    """Convert `GdeltEventEnvelope`s into a schema-exact PyArrow Table sorted by `(added_at_utc, global_event_id)`."""
    pa, _ = _import_pyarrow()
    ordered = sorted(events, key=lambda evt: (evt.added_at_utc, evt.global_event_id))

    fields = [
        pa.field(name, _arrow_type_for_spec(pa, spec))
        for name, spec in GDELT_EVENT_PARQUET_COLUMNS
    ]
    schema = pa.schema(fields)

    columns: Dict[str, List[Any]] = {name: [] for name, _ in GDELT_EVENT_PARQUET_COLUMNS}
    for evt in ordered:
        columns["schema_version"].append(evt.schema_version)
        columns["global_event_id"].append(evt.global_event_id)
        columns["event_date"].append(evt.event_date)
        columns["added_at_utc"].append(evt.added_at_utc)
        columns["ingested_at_utc"].append(evt.ingested_at_utc)
        columns["actor1_code"].append(evt.actor1_code)
        columns["actor1_name"].append(evt.actor1_name)
        columns["actor1_country_code"].append(evt.actor1_country_code)
        columns["actor1_type_code"].append(evt.actor1_type_code)
        columns["actor2_code"].append(evt.actor2_code)
        columns["actor2_name"].append(evt.actor2_name)
        columns["actor2_country_code"].append(evt.actor2_country_code)
        columns["actor2_type_code"].append(evt.actor2_type_code)
        columns["is_root_event"].append(evt.is_root_event)
        columns["event_code"].append(evt.event_code)
        columns["event_base_code"].append(evt.event_base_code)
        columns["event_root_code"].append(evt.event_root_code)
        columns["quad_class"].append(evt.quad_class)
        columns["goldstein_scale"].append(evt.goldstein_scale)
        columns["num_mentions"].append(evt.num_mentions)
        columns["num_sources"].append(evt.num_sources)
        columns["num_articles"].append(evt.num_articles)
        columns["avg_tone"].append(evt.avg_tone)
        columns["action_geo_type"].append(evt.action_geo_type)
        columns["action_geo_fullname"].append(evt.action_geo_fullname)
        columns["action_geo_country_code"].append(evt.action_geo_country_code)
        columns["action_geo_adm1_code"].append(evt.action_geo_adm1_code)
        columns["action_geo_lat"].append(evt.action_geo_lat)
        columns["action_geo_lon"].append(evt.action_geo_lon)
        columns["source_url"].append(evt.source_url)

    arrays = [
        pa.array(columns[name], type=_arrow_type_for_spec(pa, spec))
        for name, spec in GDELT_EVENT_PARQUET_COLUMNS
    ]
    return pa.Table.from_arrays(arrays, schema=schema)


def write_gdelt_events_parquet(
    dest: Path | str,
    events: Sequence[GdeltEventEnvelope],
    *,
    compression: str = "zstd",
) -> Tuple[str, int, int]:
    """Atomically write `events` to Parquet, verify row count, and return `(sha256, bytes, rows)`."""
    if not events:
        raise ValueError("events must contain at least one GdeltEventEnvelope")
    _, pq = _import_pyarrow()
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    table = gdelt_events_to_arrow_table(events)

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
    if metadata.num_rows != len(events):
        raise RuntimeError(
            f"Parquet verification failed for {target.name}: "
            f"expected {len(events)} rows, found {metadata.num_rows}"
        )
    return sha256_file(target), target.stat().st_size, len(events)


def _read_gdelt_events_parquet(path: Path) -> List[GdeltEventEnvelope]:
    _, pq = _import_pyarrow()
    table = pq.read_table(path)
    expected_cols = tuple(name for name, _ in GDELT_EVENT_PARQUET_COLUMNS)
    actual_cols = tuple(table.schema.names)
    if actual_cols != expected_cols:
        raise ManifestIntegrityError(
            f"GDELT Parquet schema mismatch in {path.name}: "
            f"expected {expected_cols}, found {actual_cols}"
        )
    loaded: List[GdeltEventEnvelope] = []
    for row in table.to_pylist():
        row["added_at_utc"] = _coerce_utc_row_ts(row.get("added_at_utc"))
        row["ingested_at_utc"] = _coerce_utc_row_ts(row.get("ingested_at_utc"))
        loaded.append(GdeltEventEnvelope.model_validate(row))
    return loaded


def _load_existing_gdelt_artifacts(root: Path, manifest_name: str) -> Dict[str, ArtifactEntry]:
    existing_path = root / manifest_name
    if not existing_path.is_file():
        return {}
    existing = verify_staging_manifest(existing_path, staging_root=root)
    if existing.stream != "gdelt":
        raise ManifestIntegrityError(
            f"Cannot merge into non-gdelt staging manifest (stream={existing.stream!r})"
        )
    return {entry.relative_path: entry for entry in existing.artifacts}


def emit_gdelt_events_parquet_drop(
    staging_root: Path | str,
    events: Iterable[GdeltEventEnvelope],
    *,
    batch_id: str,
    compression: str = "zstd",
    flush_threshold: int = DEFAULT_GDELT_PARQUET_FLUSH_THRESHOLD,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
    merge_existing_manifest: bool = True,
    merge_existing_monthly: bool = True,
) -> Tuple[Path, int]:
    """Stream `GdeltEventEnvelope`s into monthly Hive Zstd Parquet and commit a cumulative manifest."""
    clean_batch_id = batch_id.strip()
    if not clean_batch_id:
        raise ValueError("batch_id must be a non-empty string")
    if flush_threshold < 1:
        raise ValueError(f"flush_threshold must be >= 1, got {flush_threshold}")

    root = Path(staging_root)
    drop_ts = _utc_now(created_at_utc)
    artifacts_by_path: Dict[str, ArtifactEntry] = (
        _load_existing_gdelt_artifacts(root, manifest_name)
        if merge_existing_manifest
        else {}
    )

    pending_by_path: Dict[str, Dict[int, GdeltEventEnvelope]] = defaultdict(dict)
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
            merged: Dict[int, GdeltEventEnvelope] = {}
            should_merge_disk = target.is_file() and (
                merge_existing_monthly or rel_path in touched_paths
            )
            if should_merge_disk:
                for existing_evt in _read_gdelt_events_parquet(target):
                    merged[existing_evt.global_event_id] = existing_evt
            merged.update(incoming_map)

            merged_list = list(merged.values())
            digest, byte_size, row_count = write_gdelt_events_parquet(
                target,
                merged_list,
                compression=compression,
            )
            artifacts_by_path[rel_path] = ArtifactEntry(
                relative_path=rel_path,
                sha256=digest,
                byte_size=byte_size,
                record_count=row_count,
                envelope_schema_version=GDELT_EVENT_SCHEMA_VERSION,
            )
            touched_paths.add(rel_path)

        pending_by_path.clear()
        buffered_count = 0

    for evt in events:
        rel_path = gdelt_events_parquet_relative_path(evt.added_at_utc)
        bucket = pending_by_path[rel_path]
        if evt.global_event_id not in bucket:
            buffered_count += 1
        bucket[evt.global_event_id] = evt
        if buffered_count >= flush_threshold:
            _flush_pending()

    _flush_pending()

    if not touched_paths:
        raise ValueError("events must yield at least one GdeltEventEnvelope to emit a Parquet drop")

    sorted_artifacts = tuple(artifacts_by_path[k] for k in sorted(artifacts_by_path.keys()))
    manifest = StagingManifest(
        batch_id=clean_batch_id,
        stream="gdelt",
        created_at_utc=drop_ts,
        artifacts=sorted_artifacts,
    )
    manifest_path = write_staging_manifest(root, manifest, manifest_name=manifest_name)
    total_touched_rows = sum(artifacts_by_path[p].record_count for p in touched_paths)
    return manifest_path, total_touched_rows


def publish_gdelt_events_to_kafka(
    events: Iterable[GdeltEventEnvelope],
    publisher: EnvelopePublisher,
    *,
    topic: Optional[str] = None,
    dedupe_in_batch: bool = True,
    flush: bool = True,
) -> Tuple[PublishedMessage, ...]:
    """Publish `GdeltEventEnvelope` records onto `gdelt_events_raw` (or `KAFKA_GDELT_TOPIC`)."""
    resolved_topic = (
        topic.strip() if topic is not None and topic.strip() else resolve_stream_topic("gdelt")
    )
    published: List[PublishedMessage] = []
    seen_ids: Set[int] = set()

    for evt in events:
        if dedupe_in_batch:
            if evt.global_event_id in seen_ids:
                continue
            seen_ids.add(evt.global_event_id)
        published.append(publisher.publish(resolved_topic, evt))

    if flush and published:
        publisher.flush()
    return tuple(published)


__all__ = [
    "DEFAULT_GDELT_PARQUET_FLUSH_THRESHOLD",
    "emit_gdelt_events_parquet_drop",
    "gdelt_events_parquet_relative_path",
    "gdelt_events_to_arrow_table",
    "publish_gdelt_events_to_kafka",
    "write_gdelt_events_parquet",
]
