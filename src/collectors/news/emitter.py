"""Stateless financial news Kafka ingress publisher & chunked NDJSON diode emitter (ADR-00005 Stage 5c).

Bridges `NewsEnvelope` (`news.v1`) records onto `ADR-00003` transport & diode primitives:
- Live forward streams publish via `EnvelopePublisher` onto `financial_news_raw` (or
  `KAFKA_NEWS_TOPIC` override) keyed deterministically by primary ticker or `source_hash`.
- Historical multi-year archives (FNSPID / Form 8-K) emit atomic chunked NDJSON shards
  (`shards/<batch_id>_<idx:05d>.jsonl`) committed last via SHA-256 `StagingManifest`.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import re
from typing import Iterable, List, Optional, Tuple

from collectors.contracts.base import ensure_utc_datetime
from collectors.contracts.kafka import (
    EnvelopePublisher,
    PublishedMessage,
    resolve_stream_topic,
)
from collectors.contracts.news import NEWS_SCHEMA_VERSION, NewsEnvelope
from collectors.contracts.staging import (
    ArtifactEntry,
    StagingManifest,
    atomic_write_ndjson_envelopes,
    write_staging_manifest,
)

DEFAULT_NEWS_SHARD_RECORDS: int = 5_000
_SAFE_SLUG_RE = re.compile(r"[^A-Za-z0-9_-]+")


def _sanitize_slug(raw: str) -> str:
    cleaned = _SAFE_SLUG_RE.sub("_", raw.strip()).strip("_")
    return cleaned if cleaned else "batch"


def _utc_now(explicit: Optional[datetime]) -> datetime:
    if explicit is not None:
        return ensure_utc_datetime(explicit)
    return datetime.now(timezone.utc)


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


__all__ = [
    "DEFAULT_NEWS_SHARD_RECORDS",
    "emit_news_staging_drop",
    "publish_news_to_kafka",
]
