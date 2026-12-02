"""Offline unit tests for financial news Kafka & NDJSON staging emitter (ADR-00005 Stage 5c)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Tuple

import pytest

from collectors.contracts.kafka import InMemoryPublisher
from collectors.contracts.news import NEWS_SCHEMA_VERSION, NewsEnvelope
from collectors.contracts.staging import ManifestIntegrityError, verify_staging_manifest
from collectors.news import emit_news_staging_drop, publish_news_to_kafka


def _make_envelope(idx: int, *, tickers: Tuple[str, ...] = ("AAPL",)) -> NewsEnvelope:
    return NewsEnvelope.build(
        source_provider="finnhub",
        published_at_utc=datetime(2026, 3, 10, 12, idx, 0, tzinfo=timezone.utc),
        ingested_at_utc=datetime(2026, 3, 10, 13, 0, 0, tzinfo=timezone.utc),
        headline=f"Headline #{idx}",
        body=f"Summary body #{idx}",
        tickers=tickers,
        external_id=str(idx),
        source_url=f"https://example.com/{idx}",
    )


def test_publish_news_to_kafka_dedupes_keys_and_honors_topic_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("KAFKA_NEWS_TOPIC", raising=False)
    e1 = _make_envelope(1, tickers=("NVDA", "TSM"))
    e2 = _make_envelope(2, tickers=())

    pub = InMemoryPublisher()
    msgs = publish_news_to_kafka([e1, e1, e2], pub)

    assert len(msgs) == 2
    assert pub.flushed == 1
    assert msgs[0].topic == "financial_news_raw"
    assert msgs[0].key == b"NVDA"
    assert msgs[1].key == e2.source_hash.encode("utf-8")
    assert dict(msgs[0].headers)["schema_version"] == b"news.v1"

    # Env override respected when explicit topic omitted
    monkeypatch.setenv("KAFKA_NEWS_TOPIC", "custom_news_ingress")
    pub2 = InMemoryPublisher()
    msgs2 = publish_news_to_kafka([e1], pub2, flush=False)
    assert msgs2[0].topic == "custom_news_ingress"
    assert pub2.flushed == 0

    # Tampered source_hash rejected fail-fast
    tampered = e1.model_copy(update={"headline": "Tampered headline"})
    with pytest.raises(ValueError, match="source_hash"):
        publish_news_to_kafka([tampered], pub)


def test_emit_news_staging_drop_shards_dedupes_and_verifies_manifest(tmp_path: Path) -> None:
    envelopes = [_make_envelope(i, tickers=("AAPL",)) for i in range(5)]
    # Include a duplicate envelope to verify cross-shard deduplication
    stream = [envelopes[0], envelopes[1], envelopes[1], envelopes[2], envelopes[3], envelopes[4]]

    staging_root = tmp_path / "staging_drop" / "news"
    manifest_path, total = emit_news_staging_drop(
        staging_root,
        stream,
        batch_id="fnspid-2026-03",
        max_records_per_shard=2,
        created_at_utc=datetime(2026, 3, 10, 14, 0, 0, tzinfo=timezone.utc),
    )

    assert total == 5
    manifest = verify_staging_manifest(manifest_path)
    assert manifest.stream == "news"
    assert manifest.batch_id == "fnspid-2026-03"
    assert len(manifest.artifacts) == 3
    assert [a.record_count for a in manifest.artifacts] == [2, 2, 1]
    assert all(a.envelope_schema_version == NEWS_SCHEMA_VERSION for a in manifest.artifacts)

    # Round-trip deserialize every NDJSON line back to canonical NewsEnvelope
    reloaded = []
    for entry in manifest.artifacts:
        shard_path = staging_root / entry.relative_path
        for line in shard_path.read_text(encoding="utf-8").splitlines():
            env = NewsEnvelope.model_validate_json(line)
            assert env.verify_source_hash() is True
            reloaded.append(env)
    assert [e.source_hash for e in reloaded] == [e.source_hash for e in envelopes]

    # Tampering a shard fails SHA-256 manifest verification
    first_shard = staging_root / manifest.artifacts[0].relative_path
    first_shard.write_bytes(first_shard.read_bytes() + b" ")
    with pytest.raises(ManifestIntegrityError):
        verify_staging_manifest(manifest_path)


def test_emit_news_staging_drop_validates_inputs(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="batch_id"):
        emit_news_staging_drop(tmp_path, [_make_envelope(1)], batch_id="   ")
    with pytest.raises(ValueError, match="max_records_per_shard"):
        emit_news_staging_drop(tmp_path, [_make_envelope(1)], batch_id="b1", max_records_per_shard=0)
    with pytest.raises(ValueError, match="at least one NewsEnvelope"):
        emit_news_staging_drop(tmp_path, [], batch_id="empty-batch")
