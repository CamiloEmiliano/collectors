"""Tests for atomic staging drop writers and SHA-256 manifest verification (ADR-00003 Stage 3c)."""

from __future__ import annotations

from datetime import date, datetime, timezone
import json
from pathlib import Path

from pydantic import ValidationError
import pytest

from collectors.contracts.market import MarketBarEnvelope
from collectors.contracts.news import NewsEnvelope
from collectors.contracts.sec import SecFilingEnvelope
from collectors.contracts.staging import (
    MANIFEST_SCHEMA_VERSION,
    ArtifactEntry,
    ManifestIntegrityError,
    StagingManifest,
    atomic_write_bytes,
    atomic_write_json_envelope,
    atomic_write_ndjson_envelopes,
    verify_staging_manifest,
    write_staging_manifest,
)


def _utc(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 1, 15, hour, minute, 0, tzinfo=timezone.utc)


def _sample_sec() -> SecFilingEnvelope:
    return SecFilingEnvelope.build(
        accession_number="0000320193-26-000012",
        cik="320193",
        ticker="AAPL",
        company_name="Apple Inc.",
        form_type="8-K",
        filing_date=date(2026, 1, 15),
        accepted_at_utc=_utc(21, 5),
        ingested_at_utc=_utc(21, 6),
        raw_sections={"body": "Item 8.01 Other Events"},
    )


def _sample_news(headline: str) -> NewsEnvelope:
    return NewsEnvelope.build(
        source_provider="fnspid",
        published_at_utc=_utc(14, 0),
        ingested_at_utc=_utc(14, 5),
        tickers=("AAPL",),
        headline=headline,
        body="Body text",
    )


def test_atomic_drop_and_manifest_roundtrip_verification(tmp_path: Path) -> None:
    staging_root = tmp_path / "staging_drop" / "sec"
    entry_json = atomic_write_json_envelope(
        staging_root,
        "2026/0000320193-26-000012.json",
        _sample_sec(),
    )
    entry_ndjson = atomic_write_ndjson_envelopes(
        staging_root,
        "2026/news_batch.ndjson",
        (_sample_news("Headline 1"), _sample_news("Headline 2")),
    )

    manifest = StagingManifest(
        batch_id="batch-2026-01-15-001",
        stream="sec",
        created_at_utc=_utc(21, 10),
        artifacts=(entry_json, entry_ndjson),
    )
    manifest_path = write_staging_manifest(staging_root, manifest)

    assert manifest_path.is_file()
    verified = verify_staging_manifest(manifest_path)
    assert verified == manifest
    assert verified.schema_version == MANIFEST_SCHEMA_VERSION
    assert entry_json.record_count == 1
    assert entry_ndjson.record_count == 2
    assert list(staging_root.rglob(".tmp-*")) == []

    # Verify gdelt stream is accepted in StagingManifest (ADR-00011 Stage 11a)
    gdelt_manifest = StagingManifest(
        batch_id="batch-gdelt-001",
        stream="gdelt",
        created_at_utc=_utc(21, 15),
        artifacts=(entry_json,),
    )
    assert gdelt_manifest.stream == "gdelt"


def test_verify_staging_manifest_detects_tampering_size_and_missing_files(tmp_path: Path) -> None:
    staging_root = tmp_path / "drop"
    entry = atomic_write_json_envelope(staging_root, "sec/a.json", _sample_sec())
    manifest = StagingManifest(
        batch_id="batch-tamper",
        stream="sec",
        created_at_utc=_utc(21, 10),
        artifacts=(entry,),
    )
    manifest_path = write_staging_manifest(staging_root, manifest)

    # Same-length byte flip triggers SHA-256 mismatch
    artifact_file = staging_root / "sec" / "a.json"
    raw = bytearray(artifact_file.read_bytes())
    raw[-1] = ord(" ") if raw[-1] != ord(" ") else ord("}")
    artifact_file.write_bytes(bytes(raw))
    with pytest.raises(ManifestIntegrityError, match="SHA-256 mismatch"):
        verify_staging_manifest(manifest_path)

    # Size change triggers byte-size mismatch
    artifact_file.write_bytes(b"{}")
    with pytest.raises(ManifestIntegrityError, match="Byte-size mismatch"):
        verify_staging_manifest(manifest_path)

    # Missing artifact triggers missing error
    artifact_file.unlink()
    with pytest.raises(ManifestIntegrityError, match="Missing staging artifact"):
        verify_staging_manifest(manifest_path)


def test_manifest_rejects_path_traversal_symlinks_and_duplicates(tmp_path: Path) -> None:
    staging_root = tmp_path / "drop"
    staging_root.mkdir()
    outside = tmp_path / "outside_secret.txt"
    outside.write_text("top-secret", encoding="utf-8")

    # Path traversal blocked at schema validation
    with pytest.raises(ValidationError, match="Path traversal"):
        ArtifactEntry(
            relative_path="../outside_secret.txt",
            sha256="a" * 64,
            byte_size=10,
            record_count=1,
            envelope_schema_version="sec.v1",
        )

    # Symlink escape blocked during verification
    link_path = staging_root / "escape.json"
    link_path.symlink_to(outside)
    tampered_manifest = {
        "schema_version": "manifest.v1",
        "batch_id": "batch-symlink",
        "stream": "sec",
        "created_at_utc": "2026-01-15T21:10:00Z",
        "producer_version": "0.1.0",
        "artifacts": [
            {
                "relative_path": "escape.json",
                "sha256": "a" * 64,
                "byte_size": outside.stat().st_size,
                "record_count": 1,
                "envelope_schema_version": "sec.v1",
            }
        ],
    }
    manifest_path = staging_root / "manifest.json"
    manifest_path.write_text(json.dumps(tampered_manifest), encoding="utf-8")
    with pytest.raises(ManifestIntegrityError, match="Symlink rejected"):
        verify_staging_manifest(manifest_path)

    # Duplicate relative_path rejected by manifest model
    dup_entry = ArtifactEntry(
        relative_path="a.json",
        sha256="b" * 64,
        byte_size=1,
        record_count=1,
        envelope_schema_version="sec.v1",
    )
    with pytest.raises(ValidationError, match="Duplicate artifact"):
        StagingManifest(
            batch_id="batch-dup",
            stream="sec",
            created_at_utc=_utc(21, 10),
            artifacts=(dup_entry, dup_entry),
        )


def test_ndjson_rejects_mixed_schema_versions_and_atomic_write_cleans_temp_on_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    staging_root = tmp_path / "mixed"
    bar = MarketBarEnvelope(
        symbol="AAPL",
        bar_interval="1m",
        ts_utc=_utc(14, 30),
        open=185.0,
        high=186.0,
        low=184.5,
        close=185.5,
        volume=100,
        feed_venue="iex_tops",
        ingested_at_utc=_utc(14, 31),
    )
    with pytest.raises(ValueError, match="Mixed envelope schema versions"):
        atomic_write_ndjson_envelopes(staging_root, "bad.ndjson", (_sample_sec(), bar))

    # Simulate os.replace failure and confirm temp file is cleaned up
    def _boom(src: object, dst: object) -> None:
        raise OSError("disk full")

    monkeypatch.setattr("collectors.contracts.staging.os.replace", _boom)
    with pytest.raises(OSError, match="disk full"):
        atomic_write_bytes(staging_root / "fail.bin", b"payload")
    assert list(staging_root.glob(".tmp-*")) == []
