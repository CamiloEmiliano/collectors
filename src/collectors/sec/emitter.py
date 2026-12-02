"""Stateless SEC EDGAR diode staging drop & Kafka ingress emitter (ADR-00004 Stage 4d).

Bridges `EdgarClient` (`RawSecFiling`, `company_tickers.json`, `companyfacts`) onto
`ADR-00003` diode contracts (`SecFilingEnvelope`, `StagingManifest`, `EnvelopePublisher`):
- Exhibits <= 100 KiB (`102_400` UTF-8 bytes) sit inline in `SecExhibitRecord.inline_text`.
- Exhibits > 100 KiB spill losslessly to atomic sidecar files tracked in `StagingManifest`.
- Zero silent truncation: oversized exhibits fail fast if no `staging_root` is supplied.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import List, Optional, Sequence, Tuple

from collectors.contracts.base import ensure_utc_datetime, sha256_bytes
from collectors.contracts.kafka import (
    EnvelopePublisher,
    PublishedMessage,
    resolve_stream_topic,
)
from collectors.contracts.sec import (
    SecExhibitRecord,
    SecFilingEnvelope,
    normalize_cik,
)
from collectors.contracts.staging import (
    ArtifactEntry,
    StagingManifest,
    atomic_write_bytes,
    atomic_write_json_envelope,
    write_staging_manifest,
)
from collectors.sec.client import RawSecFiling


INLINE_EXHIBIT_MAX_BYTES: int = 102_400  # 100 KiB lossless inline threshold
SEC_EXHIBIT_SIDECAR_SCHEMA_VERSION: str = "sec_exhibit_text.v1"
SEC_COMPANY_TICKERS_SCHEMA_VERSION: str = "sec_company_tickers.v1"
SEC_COMPANYFACTS_SCHEMA_VERSION: str = "sec_xbrl_companyfacts.v1"

_SAFE_SLUG_RE = re.compile(r"[^A-Za-z0-9_-]+")


def _sanitize_slug(raw: str) -> str:
    cleaned = _SAFE_SLUG_RE.sub("_", raw.strip()).strip("_")
    return cleaned if cleaned else "exhibit"


def _utc_now(explicit: Optional[datetime]) -> datetime:
    if explicit is not None:
        return ensure_utc_datetime(explicit)
    return datetime.now(timezone.utc)


def build_sec_filing_envelope(
    raw: RawSecFiling,
    *,
    staging_root: Optional[Path] = None,
    inline_max_bytes: int = INLINE_EXHIBIT_MAX_BYTES,
    ingested_at_utc: Optional[datetime] = None,
) -> Tuple[SecFilingEnvelope, Tuple[ArtifactEntry, ...]]:
    """Build a canonical `SecFilingEnvelope` (`sec.v1`) with lossless 100 KiB exhibit spilling."""
    if inline_max_bytes < 0:
        raise ValueError("inline_max_bytes must be >= 0")

    ingested_ts = _utc_now(ingested_at_utc)
    exhibit_records: List[SecExhibitRecord] = []
    sidecar_artifacts: List[ArtifactEntry] = []

    for idx, ex in enumerate(raw.exhibits):
        raw_bytes = ex.text.encode("utf-8")
        digest = sha256_bytes(raw_bytes)

        if len(raw_bytes) <= inline_max_bytes:
            exhibit_records.append(
                SecExhibitRecord(
                    exhibit_type=ex.exhibit_type,
                    description=ex.description,
                    filename=ex.filename,
                    sha256=digest,
                    inline_text=ex.text,
                )
            )
        else:
            if staging_root is None:
                raise ValueError(
                    f"Exhibit {ex.exhibit_type!r} ({len(raw_bytes)} bytes) exceeds inline_max_bytes "
                    f"({inline_max_bytes}) and requires staging_root for lossless sidecar storage"
                )
            slug = _sanitize_slug(ex.exhibit_type)
            rel_path = f"exhibits/{raw.accession_number}_{idx:02d}_{slug}.txt"
            dest = staging_root.resolve() / rel_path
            written_sha, written_size = atomic_write_bytes(dest, raw_bytes)
            exhibit_records.append(
                SecExhibitRecord(
                    exhibit_type=ex.exhibit_type,
                    description=ex.description,
                    filename=ex.filename,
                    sha256=written_sha,
                    artifact_relative_path=rel_path,
                )
            )
            sidecar_artifacts.append(
                ArtifactEntry(
                    relative_path=rel_path,
                    sha256=written_sha,
                    byte_size=written_size,
                    record_count=1,
                    envelope_schema_version=SEC_EXHIBIT_SIDECAR_SCHEMA_VERSION,
                )
            )

    sections = dict(raw.raw_sections)
    if not sections and raw.full_text.strip():
        sections = {"body": raw.full_text}

    envelope = SecFilingEnvelope.build(
        accession_number=raw.accession_number,
        cik=raw.cik,
        ticker=raw.ticker,
        company_name=raw.company_name,
        form_type=raw.form_type,
        filing_date=raw.filing_date,
        accepted_at_utc=raw.accepted_at_utc,
        ingested_at_utc=ingested_ts,
        items=raw.items,
        headline=raw.headline,
        raw_sections=sections,
        exhibits=tuple(exhibit_records),
        source_url=raw.source_url,
    )
    return envelope, tuple(sidecar_artifacts)


def emit_filings_staging_drop(
    staging_root: Path,
    filings: Sequence[RawSecFiling],
    *,
    batch_id: str,
    inline_max_bytes: int = INLINE_EXHIBIT_MAX_BYTES,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
) -> Tuple[Path, Tuple[SecFilingEnvelope, ...]]:
    """Atomically write SEC filing envelopes + sidecar exhibits and commit `StagingManifest`."""
    if not filings:
        raise ValueError("filings must contain at least one RawSecFiling")

    drop_ts = _utc_now(created_at_utc)
    envelopes: List[SecFilingEnvelope] = []
    artifacts: List[ArtifactEntry] = []

    for raw in filings:
        envelope, sidecars = build_sec_filing_envelope(
            raw,
            staging_root=staging_root,
            inline_max_bytes=inline_max_bytes,
            ingested_at_utc=drop_ts,
        )
        envelopes.append(envelope)
        artifacts.extend(sidecars)
        env_rel_path = f"filings/{envelope.cik}/{envelope.accession_number}.json"
        artifacts.append(atomic_write_json_envelope(staging_root, env_rel_path, envelope))

    manifest = StagingManifest(
        batch_id=batch_id,
        stream="sec",
        created_at_utc=drop_ts,
        artifacts=tuple(artifacts),
    )
    manifest_path = write_staging_manifest(staging_root, manifest, manifest_name=manifest_name)
    return manifest_path, tuple(envelopes)


def emit_company_tickers_drop(
    staging_root: Path,
    raw_json: bytes,
    *,
    batch_id: str,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
) -> Path:
    """Validate and atomically stage raw SEC `company_tickers.json` with a SHA-256 manifest."""
    try:
        parsed = json.loads(raw_json.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Invalid SEC company_tickers.json payload: {exc}") from exc

    record_count = len(parsed) if isinstance(parsed, (dict, list)) else 1
    rel_path = "reference/company_tickers.json"
    dest = staging_root.resolve() / rel_path
    digest, byte_size = atomic_write_bytes(dest, raw_json)

    manifest = StagingManifest(
        batch_id=batch_id,
        stream="sec",
        created_at_utc=_utc_now(created_at_utc),
        artifacts=(
            ArtifactEntry(
                relative_path=rel_path,
                sha256=digest,
                byte_size=byte_size,
                record_count=record_count,
                envelope_schema_version=SEC_COMPANY_TICKERS_SCHEMA_VERSION,
            ),
        ),
    )
    return write_staging_manifest(staging_root, manifest, manifest_name=manifest_name)


def emit_companyfacts_drop(
    staging_root: Path,
    cik: str | int,
    raw_json: bytes,
    *,
    batch_id: str,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
) -> Path:
    """Validate and atomically stage raw SEC XBRL `companyfacts/CIK{cik}.json` with manifest."""
    canonical_cik = normalize_cik(cik)
    try:
        parsed = json.loads(raw_json.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Invalid SEC companyfacts JSON payload for CIK {canonical_cik}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"Expected JSON object for SEC companyfacts CIK {canonical_cik}")

    rel_path = f"xbrl/CIK{canonical_cik}.json"
    dest = staging_root.resolve() / rel_path
    digest, byte_size = atomic_write_bytes(dest, raw_json)

    manifest = StagingManifest(
        batch_id=batch_id,
        stream="sec",
        created_at_utc=_utc_now(created_at_utc),
        artifacts=(
            ArtifactEntry(
                relative_path=rel_path,
                sha256=digest,
                byte_size=byte_size,
                record_count=1,
                envelope_schema_version=SEC_COMPANYFACTS_SCHEMA_VERSION,
            ),
        ),
    )
    return write_staging_manifest(staging_root, manifest, manifest_name=manifest_name)


def publish_filings_to_kafka(
    publisher: EnvelopePublisher,
    envelopes: Sequence[SecFilingEnvelope],
    *,
    topic: Optional[str] = None,
) -> Tuple[PublishedMessage, ...]:
    """Publish canonical `SecFilingEnvelope` records to Kafka `sec_filings_raw` partitioned by CIK."""
    target_topic = topic.strip() if topic is not None else resolve_stream_topic("sec")
    dispatched: List[PublishedMessage] = []
    for envelope in envelopes:
        dispatched.append(publisher.publish(target_topic, envelope))
    return tuple(dispatched)


__all__ = [
    "INLINE_EXHIBIT_MAX_BYTES",
    "SEC_COMPANYFACTS_SCHEMA_VERSION",
    "SEC_COMPANY_TICKERS_SCHEMA_VERSION",
    "SEC_EXHIBIT_SIDECAR_SCHEMA_VERSION",
    "build_sec_filing_envelope",
    "emit_company_tickers_drop",
    "emit_companyfacts_drop",
    "emit_filings_staging_drop",
    "publish_filings_to_kafka",
]
