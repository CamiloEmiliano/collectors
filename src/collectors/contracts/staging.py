"""Atomic crash-safe staging drop writers and SHA-256 manifest verification (ADR-00003 Stage 3c)."""

from __future__ import annotations

import os
from pathlib import Path
import tempfile
from typing import Literal, Optional, Sequence, Tuple

from pydantic import Field, ValidationError, field_validator

from collectors import __version__ as COLLECTORS_VERSION
from collectors.contracts.base import (
    DiodeModel,
    NonEmptyStr,
    SHA256Hex,
    UtcDatetime,
    sha256_bytes,
    sha256_file,
)
from collectors.contracts.sec import validate_relative_artifact_path


MANIFEST_SCHEMA_VERSION: Literal["manifest.v1"] = "manifest.v1"
StreamName = Literal["sec", "news", "market", "gdelt"]


class ManifestIntegrityError(RuntimeError):
    """Raised when a staging manifest or any referenced artifact fails integrity verification."""


class ArtifactEntry(DiodeModel):
    """Cryptographic inventory record for a single artifact in a staging drop."""

    relative_path: str
    sha256: SHA256Hex
    byte_size: int = Field(ge=0)
    record_count: int = Field(ge=0)
    envelope_schema_version: NonEmptyStr

    @field_validator("relative_path")
    @classmethod
    def _validate_rel_path(cls, value: str) -> str:
        return validate_relative_artifact_path(value)


class StagingManifest(DiodeModel):
    """Commit marker manifest (`manifest.v1`) emitted last after all batch artifacts land."""

    schema_version: Literal["manifest.v1"] = MANIFEST_SCHEMA_VERSION
    batch_id: NonEmptyStr
    stream: StreamName
    created_at_utc: UtcDatetime
    producer_version: NonEmptyStr = COLLECTORS_VERSION
    artifacts: Tuple[ArtifactEntry, ...]

    @field_validator("artifacts")
    @classmethod
    def _validate_non_empty_unique_artifacts(
        cls,
        value: Tuple[ArtifactEntry, ...],
    ) -> Tuple[ArtifactEntry, ...]:
        if not value:
            raise ValueError("StagingManifest must contain at least one artifact entry")
        seen: set[str] = set()
        for entry in value:
            if entry.relative_path in seen:
                raise ValueError(f"Duplicate artifact relative_path in manifest: {entry.relative_path!r}")
            seen.add(entry.relative_path)
        return value


def _resolve_confined_path(staging_root: Path, relative_path: str) -> Path:
    """Resolve `relative_path` strictly inside `staging_root`, rejecting traversal and symlinks."""
    normalized = validate_relative_artifact_path(relative_path)
    root_resolved = staging_root.resolve()
    candidate = root_resolved / normalized

    # Reject symlinks along any path segment inside staging_root
    current = root_resolved
    for part in Path(normalized).parts:
        current = current / part
        if current.is_symlink():
            raise ManifestIntegrityError(
                f"Symlink rejected in staging artifact path: {relative_path!r}"
            )

    resolved = candidate.resolve()
    if not resolved.is_relative_to(root_resolved):
        raise ManifestIntegrityError(
            f"Artifact path escapes staging root: {relative_path!r}"
        )
    return resolved


def atomic_write_bytes(dest: Path, data: bytes) -> Tuple[str, int]:
    """Write `data` to `dest` via temp file -> fsync -> atomic os.replace.

    Returns:
        `(sha256_hex, byte_size)` for the committed file.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=dest.parent,
            prefix=f".tmp-{dest.name}-",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
        tmp_path = None
    finally:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)

    return sha256_bytes(data), len(data)


def _extract_schema_version(envelope: DiodeModel) -> str:
    version = getattr(envelope, "schema_version", None)
    if not isinstance(version, str) or not version.strip():
        raise ValueError(
            f"Envelope {type(envelope).__name__} must define a non-empty string 'schema_version'"
        )
    return version.strip()


def atomic_write_json_envelope(
    staging_root: Path,
    relative_path: str,
    envelope: DiodeModel,
) -> ArtifactEntry:
    """Write a single canonical JSON diode envelope atomically into `staging_root`."""
    schema_version = _extract_schema_version(envelope)
    dest = _resolve_confined_path(staging_root, relative_path)
    digest, size = atomic_write_bytes(dest, envelope.to_canonical_bytes())
    return ArtifactEntry(
        relative_path=validate_relative_artifact_path(relative_path),
        sha256=digest,
        byte_size=size,
        record_count=1,
        envelope_schema_version=schema_version,
    )


def atomic_write_ndjson_envelopes(
    staging_root: Path,
    relative_path: str,
    envelopes: Sequence[DiodeModel],
    *,
    envelope_schema_version: Optional[str] = None,
) -> ArtifactEntry:
    """Write a sequence of canonical diode envelopes as deterministic NDJSON atomically."""
    if envelopes:
        inferred_versions = {_extract_schema_version(env) for env in envelopes}
        if len(inferred_versions) > 1:
            raise ValueError(
                f"Mixed envelope schema versions in single NDJSON artifact: {sorted(inferred_versions)}"
            )
        resolved_version = next(iter(inferred_versions))
        if envelope_schema_version is not None and envelope_schema_version.strip() != resolved_version:
            raise ValueError(
                f"Explicit envelope_schema_version {envelope_schema_version!r} does not match "
                f"envelopes ({resolved_version!r})"
            )
        payload = b"\n".join(env.to_canonical_bytes() for env in envelopes) + b"\n"
    else:
        if envelope_schema_version is None or not envelope_schema_version.strip():
            raise ValueError(
                "envelope_schema_version is required when writing an empty NDJSON artifact"
            )
        resolved_version = envelope_schema_version.strip()
        payload = b""

    dest = _resolve_confined_path(staging_root, relative_path)
    digest, size = atomic_write_bytes(dest, payload)
    return ArtifactEntry(
        relative_path=validate_relative_artifact_path(relative_path),
        sha256=digest,
        byte_size=size,
        record_count=len(envelopes),
        envelope_schema_version=resolved_version,
    )


def _verify_artifacts(staging_root: Path, manifest: StagingManifest) -> None:
    for entry in manifest.artifacts:
        try:
            artifact_path = _resolve_confined_path(staging_root, entry.relative_path)
        except ValueError as exc:
            raise ManifestIntegrityError(str(exc)) from exc

        if not artifact_path.is_file():
            raise ManifestIntegrityError(
                f"Missing staging artifact referenced by manifest: {entry.relative_path!r}"
            )

        actual_size = artifact_path.stat().st_size
        if actual_size != entry.byte_size:
            raise ManifestIntegrityError(
                f"Byte-size mismatch for {entry.relative_path!r}: "
                f"expected {entry.byte_size}, found {actual_size}"
            )

        actual_sha = sha256_file(artifact_path)
        if actual_sha != entry.sha256:
            raise ManifestIntegrityError(
                f"SHA-256 mismatch for {entry.relative_path!r}: "
                f"expected {entry.sha256}, found {actual_sha}"
            )


def write_staging_manifest(
    staging_root: Path,
    manifest: StagingManifest,
    *,
    manifest_name: str = "manifest.json",
) -> Path:
    """Verify all referenced artifacts exist cleanly, then atomically write the commit manifest."""
    _verify_artifacts(staging_root, manifest)
    dest = _resolve_confined_path(staging_root, manifest_name)
    atomic_write_bytes(dest, manifest.to_canonical_bytes())
    return dest


def verify_staging_manifest(
    manifest_path: Path,
    *,
    staging_root: Optional[Path] = None,
) -> StagingManifest:
    """Parse and cryptographically verify a staging drop manifest and all its artifacts."""
    try:
        raw_text = manifest_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ManifestIntegrityError(f"Unable to read manifest {manifest_path}: {exc}") from exc

    try:
        manifest = StagingManifest.model_validate_json(raw_text)
    except ValidationError as exc:
        raise ManifestIntegrityError(f"Invalid staging manifest schema: {exc}") from exc

    root = staging_root if staging_root is not None else manifest_path.parent
    _verify_artifacts(root, manifest)
    return manifest
