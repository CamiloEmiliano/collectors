"""Base diode envelope primitives, UTC normalization, and canonical SHA-256 helpers (ADR-00003).

Provides the shared deterministic foundation used by all public-ingress stream envelopes,
staging manifests, and Kafka ingress framers:
- Frozen, strict (`extra="forbid"`) `DiodeModel` base class
- Timezone-aware UTC datetime enforcement (`ensure_utc_datetime`, `UtcDatetime`)
- Finite & positive-finite float guards rejecting `NaN` and `Infinity`
- Deterministic canonical JSON serialization (`sort_keys=True`, compact separators, RFC 3339 `Z`)
- Lowercase 64-hex SHA-256 byte, payload, and streaming file digest helpers
"""

from __future__ import annotations

from datetime import date, datetime, time, timezone
import hashlib
import json
import math
from pathlib import Path
import re
from typing import Annotated, Any

from pydantic import AfterValidator, BaseModel, ConfigDict


SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
DEFAULT_HASH_CHUNK_SIZE: int = 1 << 20  # 1 MiB streaming buffer


def ensure_utc_datetime(value: datetime) -> datetime:
    """Validate that `value` is timezone-aware and normalize it to UTC.

    Raises:
        ValueError: If `value` is naive (missing `tzinfo` or `utcoffset()`).
    """
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Datetime must be timezone-aware (UTC); naive datetimes are forbidden")
    return value.astimezone(timezone.utc)


def validate_sha256_hex(value: str) -> str:
    """Validate that `value` is a canonical lowercase 64-character hex SHA-256 digest."""
    if not SHA256_HEX_RE.match(value):
        raise ValueError("SHA-256 digest must be a lowercase 64-character hexadecimal string")
    return value


def ensure_finite_float(value: float) -> float:
    """Reject NaN and +/-Infinity floating-point values."""
    if not math.isfinite(value):
        raise ValueError("Float value must be finite (NaN and Infinity are forbidden)")
    return float(value)


def ensure_positive_finite_float(value: float) -> float:
    """Reject non-finite or non-positive (`<= 0`) floating-point values."""
    finite = ensure_finite_float(value)
    if finite <= 0.0:
        raise ValueError("Float value must be strictly greater than zero")
    return finite


def ensure_non_empty_str(value: str) -> str:
    """Trim surrounding whitespace and reject blank strings."""
    cleaned = value.strip()
    if not cleaned:
        raise ValueError("String value must be non-empty")
    return cleaned


UtcDatetime = Annotated[datetime, AfterValidator(ensure_utc_datetime)]
SHA256Hex = Annotated[str, AfterValidator(validate_sha256_hex)]
FiniteFloat = Annotated[float, AfterValidator(ensure_finite_float)]
PositiveFiniteFloat = Annotated[float, AfterValidator(ensure_positive_finite_float)]
NonEmptyStr = Annotated[str, AfterValidator(ensure_non_empty_str)]


def _canonical_json_default(value: Any) -> Any:
    if isinstance(value, datetime):
        return ensure_utc_datetime(value).isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, time):
        return value.isoformat()
    if isinstance(value, Path):
        return value.as_posix()
    raise TypeError(f"Object of type {type(value).__name__} is not canonically JSON serializable")


def canonical_json_str(payload: Any) -> str:
    """Serialize `payload` into deterministic compact UTF-8 JSON (rejecting NaN/Infinity)."""
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
        default=_canonical_json_default,
    )


def canonical_json_bytes(payload: Any) -> bytes:
    """Serialize `payload` into deterministic compact UTF-8 JSON bytes."""
    return canonical_json_str(payload).encode("utf-8")


def sha256_bytes(data: bytes) -> str:
    """Compute the canonical lowercase 64-hex SHA-256 digest of raw bytes."""
    return hashlib.sha256(data).hexdigest()


def sha256_canonical(payload: Any) -> str:
    """Compute the canonical SHA-256 digest of a JSON-serializable payload."""
    return sha256_bytes(canonical_json_bytes(payload))


def sha256_file(path: Path, *, chunk_size: int = DEFAULT_HASH_CHUNK_SIZE) -> str:
    """Stream a file in fixed-size chunks and return its canonical lowercase SHA-256 hex digest."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be a positive integer")
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


class DiodeModel(BaseModel):
    """Frozen, extra-forbidding base schema for all public-ingress diode contracts."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    def to_canonical_json(self) -> str:
        """Return deterministic compact canonical JSON representation."""
        return canonical_json_str(self.model_dump(mode="python"))

    def to_canonical_bytes(self) -> bytes:
        """Return deterministic compact UTF-8 canonical JSON bytes."""
        return self.to_canonical_json().encode("utf-8")

    def canonical_sha256(self) -> str:
        """Compute canonical SHA-256 hex digest over this model's serialized bytes."""
        return sha256_bytes(self.to_canonical_bytes())
