"""Canonical SEC EDGAR regulatory disclosure envelope schema (ADR-00003 Stage 3b)."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import PurePosixPath
import re
from typing import Any, Dict, Literal, Mapping, Optional, Sequence, Tuple

from pydantic import Field, field_validator, model_validator

from collectors.contracts.base import (
    DiodeModel,
    NonEmptyStr,
    SHA256Hex,
    UtcDatetime,
    ensure_utc_datetime,
    sha256_canonical,
)


SEC_SCHEMA_VERSION: Literal["sec.v1"] = "sec.v1"
SEC_ACCESSION_RE = re.compile(r"^\d{10}-\d{2}-\d{6}$")
SEC_CIK_DIGITS_RE = re.compile(r"^\d{1,10}$")


def normalize_cik(value: str | int) -> str:
    """Normalize an SEC CIK to a canonical zero-padded 10-digit string."""
    raw = str(value).strip()
    if not SEC_CIK_DIGITS_RE.match(raw):
        raise ValueError(f"Invalid SEC CIK {value!r}; expected 1 to 10 ASCII digits")
    return raw.zfill(10)


def validate_accession_number(value: str) -> str:
    """Validate canonical SEC accession format `NNNNNNNNNN-NN-NNNNNN`."""
    cleaned = value.strip()
    if not SEC_ACCESSION_RE.match(cleaned):
        raise ValueError(
            f"Invalid SEC accession number {value!r}; expected format '0000000000-00-000000'"
        )
    return cleaned


def validate_relative_artifact_path(value: str) -> str:
    """Ensure sidecar artifact paths are safe, strictly relative POSIX paths."""
    cleaned = value.strip()
    if not cleaned:
        raise ValueError("artifact_relative_path must be non-empty when provided")
    if "\\" in cleaned or cleaned.startswith("/") or ":" in cleaned:
        raise ValueError(f"Unsafe artifact_relative_path {value!r}; must be a relative POSIX path")
    posix = PurePosixPath(cleaned)
    if posix.is_absolute() or any(part in ("..", "") for part in posix.parts):
        raise ValueError(f"Path traversal forbidden in artifact_relative_path: {value!r}")
    return posix.as_posix()


class SecExhibitRecord(DiodeModel):
    """Canonical record for an attached SEC filing exhibit (inline or sidecar artifact)."""

    exhibit_type: NonEmptyStr
    description: str = ""
    filename: Optional[str] = None
    sha256: SHA256Hex
    inline_text: Optional[str] = None
    artifact_relative_path: Optional[str] = None

    @field_validator("exhibit_type")
    @classmethod
    def _uppercase_exhibit_type(cls, value: str) -> str:
        return value.upper()

    @field_validator("description")
    @classmethod
    def _strip_description(cls, value: str) -> str:
        return value.strip()

    @field_validator("filename")
    @classmethod
    def _clean_filename(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned if cleaned else None

    @field_validator("artifact_relative_path")
    @classmethod
    def _check_artifact_path(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        return validate_relative_artifact_path(value)

    @model_validator(mode="after")
    def _require_inline_or_artifact(self) -> SecExhibitRecord:
        if self.inline_text is None and self.artifact_relative_path is None:
            raise ValueError(
                "SecExhibitRecord must populate at least one of 'inline_text' or 'artifact_relative_path'"
            )
        return self


class SecFilingEnvelope(DiodeModel):
    """Versioned canonical diode envelope for SEC EDGAR filings (`sec.v1`)."""

    schema_version: Literal["sec.v1"] = SEC_SCHEMA_VERSION
    accession_number: str
    cik: str
    ticker: Optional[str] = None
    company_name: NonEmptyStr
    form_type: NonEmptyStr
    filing_date: date
    accepted_at_utc: UtcDatetime
    ingested_at_utc: UtcDatetime
    items: Tuple[str, ...] = ()
    headline: Optional[str] = None
    raw_sections: Dict[str, str] = Field(default_factory=dict)
    exhibits: Tuple[SecExhibitRecord, ...] = ()
    source_url: Optional[str] = None
    payload_sha256: SHA256Hex

    @field_validator("accession_number")
    @classmethod
    def _check_accession(cls, value: str) -> str:
        return validate_accession_number(value)

    @field_validator("cik", mode="before")
    @classmethod
    def _check_cik(cls, value: Any) -> str:
        if not isinstance(value, (str, int)) or isinstance(value, bool):
            raise ValueError("SEC CIK must be a string or integer")
        return normalize_cik(value)

    @field_validator("ticker")
    @classmethod
    def _clean_ticker(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        cleaned = value.strip().upper()
        return cleaned if cleaned else None

    @field_validator("form_type")
    @classmethod
    def _uppercase_form_type(cls, value: str) -> str:
        return value.upper()

    @field_validator("items")
    @classmethod
    def _normalize_items(cls, value: Tuple[str, ...]) -> Tuple[str, ...]:
        seen: set[str] = set()
        normalized: list[str] = []
        for raw_item in value:
            cleaned = raw_item.strip()
            if cleaned and cleaned not in seen:
                seen.add(cleaned)
                normalized.append(cleaned)
        return tuple(normalized)

    @field_validator("headline", "source_url")
    @classmethod
    def _clean_optional_text(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned if cleaned else None

    @field_validator("raw_sections")
    @classmethod
    def _validate_section_keys(cls, value: Dict[str, str]) -> Dict[str, str]:
        cleaned: Dict[str, str] = {}
        for key, text in value.items():
            norm_key = key.strip()
            if not norm_key:
                raise ValueError("raw_sections keys must be non-empty strings")
            cleaned[norm_key] = text
        return cleaned

    def _content_digest_payload(self) -> Dict[str, Any]:
        return {
            "accession_number": self.accession_number,
            "cik": self.cik,
            "ticker": self.ticker,
            "company_name": self.company_name,
            "form_type": self.form_type,
            "filing_date": self.filing_date,
            "accepted_at_utc": self.accepted_at_utc,
            "items": list(self.items),
            "headline": self.headline,
            "raw_sections": self.raw_sections,
            "exhibits": [ex.model_dump(mode="python") for ex in self.exhibits],
        }

    def verify_payload_sha256(self) -> bool:
        """Recompute canonical content SHA-256 and confirm it matches `payload_sha256`."""
        return self.payload_sha256 == sha256_canonical(self._content_digest_payload())

    @classmethod
    def build(
        cls,
        *,
        accession_number: str,
        cik: str | int,
        company_name: str,
        form_type: str,
        filing_date: date,
        accepted_at_utc: datetime,
        ingested_at_utc: datetime,
        ticker: Optional[str] = None,
        items: Sequence[str] = (),
        headline: Optional[str] = None,
        raw_sections: Optional[Mapping[str, str]] = None,
        exhibits: Sequence[SecExhibitRecord] = (),
        source_url: Optional[str] = None,
    ) -> SecFilingEnvelope:
        """Construct a `SecFilingEnvelope` with deterministic `payload_sha256` computed automatically."""
        placeholder_sha = "0" * 64
        draft = cls(
            accession_number=accession_number,
            cik=normalize_cik(cik),
            ticker=ticker,
            company_name=company_name,
            form_type=form_type,
            filing_date=filing_date,
            accepted_at_utc=ensure_utc_datetime(accepted_at_utc),
            ingested_at_utc=ensure_utc_datetime(ingested_at_utc),
            items=tuple(items),
            headline=headline,
            raw_sections=dict(raw_sections or {}),
            exhibits=tuple(exhibits),
            source_url=source_url,
            payload_sha256=placeholder_sha,
        )
        computed_sha = sha256_canonical(draft._content_digest_payload())
        return draft.model_copy(update={"payload_sha256": computed_sha})
