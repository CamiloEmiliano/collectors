"""Canonical GDELT 2.0 geopolitical event diode envelope schema (ADR-00011 Stage 11a)."""

from __future__ import annotations

from datetime import date
import re
from typing import Literal, Optional, Tuple

from pydantic import Field, field_validator

from collectors.contracts.base import (
    DiodeModel,
    FiniteFloat,
    NonEmptyStr,
    UtcDatetime,
)


GDELT_EVENT_SCHEMA_VERSION: Literal["gdelt_event.v1"] = "gdelt_event.v1"
QuadClass = Literal[1, 2, 3, 4]

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

GDELT_EVENT_PARQUET_COLUMNS: Tuple[Tuple[str, str], ...] = (
    ("schema_version", "string"),
    ("global_event_id", "int64"),
    ("event_date", "string"),
    ("added_at_utc", "timestamp[ns, tz=UTC]"),
    ("ingested_at_utc", "timestamp[ns, tz=UTC]"),
    ("actor1_code", "string"),
    ("actor1_name", "string"),
    ("actor1_country_code", "string"),
    ("actor1_type_code", "string"),
    ("actor2_code", "string"),
    ("actor2_name", "string"),
    ("actor2_country_code", "string"),
    ("actor2_type_code", "string"),
    ("is_root_event", "bool"),
    ("event_code", "string"),
    ("event_base_code", "string"),
    ("event_root_code", "string"),
    ("quad_class", "int64"),
    ("goldstein_scale", "float64"),
    ("num_mentions", "int64"),
    ("num_sources", "int64"),
    ("num_articles", "int64"),
    ("avg_tone", "float64"),
    ("action_geo_type", "int64"),
    ("action_geo_fullname", "string"),
    ("action_geo_country_code", "string"),
    ("action_geo_adm1_code", "string"),
    ("action_geo_lat", "float64"),
    ("action_geo_lon", "float64"),
    ("source_url", "string"),
)


class GdeltEventEnvelope(DiodeModel):
    """Versioned canonical diode envelope for GDELT 2.0 Events (`gdelt_event.v1`)."""

    schema_version: Literal["gdelt_event.v1"] = GDELT_EVENT_SCHEMA_VERSION
    global_event_id: int = Field(ge=1)
    event_date: str
    added_at_utc: UtcDatetime
    ingested_at_utc: UtcDatetime

    actor1_code: Optional[str] = None
    actor1_name: Optional[str] = None
    actor1_country_code: Optional[str] = None
    actor1_type_code: Optional[str] = None

    actor2_code: Optional[str] = None
    actor2_name: Optional[str] = None
    actor2_country_code: Optional[str] = None
    actor2_type_code: Optional[str] = None

    is_root_event: bool
    event_code: NonEmptyStr
    event_base_code: Optional[str] = None
    event_root_code: NonEmptyStr
    quad_class: QuadClass
    goldstein_scale: Optional[FiniteFloat] = None
    num_mentions: int = Field(ge=0)
    num_sources: int = Field(ge=0)
    num_articles: int = Field(ge=0)
    avg_tone: Optional[FiniteFloat] = None

    action_geo_type: Optional[int] = Field(default=None, ge=1, le=5)
    action_geo_fullname: Optional[str] = None
    action_geo_country_code: Optional[str] = None
    action_geo_adm1_code: Optional[str] = None
    action_geo_lat: Optional[FiniteFloat] = None
    action_geo_lon: Optional[FiniteFloat] = None
    source_url: Optional[str] = None

    @field_validator("event_date")
    @classmethod
    def _validate_event_date(cls, value: str) -> str:
        cleaned = value.strip()
        if not _ISO_DATE_RE.match(cleaned):
            raise ValueError(f"event_date must be YYYY-MM-DD, got {value!r}")
        date.fromisoformat(cleaned)
        return cleaned

    @field_validator(
        "actor1_code",
        "actor1_country_code",
        "actor1_type_code",
        "actor2_code",
        "actor2_country_code",
        "actor2_type_code",
        "event_base_code",
        "action_geo_country_code",
        "action_geo_adm1_code",
    )
    @classmethod
    def _clean_optional_upper_code(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        cleaned = value.strip().upper()
        return cleaned if cleaned else None

    @field_validator("event_code", "event_root_code")
    @classmethod
    def _clean_required_upper_code(cls, value: str) -> str:
        return value.strip().upper()

    @field_validator("actor1_name", "actor2_name", "action_geo_fullname", "source_url")
    @classmethod
    def _clean_optional_text(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned if cleaned else None

    @field_validator("goldstein_scale")
    @classmethod
    def _validate_goldstein_range(cls, value: Optional[float]) -> Optional[float]:
        if value is not None and not (-10.0 <= value <= 10.0):
            raise ValueError(f"goldstein_scale must be within [-10.0, 10.0], got {value}")
        return value

    @field_validator("avg_tone")
    @classmethod
    def _validate_tone_range(cls, value: Optional[float]) -> Optional[float]:
        if value is not None and not (-100.0 <= value <= 100.0):
            raise ValueError(f"avg_tone must be within [-100.0, 100.0], got {value}")
        return value

    @field_validator("action_geo_lat")
    @classmethod
    def _validate_latitude(cls, value: Optional[float]) -> Optional[float]:
        if value is not None and not (-90.0 <= value <= 90.0):
            raise ValueError(f"action_geo_lat must be within [-90.0, 90.0], got {value}")
        return value

    @field_validator("action_geo_lon")
    @classmethod
    def _validate_longitude(cls, value: Optional[float]) -> Optional[float]:
        if value is not None and not (-180.0 <= value <= 180.0):
            raise ValueError(f"action_geo_lon must be within [-180.0, 180.0], got {value}")
        return value


__all__ = [
    "GDELT_EVENT_PARQUET_COLUMNS",
    "GDELT_EVENT_SCHEMA_VERSION",
    "GdeltEventEnvelope",
    "QuadClass",
]
