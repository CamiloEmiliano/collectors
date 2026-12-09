"""Declarative effective-date-versioned venue session calendars (ADR-00006 Stage 6a)."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from functools import lru_cache
from importlib import resources
from pathlib import Path
from typing import Dict, Literal, Mapping, Optional, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, field_validator, model_validator
import yaml

from collectors.contracts.base import DiodeModel, NonEmptyStr, ensure_utc_datetime


VENUES_SCHEMA_VERSION: Literal["venues.v1"] = "venues.v1"
WeekdayCode = Literal["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
SessionName = Literal["overnight", "pre_market", "core", "post_market"]
SessionLabel = Literal["overnight", "pre_market", "core", "post_market", "closed"]

_WEEKDAY_TO_CODE: Tuple[WeekdayCode, ...] = (
    "mon",
    "tue",
    "wed",
    "thu",
    "fri",
    "sat",
    "sun",
)


class SessionWindow(DiodeModel):
    """Single contiguous venue operating session expressed in venue local time."""

    name: SessionName
    start_local: time
    end_local: time
    open_weekdays: Tuple[WeekdayCode, ...]
    crosses_midnight: bool = False

    @field_validator("open_weekdays")
    @classmethod
    def _validate_weekdays(cls, value: Tuple[WeekdayCode, ...]) -> Tuple[WeekdayCode, ...]:
        if not value:
            raise ValueError("SessionWindow.open_weekdays must not be empty")
        deduped = tuple(dict.fromkeys(value))
        return deduped

    @model_validator(mode="after")
    def _validate_time_bounds(self) -> SessionWindow:
        if self.crosses_midnight:
            if self.start_local <= self.end_local:
                raise ValueError(
                    f"Midnight-crossing session {self.name!r} requires start_local ({self.start_local}) > end_local ({self.end_local})"
                )
        else:
            if self.end_local <= self.start_local:
                raise ValueError(
                    f"Same-day session {self.name!r} requires end_local ({self.end_local}) > start_local ({self.start_local})"
                )
        return self

    def contains_local(self, local_dt: datetime) -> bool:
        """Return True if `local_dt` falls within `[start_local, end_local)` for this window."""
        current_time = local_dt.timetz().replace(tzinfo=None)
        current_day = _WEEKDAY_TO_CODE[local_dt.weekday()]
        if not self.crosses_midnight:
            return current_day in self.open_weekdays and self.start_local <= current_time < self.end_local

        prev_day = _WEEKDAY_TO_CODE[(local_dt.weekday() - 1) % 7]
        return (
            (current_day in self.open_weekdays and current_time >= self.start_local)
            or (prev_day in self.open_weekdays and current_time < self.end_local)
        )


class ScheduleRegime(DiodeModel):
    """Effective-date-bounded collection of trading session windows for a venue."""

    effective_from: date
    effective_until: Optional[date] = None
    timezone: NonEmptyStr
    sessions: Tuple[SessionWindow, ...]

    @field_validator("timezone")
    @classmethod
    def _validate_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except ZoneInfoNotFoundError as exc:
            raise ValueError(f"Unknown IANA timezone: {value!r}") from exc
        return value

    @field_validator("sessions")
    @classmethod
    def _validate_non_empty_sessions(cls, value: Tuple[SessionWindow, ...]) -> Tuple[SessionWindow, ...]:
        if not value:
            raise ValueError("ScheduleRegime.sessions must contain at least one session window")
        return value

    @model_validator(mode="after")
    def _validate_effective_span(self) -> ScheduleRegime:
        if self.effective_until is not None and self.effective_until < self.effective_from:
            raise ValueError(
                f"effective_until ({self.effective_until}) cannot precede effective_from ({self.effective_from})"
            )
        return self

    def covers_date(self, target_date: date) -> bool:
        if target_date < self.effective_from:
            return False
        if self.effective_until is not None and target_date > self.effective_until:
            return False
        return True

    def zoneinfo(self) -> ZoneInfo:
        return ZoneInfo(self.timezone)


class VenueCalendar(DiodeModel):
    """Historical and current schedule regimes for a single market venue."""

    venue_id: NonEmptyStr = ""
    display_name: NonEmptyStr
    aliases: Tuple[NonEmptyStr, ...] = ()
    regimes: Tuple[ScheduleRegime, ...]

    @field_validator("venue_id")
    @classmethod
    def _normalize_venue_id(cls, value: str) -> str:
        return value.strip().lower()

    @field_validator("aliases")
    @classmethod
    def _normalize_aliases(cls, value: Tuple[NonEmptyStr, ...]) -> Tuple[str, ...]:
        cleaned: list[str] = []
        seen: set[str] = set()
        for raw in value:
            norm = raw.strip().lower()
            if norm and norm not in seen:
                seen.add(norm)
                cleaned.append(norm)
        return tuple(cleaned)

    @field_validator("regimes")
    @classmethod
    def _validate_and_sort_regimes(cls, value: Tuple[ScheduleRegime, ...]) -> Tuple[ScheduleRegime, ...]:
        if not value:
            raise ValueError("VenueCalendar.regimes must contain at least one ScheduleRegime")
        ordered = tuple(sorted(value, key=lambda r: r.effective_from))
        for idx in range(len(ordered) - 1):
            curr = ordered[idx]
            nxt = ordered[idx + 1]
            if curr.effective_until is None or curr.effective_until >= nxt.effective_from:
                raise ValueError(
                    f"Overlapping venue schedule regimes: {curr.effective_from}..{curr.effective_until} "
                    f"conflicts with {nxt.effective_from}..{nxt.effective_until}"
                )
        return ordered

    def regime_for_date(self, target_date: date) -> ScheduleRegime:
        for regime in self.regimes:
            if regime.covers_date(target_date):
                return regime
        raise LookupError(
            f"No schedule regime defined for venue {self.venue_id!r} on {target_date.isoformat()}"
        )


class VenueCatalog(DiodeModel):
    """Top-level validated venue calendar catalog (`venues.v1`)."""

    schema_version: Literal["venues.v1"] = VENUES_SCHEMA_VERSION
    venues: Dict[str, VenueCalendar] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _inject_venue_ids(cls, raw: object) -> object:
        if not isinstance(raw, Mapping):
            return raw
        raw_venues = raw.get("venues")
        if not isinstance(raw_venues, Mapping):
            return raw
        patched: Dict[str, object] = {}
        for key, entry in raw_venues.items():
            clean_key = str(key).strip().lower()
            if isinstance(entry, Mapping):
                merged = dict(entry)
                merged.setdefault("venue_id", clean_key)
                patched[clean_key] = merged
            else:
                patched[clean_key] = entry
        out = dict(raw)
        out["venues"] = patched
        return out

    @model_validator(mode="after")
    def _validate_unique_identifiers(self) -> VenueCatalog:
        if not self.venues:
            raise ValueError("VenueCatalog.venues must contain at least one venue")
        seen_keys: Dict[str, str] = {}
        for key, cal in self.venues.items():
            canonical = key.strip().lower()
            if cal.venue_id != canonical:
                raise ValueError(f"Venue key {key!r} does not match calendar.venue_id {cal.venue_id!r}")
            for identifier in (canonical, *cal.aliases):
                if identifier in seen_keys and seen_keys[identifier] != canonical:
                    raise ValueError(
                        f"Duplicate venue identifier/alias {identifier!r} across {seen_keys[identifier]!r} and {canonical!r}"
                    )
                seen_keys[identifier] = canonical
        return self

    def resolve_venue(self, venue_id: str) -> VenueCalendar:
        """Resolve canonical `venue_id` or case-insensitive alias to its `VenueCalendar`."""
        lookup = venue_id.strip().lower()
        if not lookup:
            raise KeyError("Venue identifier must be non-empty")
        if lookup in self.venues:
            return self.venues[lookup]
        for cal in self.venues.values():
            if lookup in cal.aliases:
                return cal
        raise KeyError(f"Unknown market venue identifier: {venue_id!r}")


@lru_cache(maxsize=2)
def _load_bundled_venue_catalog() -> VenueCatalog:
    yaml_text = resources.files("collectors.contracts").joinpath("venues.yaml").read_text(encoding="utf-8")
    loaded = yaml.safe_load(yaml_text)
    return VenueCatalog.model_validate(loaded)


def load_venue_catalog(path: Optional[Path | str] = None) -> VenueCatalog:
    """Load and validate a `VenueCatalog` from `path`, or the bundled `venues.yaml` when omitted."""
    if path is None:
        return _load_bundled_venue_catalog()
    target = Path(path)
    yaml_text = target.read_text(encoding="utf-8")
    loaded = yaml.safe_load(yaml_text)
    return VenueCatalog.model_validate(loaded)


def get_venue_regime(
    venue_id: str,
    as_of_date: date,
    *,
    catalog: Optional[VenueCatalog] = None,
) -> ScheduleRegime:
    """Return the active `ScheduleRegime` for `venue_id` on `as_of_date`."""
    cat = catalog if catalog is not None else load_venue_catalog()
    calendar = cat.resolve_venue(venue_id)
    return calendar.regime_for_date(as_of_date)


def classify_session(
    venue_id: str,
    ts_utc: datetime,
    *,
    catalog: Optional[VenueCatalog] = None,
) -> SessionLabel:
    """Classify a UTC timestamp into its active venue session or `'closed'`."""
    utc_dt = ensure_utc_datetime(ts_utc)
    cat = catalog if catalog is not None else load_venue_catalog()
    calendar = cat.resolve_venue(venue_id)

    # Probe regimes matching local calendar date (falling back safely near midnight).
    for regime in calendar.regimes:
        local_dt = utc_dt.astimezone(regime.zoneinfo())
        local_date = local_dt.date()
        if regime.covers_date(local_date):
            for window in regime.sessions:
                if window.contains_local(local_dt):
                    return window.name
            return "closed"

    raise LookupError(f"No schedule regime covers {utc_dt.isoformat()} for venue {venue_id!r}")


def session_bounds_utc(
    venue_id: str,
    trading_date: date,
    *,
    session_name: Optional[SessionName] = "core",
    catalog: Optional[VenueCatalog] = None,
) -> Tuple[datetime, datetime]:
    """Return `(open_utc, close_utc)` for `trading_date` on `venue_id`."""
    regime = get_venue_regime(venue_id, trading_date, catalog=catalog)
    tz = regime.zoneinfo()

    if session_name is not None:
        matching = [win for win in regime.sessions if win.name == session_name]
        if not matching:
            raise LookupError(
                f"Venue {venue_id!r} regime on {trading_date.isoformat()} has no {session_name!r} session"
            )
        win = matching[0]
        local_start = datetime.combine(trading_date, win.start_local, tzinfo=tz)
        end_date = trading_date + timedelta(days=1) if win.crosses_midnight else trading_date
        local_end = datetime.combine(end_date, win.end_local, tzinfo=tz)
        return ensure_utc_datetime(local_start), ensure_utc_datetime(local_end)

    same_day = [win for win in regime.sessions if not win.crosses_midnight]
    if not same_day:
        raise LookupError(
            f"Venue {venue_id!r} regime on {trading_date.isoformat()} has no same-day sessions"
        )
    earliest = min(win.start_local for win in same_day)
    latest = max(win.end_local for win in same_day)
    local_start = datetime.combine(trading_date, earliest, tzinfo=tz)
    local_end = datetime.combine(trading_date, latest, tzinfo=tz)
    return ensure_utc_datetime(local_start), ensure_utc_datetime(local_end)


__all__ = [
    "ScheduleRegime",
    "SessionLabel",
    "SessionName",
    "SessionWindow",
    "VENUES_SCHEMA_VERSION",
    "VenueCalendar",
    "VenueCatalog",
    "WeekdayCode",
    "classify_session",
    "get_venue_regime",
    "load_venue_catalog",
    "session_bounds_utc",
]
