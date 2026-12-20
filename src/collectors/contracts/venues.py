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
CalendarProfile = Literal["us_equities"]
WeekdayCode = Literal["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
SessionName = Literal["overnight", "pre_market", "core", "post_market"]
SessionLabel = Literal["overnight", "pre_market", "core", "post_market", "closed"]

_DEFAULT_US_EQUITY_UNSCHEDULED_CLOSURES: frozenset[date] = frozenset(
    {
        date(2018, 12, 5),  # National Day of Mourning — George H.W. Bush
        date(2025, 1, 9),   # National Day of Mourning — Jimmy Carter
    }
)


def _easter_sunday(year: int) -> date:
    """Compute Gregorian Easter Sunday (Anonymous Gregorian / Meeus-Jones-Butcher algorithm)."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    ell = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * ell) // 451
    month = (h + ell - 7 * m + 114) // 31
    day = ((h + ell - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def _nth_weekday_of_month(year: int, month: int, weekday: int, n: int) -> date:
    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + timedelta(days=offset + (n - 1) * 7)


def _last_weekday_of_month(year: int, month: int, weekday: int) -> date:
    next_first = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    last_day = next_first - timedelta(days=1)
    offset = (last_day.weekday() - weekday) % 7
    return last_day - timedelta(days=offset)


def _observed_fixed_holiday(
    year: int,
    month: int,
    day: int,
    *,
    observe_saturday: bool = True,
) -> Optional[date]:
    d = date(year, month, day)
    if d.weekday() == 5:  # Saturday
        return d - timedelta(days=1) if observe_saturday else None
    if d.weekday() == 6:  # Sunday
        return d + timedelta(days=1)
    return d


@lru_cache(maxsize=64)
def us_equity_holidays(year: int) -> frozenset[date]:
    """Return full-day U.S. cash-equity exchange holidays for `year` (NYSE / Nasdaq / Cboe)."""
    holidays: set[date] = set()

    # New Year's Day (if Jan 1 falls on Saturday, prior Dec 31 is NOT closed under NYSE Rule 7.2 / Nasdaq)
    nyd = _observed_fixed_holiday(year, 1, 1, observe_saturday=False)
    if nyd is not None:
        holidays.add(nyd)

    holidays.add(_nth_weekday_of_month(year, 1, 0, 3))       # MLK Jr. Day
    holidays.add(_nth_weekday_of_month(year, 2, 0, 3))       # Washington's Birthday / Presidents' Day
    holidays.add(_easter_sunday(year) - timedelta(days=2))   # Good Friday
    holidays.add(_last_weekday_of_month(year, 5, 0))         # Memorial Day

    if year >= 2022:
        juneteenth = _observed_fixed_holiday(year, 6, 19, observe_saturday=True)
        if juneteenth is not None:
            holidays.add(juneteenth)

    july4 = _observed_fixed_holiday(year, 7, 4, observe_saturday=True)
    if july4 is not None:
        holidays.add(july4)

    holidays.add(_nth_weekday_of_month(year, 9, 0, 1))       # Labor Day
    holidays.add(_nth_weekday_of_month(year, 11, 3, 4))      # Thanksgiving Day

    xmas = _observed_fixed_holiday(year, 12, 25, observe_saturday=True)
    if xmas is not None:
        holidays.add(xmas)

    for closed_day in _DEFAULT_US_EQUITY_UNSCHEDULED_CLOSURES:
        if closed_day.year == year:
            holidays.add(closed_day)

    return frozenset(holidays)


@lru_cache(maxsize=64)
def us_equity_early_closes(year: int) -> frozenset[date]:
    """Return scheduled 13:00 ET early-close U.S. equity trading sessions for `year`."""
    holidays = us_equity_holidays(year)
    early: set[date] = set()

    thanksgiving = _nth_weekday_of_month(year, 11, 3, 4)
    day_after_thanksgiving = thanksgiving + timedelta(days=1)
    if day_after_thanksgiving not in holidays:
        early.add(day_after_thanksgiving)

    july3 = date(year, 7, 3)
    if july3.weekday() < 5 and july3 not in holidays:
        early.add(july3)

    xmas_eve = date(year, 12, 24)
    if xmas_eve.weekday() < 5 and xmas_eve not in holidays:
        early.add(xmas_eve)

    return frozenset(early)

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
    calendar_profile: Optional[CalendarProfile] = None
    early_close_core_end_local: time = time(13, 0, 0)
    unscheduled_closures: Tuple[date, ...] = ()
    extra_early_closes: Tuple[date, ...] = ()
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


def _calendar_is_holiday(calendar: VenueCalendar, target_date: date) -> bool:
    if target_date in calendar.unscheduled_closures:
        return True
    if calendar.calendar_profile == "us_equities":
        return target_date in us_equity_holidays(target_date.year)
    return False


def _calendar_is_early_close(calendar: VenueCalendar, target_date: date) -> bool:
    if _calendar_is_holiday(calendar, target_date):
        return False
    if target_date in calendar.extra_early_closes:
        return True
    if calendar.calendar_profile == "us_equities":
        return target_date in us_equity_early_closes(target_date.year)
    return False


def _calendar_is_trading_day(calendar: VenueCalendar, target_date: date) -> bool:
    if _calendar_is_holiday(calendar, target_date):
        return False
    try:
        regime = calendar.regime_for_date(target_date)
    except LookupError:
        return target_date.weekday() < 5
    day_code = _WEEKDAY_TO_CODE[target_date.weekday()]
    return any(
        (not win.crosses_midnight) and (day_code in win.open_weekdays)
        for win in regime.sessions
    )


def _core_end_for_regime(regime: ScheduleRegime) -> Optional[time]:
    for win in regime.sessions:
        if win.name == "core":
            return win.end_local
    return None


def _effective_same_day_bounds(
    window: SessionWindow,
    *,
    regime: ScheduleRegime,
    early_close_end: time,
) -> Tuple[time, time]:
    core_end = _core_end_for_regime(regime)
    if core_end is None or early_close_end >= core_end:
        return window.start_local, window.end_local

    ref_day = date(2000, 1, 1)
    delta = datetime.combine(ref_day, core_end) - datetime.combine(ref_day, early_close_end)

    if window.name == "core":
        if early_close_end > window.start_local:
            return window.start_local, early_close_end
        return window.start_local, window.end_local

    if window.name == "post_market":
        shifted_start = (datetime.combine(ref_day, window.start_local) - delta).time()
        shifted_end = (datetime.combine(ref_day, window.end_local) - delta).time()
        return shifted_start, shifted_end

    return window.start_local, window.end_local


def is_venue_holiday(
    venue_id: str,
    target_date: date,
    *,
    catalog: Optional[VenueCatalog] = None,
) -> bool:
    """Return True if `target_date` is a full-day holiday or unscheduled closure on `venue_id`."""
    cat = catalog if catalog is not None else load_venue_catalog()
    return _calendar_is_holiday(cat.resolve_venue(venue_id), target_date)


def is_venue_early_close(
    venue_id: str,
    target_date: date,
    *,
    catalog: Optional[VenueCatalog] = None,
) -> bool:
    """Return True if `target_date` is a scheduled early-close half-day on `venue_id`."""
    cat = catalog if catalog is not None else load_venue_catalog()
    return _calendar_is_early_close(cat.resolve_venue(venue_id), target_date)


def is_venue_trading_day(
    venue_id: str,
    target_date: date,
    *,
    catalog: Optional[VenueCatalog] = None,
) -> bool:
    """Return True if `target_date` is an open trading day on `venue_id`."""
    cat = catalog if catalog is not None else load_venue_catalog()
    return _calendar_is_trading_day(cat.resolve_venue(venue_id), target_date)


def next_venue_trading_day(
    venue_id: str,
    after_date: date,
    *,
    catalog: Optional[VenueCatalog] = None,
) -> date:
    """Return the first open trading day strictly after `after_date` on `venue_id`."""
    cat = catalog if catalog is not None else load_venue_catalog()
    cal = cat.resolve_venue(venue_id)
    cur = after_date + timedelta(days=1)
    while not _calendar_is_trading_day(cal, cur):
        cur += timedelta(days=1)
    return cur


def venue_core_close_local(
    venue_id: str,
    target_date: date,
    *,
    catalog: Optional[VenueCatalog] = None,
) -> Optional[time]:
    """Return local core-session close time (`16:00` or `13:00`) for `target_date`, or None if closed."""
    cat = catalog if catalog is not None else load_venue_catalog()
    cal = cat.resolve_venue(venue_id)
    if not _calendar_is_trading_day(cal, target_date):
        return None
    regime = cal.regime_for_date(target_date)
    core_end = _core_end_for_regime(regime)
    if core_end is None:
        return None
    if _calendar_is_early_close(cal, target_date) and cal.early_close_core_end_local < core_end:
        return cal.early_close_core_end_local
    return core_end


def resolve_trade_date(
    venue_id: str,
    ts_utc: datetime,
    *,
    catalog: Optional[VenueCatalog] = None,
) -> date:
    """Resolve the exchange Trade Date for `ts_utc`, honoring `23/5` `21:00 ET` evening rollover."""
    utc_dt = ensure_utc_datetime(ts_utc)
    cat = catalog if catalog is not None else load_venue_catalog()
    cal = cat.resolve_venue(venue_id)

    for regime in cal.regimes:
        local_dt = utc_dt.astimezone(regime.zoneinfo())
        local_date = local_dt.date()
        if regime.covers_date(local_date):
            current_time = local_dt.timetz().replace(tzinfo=None)
            current_day = _WEEKDAY_TO_CODE[local_dt.weekday()]
            for win in regime.sessions:
                if (
                    win.name == "overnight"
                    and win.crosses_midnight
                    and current_day in win.open_weekdays
                    and current_time >= win.start_local
                ):
                    return local_date + timedelta(days=1)
            return local_date

    raise LookupError(f"No schedule regime covers {utc_dt.isoformat()} for venue {venue_id!r}")


def classify_session(
    venue_id: str,
    ts_utc: datetime,
    *,
    catalog: Optional[VenueCatalog] = None,
) -> SessionLabel:
    """Classify a UTC timestamp into its active venue session or `'closed'` (holiday & early-close aware)."""
    utc_dt = ensure_utc_datetime(ts_utc)
    cat = catalog if catalog is not None else load_venue_catalog()
    calendar = cat.resolve_venue(venue_id)

    for regime in calendar.regimes:
        local_dt = utc_dt.astimezone(regime.zoneinfo())
        local_date = local_dt.date()
        if not regime.covers_date(local_date):
            continue

        current_time = local_dt.timetz().replace(tzinfo=None)
        current_day = _WEEKDAY_TO_CODE[local_dt.weekday()]

        # 1. Midnight-crossing overnight windows operate iff their target Trade Date is an open trading day
        for window in regime.sessions:
            if window.crosses_midnight and window.contains_local(local_dt):
                target_td = (
                    local_date + timedelta(days=1)
                    if current_time >= window.start_local
                    else local_date
                )
                return window.name if _calendar_is_trading_day(calendar, target_td) else "closed"

        # 2. Same-day windows (pre_market, core, post_market) are closed on holidays/weekends
        if not _calendar_is_trading_day(calendar, local_date):
            return "closed"

        early = _calendar_is_early_close(calendar, local_date)
        for window in regime.sessions:
            if window.crosses_midnight or current_day not in window.open_weekdays:
                continue
            if early:
                start_t, end_t = _effective_same_day_bounds(
                    window,
                    regime=regime,
                    early_close_end=calendar.early_close_core_end_local,
                )
            else:
                start_t, end_t = window.start_local, window.end_local
            if start_t <= current_time < end_t:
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
    """Return `(open_utc, close_utc)` for `trading_date` on `venue_id` (honoring early-close half-days)."""
    cat = catalog if catalog is not None else load_venue_catalog()
    cal = cat.resolve_venue(venue_id)
    regime = cal.regime_for_date(trading_date)
    tz = regime.zoneinfo()
    early = _calendar_is_early_close(cal, trading_date)

    if session_name is not None:
        matching = [win for win in regime.sessions if win.name == session_name]
        if not matching:
            raise LookupError(
                f"Venue {venue_id!r} regime on {trading_date.isoformat()} has no {session_name!r} session"
            )
        win = matching[0]
        if early and not win.crosses_midnight:
            start_t, end_t = _effective_same_day_bounds(
                win,
                regime=regime,
                early_close_end=cal.early_close_core_end_local,
            )
        else:
            start_t, end_t = win.start_local, win.end_local
        local_start = datetime.combine(trading_date, start_t, tzinfo=tz)
        end_date = trading_date + timedelta(days=1) if win.crosses_midnight else trading_date
        local_end = datetime.combine(end_date, end_t, tzinfo=tz)
        return ensure_utc_datetime(local_start), ensure_utc_datetime(local_end)

    same_day = [win for win in regime.sessions if not win.crosses_midnight]
    if not same_day:
        raise LookupError(
            f"Venue {venue_id!r} regime on {trading_date.isoformat()} has no same-day sessions"
        )
    if early:
        bounds = [
            _effective_same_day_bounds(
                win,
                regime=regime,
                early_close_end=cal.early_close_core_end_local,
            )
            for win in same_day
        ]
        earliest = min(b[0] for b in bounds)
        latest = max(b[1] for b in bounds)
    else:
        earliest = min(win.start_local for win in same_day)
        latest = max(win.end_local for win in same_day)
    local_start = datetime.combine(trading_date, earliest, tzinfo=tz)
    local_end = datetime.combine(trading_date, latest, tzinfo=tz)
    return ensure_utc_datetime(local_start), ensure_utc_datetime(local_end)


__all__ = [
    "CalendarProfile",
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
    "is_venue_early_close",
    "is_venue_holiday",
    "is_venue_trading_day",
    "load_venue_catalog",
    "next_venue_trading_day",
    "resolve_trade_date",
    "session_bounds_utc",
    "us_equity_early_closes",
    "us_equity_holidays",
    "venue_core_close_local",
]
