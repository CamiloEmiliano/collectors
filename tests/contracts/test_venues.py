"""Contract tests for declarative effective-date-versioned venue calendars (ADR-00006 Stage 6a)."""

from __future__ import annotations

from datetime import date, datetime, time, timezone
from zoneinfo import ZoneInfo

from pydantic import ValidationError
import pytest

from collectors.contracts import (
    VENUES_SCHEMA_VERSION,
    ScheduleRegime,
    SessionWindow,
    VenueCalendar,
    VenueCatalog,
    classify_session,
    get_venue_regime,
    load_venue_catalog,
    session_bounds_utc,
)


def _et_to_utc(year: int, month: int, day: int, hour: int, minute: int = 0) -> datetime:
    local = datetime(year, month, day, hour, minute, 0, tzinfo=ZoneInfo("America/New_York"))
    return local.astimezone(timezone.utc)


def test_bundled_venue_catalog_loads_and_serializes_canonically() -> None:
    catalog = load_venue_catalog()
    assert catalog.schema_version == VENUES_SCHEMA_VERSION
    assert set(catalog.venues.keys()) == {"iex", "nasdaq", "nyse_arca", "us_consolidated"}
    assert '"schema_version":"venues.v1"' in catalog.to_canonical_json()

    assert catalog.resolve_venue("iex_tops").venue_id == "iex"
    assert catalog.resolve_venue("IEX").venue_id == "iex"
    assert catalog.resolve_venue("xnas").venue_id == "nasdaq"
    assert catalog.resolve_venue("arcx").venue_id == "nyse_arca"
    assert catalog.resolve_venue("yfinance").venue_id == "us_consolidated"
    assert catalog.resolve_venue("SIP").venue_id == "us_consolidated"

    with pytest.raises(KeyError, match="Unknown market venue"):
        catalog.resolve_venue("nonexistent_venue")


def test_iex_schedule_remains_0800_to_1700_et_across_2026_cutover() -> None:
    for sample_date in (date(2024, 6, 10), date(2026, 12, 7)):
        regime = get_venue_regime("iex_tops", sample_date)
        assert len(regime.sessions) == 3

        year, month, day = sample_date.year, sample_date.month, sample_date.day
        assert classify_session("iex", _et_to_utc(year, month, day, 7, 59)) == "closed"
        assert classify_session("iex", _et_to_utc(year, month, day, 8, 0)) == "pre_market"
        assert classify_session("iex", _et_to_utc(year, month, day, 9, 30)) == "core"
        assert classify_session("iex", _et_to_utc(year, month, day, 16, 0)) == "post_market"
        assert classify_session("iex", _et_to_utc(year, month, day, 17, 0)) == "closed"
        assert classify_session("iex", _et_to_utc(year, month, day, 21, 30)) == "closed"


def test_nasdaq_and_nyse_arca_regime_cutover_on_2026_12_06() -> None:
    for venue in ("nasdaq", "nyse_arca"):
        # Pre-cutover Friday 2026-12-04: 04:00-20:00 ET, closed overnight
        pre_regime = get_venue_regime(venue, date(2026, 12, 4))
        assert pre_regime.effective_until == date(2026, 12, 5)
        assert classify_session(venue, _et_to_utc(2026, 12, 4, 2, 30)) == "closed"
        assert classify_session(venue, _et_to_utc(2026, 12, 4, 4, 0)) == "pre_market"
        assert classify_session(venue, _et_to_utc(2026, 12, 4, 19, 59)) == "post_market"
        assert classify_session(venue, _et_to_utc(2026, 12, 4, 21, 15)) == "closed"

        # Cutover Sunday 2026-12-06: closed at 02:00 ET, overnight begins at 21:00 ET
        assert classify_session(venue, _et_to_utc(2026, 12, 6, 2, 0)) == "closed"
        assert classify_session(venue, _et_to_utc(2026, 12, 6, 21, 0)) == "overnight"

        # Monday 2026-12-07: midnight-crossing overnight -> pre -> core -> post -> clearing pause
        assert classify_session(venue, _et_to_utc(2026, 12, 7, 1, 30)) == "overnight"
        assert classify_session(venue, _et_to_utc(2026, 12, 7, 4, 0)) == "pre_market"
        assert classify_session(venue, _et_to_utc(2026, 12, 7, 9, 30)) == "core"
        assert classify_session(venue, _et_to_utc(2026, 12, 7, 16, 0)) == "post_market"
        assert classify_session(venue, _et_to_utc(2026, 12, 7, 20, 30)) == "closed"
        assert classify_session(venue, _et_to_utc(2026, 12, 7, 21, 0)) == "overnight"

        # Friday 2026-12-11 close at 20:00 ET into Saturday 2026-12-12 closed
        assert classify_session(venue, _et_to_utc(2026, 12, 11, 20, 30)) == "closed"
        assert classify_session(venue, _et_to_utc(2026, 12, 11, 22, 0)) == "closed"
        assert classify_session(venue, _et_to_utc(2026, 12, 12, 1, 30)) == "closed"


def test_session_bounds_utc_handles_est_and_edt_dst_transitions() -> None:
    # Winter EST (-05:00): 09:30 ET == 14:30 UTC, 16:00 ET == 21:00 UTC
    est_open, est_close = session_bounds_utc("us_consolidated", date(2026, 1, 15))
    assert est_open == datetime(2026, 1, 15, 14, 30, tzinfo=timezone.utc)
    assert est_close == datetime(2026, 1, 15, 21, 0, tzinfo=timezone.utc)

    # Summer EDT (-04:00): 09:30 ET == 13:30 UTC, 16:00 ET == 20:00 UTC
    edt_open, edt_close = session_bounds_utc("yfinance", date(2026, 7, 15))
    assert edt_open == datetime(2026, 7, 15, 13, 30, tzinfo=timezone.utc)
    assert edt_close == datetime(2026, 7, 15, 20, 0, tzinfo=timezone.utc)

    # Full same-day session envelope for IEX (08:00-17:00 ET)
    iex_open, iex_close = session_bounds_utc("iex", date(2026, 1, 15), session_name=None)
    assert iex_open == datetime(2026, 1, 15, 13, 0, tzinfo=timezone.utc)
    assert iex_close == datetime(2026, 1, 15, 22, 0, tzinfo=timezone.utc)


def test_venue_schema_validation_rejects_bad_timezone_bounds_and_overlaps() -> None:
    with pytest.raises(ValidationError, match="Unknown IANA timezone"):
        ScheduleRegime(
            effective_from=date(2020, 1, 1),
            timezone="Mars/Olympus_Mons",
            sessions=(
                SessionWindow(
                    name="core",
                    start_local=time(9, 30),
                    end_local=time(16, 0),
                    open_weekdays=("mon",),
                ),
            ),
        )

    with pytest.raises(ValidationError, match="end_local"):
        SessionWindow(
            name="core",
            start_local=time(16, 0),
            end_local=time(9, 30),
            open_weekdays=("mon",),
            crosses_midnight=False,
        )

    with pytest.raises(ValidationError, match="Overlapping venue schedule regimes"):
        VenueCatalog(
            venues={
                "demo": VenueCalendar(
                    venue_id="demo",
                    display_name="Demo Venue",
                    regimes=(
                        ScheduleRegime(
                            effective_from=date(2020, 1, 1),
                            effective_until=date(2025, 12, 31),
                            timezone="America/New_York",
                            sessions=(
                                SessionWindow(
                                    name="core",
                                    start_local=time(9, 30),
                                    end_local=time(16, 0),
                                    open_weekdays=("mon",),
                                ),
                            ),
                        ),
                        ScheduleRegime(
                            effective_from=date(2025, 6, 1),
                            timezone="America/New_York",
                            sessions=(
                                SessionWindow(
                                    name="core",
                                    start_local=time(9, 30),
                                    end_local=time(16, 0),
                                    open_weekdays=("mon",),
                                ),
                            ),
                        ),
                    ),
                )
            }
        )
