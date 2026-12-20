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
    is_venue_early_close,
    is_venue_holiday,
    is_venue_trading_day,
    load_venue_catalog,
    next_venue_trading_day,
    resolve_trade_date,
    session_bounds_utc,
    us_equity_early_closes,
    us_equity_holidays,
    venue_core_close_local,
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


def test_us_equity_holidays_and_early_closes_match_2026_to_2028_schedule() -> None:
    assert us_equity_holidays(2026) == frozenset(
        {
            date(2026, 1, 1),   # New Year's Day
            date(2026, 1, 19),  # MLK Jr. Day
            date(2026, 2, 16),  # Presidents' Day
            date(2026, 4, 3),   # Good Friday
            date(2026, 5, 25),  # Memorial Day
            date(2026, 6, 19),  # Juneteenth
            date(2026, 7, 3),   # Independence Day (observed Fri)
            date(2026, 9, 7),   # Labor Day
            date(2026, 11, 26), # Thanksgiving
            date(2026, 12, 25), # Christmas
        }
    )
    assert us_equity_early_closes(2026) == frozenset(
        {
            date(2026, 11, 27), # Day after Thanksgiving
            date(2026, 12, 24), # Christmas Eve
        }
    )

    assert us_equity_holidays(2027) == frozenset(
        {
            date(2027, 1, 1),
            date(2027, 1, 18),
            date(2027, 2, 15),
            date(2027, 3, 26),
            date(2027, 5, 31),
            date(2027, 6, 18),  # Juneteenth (observed Fri)
            date(2027, 7, 5),   # Independence Day (observed Mon)
            date(2027, 9, 6),
            date(2027, 11, 25),
            date(2027, 12, 24), # Christmas (observed Fri; no separate early close)
        }
    )
    assert us_equity_early_closes(2027) == frozenset({date(2027, 11, 26)})
    # Saturday Jan 1, 2028 does NOT close Friday Dec 31, 2027.
    assert date(2027, 12, 31) not in us_equity_holidays(2027)
    assert is_venue_trading_day("nasdaq", date(2027, 12, 31)) is True
    assert venue_core_close_local("nasdaq", date(2027, 12, 31)) == time(16, 0)

    assert us_equity_holidays(2028) == frozenset(
        {
            date(2028, 1, 17),  # No Jan 1 (Sat) substitute
            date(2028, 2, 21),
            date(2028, 4, 14),
            date(2028, 5, 29),
            date(2028, 6, 19),
            date(2028, 7, 4),
            date(2028, 9, 4),
            date(2028, 11, 23),
            date(2028, 12, 25),
        }
    )
    assert us_equity_early_closes(2028) == frozenset(
        {
            date(2028, 7, 3),   # Day before Independence Day
            date(2028, 11, 24), # Day after Thanksgiving
        }
    )

    # Juneteenth observed from 2022 onward only
    assert date(2021, 6, 18) not in us_equity_holidays(2021)
    assert date(2022, 6, 20) in us_equity_holidays(2022)


def test_venue_holiday_unscheduled_closures_and_navigation() -> None:
    # Unscheduled national days of mourning in venues.yaml
    for mourning_day in (date(2018, 12, 5), date(2025, 1, 9)):
        assert is_venue_holiday("nasdaq", mourning_day) is True
        assert is_venue_trading_day("nasdaq", mourning_day) is False
        assert venue_core_close_local("nasdaq", mourning_day) is None
        assert classify_session("nasdaq", _et_to_utc(mourning_day.year, mourning_day.month, mourning_day.day, 10, 0)) == "closed"

    # Regular holiday + weekend navigation
    assert is_venue_holiday("us_consolidated", date(2026, 7, 3)) is True
    assert is_venue_trading_day("us_consolidated", date(2026, 7, 3)) is False
    assert next_venue_trading_day("us_consolidated", date(2026, 7, 2)) == date(2026, 7, 6)
    assert next_venue_trading_day("us_consolidated", date(2026, 7, 3)) == date(2026, 7, 6)
    assert next_venue_trading_day("us_consolidated", date(2026, 7, 6)) == date(2026, 7, 7)

    # Early close helpers
    assert is_venue_early_close("nasdaq", date(2026, 11, 27)) is True
    assert is_venue_trading_day("nasdaq", date(2026, 11, 27)) is True
    assert venue_core_close_local("nasdaq", date(2026, 11, 27)) == time(13, 0)
    assert venue_core_close_local("nasdaq", date(2026, 11, 25)) == time(16, 0)


def test_classify_session_holiday_eve_suspension_and_early_close_compression() -> None:
    # Full holiday: closed across pre, core, post
    assert classify_session("nasdaq", _et_to_utc(2026, 12, 25, 9, 30)) == "closed"
    assert classify_session("nasdaq", _et_to_utc(2026, 12, 25, 12, 0)) == "closed"

    # Holiday-eve Night Session suspension: Sunday 2027-01-17 21:30 ET before Mon MLK Day 2027-01-18 -> closed
    assert classify_session("nasdaq", _et_to_utc(2027, 1, 17, 21, 30)) == "closed"
    # Monday 2027-01-18 21:30 ET (MLK Day evening, ahead of open Tue 2027-01-19) -> overnight
    assert classify_session("nasdaq", _et_to_utc(2027, 1, 18, 21, 30)) == "overnight"

    # Wednesday 2027-11-24 21:30 ET (before Thanksgiving Thu 2027-11-25) -> closed
    assert classify_session("nasdaq", _et_to_utc(2027, 11, 24, 21, 30)) == "closed"
    # Thursday 2027-11-25 21:30 ET (Thanksgiving evening, ahead of open Black Friday 2027-11-26) -> overnight
    assert classify_session("nasdaq", _et_to_utc(2027, 11, 25, 21, 30)) == "overnight"

    # Early close Christmas Eve 2026-12-24 on Nasdaq (core ends 13:00 ET, post_market 13:00-17:00 ET)
    assert classify_session("nasdaq", _et_to_utc(2026, 12, 24, 12, 59)) == "core"
    assert classify_session("nasdaq", _et_to_utc(2026, 12, 24, 13, 0)) == "post_market"
    assert classify_session("nasdaq", _et_to_utc(2026, 12, 24, 16, 59)) == "post_market"
    assert classify_session("nasdaq", _et_to_utc(2026, 12, 24, 17, 0)) == "closed"
    # Evening of 2026-12-24 before Christmas Day 2026-12-25 -> closed
    assert classify_session("nasdaq", _et_to_utc(2026, 12, 24, 21, 30)) == "closed"

    # Early close on IEX (core ends 13:00 ET, post_market 13:00-14:00 ET)
    assert classify_session("iex", _et_to_utc(2026, 12, 24, 12, 59)) == "core"
    assert classify_session("iex", _et_to_utc(2026, 12, 24, 13, 0)) == "post_market"
    assert classify_session("iex", _et_to_utc(2026, 12, 24, 13, 59)) == "post_market"
    assert classify_session("iex", _et_to_utc(2026, 12, 24, 14, 0)) == "closed"


def test_resolve_trade_date_23_5_rollover_and_early_close_bounds() -> None:
    # Post-cutover 23/5 venues roll evening >= 21:00 ET onto next trading day
    for venue in ("nasdaq", "nyse_arca"):
        # Sunday 2026-12-06 21:30 ET -> Monday 2026-12-07
        assert resolve_trade_date(venue, _et_to_utc(2026, 12, 6, 21, 30)) == date(2026, 12, 7)
        # Monday 2026-12-07 01:30 ET (after midnight) -> Monday 2026-12-07
        assert resolve_trade_date(venue, _et_to_utc(2026, 12, 7, 1, 30)) == date(2026, 12, 7)
        # Monday 2026-12-07 20:30 ET (clearing pause) -> Monday 2026-12-07
        assert resolve_trade_date(venue, _et_to_utc(2026, 12, 7, 20, 30)) == date(2026, 12, 7)
        # Monday 2026-12-07 21:00 ET (next Night Session) -> Tuesday 2026-12-08
        assert resolve_trade_date(venue, _et_to_utc(2026, 12, 7, 21, 0)) == date(2026, 12, 8)
        # Pre-cutover Friday 2026-12-04 21:30 ET does NOT roll over
        assert resolve_trade_date(venue, _et_to_utc(2026, 12, 4, 21, 30)) == date(2026, 12, 4)

    # Non-overnight venues never roll over
    assert resolve_trade_date("iex", _et_to_utc(2026, 12, 7, 21, 30)) == date(2026, 12, 7)
    assert resolve_trade_date("us_consolidated", _et_to_utc(2026, 12, 7, 21, 30)) == date(2026, 12, 7)

    # Early-close session_bounds_utc on Black Friday 2026-11-27 (EST -05:00)
    bf_open, bf_close = session_bounds_utc("us_consolidated", date(2026, 11, 27))
    assert bf_open == datetime(2026, 11, 27, 14, 30, tzinfo=timezone.utc)
    assert bf_close == datetime(2026, 11, 27, 18, 0, tzinfo=timezone.utc)

    nasdaq_post_open, nasdaq_post_close = session_bounds_utc("nasdaq", date(2026, 11, 27), session_name="post_market")
    assert nasdaq_post_open == datetime(2026, 11, 27, 18, 0, tzinfo=timezone.utc)
    assert nasdaq_post_close == datetime(2026, 11, 27, 22, 0, tzinfo=timezone.utc)

    iex_post_open, iex_post_close = session_bounds_utc("iex", date(2026, 11, 27), session_name="post_market")
    assert iex_post_open == datetime(2026, 11, 27, 18, 0, tzinfo=timezone.utc)
    assert iex_post_close == datetime(2026, 11, 27, 19, 0, tzinfo=timezone.utc)
