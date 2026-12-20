# ADR-00008: US Equity Holiday Calendar, Early-Close Compression & 23/5 Trade-Date Rollover

- **Date**: 2026-12-20 07:45 UTC
- **Status**: ACCEPTED
- **Deciders**: Repository Maintainers
- **Subsystem**: `contracts` / `market` / `tests`
- **Linked Commits**: [`f5d96d5`](../../src/collectors/contracts/venues.py), [`f5d96d5`](../../src/collectors/contracts/venues.yaml), [`f5d96d5`](../../src/collectors/contracts/__init__.py), [`f5d96d5`](../../tests/contracts/test_venues.py), [`f5d96d5`](../../tests/market/test_yfinance_ref.py)

---

## 1. Context & Problem Statement

In [`ADR-00006`](ADR-00006-market-collector-iex-tops-venues-and-ref.md), [`src/collectors/contracts/venues.yaml`](../../src/collectors/contracts/venues.yaml) and [`src/collectors/contracts/venues.py`](../../src/collectors/contracts/venues.py) established declarative, effective-date-versioned weekly session schedules for `iex`, `nasdaq`, `nyse_arca`, and `us_consolidated` — including the **December 6, 2026** launch of the **`23/5` Global Trading Session** (`overnight` `21:00–04:00 ET` Sunday–Thursday, `pre_market` `04:00–09:30 ET`, `core` `09:30–16:00 ET`, `post_market` `16:00–20:00 ET`, and daily maintenance/corporate-action pause `20:00–21:00 ET`).

While weekly weekday windows are necessary, production timestamp classification, daily bar session bounds, and downstream calendar consumers require three exchange-schedule semantics that pure weekday tables omit:

1. **Full-Day Holiday & Unscheduled Exchange Closures**:
   - Standard U.S. equity holidays (New Year's Day under NYSE Rule 7.2 / Nasdaq rules where a Saturday Jan 1 does *not* trigger a Friday Dec 31 closure, MLK Jr. Day, Washington's Birthday, Good Friday, Memorial Day, Juneteenth from 2022+, Independence Day, Labor Day, Thanksgiving Day, Christmas Day) and historical unscheduled closures (e.g., `2018-12-05` and `2025-01-09` National Days of Mourning) close all sessions.
   - Without holiday awareness, `classify_session("nasdaq", ...)` misclassifies weekday holidays as `"core"`, and misclassifies the `21:00–04:00 ET` Night Session preceding a closed weekday holiday as `"overnight"`.
2. **Scheduled Early-Close Half-Days (`13:00 ET` Regular Close / `17:00 ET` Extended Close)**:
   - On scheduled half-days (Day after Thanksgiving, July 3rd when an open weekday, and Christmas Eve Dec 24 when an open weekday), the U.S. regular `core` session and Closing Cross conclude at **`13:00 ET`** (`1:00 p.m. ET`) rather than `16:00 ET`, and late extended hours shift earlier by 3 hours (concluding at **`17:00 ET`** on `nasdaq`/`nyse_arca` and **`14:00 ET`** on `iex`).
   - Daily reference bars ([`src/collectors/market/yfinance_ref.py`](../../src/collectors/market/yfinance_ref.py)) calling `session_bounds_utc("us_consolidated", trading_date, session_name="core")` should stamp `ts_close_utc` at `13:00 ET` on early-close dates rather than `16:00 ET`.
3. **`23/5` `21:00 ET` Trade-Date Rollover**:
   - Under `23/5` operations (`effective_from: 2026-12-06` on `nasdaq` and `nyse_arca`), trades executed during the `21:00–23:59:59 ET` evening portion of the Night Session carry the **next trading day's Trade Date** (e.g., Sunday `21:15 ET` on `2026-12-06` belongs to Monday `2026-12-07`'s Trade Date; Monday `21:30 ET` belongs to Tuesday's Trade Date).
   - `collectors.contracts.venues` lacks a canonical `resolve_trade_date(venue_id, ts_utc)` primitive so both producers and downstream readers derive identical exchange trade dates without duplicating timezone/rollover logic.

---

## 2. Decision Drivers

1. **Single Reusable Calendar Contract (`venues.v1`, Additive & Backward-Compatible)**: Keep `VENUES_SCHEMA_VERSION = "venues.v1"` and all existing `VenueCatalog` / `classify_session` / `session_bounds_utc` call signatures backward-compatible while adding optional declarative fields (`calendar_profile`, `early_close_core_end_local`, `unscheduled_closures`, `extra_early_closes`).
2. **Trade-Date Attribution Invariant for `overnight` Sessions**: An `overnight` session (`21:00 ET` on $d - 1$ through `04:00 ET` on $d$) belongs to **Trade Date $d$** and operates **if and only if** Trade Date $d$ is an open venue trading day — automatically handling weekends, Monday holidays (suspending Sunday evening), Thursday holidays (suspending Wednesday evening while allowing Thursday `21:00 ET` to open Friday's trade date), and Friday observed holidays.
3. **Venue-Neutral Extensibility**: Gate U.S. equity algorithmic holiday rules behind `calendar_profile: "us_equities"` in [`src/collectors/contracts/venues.yaml`](../../src/collectors/contracts/venues.yaml) so non-U.S. or 24/7 venues without `calendar_profile` continue using pure `ScheduleRegime` windows plus any explicit `unscheduled_closures`.
4. **Zero-Dependency Stdlib Execution**: Implement all holiday, Gregorian Easter, early-close, and `21:00 ET` trade-date calculations strictly in Python stdlib (`datetime`, `functools.lru_cache`, `zoneinfo`).

---

## 3. Proposed Design

### 3.1 Declarative Extensions in [`src/collectors/contracts/venues.yaml`](../../src/collectors/contracts/venues.yaml) & [`src/collectors/contracts/venues.py`](../../src/collectors/contracts/venues.py)

1. **`VenueCalendar` Additive Fields**:
   - `calendar_profile: Optional[Literal["us_equities"]] = None` (set to `"us_equities"` for `iex`, `nasdaq`, `nyse_arca`, and `us_consolidated` in [`src/collectors/contracts/venues.yaml`](../../src/collectors/contracts/venues.yaml)).
   - `early_close_core_end_local: time = time(13, 0, 0)` (regular-session early close).
   - `unscheduled_closures: Tuple[date, ...] = ()` (populated in `venues.yaml` with `2018-12-05` and `2025-01-09` for the four U.S. equity venues).
   - `extra_early_closes: Tuple[date, ...] = ()`.
2. **Algorithmic U.S. Equity Holiday & Early-Close Functions (`venues.py`)**:
   - `us_equity_holidays(year: int) -> frozenset[date]`: New Year's Day (`observe_saturday=False`), MLK Jr. Day, Washington's Birthday, Good Friday, Memorial Day, Juneteenth (`year >= 2022`), Independence Day, Labor Day, Thanksgiving Day, Christmas Day, plus historical `2018-12-05` and `2025-01-09` closures.
   - `us_equity_early_closes(year: int) -> frozenset[date]`: Friday after Thanksgiving, open-weekday July 3rd, and open-weekday December 24th (excluding any date that is itself a full holiday).
   - `is_venue_holiday(venue_id: str, target_date: date, *, catalog: Optional[VenueCatalog] = None) -> bool`
   - `is_venue_early_close(venue_id: str, target_date: date, *, catalog: Optional[VenueCatalog] = None) -> bool`
   - `is_venue_trading_day(venue_id: str, target_date: date, *, catalog: Optional[VenueCatalog] = None) -> bool`
   - `next_venue_trading_day(venue_id: str, after_date: date, *, catalog: Optional[VenueCatalog] = None) -> date`
   - `venue_core_close_local(venue_id: str, target_date: date, *, catalog: Optional[VenueCatalog] = None) -> Optional[time]`: returns `None` if closed/holiday/weekend, `13:00:00` on early-close sessions, or the regime's `core.end_local` (`16:00:00`) on standard sessions.
3. **`23/5` Trade-Date Resolver (`resolve_trade_date`)**:
   - `resolve_trade_date(venue_id: str, ts_utc: datetime, *, catalog: Optional[VenueCatalog] = None) -> date`:
     - Converts `ts_utc` into the venue regime's local timezone.
     - If the active regime defines a midnight-crossing `overnight` session (`win.name == "overnight" and win.crosses_midnight`) and `local_time >= win.start_local` (e.g., `>= 21:00:00 ET` on `nasdaq`/`nyse_arca` from `2026-12-06` onward) on an configured `open_weekdays` evening, returns `local_date + timedelta(days=1)` (so Sunday `21:00 ET` $\rightarrow$ Monday's trade date).
     - Otherwise returns `local_date`.
4. **Holiday & Early-Close Integration in `classify_session` and `session_bounds_utc`**:
   - **`classify_session(venue_id, ts_utc, *, catalog=None)`**:
     - For `overnight` windows (`crosses_midnight=True`), computes the target Trade Date $d$ (`local_date + 1 day` when `local_time >= win.start_local`, else `local_date`) and returns `"overnight"` **only** when `is_venue_trading_day(venue_id, d)` is `True`; otherwise returns `"closed"`.
     - For same-day windows (`pre_market`, `core`, `post_market`), returns `"closed"` immediately when `not is_venue_trading_day(venue_id, local_date)`.
     - When `is_venue_early_close(venue_id, local_date)` is `True`, shifts `core.end_local` from `16:00` to `early_close_core_end_local` (`13:00`) and shifts `post_market` earlier by the same delta (`13:00–17:00 ET` on `nasdaq`/`nyse_arca`; `13:00–14:00 ET` on `iex`).
   - **`session_bounds_utc(venue_id, trading_date, *, session_name="core", catalog=None)`**:
     - Applies the same early-close compression on `is_venue_early_close(venue_id, trading_date)` (`core` closes at `13:00 ET`, `post_market` shifts to `13:00–17:00 ET` / `13:00–14:00 ET`), so [`src/collectors/market/yfinance_ref.py`](../../src/collectors/market/yfinance_ref.py) automatically stamps exact `13:00 ET` `ts_close_utc` timestamps on scheduled half-days while remaining tolerant of synthetic weekday dates in offline unit fixtures.
   - Re-export all new calendar helpers from [`src/collectors/contracts/__init__.py`](../../src/collectors/contracts/__init__.py).

---

## 4. Staged Implementation Plan

- **Stage `8a` — Holiday, Early-Close & `23/5` Trade-Date Calendar in `collectors.contracts.venues`**:
  - Update [`src/collectors/contracts/venues.yaml`](../../src/collectors/contracts/venues.yaml), [`src/collectors/contracts/venues.py`](../../src/collectors/contracts/venues.py), and [`src/collectors/contracts/__init__.py`](../../src/collectors/contracts/__init__.py).
  - Verify 2024–2028 NYSE/Nasdaq holidays, `13:00`/`17:00 ET` early-close compression, holiday-eve Night Session suspension, Sunday `21:00 ET` `23/5` trade-date rollover, and early-close `yfinance_ref` `ts_close_utc` bounds in [`tests/contracts/test_venues.py`](../../tests/contracts/test_venues.py) and [`tests/market/test_yfinance_ref.py`](../../tests/market/test_yfinance_ref.py).

---

## 5. Verification Plan

- `mypy` (`strict = true`, zero errors across `src/collectors` and `tests`)
- `pytest -q` across full `collectors/tests` suite (including [`tests/docs/test_adr_integrity.py`](../../tests/docs/test_adr_integrity.py), `tests/test_env_policy_invariants.py`, and [`tests/test_boundary_invariants.py`](../../tests/test_boundary_invariants.py)).

### Stage `8a` Verification Results (`f5d96d5`)

- `mypy --config-file mypy.ini src/collectors tests`: **Success — 0 issues across 51 source files**.
- `pytest -q`: **124 passed** (including ADR integrity, env-policy, and boundary invariant checks).
