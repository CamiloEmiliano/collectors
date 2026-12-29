"""Daily historical reference OHLCV adapter emitting `market_bar.v1` envelopes (ADR-00006 Stage 6c).

Keeps external provider libraries (`yfinance`) strictly lazily imported behind an injectable
`DailyOhlcvFetcher` protocol so offline unit tests require zero network access or optional
runtime packages.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import logging
import math
from typing import Dict, Iterable, List, Optional, Protocol, Sequence, Tuple

from collectors.contracts.base import ensure_utc_datetime
from collectors.contracts.market import AdjustmentBasis, MarketBarEnvelope
from collectors.contracts.venues import VenueCatalog, load_venue_catalog, session_bounds_utc


logger = logging.getLogger("collectors.market.yfinance_ref")

DEFAULT_YFINANCE_FEED_VENUE: str = "yfinance"
_REFERENCE_CALENDAR_VENUE: str = "us_consolidated"


@dataclass(frozen=True)
class RawDailyOhlcvRow:
    """Provider-neutral daily OHLCV record prior to envelope normalization."""

    symbol: str
    trading_date: date
    open: float
    high: float
    low: float
    close: float
    volume: int


class DailyOhlcvFetcher(Protocol):
    """Injectable fetcher transport for daily reference OHLCV series."""

    def __call__(
        self,
        symbols: Sequence[str],
        start_date: date,
        end_date: date,
        auto_adjust: bool,
        /,
    ) -> Iterable[RawDailyOhlcvRow]: ...


def _coerce_trading_date(raw_index: object) -> Optional[date]:
    if isinstance(raw_index, datetime):
        return raw_index.date()
    if isinstance(raw_index, date):
        return raw_index
    date_method = getattr(raw_index, "date", None)
    if callable(date_method):
        res = date_method()
        if isinstance(res, date):
            return res
    try:
        return date.fromisoformat(str(raw_index)[:10])
    except ValueError:
        return None


def to_yfinance_symbol(symbol: str) -> str:
    """Translate canonical ticker symbols (e.g. `BRK.B`) to Yahoo Finance syntax (`BRK-B`)."""
    return symbol.strip().upper().replace(".", "-")


def _safe_int_volume(raw_value: object) -> int:
    """Convert raw volume value to int, returning -1 for NaN/non-finite/missing/negative entries."""
    if raw_value is None or isinstance(raw_value, bool):
        return -1
    if isinstance(raw_value, (int, float)):
        val = float(raw_value)
    else:
        try:
            val = float(str(raw_value).strip())
        except ValueError:
            return -1
    if not math.isfinite(val) or val < 0.0:
        return -1
    return int(val)


def _default_yfinance_fetcher(
    symbols: Sequence[str],
    start_date: date,
    end_date: date,
    auto_adjust: bool,
    /,
) -> List[RawDailyOhlcvRow]:
    try:
        import yfinance as yf
    except ImportError as exc:
        raise RuntimeError(
            "yfinance is required for fetch_yfinance_daily_bars default fetcher; "
            'install it with `pip install "collectors[market]"`'
        ) from exc

    cleaned = [s.strip().upper() for s in symbols if s.strip()]
    if not cleaned:
        return []

    canonical_by_yf: Dict[str, str] = {}
    yf_symbols: List[str] = []
    for sym in cleaned:
        yf_sym = to_yfinance_symbol(sym)
        if yf_sym not in canonical_by_yf:
            canonical_by_yf[yf_sym] = sym
            yf_symbols.append(yf_sym)

    df = yf.download(
        tickers=yf_symbols if len(yf_symbols) > 1 else yf_symbols[0],
        start=start_date.isoformat(),
        end=(end_date + timedelta(days=1)).isoformat(),
        interval="1d",
        auto_adjust=auto_adjust,
        progress=False,
        threads=False,
        group_by="ticker",
    )
    if df is None or df.empty:
        return []

    rows: List[RawDailyOhlcvRow] = []
    columns = df.columns
    is_multi = getattr(columns, "nlevels", 1) > 1

    if is_multi:
        top_levels = {str(col[0]).upper(): col[0] for col in columns}
        for yf_sym in yf_symbols:
            raw_key = top_levels.get(yf_sym)
            if raw_key is None:
                continue
            canonical_sym = canonical_by_yf[yf_sym]
            sub_df = df[raw_key]
            for idx, series in sub_df.iterrows():
                td = _coerce_trading_date(idx)
                if td is None:
                    continue
                rows.append(
                    RawDailyOhlcvRow(
                        symbol=canonical_sym,
                        trading_date=td,
                        open=float(series.get("Open", float("nan"))),
                        high=float(series.get("High", float("nan"))),
                        low=float(series.get("Low", float("nan"))),
                        close=float(series.get("Close", float("nan"))),
                        volume=_safe_int_volume(series.get("Volume")),
                    )
                )
    else:
        canonical_sym = canonical_by_yf[yf_symbols[0]]
        for idx, series in df.iterrows():
            td = _coerce_trading_date(idx)
            if td is None:
                continue
            rows.append(
                RawDailyOhlcvRow(
                    symbol=canonical_sym,
                    trading_date=td,
                    open=float(series.get("Open", float("nan"))),
                    high=float(series.get("High", float("nan"))),
                    low=float(series.get("Low", float("nan"))),
                    close=float(series.get("Close", float("nan"))),
                    volume=_safe_int_volume(series.get("Volume")),
                )
            )
    return rows


def _is_valid_raw_row(row: RawDailyOhlcvRow) -> bool:
    prices = (row.open, row.high, row.low, row.close)
    if not all(math.isfinite(p) and p > 0.0 for p in prices):
        return False
    if row.volume < 0:
        return False
    if row.low > min(row.open, row.close) or row.high < max(row.open, row.close):
        return False
    return True


def fetch_yfinance_daily_bars(
    symbols: Sequence[str],
    *,
    start_date: date,
    end_date: date,
    auto_adjust: bool = False,
    ingested_at_utc: Optional[datetime] = None,
    feed_venue: str = DEFAULT_YFINANCE_FEED_VENUE,
    fetcher: Optional[DailyOhlcvFetcher] = None,
    catalog: Optional[VenueCatalog] = None,
) -> Tuple[MarketBarEnvelope, ...]:
    """Fetch and normalize daily reference OHLCV into canonical `MarketBarEnvelope`s."""
    cleaned_symbols = tuple(dict.fromkeys(s.strip().upper() for s in symbols if s.strip()))
    if not cleaned_symbols:
        raise ValueError("symbols must contain at least one non-empty ticker")
    if end_date < start_date:
        raise ValueError(f"end_date ({end_date}) cannot precede start_date ({start_date})")

    venue_clean = feed_venue.strip().lower()
    if not venue_clean:
        raise ValueError("feed_venue must be non-empty")

    ingest_ts = (
        ensure_utc_datetime(ingested_at_utc)
        if ingested_at_utc is not None
        else datetime.now(timezone.utc)
    )
    resolved_catalog = catalog if catalog is not None else load_venue_catalog()
    basis: AdjustmentBasis = "total_return" if auto_adjust else "unadjusted"
    active_fetcher = fetcher if fetcher is not None else _default_yfinance_fetcher

    raw_rows = active_fetcher(cleaned_symbols, start_date, end_date, auto_adjust)
    deduped: Dict[Tuple[str, datetime], MarketBarEnvelope] = {}
    allowset = frozenset(cleaned_symbols)

    for row in raw_rows:
        sym = row.symbol.strip().upper()
        if sym not in allowset:
            continue
        if row.trading_date < start_date or row.trading_date > end_date:
            continue
        if not _is_valid_raw_row(row):
            logger.debug("Skipping malformed daily OHLCV row for %s on %s", sym, row.trading_date)
            continue

        ts_utc, ts_close_utc = session_bounds_utc(
            _REFERENCE_CALENDAR_VENUE,
            row.trading_date,
            session_name="core",
            catalog=resolved_catalog,
        )
        env = MarketBarEnvelope(
            symbol=sym,
            bar_interval="1d",
            ts_utc=ts_utc,
            ts_close_utc=ts_close_utc,
            open=row.open,
            high=row.high,
            low=row.low,
            close=row.close,
            volume=row.volume,
            feed_venue=venue_clean,
            adjustment_basis=basis,
            ingested_at_utc=ingest_ts,
        )
        deduped[(env.symbol, env.ts_utc)] = env

    ordered = sorted(deduped.values(), key=lambda b: (b.symbol, b.ts_utc))
    return tuple(ordered)


__all__ = [
    "DEFAULT_YFINANCE_FEED_VENUE",
    "DailyOhlcvFetcher",
    "RawDailyOhlcvRow",
    "fetch_yfinance_daily_bars",
    "to_yfinance_symbol",
]
