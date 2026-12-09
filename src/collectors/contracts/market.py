"""Canonical market bar & microstructure diode envelope schema (ADR-00003 Stage 3b)."""

from __future__ import annotations

from datetime import timedelta
from typing import Literal, Mapping, Optional, Tuple

from pydantic import Field, field_validator, model_validator

from collectors.contracts.base import (
    DiodeModel,
    FiniteFloat,
    NonEmptyStr,
    PositiveFiniteFloat,
    UtcDatetime,
)


MARKET_BAR_SCHEMA_VERSION: Literal["market_bar.v1"] = "market_bar.v1"
BarInterval = Literal["1s", "5s", "10s", "30s", "1m", "5m", "15m", "30m", "1h", "1d"]
AdjustmentBasis = Literal["unadjusted", "split_adjusted", "total_return"]

BAR_INTERVAL_SECONDS: Mapping[BarInterval, int] = {
    "1s": 1,
    "5s": 5,
    "10s": 10,
    "30s": 30,
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "30m": 1_800,
    "1h": 3_600,
    "1d": 86_400,
}


def bar_interval_duration(interval: BarInterval) -> timedelta:
    """Return the exact `timedelta` span corresponding to a canonical `BarInterval`."""
    seconds = BAR_INTERVAL_SECONDS.get(interval)
    if seconds is None:
        raise ValueError(f"Unsupported bar_interval: {interval!r}")
    return timedelta(seconds=seconds)

# Ordered 1-to-1 Arrow/Parquet column specification aligned with MarketBarEnvelope
# for direct emission by the compiled native IEX TOPS 1.6 streaming parser (ADR-00006).
MARKET_BAR_PARQUET_COLUMNS: Tuple[Tuple[str, str], ...] = (
    ("schema_version", "string"),
    ("symbol", "string"),
    ("bar_interval", "string"),
    ("ts_utc", "timestamp[ns, tz=UTC]"),
    ("ts_close_utc", "timestamp[ns, tz=UTC]"),
    ("open", "float64"),
    ("high", "float64"),
    ("low", "float64"),
    ("close", "float64"),
    ("volume", "int64"),
    ("vwap", "float64"),
    ("trade_count", "int64"),
    ("twap_bid", "float64"),
    ("twap_ask", "float64"),
    ("mean_spread_bps", "float64"),
    ("halt_count", "int64"),
    ("feed_venue", "string"),
    ("adjustment_basis", "string"),
    ("ingested_at_utc", "timestamp[ns, tz=UTC]"),
)


class MarketBarEnvelope(DiodeModel):
    """Versioned canonical diode envelope for configurable-interval market bars (`market_bar.v1`).

    Conventions (ADR-00003, ADR-00006):
    - `ts_utc` is the UTC **bar open** timestamp (`[ts_utc, ts_utc + bar_interval)`).
    - `ts_close_utc` optionally records the exact UTC bar or session close cutoff
      (e.g., early-close sessions) and must satisfy `ts_close_utc > ts_utc` when present.
    - Trade bars populate all four `open`/`high`/`low`/`close` fields. Zero-trade
      quote/halt-only intervals may omit all four OHLC fields (`None`) strictly when
      `trade_count == 0`, `volume == 0`, `vwap is None`, and at least one quote or halt
      observation is recorded.
    - Raw exchange quote anomalies (crossed books where `twap_ask < twap_bid` and signed
      `mean_spread_bps`) are preserved faithfully so valid trade/halt bars are never dropped.
    """

    schema_version: Literal["market_bar.v1"] = MARKET_BAR_SCHEMA_VERSION
    symbol: NonEmptyStr
    bar_interval: BarInterval
    ts_utc: UtcDatetime
    ts_close_utc: Optional[UtcDatetime] = None
    open: Optional[PositiveFiniteFloat] = None
    high: Optional[PositiveFiniteFloat] = None
    low: Optional[PositiveFiniteFloat] = None
    close: Optional[PositiveFiniteFloat] = None
    volume: int = Field(ge=0)
    vwap: Optional[PositiveFiniteFloat] = None
    trade_count: int = Field(default=0, ge=0)
    twap_bid: Optional[PositiveFiniteFloat] = None
    twap_ask: Optional[PositiveFiniteFloat] = None
    mean_spread_bps: Optional[FiniteFloat] = None
    halt_count: int = Field(default=0, ge=0)
    feed_venue: NonEmptyStr
    adjustment_basis: AdjustmentBasis = "unadjusted"
    ingested_at_utc: UtcDatetime

    @field_validator("symbol")
    @classmethod
    def _uppercase_symbol(cls, value: str) -> str:
        return value.upper()

    @field_validator("feed_venue")
    @classmethod
    def _lowercase_venue(cls, value: str) -> str:
        return value.lower()

    @model_validator(mode="after")
    def _validate_ohlc_and_window(self) -> MarketBarEnvelope:
        ohlc = (self.open, self.high, self.low, self.close)
        present_count = sum(1 for val in ohlc if val is not None)
        if present_count not in (0, 4):
            raise ValueError(
                "OHLC fields must either all be present or all be None for quote/halt-only bars"
            )
        if present_count == 4:
            assert (
                self.open is not None
                and self.high is not None
                and self.low is not None
                and self.close is not None
            )
            if self.low > min(self.open, self.close):
                raise ValueError(
                    f"Bar low ({self.low}) cannot exceed min(open, close) ({min(self.open, self.close)})"
                )
            if self.high < max(self.open, self.close):
                raise ValueError(
                    f"Bar high ({self.high}) cannot be less than max(open, close) ({max(self.open, self.close)})"
                )
        else:
            if self.trade_count != 0 or self.volume != 0 or self.vwap is not None:
                raise ValueError(
                    "Quote/halt-only bars with None OHLC must have trade_count == 0, volume == 0, and vwap is None"
                )
            if self.twap_bid is None and self.twap_ask is None and self.halt_count == 0:
                raise ValueError(
                    "Quote/halt-only bars with None OHLC must record twap_bid, twap_ask, or halt_count > 0"
                )
        if self.ts_close_utc is not None and self.ts_close_utc <= self.ts_utc:
            raise ValueError("ts_close_utc must be strictly greater than ts_utc")
        return self
