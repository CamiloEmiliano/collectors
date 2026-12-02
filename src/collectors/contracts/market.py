"""Canonical market bar & microstructure diode envelope schema (ADR-00003 Stage 3b)."""

from __future__ import annotations

from typing import Literal, Optional, Tuple

from pydantic import Field, field_validator, model_validator

from collectors.contracts.base import (
    DiodeModel,
    FiniteFloat,
    NonEmptyStr,
    PositiveFiniteFloat,
    UtcDatetime,
)


MARKET_BAR_SCHEMA_VERSION: Literal["market_bar.v1"] = "market_bar.v1"
BarInterval = Literal["1m", "1d"]
AdjustmentBasis = Literal["unadjusted", "split_adjusted", "total_return"]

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
    """Versioned canonical diode envelope for 1m/1d market bars (`market_bar.v1`).

    Conventions (ADR-00003):
    - `ts_utc` is the UTC **bar open** timestamp (`[ts_utc, ts_utc + bar_interval)`).
    - `ts_close_utc` optionally records the exact UTC bar or session close cutoff
      (e.g., early-close sessions) and must satisfy `ts_close_utc > ts_utc` when present.
    - Raw exchange quote anomalies (crossed books where `twap_ask < twap_bid` and signed
      `mean_spread_bps`) are preserved faithfully so valid trade/halt bars are never dropped.
    """

    schema_version: Literal["market_bar.v1"] = MARKET_BAR_SCHEMA_VERSION
    symbol: NonEmptyStr
    bar_interval: BarInterval
    ts_utc: UtcDatetime
    ts_close_utc: Optional[UtcDatetime] = None
    open: PositiveFiniteFloat
    high: PositiveFiniteFloat
    low: PositiveFiniteFloat
    close: PositiveFiniteFloat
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
        if self.low > min(self.open, self.close):
            raise ValueError(
                f"Bar low ({self.low}) cannot exceed min(open, close) ({min(self.open, self.close)})"
            )
        if self.high < max(self.open, self.close):
            raise ValueError(
                f"Bar high ({self.high}) cannot be less than max(open, close) ({max(self.open, self.close)})"
            )
        if self.ts_close_utc is not None and self.ts_close_utc <= self.ts_utc:
            raise ValueError("ts_close_utc must be strictly greater than ts_utc")
        return self
