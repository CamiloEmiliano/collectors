"""Canonical market bar & microstructure diode envelope schema (ADR-00003 Stage 3b)."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from fractions import Fraction
import math
from typing import Literal, Mapping, Optional, Tuple

from pydantic import Field, field_validator, model_validator

from collectors.contracts.base import (
    DiodeModel,
    FiniteFloat,
    NonEmptyStr,
    PositiveFiniteFloat,
    UtcDatetime,
)
from collectors.contracts.sec import normalize_cik, validate_accession_number


MARKET_BAR_SCHEMA_VERSION: Literal["market_bar.v1"] = "market_bar.v1"
EQUITY_SPLIT_SCHEMA_VERSION: Literal["equity_split.v1"] = "equity_split.v1"
BarInterval = Literal["1s", "5s", "10s", "30s", "1m", "5m", "15m", "30m", "1h", "1d"]
AdjustmentBasis = Literal["unadjusted", "split_adjusted", "total_return"]
SplitType = Literal["FORWARD_SPLIT", "REVERSE_SPLIT"]
SplitSourceProvider = Literal[
    "massive_splits",
    "yfinance_actions",
    "sec_edgar_xbrl",
    "sec_edgar_8k",
    "reference_table",
]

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


EQUITY_SPLIT_PARQUET_COLUMNS: Tuple[Tuple[str, str], ...] = (
    ("schema_version", "string"),
    ("symbol", "string"),
    ("cik", "string"),
    ("ex_date", "string"),
    ("split_numerator", "int64"),
    ("split_denominator", "int64"),
    ("split_factor", "float64"),
    ("split_type", "string"),
    ("declared_date", "string"),
    ("accepted_at_utc", "timestamp[ns, tz=UTC]"),
    ("accession_number", "string"),
    ("source_provider", "string"),
    ("ingested_at_utc", "timestamp[ns, tz=UTC]"),
)


def ratio_to_split_fraction(
    ratio: float,
    *,
    max_denominator: int = 10_000,
    rel_tol: float = 1e-5,
) -> Tuple[int, int]:
    """Convert a positive split multiplier into reduced `(split_numerator, split_denominator)` integers."""
    if isinstance(ratio, bool) or not isinstance(ratio, (int, float)):
        raise ValueError(f"Split ratio must be a finite positive number, got {ratio!r}")
    val = float(ratio)
    if not math.isfinite(val) or val <= 0.0:
        raise ValueError(f"Split ratio must be positive and finite, got {ratio!r}")
    if max_denominator < 1:
        raise ValueError(f"max_denominator must be >= 1, got {max_denominator}")
    if rel_tol <= 0.0 or not math.isfinite(rel_tol):
        raise ValueError(f"rel_tol must be positive and finite, got {rel_tol}")

    frac = Fraction(val).limit_denominator(max_denominator)
    num = frac.numerator
    den = frac.denominator
    if num <= 0 or den <= 0:
        raise ValueError(f"Invalid rational split approximation {num}:{den} for ratio {ratio!r}")
    if num == den:
        raise ValueError(f"Unity 1:1 split ratio is a no-op and not permitted: {ratio!r}")

    approx = num / den
    if abs(val - approx) / val > rel_tol:
        raise ValueError(
            f"Split ratio {ratio!r} cannot be approximated within rel_tol={rel_tol} "
            f"using max_denominator={max_denominator} (got {num}:{den})"
        )
    return num, den


class EquitySplitEnvelope(DiodeModel):
    """Versioned canonical diode envelope for forward and reverse equity splits (`equity_split.v1`)."""

    schema_version: Literal["equity_split.v1"] = EQUITY_SPLIT_SCHEMA_VERSION
    symbol: NonEmptyStr
    cik: Optional[str] = None
    ex_date: date
    split_numerator: int = Field(gt=0)
    split_denominator: int = Field(gt=0)
    split_factor: PositiveFiniteFloat
    split_type: SplitType
    declared_date: Optional[date] = None
    accepted_at_utc: Optional[UtcDatetime] = None
    accession_number: Optional[str] = None
    source_provider: SplitSourceProvider
    ingested_at_utc: UtcDatetime

    @field_validator("symbol")
    @classmethod
    def _uppercase_split_symbol(cls, value: str) -> str:
        return value.strip().upper()

    @field_validator("cik", mode="before")
    @classmethod
    def _normalize_optional_cik(cls, value: object) -> Optional[str]:
        if value is None:
            return None
        if isinstance(value, int) and not isinstance(value, bool):
            return normalize_cik(value)
        if isinstance(value, str):
            cleaned = value.strip()
            if not cleaned:
                return None
            return normalize_cik(cleaned)
        raise ValueError(f"Invalid SEC CIK value: {value!r}")

    @field_validator("accession_number", mode="before")
    @classmethod
    def _validate_optional_accession(cls, value: object) -> Optional[str]:
        if value is None:
            return None
        if isinstance(value, str):
            cleaned = value.strip()
            if not cleaned:
                return None
            return validate_accession_number(cleaned)
        raise ValueError(f"Invalid SEC accession_number: {value!r}")

    @model_validator(mode="after")
    def _validate_rational_split_invariants(self) -> EquitySplitEnvelope:
        if self.split_numerator == self.split_denominator:
            raise ValueError(
                f"split_numerator ({self.split_numerator}) cannot equal split_denominator "
                f"({self.split_denominator}); 1:1 no-op splits are rejected"
            )
        if math.gcd(self.split_numerator, self.split_denominator) != 1:
            raise ValueError(
                f"split_numerator ({self.split_numerator}) and split_denominator "
                f"({self.split_denominator}) must be reduced coprime integers"
            )
        expected_factor = self.split_numerator / self.split_denominator
        if abs(self.split_factor - expected_factor) > 1e-9:
            raise ValueError(
                f"split_factor ({self.split_factor}) does not match "
                f"split_numerator / split_denominator ({expected_factor})"
            )
        expected_type: SplitType = (
            "FORWARD_SPLIT" if self.split_numerator > self.split_denominator else "REVERSE_SPLIT"
        )
        if self.split_type != expected_type:
            raise ValueError(
                f"split_type {self.split_type!r} contradicts ratio "
                f"{self.split_numerator}:{self.split_denominator} (expected {expected_type!r})"
            )
        return self

    @classmethod
    def from_fraction(
        cls,
        *,
        symbol: str,
        ex_date: date,
        split_numerator: int,
        split_denominator: int,
        source_provider: SplitSourceProvider,
        ingested_at_utc: datetime,
        cik: Optional[str | int] = None,
        declared_date: Optional[date] = None,
        accepted_at_utc: Optional[datetime] = None,
        accession_number: Optional[str] = None,
    ) -> EquitySplitEnvelope:
        """Construct a canonical reduced `EquitySplitEnvelope` from integer `(N, D)` counts."""
        if (
            isinstance(split_numerator, bool)
            or isinstance(split_denominator, bool)
            or split_numerator <= 0
            or split_denominator <= 0
        ):
            raise ValueError(
                f"Split counts must be positive integers, got {split_numerator}:{split_denominator}"
            )
        divisor = math.gcd(split_numerator, split_denominator)
        num = split_numerator // divisor
        den = split_denominator // divisor
        if num == den:
            raise ValueError("Unity 1:1 split counts are a no-op and not permitted")
        factor = num / den
        stype: SplitType = "FORWARD_SPLIT" if num > den else "REVERSE_SPLIT"
        norm_cik = normalize_cik(cik) if cik is not None and str(cik).strip() else None
        return cls(
            symbol=symbol,
            cik=norm_cik,
            ex_date=ex_date,
            split_numerator=num,
            split_denominator=den,
            split_factor=factor,
            split_type=stype,
            declared_date=declared_date,
            accepted_at_utc=accepted_at_utc,
            accession_number=accession_number,
            source_provider=source_provider,
            ingested_at_utc=ingested_at_utc,
        )

    @classmethod
    def from_ratio(
        cls,
        *,
        symbol: str,
        ex_date: date,
        ratio: float,
        source_provider: SplitSourceProvider,
        ingested_at_utc: datetime,
        cik: Optional[str | int] = None,
        declared_date: Optional[date] = None,
        accepted_at_utc: Optional[datetime] = None,
        accession_number: Optional[str] = None,
        max_denominator: int = 10_000,
    ) -> EquitySplitEnvelope:
        """Construct a canonical `EquitySplitEnvelope` from a floating-point split multiplier."""
        num, den = ratio_to_split_fraction(ratio, max_denominator=max_denominator)
        return cls.from_fraction(
            symbol=symbol,
            ex_date=ex_date,
            split_numerator=num,
            split_denominator=den,
            source_provider=source_provider,
            ingested_at_utc=ingested_at_utc,
            cik=cik,
            declared_date=declared_date,
            accepted_at_utc=accepted_at_utc,
            accession_number=accession_number,
        )
