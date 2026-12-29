"""Massive Consolidated U.S. SIP Level I flat-file parser & S3 client (ADR-00010 Stage 10c).

Consumes strictly unadjusted Consolidated U.S. SIP historical archives (`minute_aggs_v1` and
`day_aggs_v1`) from local pre-synced folders or Massive's S3-compatible flat-file endpoint,
emitting canonical 19-column `market_bar.v1` envelopes (`feed_venue="sip"`,
`adjustment_basis="unadjusted"`).
"""

from __future__ import annotations

import csv
from datetime import date, datetime, timezone
import gzip
import logging
import math
import os
from pathlib import Path
import tempfile
from typing import (
    AbstractSet,
    Dict,
    FrozenSet,
    Literal,
    Mapping,
    Optional,
    Protocol,
    TextIO,
    Tuple,
)

from collectors.config import optional_env, require_env
from collectors.contracts.base import ensure_utc_datetime
from collectors.contracts.market import BarInterval, MarketBarEnvelope, bar_interval_duration
from collectors.contracts.venues import (
    VenueCatalog,
    load_venue_catalog,
    resolve_trade_date,
    session_bounds_utc,
)


logger = logging.getLogger("collectors.market.massive")

DEFAULT_MASSIVE_FEED_VENUE: str = "sip"
MASSIVE_S3_ENDPOINT: str = "https://files.massive.com"
MASSIVE_S3_BUCKET: str = "flatfiles"

MassiveFlatFileDataset = Literal["minute_aggs_v1", "day_aggs_v1"]

MASSIVE_DATASET_PREFIXES: Mapping[MassiveFlatFileDataset, str] = {
    "minute_aggs_v1": "us_stocks_sip/minute_aggs_v1",
    "day_aggs_v1": "us_stocks_sip/day_aggs_v1",
}

MASSIVE_DATASET_INTERVAL: Mapping[MassiveFlatFileDataset, BarInterval] = {
    "minute_aggs_v1": "1m",
    "day_aggs_v1": "1d",
}

_REQUIRED_FLATFILE_COLUMNS: FrozenSet[str] = frozenset(
    {"ticker", "volume", "open", "close", "high", "low", "window_start"}
)


class FlatFileDownloader(Protocol):
    """Injectable S3 flat-file download transport `(bucket, key, dest_path) -> None`."""

    def __call__(self, bucket: str, key: str, dest_path: Path, /) -> None: ...


def build_massive_flatfile_key(
    dataset: MassiveFlatFileDataset,
    trading_date: date,
) -> str:
    """Return canonical S3 object key for a dated Massive consolidated SIP flat file."""
    prefix = MASSIVE_DATASET_PREFIXES.get(dataset)
    if prefix is None:
        raise ValueError(f"Unsupported Massive flat-file dataset: {dataset!r}")
    return f"{prefix}/{trading_date.year:04d}/{trading_date.month:02d}/{trading_date.isoformat()}.csv.gz"


def _normalize_symbol_allowlist(symbols: Optional[AbstractSet[str]]) -> Optional[FrozenSet[str]]:
    if symbols is None:
        return None
    return frozenset(sym.strip().upper() for sym in symbols if sym.strip())


def _open_csv_stream(path: Path) -> TextIO:
    with path.open("rb") as probe:
        magic = probe.read(2)
    if magic == b"\x1f\x8b":
        return gzip.open(path, "rt", encoding="utf-8", newline="")
    return path.open("r", encoding="utf-8", newline="")


def _parse_window_start_utc(raw_value: object) -> Optional[datetime]:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    text = str(raw_value).strip()
    if not text:
        return None

    # Integer epoch (ns, ms, or s)
    if text.isdigit() or (text.startswith("-") and text[1:].isdigit()):
        epoch_int = int(text)
        if epoch_int < 0:
            return None
        if epoch_int >= 1_000_000_000_000_000:
            sec, rem_ns = divmod(epoch_int, 1_000_000_000)
            return datetime.fromtimestamp(sec, tz=timezone.utc).replace(
                microsecond=rem_ns // 1_000
            )
        if epoch_int >= 1_000_000_000_000:
            sec, rem_ms = divmod(epoch_int, 1_000)
            return datetime.fromtimestamp(sec, tz=timezone.utc).replace(
                microsecond=rem_ms * 1_000
            )
        if epoch_int >= 1_000_000_000:
            return datetime.fromtimestamp(epoch_int, tz=timezone.utc)
        return None

    iso_candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        parsed = datetime.fromisoformat(iso_candidate)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _parse_finite_positive_float(raw_value: object) -> Optional[float]:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    text = str(raw_value).strip()
    if not text:
        return None
    try:
        val = float(text)
    except ValueError:
        return None
    if not math.isfinite(val) or val <= 0.0:
        return None
    return val


def _parse_non_negative_int(raw_value: object) -> Optional[int]:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    text = str(raw_value).strip()
    if not text:
        return None
    try:
        val = float(text)
    except ValueError:
        return None
    if not math.isfinite(val) or val < 0.0 or not val.is_integer():
        return None
    return int(val)


def parse_massive_flatfile_bars(
    path: Path | str,
    *,
    bar_interval: BarInterval = "1m",
    symbols: Optional[AbstractSet[str]] = None,
    feed_venue: str = DEFAULT_MASSIVE_FEED_VENUE,
    ingested_at_utc: Optional[datetime] = None,
    catalog: Optional[VenueCatalog] = None,
) -> Tuple[MarketBarEnvelope, ...]:
    """Stream and normalize a Massive `.csv.gz`/`.csv` flat file into `market_bar.v1` envelopes."""
    src_path = Path(path)
    if not src_path.is_file():
        raise FileNotFoundError(f"Massive flat file does not exist: {src_path}")

    interval_duration = bar_interval_duration(bar_interval)
    venue_clean = feed_venue.strip().lower()
    if not venue_clean:
        raise ValueError("feed_venue must be a non-empty string")

    allowlist = _normalize_symbol_allowlist(symbols)
    if allowlist is not None and not allowlist:
        return ()

    ingest_ts = (
        ensure_utc_datetime(ingested_at_utc)
        if ingested_at_utc is not None
        else datetime.now(timezone.utc)
    )
    resolved_catalog = catalog if catalog is not None else load_venue_catalog()

    deduped: Dict[Tuple[str, datetime], MarketBarEnvelope] = {}
    with _open_csv_stream(src_path) as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise ValueError(f"Massive flat file {src_path.name} is missing a CSV header row")
        header_set = {col.strip() for col in reader.fieldnames if col}
        missing_cols = sorted(_REQUIRED_FLATFILE_COLUMNS - header_set)
        if missing_cols:
            raise ValueError(
                f"Massive flat file {src_path.name} is missing required columns: {missing_cols}"
            )
        has_transactions = "transactions" in header_set

        for line_no, row in enumerate(reader, start=2):
            raw_ticker = row.get("ticker")
            if raw_ticker is None:
                continue
            symbol = raw_ticker.strip().upper()
            if not symbol or (allowlist is not None and symbol not in allowlist):
                continue

            ts_open_raw = _parse_window_start_utc(row.get("window_start"))
            open_px = _parse_finite_positive_float(row.get("open"))
            high_px = _parse_finite_positive_float(row.get("high"))
            low_px = _parse_finite_positive_float(row.get("low"))
            close_px = _parse_finite_positive_float(row.get("close"))
            volume = _parse_non_negative_int(row.get("volume"))

            if (
                ts_open_raw is None
                or open_px is None
                or high_px is None
                or low_px is None
                or close_px is None
                or volume is None
            ):
                logger.debug(
                    "Skipping malformed Massive flat-file row %s:%d for %s",
                    src_path.name,
                    line_no,
                    symbol,
                )
                continue

            if low_px > min(open_px, close_px) or high_px < max(open_px, close_px):
                logger.debug(
                    "Skipping inconsistent OHLC row %s:%d for %s",
                    src_path.name,
                    line_no,
                    symbol,
                )
                continue

            trade_count = 0
            if has_transactions:
                raw_tx = row.get("transactions")
                if raw_tx is not None and str(raw_tx).strip():
                    parsed_tx = _parse_non_negative_int(raw_tx)
                    if parsed_tx is None:
                        logger.debug(
                            "Skipping malformed transactions count %s:%d for %s",
                            src_path.name,
                            line_no,
                            symbol,
                        )
                        continue
                    trade_count = parsed_tx

            if bar_interval == "1d":
                td = resolve_trade_date("us_consolidated", ts_open_raw, catalog=resolved_catalog)
                ts_utc, ts_close_utc = session_bounds_utc(
                    "us_consolidated",
                    td,
                    session_name="core",
                    catalog=resolved_catalog,
                )
            else:
                ts_utc = ts_open_raw
                ts_close_utc = ts_open_raw + interval_duration

            env = MarketBarEnvelope(
                symbol=symbol,
                bar_interval=bar_interval,
                ts_utc=ts_utc,
                ts_close_utc=ts_close_utc,
                open=open_px,
                high=high_px,
                low=low_px,
                close=close_px,
                volume=volume,
                trade_count=trade_count,
                feed_venue=venue_clean,
                adjustment_basis="unadjusted",
                ingested_at_utc=ingest_ts,
            )
            deduped[(env.symbol, env.ts_utc)] = env

    ordered = sorted(deduped.values(), key=lambda b: (b.symbol, b.ts_utc))
    return tuple(ordered)


class MassiveS3FlatFileClient:
    """S3-compatible flat-file downloader for Massive Consolidated U.S. SIP archives."""

    def __init__(
        self,
        *,
        endpoint_url: Optional[str] = None,
        bucket: str = MASSIVE_S3_BUCKET,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        downloader: Optional[FlatFileDownloader] = None,
    ) -> None:
        if endpoint_url is not None and endpoint_url.strip():
            resolved_endpoint = endpoint_url.strip()
        else:
            env_ep = optional_env("MASSIVE_S3_ENDPOINT")
            if env_ep is not None:
                resolved_endpoint = env_ep
            else:
                resolved_endpoint = MASSIVE_S3_ENDPOINT

        cleaned_bucket = bucket.strip()
        if not cleaned_bucket:
            raise ValueError("bucket must be a non-empty string")

        self._endpoint_url = resolved_endpoint
        self._bucket = cleaned_bucket
        self._access_key = access_key.strip() if access_key is not None and access_key.strip() else None
        self._secret_key = secret_key.strip() if secret_key is not None and secret_key.strip() else None
        self._downloader = downloader
        self._s3_client: object = None

    @property
    def endpoint_url(self) -> str:
        return self._endpoint_url

    @property
    def bucket(self) -> str:
        return self._bucket

    def _default_download(self, bucket: str, key: str, dest_path: Path, /) -> None:
        try:
            import boto3
            from botocore.config import Config
        except ImportError as exc:
            raise RuntimeError(
                "boto3 is required for MassiveS3FlatFileClient S3 downloads; "
                'install it with `pip install "collectors[massive]"`'
            ) from exc

        if self._s3_client is None:
            resolved_access = (
                self._access_key
                if self._access_key is not None
                else require_env("MASSIVE_ACCESS_KEY")
            )
            resolved_secret = (
                self._secret_key
                if self._secret_key is not None
                else require_env("MASSIVE_SECRET_KEY")
            )
            self._s3_client = boto3.client(
                "s3",
                endpoint_url=self._endpoint_url,
                aws_access_key_id=resolved_access,
                aws_secret_access_key=resolved_secret,
                config=Config(signature_version="s3v4"),
            )

        client = self._s3_client
        with dest_path.open("wb") as handle:
            client.download_fileobj(bucket, key, handle)  # type: ignore[attr-defined]
            handle.flush()
            os.fsync(handle.fileno())

    def download_flatfile(
        self,
        dataset: MassiveFlatFileDataset,
        trading_date: date,
        dest_path: Path | str,
    ) -> Path:
        """Download a dated Massive `.csv.gz` archive atomically to `dest_path`."""
        key = build_massive_flatfile_key(dataset, trading_date)
        dest = Path(dest_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        active_downloader = self._downloader if self._downloader is not None else self._default_download

        tmp_path: Optional[Path] = None
        try:
            with tempfile.NamedTemporaryFile(
                dir=dest.parent,
                prefix=f".tmp-{dest.name}-",
                delete=False,
            ) as handle:
                tmp_path = Path(handle.name)
            active_downloader(self._bucket, key, tmp_path)
            os.replace(tmp_path, dest)
            tmp_path = None
        finally:
            if tmp_path is not None and tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
        return dest


__all__ = [
    "DEFAULT_MASSIVE_FEED_VENUE",
    "FlatFileDownloader",
    "MASSIVE_DATASET_INTERVAL",
    "MASSIVE_DATASET_PREFIXES",
    "MASSIVE_S3_BUCKET",
    "MASSIVE_S3_ENDPOINT",
    "MassiveFlatFileDataset",
    "MassiveS3FlatFileClient",
    "build_massive_flatfile_key",
    "parse_massive_flatfile_bars",
]
