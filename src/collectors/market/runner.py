"""Stateless market data backfill runner & CLI (ADR-00006 Stage 6d).

Coordinates:
- `ingest_iex_pcap`: decodes local `.pcap.gz`/`.pcap` captures with optional symbol filtering
  and configurable bar resolutions, emits SHA-256-verified Zstd Parquet staging drops,
  updates an atomic JSON backfill ledger, optionally publishes to Kafka, and removes raw
  captures strictly after manifest and Parquet verification succeed.
- `backfill_iex_date`: queries `IexHistCatalogClient` for a dated TOPS 1.6 capture, downloads it
  atomically into a scratch directory, and runs `ingest_iex_pcap`.
- `stage_yfinance_reference`: exports historical daily reference OHLCV staging drops.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime, timezone
import json
import logging
from pathlib import Path
import re
from typing import Dict, List, Mapping, Optional, Sequence, Tuple, cast
from zoneinfo import ZoneInfo

from collectors.config import load_local_env
from collectors.contracts.kafka import EnvelopePublisher
from collectors.contracts.market import (
    BarInterval,
    EquitySplitEnvelope,
    MarketBarEnvelope,
    bar_interval_duration,
)
from collectors.contracts.sec import normalize_cik
from collectors.contracts.staging import ArtifactEntry, verify_staging_manifest
from collectors.market.emitter import (
    emit_equity_splits_staging_drop,
    emit_market_staging_drop,
    publish_equity_splits_to_kafka,
    publish_market_bars_to_kafka,
)
from collectors.market.iex_tops import (
    DEFAULT_IEX_FEED_VENUE,
    IexHistCatalogClient,
    IexTopsDecoder,
    StdlibIexTopsDecoder,
    aggregate_iex_events,
)
from collectors.market.ledger import (
    IngestLedgerEntry,
    load_market_ledger,
    make_ledger_key,
    save_market_ledger,
)
from collectors.market.splits import (
    SplitActionsFetcher,
    extract_sec_8k_splits,
    extract_sec_xbrl_splits,
    fetch_yfinance_splits,
    load_reference_splits,
    reconcile_equity_splits,
)
from collectors.market.yfinance_ref import (
    DEFAULT_YFINANCE_FEED_VENUE,
    DailyOhlcvFetcher,
    fetch_yfinance_daily_bars,
)
from collectors.sec.client import EdgarClient


logger = logging.getLogger("collectors.market.runner")

_TOKEN_SPLIT_RE = re.compile(r"[\s,;]+")
_NY_TZ = ZoneInfo("America/New_York")


@dataclass(frozen=True)
class IexIngestResult:
    """Result summary for an `ingest_iex_pcap` execution."""

    manifest_path: Optional[Path]
    total_bars: int
    skipped_intervals: Tuple[BarInterval, ...]
    raw_deleted: bool


@dataclass(frozen=True)
class ReferenceStageResult:
    """Result summary for a `stage_yfinance_reference` execution."""

    manifest_path: Path
    total_bars: int


@dataclass(frozen=True)
class SplitsStageResult:
    """Result summary for a `stage_equity_splits` execution."""

    manifest_path: Path
    total_splits: int


def load_cik_map_file(path: Path | str) -> Dict[str, str]:
    """Load a `{symbol: cik}` JSON mapping or official SEC `company_tickers.json` payload."""
    target = Path(path)
    if not target.is_file():
        raise FileNotFoundError(f"CIK map file does not exist: {target}")
    parsed = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(parsed, Mapping):
        raise ValueError(f"Expected JSON object in CIK map file {target}")

    mapping: Dict[str, str] = {}
    for raw_k, raw_v in parsed.items():
        if isinstance(raw_v, Mapping):
            tk = str(raw_v.get("ticker") or raw_v.get("symbol") or "").strip().upper()
            cik_raw = raw_v.get("cik_str") if raw_v.get("cik_str") is not None else raw_v.get("cik")
            if tk and cik_raw is not None and str(cik_raw).strip():
                mapping[tk] = normalize_cik(str(cik_raw))
        elif raw_v is not None and str(raw_v).strip():
            tk = str(raw_k).strip().upper()
            if tk:
                mapping[tk] = normalize_cik(str(raw_v))
    return mapping


def _parse_intervals_arg(raw: str) -> Tuple[BarInterval, ...]:
    tokens = [part.strip() for part in _TOKEN_SPLIT_RE.split(raw) if part.strip()]
    if not tokens:
        raise ValueError("intervals must specify at least one BarInterval")
    deduped = tuple(dict.fromkeys(tokens))
    validated: List[BarInterval] = []
    for tok in deduped:
        iv = cast(BarInterval, tok)
        bar_interval_duration(iv)
        validated.append(iv)
    return tuple(validated)


def resolve_symbol_allowlist(
    explicit_symbols: Optional[Sequence[str]] = None,
    symbols_file: Optional[Path | str] = None,
) -> Optional[Tuple[str, ...]]:
    """Resolve and deduplicate uppercase symbols from CLI arguments and/or a symbol file."""
    if explicit_symbols is None and symbols_file is None:
        return None

    raw_tokens: List[str] = []
    if explicit_symbols is not None:
        for entry in explicit_symbols:
            raw_tokens.extend(_TOKEN_SPLIT_RE.split(entry))

    if symbols_file is not None:
        file_path = Path(symbols_file)
        if not file_path.is_file():
            raise FileNotFoundError(f"Symbols file does not exist: {file_path}")
        for line in file_path.read_text(encoding="utf-8").splitlines():
            clean_line = line.split("#", 1)[0].strip()
            if clean_line:
                raw_tokens.extend(_TOKEN_SPLIT_RE.split(clean_line))

    cleaned: List[str] = []
    seen: set[str] = set()
    for token in raw_tokens:
        sym = token.strip().upper()
        if sym and sym not in seen:
            seen.add(sym)
            cleaned.append(sym)

    if not cleaned:
        raise ValueError("Resolved symbol allowlist must contain at least one non-empty ticker")
    return tuple(cleaned)


def ingest_iex_pcap(
    pcap_path: Path | str,
    staging_root: Path | str,
    *,
    batch_id: str,
    trading_date: Optional[date] = None,
    bar_intervals: Sequence[BarInterval] = ("1m",),
    symbols: Optional[Sequence[str]] = None,
    decoder: Optional[IexTopsDecoder] = None,
    ledger_path: Optional[Path | str] = None,
    delete_raw_after_verify: bool = False,
    publisher: Optional[EnvelopePublisher] = None,
    topic: Optional[str] = None,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
    feed_venue: str = DEFAULT_IEX_FEED_VENUE,
) -> IexIngestResult:
    """Decode an IEX TOPS 1.6 capture, stage verified Zstd Parquet, and update the atomic ledger."""
    if not bar_intervals:
        raise ValueError("bar_intervals must contain at least one BarInterval")
    requested_intervals = tuple(dict.fromkeys(bar_intervals))
    for iv in requested_intervals:
        bar_interval_duration(iv)

    venue_clean = feed_venue.strip().lower()
    if not venue_clean:
        raise ValueError("feed_venue must be a non-empty string")

    src_pcap = Path(pcap_path)
    if not src_pcap.is_file():
        raise FileNotFoundError(f"IEX PCAP file does not exist: {src_pcap}")

    ledger = load_market_ledger(ledger_path) if ledger_path is not None else None
    skipped: List[BarInterval] = []
    pending_intervals: List[BarInterval] = []

    if ledger is not None and trading_date is not None:
        for iv in requested_intervals:
            key = make_ledger_key(venue_clean, trading_date, iv)
            if ledger.is_completed(key):
                skipped.append(iv)
            else:
                pending_intervals.append(iv)
    else:
        pending_intervals = list(requested_intervals)

    if not pending_intervals:
        return IexIngestResult(
            manifest_path=None,
            total_bars=0,
            skipped_intervals=tuple(skipped),
            raw_deleted=False,
        )

    allowlist = resolve_symbol_allowlist(symbols) if symbols is not None else None
    symbol_set = frozenset(allowlist) if allowlist is not None else None

    active_decoder: IexTopsDecoder = decoder if decoder is not None else StdlibIexTopsDecoder()
    events = active_decoder.iter_events(src_pcap, symbols=symbol_set)
    bars_by_interval = aggregate_iex_events(
        events,
        bar_intervals=tuple(pending_intervals),
        feed_venue=venue_clean,
    )

    all_bars: List[MarketBarEnvelope] = []
    for iv in pending_intervals:
        all_bars.extend(bars_by_interval.get(iv, ()))

    if not all_bars:
        raise ValueError(f"No IEX TOPS market bars decoded from {src_pcap.name}")

    manifest_path, total_bars = emit_market_staging_drop(
        staging_root,
        all_bars,
        batch_id=batch_id,
        created_at_utc=created_at_utc,
        manifest_name=manifest_name,
    )
    verified = verify_staging_manifest(manifest_path, staging_root=Path(staging_root))

    if publisher is not None:
        publish_market_bars_to_kafka(all_bars, publisher, topic=topic)

    if ledger_path is not None:
        effective_ledger = ledger if ledger is not None else load_market_ledger(ledger_path)
        effective_date = (
            trading_date
            if trading_date is not None
            else all_bars[0].ts_utc.astimezone(_NY_TZ).date()
        )
        now_ts = datetime.now(timezone.utc)
        artifact_by_prefix: Dict[str, ArtifactEntry] = {
            art.relative_path.split("/", 1)[0]: art for art in verified.artifacts
        }
        for iv in pending_intervals:
            iv_bars = bars_by_interval.get(iv, ())
            art = artifact_by_prefix.get(f"bars_{iv}")
            key = make_ledger_key(venue_clean, effective_date, iv)
            effective_ledger = effective_ledger.with_entry(
                IngestLedgerEntry(
                    source_key=key,
                    feed_venue=venue_clean,
                    trading_date=effective_date,
                    bar_interval=iv,
                    status="completed",
                    artifact_relative_path=art.relative_path if art is not None else None,
                    artifact_sha256=art.sha256 if art is not None else None,
                    row_count=len(iv_bars),
                    updated_at_utc=now_ts,
                )
            )
        save_market_ledger(ledger_path, effective_ledger)

    raw_deleted = False
    if delete_raw_after_verify:
        src_pcap.unlink()
        raw_deleted = True

    return IexIngestResult(
        manifest_path=manifest_path,
        total_bars=total_bars,
        skipped_intervals=tuple(skipped),
        raw_deleted=raw_deleted,
    )


def backfill_iex_date(
    trading_date: date,
    staging_root: Path | str,
    scratch_dir: Path | str,
    *,
    batch_id: str,
    bar_intervals: Sequence[BarInterval] = ("1m",),
    symbols: Optional[Sequence[str]] = None,
    catalog_client: Optional[IexHistCatalogClient] = None,
    decoder: Optional[IexTopsDecoder] = None,
    ledger_path: Optional[Path | str] = None,
    delete_raw_after_verify: bool = True,
    publisher: Optional[EnvelopePublisher] = None,
    topic: Optional[str] = None,
    feed_venue: str = DEFAULT_IEX_FEED_VENUE,
) -> IexIngestResult:
    """Download a dated IEX TOPS 1.6 capture and ingest it with verified raw cleanup."""
    if ledger_path is not None:
        ledger = load_market_ledger(ledger_path)
        all_done = all(
            ledger.is_completed(make_ledger_key(feed_venue, trading_date, iv))
            for iv in dict.fromkeys(bar_intervals)
        )
        if all_done:
            return IexIngestResult(
                manifest_path=None,
                total_bars=0,
                skipped_intervals=tuple(dict.fromkeys(bar_intervals)),
                raw_deleted=False,
            )

    client = catalog_client if catalog_client is not None else IexHistCatalogClient()
    entries = client.list_tops_archives(trading_date=trading_date)
    if not entries:
        raise LookupError(f"No IEX TOPS 1.6 HIST archive listed for {trading_date.isoformat()}")

    target_pcap = Path(scratch_dir) / f"iex_tops_1_6_{trading_date.strftime('%Y%m%d')}.pcap.gz"
    client.download_archive(entries[0], target_pcap)
    return ingest_iex_pcap(
        target_pcap,
        staging_root,
        batch_id=batch_id,
        trading_date=trading_date,
        bar_intervals=bar_intervals,
        symbols=symbols,
        decoder=decoder,
        ledger_path=ledger_path,
        delete_raw_after_verify=delete_raw_after_verify,
        publisher=publisher,
        topic=topic,
        feed_venue=feed_venue,
    )


def stage_yfinance_reference(
    staging_root: Path | str,
    *,
    symbols: Sequence[str],
    start_date: date,
    end_date: date,
    batch_id: str,
    auto_adjust: bool = False,
    fetcher: Optional[DailyOhlcvFetcher] = None,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
    feed_venue: str = DEFAULT_YFINANCE_FEED_VENUE,
) -> ReferenceStageResult:
    """Fetch daily reference OHLCV bars and commit a verified Parquet staging drop."""
    bars = fetch_yfinance_daily_bars(
        symbols,
        start_date=start_date,
        end_date=end_date,
        auto_adjust=auto_adjust,
        feed_venue=feed_venue,
        fetcher=fetcher,
    )
    manifest_path, total_bars = emit_market_staging_drop(
        staging_root,
        bars,
        batch_id=batch_id,
        created_at_utc=created_at_utc,
        manifest_name=manifest_name,
    )
    verify_staging_manifest(manifest_path, staging_root=Path(staging_root))
    return ReferenceStageResult(manifest_path=manifest_path, total_bars=total_bars)


def stage_equity_splits(
    staging_root: Path | str,
    *,
    batch_id: str,
    symbols: Optional[Sequence[str]] = None,
    cik_by_symbol: Optional[Mapping[str, str | int]] = None,
    reference_path: Optional[Path | str] = None,
    include_yfinance: bool = True,
    include_sec_xbrl: bool = False,
    include_sec_8k: bool = False,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    split_fetcher: Optional[SplitActionsFetcher] = None,
    edgar_client: Optional[EdgarClient] = None,
    publisher: Optional[EnvelopePublisher] = None,
    topic: Optional[str] = None,
    sec_match_window_days: int = 10,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
    ingested_at_utc: Optional[datetime] = None,
) -> SplitsStageResult:
    """Collect, reconcile, and stage canonical `equity_split.v1` Zstd Parquet artifacts."""
    cleaned_symbols = resolve_symbol_allowlist(symbols) if symbols is not None else ()
    normalized_ciks: Dict[str, str] = {}
    if cik_by_symbol is not None:
        for k, v in cik_by_symbol.items():
            sym_k = k.strip().upper()
            if sym_k and str(v).strip():
                normalized_ciks[sym_k] = normalize_cik(v)

    has_symbol_source = bool(cleaned_symbols) and (
        include_yfinance or include_sec_xbrl or include_sec_8k
    )
    if not has_symbol_source and reference_path is None:
        raise ValueError(
            "stage_equity_splits requires symbols (with at least one enabled provider) "
            "and/or reference_path"
        )

    collected: List[EquitySplitEnvelope] = []
    if include_yfinance and cleaned_symbols:
        collected.extend(
            fetch_yfinance_splits(
                cleaned_symbols,
                start_date=start_date,
                end_date=end_date,
                cik_by_symbol=normalized_ciks,
                ingested_at_utc=ingested_at_utc,
                fetcher=split_fetcher,
            )
        )

    if (include_sec_xbrl or include_sec_8k) and cleaned_symbols:
        active_edgar = edgar_client if edgar_client is not None else EdgarClient()
        for sym in cleaned_symbols:
            sym_cik = normalized_ciks.get(sym)
            if include_sec_xbrl and sym_cik is not None:
                facts_bytes = active_edgar.fetch_companyfacts_json(sym_cik)
                collected.extend(
                    extract_sec_xbrl_splits(
                        facts_bytes,
                        symbol=sym,
                        cik=sym_cik,
                        start_date=start_date,
                        end_date=end_date,
                        ingested_at_utc=ingested_at_utc,
                    )
                )
            if include_sec_8k:
                identifier: str = sym_cik if sym_cik is not None else sym
                filings_8k = active_edgar.fetch_filings(
                    identifier,
                    forms=("8-K",),
                    start_date=start_date,
                    end_date=end_date,
                )
                collected.extend(
                    extract_sec_8k_splits(
                        filings_8k,
                        symbol_override=sym,
                        ingested_at_utc=ingested_at_utc,
                    )
                )

    if reference_path is not None:
        ref_splits = load_reference_splits(reference_path, ingested_at_utc=ingested_at_utc)
        for env in ref_splits:
            if start_date is not None and env.ex_date < start_date:
                continue
            if end_date is not None and env.ex_date > end_date:
                continue
            if env.cik is None and env.symbol in normalized_ciks:
                env = EquitySplitEnvelope(
                    symbol=env.symbol,
                    cik=normalized_ciks[env.symbol],
                    ex_date=env.ex_date,
                    split_numerator=env.split_numerator,
                    split_denominator=env.split_denominator,
                    split_factor=env.split_factor,
                    split_type=env.split_type,
                    declared_date=env.declared_date,
                    accepted_at_utc=env.accepted_at_utc,
                    accession_number=env.accession_number,
                    source_provider=env.source_provider,
                    ingested_at_utc=env.ingested_at_utc,
                )
            collected.append(env)

    reconciled = reconcile_equity_splits(
        collected,
        sec_match_window_days=sec_match_window_days,
        authoritative_symbols=cleaned_symbols if include_yfinance else None,
    )
    if not reconciled:
        raise ValueError("No equity split events found for the requested inputs and date range")

    manifest_path, total_splits = emit_equity_splits_staging_drop(
        staging_root,
        reconciled,
        batch_id=batch_id,
        created_at_utc=created_at_utc,
        manifest_name=manifest_name,
    )
    verify_staging_manifest(manifest_path, staging_root=Path(staging_root))

    if publisher is not None:
        publish_equity_splits_to_kafka(reconciled, publisher, topic=topic)

    return SplitsStageResult(manifest_path=manifest_path, total_splits=total_splits)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m collectors.market.runner",
        description="Stateless public-ingress market data collector CLI (IEX TOPS 1.6 & reference OHLCV).",
    )
    parser.add_argument(
        "--dotenv",
        type=Path,
        default=None,
        help="Optional path to local untracked .env.ingest file loaded explicitly before execution.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    pcap_cmd = sub.add_parser(
        "iex-pcap",
        help="Decode a local IEX TOPS 1.6 PCAP capture into a SHA-256-verified Zstd Parquet staging drop.",
    )
    pcap_cmd.add_argument("--pcap", type=Path, required=True, help="Path to local .pcap or .pcap.gz capture.")
    pcap_cmd.add_argument("--staging-root", type=Path, required=True, help="Target diode staging directory.")
    pcap_cmd.add_argument("--batch-id", type=str, required=True, help="Unique batch identifier for manifest.")
    pcap_cmd.add_argument(
        "--intervals",
        type=str,
        default="1m",
        help="Comma-separated bar intervals (default: 1m).",
    )
    pcap_cmd.add_argument("--symbols", type=str, default=None, help="Comma-separated symbol allowlist.")
    pcap_cmd.add_argument("--symbols-file", type=Path, default=None, help="Path to symbol allowlist file.")
    pcap_cmd.add_argument("--ledger-path", type=Path, default=None, help="Optional JSON backfill ledger path.")
    pcap_cmd.add_argument(
        "--trading-date",
        type=date.fromisoformat,
        default=None,
        help="Optional YYYY-MM-DD trading date for ledger key lookup.",
    )
    pcap_cmd.add_argument(
        "--delete-raw",
        action="store_true",
        help="Delete raw PCAP capture strictly after Parquet & manifest verification succeed.",
    )

    backfill_cmd = sub.add_parser(
        "iex-backfill",
        help="Download a dated IEX TOPS 1.6 HIST PCAP capture and ingest it with verified raw cleanup.",
    )
    backfill_cmd.add_argument("--date", type=date.fromisoformat, required=True, help="Trading date (YYYY-MM-DD).")
    backfill_cmd.add_argument("--staging-root", type=Path, required=True, help="Target diode staging directory.")
    backfill_cmd.add_argument("--scratch-dir", type=Path, required=True, help="Transient PCAP download directory.")
    backfill_cmd.add_argument("--batch-id", type=str, required=True, help="Unique batch identifier for manifest.")
    backfill_cmd.add_argument("--intervals", type=str, default="1m", help="Comma-separated bar intervals.")
    backfill_cmd.add_argument("--symbols", type=str, default=None, help="Comma-separated symbol allowlist.")
    backfill_cmd.add_argument("--symbols-file", type=Path, default=None, help="Path to symbol allowlist file.")
    backfill_cmd.add_argument("--ledger-path", type=Path, default=None, help="Optional JSON backfill ledger path.")
    backfill_cmd.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain transient .pcap.gz after verification instead of deleting it.",
    )

    yf_cmd = sub.add_parser(
        "yfinance-ref",
        help="Stage daily reference OHLCV bars into a SHA-256-verified Zstd Parquet drop.",
    )
    yf_cmd.add_argument("--symbols", type=str, default=None, help="Comma-separated ticker list.")
    yf_cmd.add_argument("--symbols-file", type=Path, default=None, help="Path to ticker list file.")
    yf_cmd.add_argument("--start-date", type=date.fromisoformat, required=True, help="Start date (YYYY-MM-DD).")
    yf_cmd.add_argument("--end-date", type=date.fromisoformat, required=True, help="End date (YYYY-MM-DD).")
    yf_cmd.add_argument("--staging-root", type=Path, required=True, help="Target diode staging directory.")
    yf_cmd.add_argument("--batch-id", type=str, required=True, help="Unique batch identifier for manifest.")
    yf_cmd.add_argument(
        "--auto-adjust",
        action="store_true",
        help="Request total-return adjusted prices instead of unadjusted baseline prices.",
    )

    splits_cmd = sub.add_parser(
        "splits",
        help="Collect and reconcile equity split & reverse-split corporate actions into Zstd Parquet.",
    )
    splits_cmd.add_argument("--symbols", type=str, default=None, help="Comma-separated ticker list.")
    splits_cmd.add_argument("--symbols-file", type=Path, default=None, help="Path to ticker list file.")
    splits_cmd.add_argument(
        "--cik-map-file",
        type=Path,
        default=None,
        help="Optional JSON {symbol: cik} map or SEC company_tickers.json path.",
    )
    splits_cmd.add_argument(
        "--reference-path",
        type=Path,
        default=None,
        help="Optional archival JSON or NDJSON split table path.",
    )
    splits_cmd.add_argument(
        "--no-yfinance",
        action="store_true",
        help="Skip yfinance split series fetching.",
    )
    splits_cmd.add_argument(
        "--include-sec-xbrl",
        action="store_true",
        help="Enrich with SEC EDGAR XBRL companyfacts split ratios (requires CIKs).",
    )
    splits_cmd.add_argument(
        "--include-sec-8k",
        action="store_true",
        help="Enrich with SEC EDGAR Form 8-K split declarations.",
    )
    splits_cmd.add_argument(
        "--start-date",
        type=date.fromisoformat,
        default=None,
        help="Optional start date (YYYY-MM-DD).",
    )
    splits_cmd.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=None,
        help="Optional end date (YYYY-MM-DD).",
    )
    splits_cmd.add_argument("--staging-root", type=Path, required=True, help="Target diode staging directory.")
    splits_cmd.add_argument("--batch-id", type=str, required=True, help="Unique batch identifier for manifest.")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.dotenv is not None:
        load_local_env(args.dotenv)

    if args.command == "iex-pcap":
        intervals = _parse_intervals_arg(args.intervals)
        explicit = [args.symbols] if args.symbols is not None else None
        allowlist = resolve_symbol_allowlist(explicit, args.symbols_file)
        res = ingest_iex_pcap(
            args.pcap,
            args.staging_root,
            batch_id=args.batch_id,
            trading_date=args.trading_date,
            bar_intervals=intervals,
            symbols=allowlist,
            ledger_path=args.ledger_path,
            delete_raw_after_verify=args.delete_raw,
        )
        print(f"Staged {res.total_bars} IEX market bars -> {res.manifest_path}")
        return 0

    if args.command == "iex-backfill":
        intervals = _parse_intervals_arg(args.intervals)
        explicit = [args.symbols] if args.symbols is not None else None
        allowlist = resolve_symbol_allowlist(explicit, args.symbols_file)
        res = backfill_iex_date(
            args.date,
            args.staging_root,
            args.scratch_dir,
            batch_id=args.batch_id,
            bar_intervals=intervals,
            symbols=allowlist,
            ledger_path=args.ledger_path,
            delete_raw_after_verify=not args.keep_raw,
        )
        print(f"Backfilled {res.total_bars} IEX market bars -> {res.manifest_path}")
        return 0

    if args.command == "yfinance-ref":
        explicit = [args.symbols] if args.symbols is not None else None
        allowlist = resolve_symbol_allowlist(explicit, args.symbols_file)
        if not allowlist:
            parser.error("yfinance-ref requires --symbols and/or --symbols-file")
        ref_res = stage_yfinance_reference(
            args.staging_root,
            symbols=allowlist,
            start_date=args.start_date,
            end_date=args.end_date,
            batch_id=args.batch_id,
            auto_adjust=args.auto_adjust,
        )
        print(f"Staged {ref_res.total_bars} daily reference bars -> {ref_res.manifest_path}")
        return 0

    if args.command == "splits":
        explicit = [args.symbols] if args.symbols is not None else None
        allowlist = (
            resolve_symbol_allowlist(explicit, args.symbols_file)
            if (explicit is not None or args.symbols_file is not None)
            else None
        )
        cik_map = load_cik_map_file(args.cik_map_file) if args.cik_map_file is not None else None
        splits_res = stage_equity_splits(
            args.staging_root,
            batch_id=args.batch_id,
            symbols=allowlist,
            cik_by_symbol=cik_map,
            reference_path=args.reference_path,
            include_yfinance=not args.no_yfinance,
            include_sec_xbrl=args.include_sec_xbrl,
            include_sec_8k=args.include_sec_8k,
            start_date=args.start_date,
            end_date=args.end_date,
        )
        print(f"Staged {splits_res.total_splits} equity split records -> {splits_res.manifest_path}")
        return 0

    parser.error(f"Unknown command: {args.command}")  # pragma: no cover
    return 2  # pragma: no cover


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "IexIngestResult",
    "ReferenceStageResult",
    "SplitsStageResult",
    "backfill_iex_date",
    "build_arg_parser",
    "ingest_iex_pcap",
    "load_cik_map_file",
    "main",
    "resolve_symbol_allowlist",
    "stage_equity_splits",
    "stage_yfinance_reference",
]
