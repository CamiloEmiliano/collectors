"""Stateless financial news live polling runner & historical archive staging CLI (ADR-00005 Stage 5d).

Provides:
- `poll_finnhub_once` / `run_finnhub_polling_loop`: stateless live Finnhub polling loops
  publishing novel `NewsEnvelope` (`news.v1`) records to Kafka with in-memory `source_hash`
  deduplication and zero database or scheduler-framework coupling.
- `stage_news_archive`: end-to-end local archive (FNSPID Parquet/CSV/JSONL or Form 8-K/6-K)
  to atomic chunked NDJSON + SHA-256 `StagingManifest` exporter.
- CLI (`python -m collectors.news.runner poll-finnhub ... | stage-archive ...`).
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime
import json
import logging
from pathlib import Path
import re
from threading import Event
import time
from typing import Callable, Iterator, List, Literal, Mapping, Optional, Sequence, Set, Tuple

from collectors.config import MissingEnvVarError, load_local_env, optional_env
from collectors.contracts.kafka import EnvelopePublisher, KafkaEnvelopePublisher
from collectors.contracts.news import NewsEnvelope
from collectors.news.archives import (
    DEFAULT_ARCHIVE_PROVIDER,
    DEFAULT_FNSPID_PROVIDER,
    DEFAULT_SEC_8K_PROVIDER,
    HttpTextStreamOpener,
    NewsArchiveFilter,
    iter_csv_news_envelopes,
    iter_fnspid_parquet_envelopes,
    iter_http_csv_news_envelopes,
    iter_jsonl_news_envelopes,
    iter_staged_8k_news_envelopes,
)
from collectors.news.emitter import (
    DEFAULT_NEWS_PARQUET_FLUSH_THRESHOLD,
    DEFAULT_NEWS_SHARD_RECORDS,
    emit_news_parquet_drop,
    emit_news_staging_drop,
    publish_news_to_kafka,
)
from collectors.news.finnhub import (
    DEFAULT_LIVE_LOOKBACK_DAYS,
    FinnhubAPIError,
    FinnhubNewsClient,
)

logger = logging.getLogger("collectors.news.runner")

ArchiveFormat = Literal["auto", "parquet", "jsonl", "csv", "sec_8k"]
NewsStagingLayout = Literal["ndjson", "parquet"]
_TICKER_SPLIT_RE = re.compile(r"[\s,;]+")


@dataclass(frozen=True)
class PollRunStats:
    """Summary counters for a single stateless Finnhub live polling cycle."""

    tickers_polled: int
    fetched_count: int
    published_count: int
    skipped_duplicates: int
    failed_tickers: Tuple[str, ...] = ()


def resolve_finnhub_tickers(
    explicit_tickers: Optional[Sequence[str]] = None,
) -> Tuple[str, ...]:
    """Resolve and deduplicate Finnhub tickers from explicit arguments or `FINNHUB_TICKERS`."""
    raw_items: List[str] = []
    if explicit_tickers is not None:
        for entry in explicit_tickers:
            raw_items.extend(_TICKER_SPLIT_RE.split(entry))
    else:
        env_raw = optional_env("FINNHUB_TICKERS")
        if env_raw is None:
            raise MissingEnvVarError(
                "No Finnhub tickers supplied and required environment variable 'FINNHUB_TICKERS' is unset."
            )
        raw_items.extend(_TICKER_SPLIT_RE.split(env_raw))

    cleaned: List[str] = []
    seen: set[str] = set()
    for token in raw_items:
        symbol = token.strip().upper()
        if symbol and symbol not in seen:
            seen.add(symbol)
            cleaned.append(symbol)

    if not cleaned:
        raise ValueError("Resolved ticker list must contain at least one non-empty symbol")
    return tuple(cleaned)


def poll_finnhub_once(
    client: FinnhubNewsClient,
    publisher: EnvelopePublisher,
    tickers: Sequence[str],
    *,
    lookback_days: int = DEFAULT_LIVE_LOOKBACK_DAYS,
    seen_hashes: Optional[Set[str]] = None,
    topic: Optional[str] = None,
    as_of_utc: Optional[datetime] = None,
    continue_on_error: bool = True,
) -> PollRunStats:
    """Execute one stateless Finnhub live polling pass and publish novel envelopes to Kafka."""
    resolved_tickers = resolve_finnhub_tickers(tickers)
    dedupe_set: Set[str] = seen_hashes if seen_hashes is not None else set()

    fetched_count = 0
    skipped_duplicates = 0
    novel_batch: List[NewsEnvelope] = []
    failed_tickers: List[str] = []

    for ticker in resolved_tickers:
        try:
            envelopes = client.fetch_company_news(
                ticker,
                lookback_days=lookback_days,
                as_of_utc=as_of_utc,
            )
        except FinnhubAPIError as exc:
            if not continue_on_error:
                raise
            logger.warning("Finnhub poll failed for %s: %s", ticker, exc)
            failed_tickers.append(ticker)
            continue

        fetched_count += len(envelopes)
        for env in envelopes:
            if env.source_hash in dedupe_set:
                skipped_duplicates += 1
                continue
            dedupe_set.add(env.source_hash)
            novel_batch.append(env)

    published = publish_news_to_kafka(
        novel_batch,
        publisher,
        topic=topic,
        dedupe_in_batch=False,
        flush=True,
    )
    return PollRunStats(
        tickers_polled=len(resolved_tickers),
        fetched_count=fetched_count,
        published_count=len(published),
        skipped_duplicates=skipped_duplicates,
        failed_tickers=tuple(failed_tickers),
    )


def run_finnhub_polling_loop(
    client: FinnhubNewsClient,
    publisher: EnvelopePublisher,
    tickers: Sequence[str],
    *,
    interval_seconds: float = 3600.0,
    lookback_days: int = DEFAULT_LIVE_LOOKBACK_DAYS,
    max_cycles: Optional[int] = None,
    topic: Optional[str] = None,
    sleeper: Callable[[float], None] = time.sleep,
    stop_event: Optional[Event] = None,
    continue_on_error: bool = True,
) -> Tuple[PollRunStats, ...]:
    """Run repeated stateless Finnhub polling cycles with cross-cycle `source_hash` deduplication."""
    if interval_seconds < 0.0:
        raise ValueError(f"interval_seconds must be >= 0, got {interval_seconds}")
    if max_cycles is not None and max_cycles < 1:
        raise ValueError(f"max_cycles must be >= 1 when set, got {max_cycles}")

    resolved_tickers = resolve_finnhub_tickers(tickers)
    seen_hashes: Set[str] = set()
    history: List[PollRunStats] = []
    cycles = 0

    while True:
        if stop_event is not None and stop_event.is_set():
            break
        stats = poll_finnhub_once(
            client,
            publisher,
            resolved_tickers,
            lookback_days=lookback_days,
            seen_hashes=seen_hashes,
            topic=topic,
            continue_on_error=continue_on_error,
        )
        history.append(stats)
        cycles += 1

        if max_cycles is not None and cycles >= max_cycles:
            break
        if stop_event is not None and stop_event.is_set():
            break
        if interval_seconds > 0.0:
            sleeper(interval_seconds)

    return tuple(history)


def load_symbols_file(path: Path | str) -> Tuple[str, ...]:
    """Load deduplicated uppercase ticker symbols from a text file or JSON constituent registry."""
    src = Path(path)
    if not src.is_file():
        raise FileNotFoundError(f"Symbols file not found: {src}")

    raw_text = src.read_text(encoding="utf-8")
    tokens: List[str] = []
    if src.suffix.lower() == ".json":
        parsed = json.loads(raw_text)
        entries: object = parsed
        if isinstance(parsed, Mapping):
            for key in ("constituents", "records", "symbols", "tickers"):
                if isinstance(parsed.get(key), list):
                    entries = parsed[key]
                    break
            else:
                entries = list(parsed.keys())
        if not isinstance(entries, list):
            raise ValueError(f"Unsupported JSON symbols structure in {src.name}")
        for item in entries:
            if isinstance(item, str):
                tokens.append(item)
            elif isinstance(item, Mapping):
                sym = item.get("ticker") or item.get("symbol")
                if isinstance(sym, str):
                    tokens.append(sym)
    else:
        for line in raw_text.splitlines():
            clean_line = line.split("#", 1)[0].strip()
            if clean_line:
                tokens.extend(_TICKER_SPLIT_RE.split(clean_line))

    seen: set[str] = set()
    ordered: List[str] = []
    for tok in tokens:
        cleaned = tok.strip().upper()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            ordered.append(cleaned)
    if not ordered:
        raise ValueError(f"No ticker symbols found in {src.name}")
    return tuple(ordered)


def _is_http_url(raw: Path | str) -> bool:
    return isinstance(raw, str) and raw.strip().startswith(("http://", "https://"))


def _select_archive_iterator(
    input_source: Path | str,
    source_format: ArchiveFormat,
    default_provider: Optional[str],
    archive_filter: Optional[NewsArchiveFilter] = None,
    stream_opener: Optional[HttpTextStreamOpener] = None,
) -> Iterator[NewsEnvelope]:
    if _is_http_url(input_source):
        url = str(input_source).strip()
        if source_format not in ("auto", "csv"):
            raise ValueError(
                f"Remote HTTP streaming supports CSV archives only, got source_format={source_format!r}"
            )
        return iter_http_csv_news_envelopes(
            url,
            default_provider=default_provider or DEFAULT_FNSPID_PROVIDER,
            archive_filter=archive_filter,
            stream_opener=stream_opener,
        )

    input_path = Path(input_source)
    resolved_format: ArchiveFormat = source_format
    if resolved_format == "auto":
        if input_path.is_dir():
            resolved_format = "sec_8k"
        else:
            suffix = input_path.suffix.lower()
            if suffix == ".parquet":
                resolved_format = "parquet"
            elif suffix == ".csv":
                resolved_format = "csv"
            elif suffix == ".jsonl":
                resolved_format = "jsonl"
            elif suffix == ".json":
                resolved_format = "sec_8k"
            else:
                raise ValueError(
                    f"Cannot infer archive format for {input_path.name!r}; pass explicit source_format"
                )

    if resolved_format == "parquet":
        return iter_fnspid_parquet_envelopes(
            input_path,
            default_provider=default_provider or DEFAULT_FNSPID_PROVIDER,
            archive_filter=archive_filter,
        )
    if resolved_format == "csv":
        return iter_csv_news_envelopes(
            input_path,
            default_provider=default_provider or DEFAULT_FNSPID_PROVIDER,
            archive_filter=archive_filter,
        )
    if resolved_format == "jsonl":
        return iter_jsonl_news_envelopes(
            input_path,
            default_provider=default_provider or DEFAULT_ARCHIVE_PROVIDER,
            archive_filter=archive_filter,
        )
    return iter_staged_8k_news_envelopes(
        input_path,
        default_provider=default_provider or DEFAULT_SEC_8K_PROVIDER,
        archive_filter=archive_filter,
    )


def _iter_multi_source_envelopes(
    sources: Sequence[Path | str],
    *,
    source_format: ArchiveFormat,
    default_provider: Optional[str],
    archive_filter: Optional[NewsArchiveFilter],
    stream_opener: Optional[HttpTextStreamOpener],
) -> Iterator[NewsEnvelope]:
    for source in sources:
        yield from _select_archive_iterator(
            source,
            source_format,
            default_provider,
            archive_filter=archive_filter,
            stream_opener=stream_opener,
        )


def stage_news_archive(
    input_path: Path | str | Sequence[Path | str],
    staging_root: Path | str,
    *,
    batch_id: str,
    source_format: ArchiveFormat = "auto",
    layout: NewsStagingLayout = "ndjson",
    max_records_per_shard: int = DEFAULT_NEWS_SHARD_RECORDS,
    flush_threshold: int = DEFAULT_NEWS_PARQUET_FLUSH_THRESHOLD,
    default_provider: Optional[str] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    symbols: Optional[Sequence[str]] = None,
    merge_existing_manifest: bool = True,
    merge_existing_monthly: bool = True,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
    stream_opener: Optional[HttpTextStreamOpener] = None,
) -> Tuple[Path, int]:
    """Normalize one or more historical news archives and emit a SHA-256-verified staging drop."""
    sources: Tuple[Path | str, ...]
    if isinstance(input_path, (Path, str)):
        sources = (input_path,)
    else:
        sources = tuple(input_path)
    if not sources:
        raise ValueError("input_path must specify at least one file path or HTTP CSV URL")

    archive_filter: Optional[NewsArchiveFilter] = None
    if start_date is not None or end_date is not None or symbols is not None:
        expanded_symbols: Optional[List[str]] = None
        if symbols is not None:
            expanded_symbols = []
            for entry in symbols:
                expanded_symbols.extend(_TICKER_SPLIT_RE.split(entry))
        archive_filter = NewsArchiveFilter.build(
            start_date=start_date,
            end_date=end_date,
            symbols=expanded_symbols,
        )

    envelopes = _iter_multi_source_envelopes(
        sources,
        source_format=source_format,
        default_provider=default_provider,
        archive_filter=archive_filter,
        stream_opener=stream_opener,
    )
    if layout == "parquet":
        return emit_news_parquet_drop(
            staging_root,
            envelopes,
            batch_id=batch_id,
            flush_threshold=flush_threshold,
            created_at_utc=created_at_utc,
            manifest_name=manifest_name,
            merge_existing_manifest=merge_existing_manifest,
            merge_existing_monthly=merge_existing_monthly,
        )
    return emit_news_staging_drop(
        staging_root,
        envelopes,
        batch_id=batch_id,
        max_records_per_shard=max_records_per_shard,
        created_at_utc=created_at_utc,
        manifest_name=manifest_name,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m collectors.news.runner",
        description="Stateless public-ingress financial news collector CLI (Finnhub live / historical archives).",
    )
    parser.add_argument(
        "--dotenv",
        type=Path,
        default=None,
        help="Optional path to local untracked .env.ingest file loaded explicitly before execution.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    stage_cmd = sub.add_parser(
        "stage-archive",
        help="Normalize local or remote FNSPID (CSV/Parquet/JSONL) or Form 8-K archives into a SHA-256 staging drop.",
    )
    stage_cmd.add_argument(
        "--input",
        action="append",
        required=True,
        help="Archive file, 8-K directory, or HTTP CSV URL (repeatable for multi-file merges).",
    )
    stage_cmd.add_argument("--staging-root", type=Path, required=True, help="Target diode staging directory.")
    stage_cmd.add_argument("--batch-id", type=str, required=True, help="Unique batch identifier for manifest.")
    stage_cmd.add_argument(
        "--format",
        choices=("auto", "parquet", "jsonl", "csv", "sec_8k"),
        default="auto",
        help="Archive input format (default: auto).",
    )
    stage_cmd.add_argument(
        "--layout",
        choices=("ndjson", "parquet"),
        default="ndjson",
        help="Output staging layout: chunked NDJSON or monthly Hive Zstd Parquet (default: ndjson).",
    )
    stage_cmd.add_argument(
        "--start-date",
        type=date.fromisoformat,
        default=None,
        help="Optional inclusive UTC start date filter (YYYY-MM-DD).",
    )
    stage_cmd.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=None,
        help="Optional inclusive UTC end date filter (YYYY-MM-DD).",
    )
    stage_cmd.add_argument(
        "--symbols",
        type=str,
        default=None,
        help="Optional comma/space-separated ticker allowlist.",
    )
    stage_cmd.add_argument(
        "--symbols-file",
        type=Path,
        default=None,
        help="Optional path to a text or JSON ticker/constituent file.",
    )
    stage_cmd.add_argument(
        "--shard-size",
        type=int,
        default=DEFAULT_NEWS_SHARD_RECORDS,
        help=f"Maximum NewsEnvelope records per NDJSON shard (default: {DEFAULT_NEWS_SHARD_RECORDS}).",
    )
    stage_cmd.add_argument(
        "--flush-threshold",
        type=int,
        default=DEFAULT_NEWS_PARQUET_FLUSH_THRESHOLD,
        help=f"Max buffered records before Parquet flush (default: {DEFAULT_NEWS_PARQUET_FLUSH_THRESHOLD}).",
    )
    stage_cmd.add_argument(
        "--no-merge-manifest",
        action="store_true",
        help="Overwrite manifest.json instead of merging existing Parquet artifacts.",
    )
    stage_cmd.add_argument(
        "--provider",
        type=str,
        default=None,
        help="Optional fallback source_provider label when absent from archive records.",
    )

    poll_cmd = sub.add_parser(
        "poll-finnhub",
        help="Poll Finnhub live company news and publish canonical NewsEnvelopes to Kafka.",
    )
    poll_cmd.add_argument(
        "--tickers",
        type=str,
        default=None,
        help="Comma-separated ticker list (defaults to FINNHUB_TICKERS env var).",
    )
    poll_cmd.add_argument(
        "--lookback-days",
        type=int,
        default=DEFAULT_LIVE_LOOKBACK_DAYS,
        help=f"Live rolling window in days (1..30, default: {DEFAULT_LIVE_LOOKBACK_DAYS}).",
    )
    poll_cmd.add_argument(
        "--interval-seconds",
        type=float,
        default=3600.0,
        help="Seconds between polling cycles (default: 3600).",
    )
    poll_cmd.add_argument(
        "--max-cycles",
        type=int,
        default=1,
        help="Number of polling cycles to run (default: 1; pass 0 for continuous loop).",
    )
    poll_cmd.add_argument(
        "--topic",
        type=str,
        default=None,
        help="Optional Kafka topic override (defaults to KAFKA_NEWS_TOPIC or financial_news_raw).",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.dotenv is not None:
        load_local_env(args.dotenv)

    if args.command == "stage-archive":
        combined_symbols: List[str] = []
        if args.symbols is not None:
            combined_symbols.append(args.symbols)
        if args.symbols_file is not None:
            combined_symbols.extend(load_symbols_file(args.symbols_file))
        manifest_path, total = stage_news_archive(
            args.input,
            args.staging_root,
            batch_id=args.batch_id,
            source_format=args.format,
            layout=args.layout,
            max_records_per_shard=args.shard_size,
            flush_threshold=args.flush_threshold,
            default_provider=args.provider,
            start_date=args.start_date,
            end_date=args.end_date,
            symbols=combined_symbols if combined_symbols else None,
            merge_existing_manifest=not args.no_merge_manifest,
        )
        print(f"Staged {total} news envelopes -> {manifest_path}")
        return 0

    if args.command == "poll-finnhub":
        explicit_tickers = [args.tickers] if args.tickers is not None else None
        tickers = resolve_finnhub_tickers(explicit_tickers)
        max_cycles: Optional[int] = None if args.max_cycles == 0 else args.max_cycles
        client = FinnhubNewsClient()
        publisher = KafkaEnvelopePublisher()
        try:
            history = run_finnhub_polling_loop(
                client,
                publisher,
                tickers,
                interval_seconds=args.interval_seconds,
                lookback_days=args.lookback_days,
                max_cycles=max_cycles,
                topic=args.topic,
            )
        finally:
            publisher.close()
        total_pub = sum(s.published_count for s in history)
        print(f"Completed {len(history)} Finnhub cycle(s); published {total_pub} novel news envelopes.")
        return 0

    parser.error(f"Unknown command: {args.command}")  # pragma: no cover
    return 2  # pragma: no cover


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "ArchiveFormat",
    "NewsStagingLayout",
    "PollRunStats",
    "build_arg_parser",
    "load_symbols_file",
    "main",
    "poll_finnhub_once",
    "resolve_finnhub_tickers",
    "run_finnhub_polling_loop",
    "stage_news_archive",
]
