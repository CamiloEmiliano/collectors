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
from datetime import datetime
import logging
from pathlib import Path
import re
from threading import Event
import time
from typing import Callable, Iterator, List, Literal, Optional, Sequence, Set, Tuple

from collectors.config import MissingEnvVarError, load_local_env, optional_env
from collectors.contracts.kafka import EnvelopePublisher, KafkaEnvelopePublisher
from collectors.contracts.news import NewsEnvelope
from collectors.news.archives import (
    DEFAULT_ARCHIVE_PROVIDER,
    DEFAULT_FNSPID_PROVIDER,
    DEFAULT_SEC_8K_PROVIDER,
    iter_csv_news_envelopes,
    iter_fnspid_parquet_envelopes,
    iter_jsonl_news_envelopes,
    iter_staged_8k_news_envelopes,
)
from collectors.news.emitter import (
    DEFAULT_NEWS_SHARD_RECORDS,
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


def _select_archive_iterator(
    input_path: Path,
    source_format: ArchiveFormat,
    default_provider: Optional[str],
) -> Iterator[NewsEnvelope]:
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
        )
    if resolved_format == "csv":
        return iter_csv_news_envelopes(
            input_path,
            default_provider=default_provider or DEFAULT_FNSPID_PROVIDER,
        )
    if resolved_format == "jsonl":
        return iter_jsonl_news_envelopes(
            input_path,
            default_provider=default_provider or DEFAULT_ARCHIVE_PROVIDER,
        )
    return iter_staged_8k_news_envelopes(
        input_path,
        default_provider=default_provider or DEFAULT_SEC_8K_PROVIDER,
    )


def stage_news_archive(
    input_path: Path | str,
    staging_root: Path | str,
    *,
    batch_id: str,
    source_format: ArchiveFormat = "auto",
    max_records_per_shard: int = DEFAULT_NEWS_SHARD_RECORDS,
    default_provider: Optional[str] = None,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
) -> Tuple[Path, int]:
    """Normalize a local historical news archive and emit a SHA-256-verified staging drop."""
    src = Path(input_path)
    envelopes = _select_archive_iterator(src, source_format, default_provider)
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
        help="Normalize a local FNSPID (Parquet/CSV/JSONL) or Form 8-K archive into a SHA-256 staging drop.",
    )
    stage_cmd.add_argument("--input", type=Path, required=True, help="Archive file or 8-K directory path.")
    stage_cmd.add_argument("--staging-root", type=Path, required=True, help="Target diode staging directory.")
    stage_cmd.add_argument("--batch-id", type=str, required=True, help="Unique batch identifier for manifest.")
    stage_cmd.add_argument(
        "--format",
        choices=("auto", "parquet", "jsonl", "csv", "sec_8k"),
        default="auto",
        help="Archive input format (default: auto).",
    )
    stage_cmd.add_argument(
        "--shard-size",
        type=int,
        default=DEFAULT_NEWS_SHARD_RECORDS,
        help=f"Maximum NewsEnvelope records per NDJSON shard (default: {DEFAULT_NEWS_SHARD_RECORDS}).",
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
        manifest_path, total = stage_news_archive(
            args.input,
            args.staging_root,
            batch_id=args.batch_id,
            source_format=args.format,
            max_records_per_shard=args.shard_size,
            default_provider=args.provider,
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
    "PollRunStats",
    "build_arg_parser",
    "main",
    "poll_finnhub_once",
    "resolve_finnhub_tickers",
    "run_finnhub_polling_loop",
    "stage_news_archive",
]
