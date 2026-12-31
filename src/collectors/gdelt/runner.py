"""Resumable GDELT 2.0 Events staging runner & CLI (ADR-00011 Stage 11g)."""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timezone
import logging
from pathlib import Path
import re
from typing import Dict, List, Optional, Sequence, Tuple
import zipfile

from collectors.config import load_local_env
from collectors.contracts.gdelt import GdeltEventEnvelope
from collectors.gdelt.emitter import (
    DEFAULT_GDELT_PARQUET_FLUSH_THRESHOLD,
    emit_gdelt_events_parquet_drop,
)
from collectors.gdelt.events import (
    GdeltChecksumError,
    GdeltEventFilter,
    GdeltHttpClient,
    GdeltHttpError,
    GdeltMasterFileEntry,
    parse_gdelt_events_zip,
    parse_masterfilelist,
)
from collectors.gdelt.ledger import (
    GdeltLedgerEntry,
    load_gdelt_ledger,
    make_gdelt_ledger_key,
    save_gdelt_ledger,
)

logger = logging.getLogger("collectors.gdelt.runner")

DEFAULT_GDELT_LEDGER_FILENAME: str = ".gdelt_events_ledger.json"
_TOKEN_SPLIT_RE = re.compile(r"[\s,;]+")


@dataclass(frozen=True)
class GdeltStageResult:
    """Result summary for a `stage_gdelt_events` run."""

    manifest_path: Optional[Path]
    total_events_written: int
    processed_days: Tuple[date, ...]
    skipped_days: Tuple[date, ...]
    failed_days: Tuple[date, ...]
    files_processed: int


def _split_tokens(raw: Optional[str]) -> Optional[Tuple[str, ...]]:
    if raw is None:
        return None
    cleaned = tuple(tok.strip() for tok in _TOKEN_SPLIT_RE.split(raw) if tok.strip())
    return cleaned if cleaned else None


def _parse_quad_classes(raw: Optional[str]) -> Optional[Tuple[int, ...]]:
    tokens = _split_tokens(raw)
    if tokens is None:
        return None
    parsed: List[int] = []
    for tok in tokens:
        try:
            parsed.append(int(tok))
        except ValueError as exc:
            raise ValueError(f"Invalid quad class integer: {tok!r}") from exc
    return tuple(parsed)


def _discover_local_gdelt_files(source_dir: Path) -> Tuple[Path, ...]:
    if not source_dir.exists():
        raise FileNotFoundError(f"GDELT source path does not exist: {source_dir}")
    if source_dir.is_file():
        return (source_dir,)
    candidates = sorted(
        p
        for p in source_dir.rglob("*")
        if p.is_file() and p.suffix.lower() in {".zip", ".csv", ".tsv"}
    )
    return tuple(candidates)


def stage_gdelt_events(
    staging_root: Path | str,
    *,
    batch_id: str,
    source_dir: Optional[Path | str] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    masterfilelist_path: Optional[Path | str] = None,
    ledger_path: Optional[Path | str] = None,
    event_filter: Optional[GdeltEventFilter] = None,
    client: Optional[GdeltHttpClient] = None,
    verify_md5: bool = True,
    continue_on_error: bool = False,
    compression: str = "zstd",
    flush_threshold: int = DEFAULT_GDELT_PARQUET_FLUSH_THRESHOLD,
    merge_existing_manifest: bool = True,
    merge_existing_monthly: bool = True,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
) -> GdeltStageResult:
    """Stage GDELT 2.0 Events from local files or streaming HTTP into monthly Hive Zstd Parquet."""
    clean_batch_id = batch_id.strip()
    if not clean_batch_id:
        raise ValueError("batch_id must be a non-empty string")
    if source_dir is None and (start_date is None or end_date is None):
        raise ValueError(
            "Provide either source_dir (local mode) or both start_date and end_date (HTTP range mode)"
        )
    if start_date is not None and end_date is not None and start_date > end_date:
        raise ValueError(
            f"start_date ({start_date.isoformat()}) must be <= end_date ({end_date.isoformat()})"
        )

    root = Path(staging_root)

    # Mode 1: Offline local directory / single file
    if source_dir is not None:
        files = _discover_local_gdelt_files(Path(source_dir))
        if not files:
            raise FileNotFoundError(f"No GDELT .zip/.csv/.tsv files found under {source_dir}")

        collected: List[GdeltEventEnvelope] = []
        observed_days: set[date] = set()
        for src_file in files:
            for evt in parse_gdelt_events_zip(src_file, event_filter=event_filter):
                collected.append(evt)
                observed_days.add(evt.added_at_utc.date())

        if not collected:
            return GdeltStageResult(
                manifest_path=None,
                total_events_written=0,
                processed_days=(),
                skipped_days=(),
                failed_days=(),
                files_processed=len(files),
            )

        manifest_path, total_written = emit_gdelt_events_parquet_drop(
            root,
            collected,
            batch_id=clean_batch_id,
            compression=compression,
            flush_threshold=flush_threshold,
            created_at_utc=created_at_utc,
            manifest_name=manifest_name,
            merge_existing_manifest=merge_existing_manifest,
            merge_existing_monthly=merge_existing_monthly,
        )
        return GdeltStageResult(
            manifest_path=manifest_path,
            total_events_written=total_written,
            processed_days=tuple(sorted(observed_days)),
            skipped_days=(),
            failed_days=(),
            files_processed=len(files),
        )

    # Mode 2: Streaming HTTP date-range backfill with atomic day-level checkpointing
    assert start_date is not None and end_date is not None
    http_client = client if client is not None else GdeltHttpClient()

    entries: Tuple[GdeltMasterFileEntry, ...]
    if masterfilelist_path is not None:
        mf_path = Path(masterfilelist_path)
        if not mf_path.is_file():
            raise FileNotFoundError(f"Cached masterfilelist not found: {mf_path}")
        entries = parse_masterfilelist(
            mf_path.read_text(encoding="utf-8"),
            start_date=start_date,
            end_date=end_date,
            file_kind="export",
        )
    else:
        entries = http_client.fetch_masterfilelist(
            start_date=start_date,
            end_date=end_date,
            file_kind="export",
        )

    entries_by_day: Dict[date, List[GdeltMasterFileEntry]] = defaultdict(list)
    for entry in entries:
        entries_by_day[entry.timestamp_utc.date()].append(entry)

    resolved_ledger_path = (
        Path(ledger_path) if ledger_path is not None else root / DEFAULT_GDELT_LEDGER_FILENAME
    )
    ledger = load_gdelt_ledger(resolved_ledger_path)

    processed_days: List[date] = []
    skipped_days: List[date] = []
    failed_days: List[date] = []
    total_files_processed = 0
    total_events_written = 0
    last_manifest_path: Optional[Path] = None
    has_emitted_in_run = False

    for day in sorted(entries_by_day.keys()):
        ledger_key = make_gdelt_ledger_key(day)
        if ledger.is_completed(ledger_key):
            skipped_days.append(day)
            continue

        day_entries = entries_by_day[day]
        day_events_by_id: Dict[int, GdeltEventEnvelope] = {}
        day_files = 0
        try:
            for entry in day_entries:
                raw_zip = http_client.download_entry_bytes(entry, verify_md5=verify_md5)
                for evt in parse_gdelt_events_zip(raw_zip, event_filter=event_filter):
                    day_events_by_id[evt.global_event_id] = evt
                day_files += 1
        except (GdeltHttpError, GdeltChecksumError, zipfile.BadZipFile, OSError) as exc:
            now_ts = datetime.now(timezone.utc)
            ledger = ledger.with_entry(
                GdeltLedgerEntry(
                    source_key=ledger_key,
                    event_day=day,
                    status="failed",
                    files_processed=day_files,
                    events_written=0,
                    updated_at_utc=now_ts,
                    error=str(exc),
                )
            )
            save_gdelt_ledger(resolved_ledger_path, ledger)
            if not continue_on_error:
                raise
            logger.warning("GDELT day %s failed (%s); recorded in ledger and continuing", day.isoformat(), exc)
            failed_days.append(day)
            continue

        day_events = list(day_events_by_id.values())
        if day_events:
            day_merge_manifest = True if has_emitted_in_run else merge_existing_manifest
            day_merge_monthly = True if has_emitted_in_run else merge_existing_monthly
            last_manifest_path, _ = emit_gdelt_events_parquet_drop(
                root,
                day_events,
                batch_id=clean_batch_id,
                compression=compression,
                flush_threshold=flush_threshold,
                created_at_utc=created_at_utc,
                manifest_name=manifest_name,
                merge_existing_manifest=day_merge_manifest,
                merge_existing_monthly=day_merge_monthly,
            )
            has_emitted_in_run = True
            total_events_written += len(day_events)

        total_files_processed += day_files
        processed_days.append(day)
        ledger = ledger.with_entry(
            GdeltLedgerEntry(
                source_key=ledger_key,
                event_day=day,
                status="completed",
                files_processed=day_files,
                events_written=len(day_events),
                updated_at_utc=datetime.now(timezone.utc),
            )
        )
        save_gdelt_ledger(resolved_ledger_path, ledger)

    return GdeltStageResult(
        manifest_path=last_manifest_path,
        total_events_written=total_events_written,
        processed_days=tuple(processed_days),
        skipped_days=tuple(skipped_days),
        failed_days=tuple(failed_days),
        files_processed=total_files_processed,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m collectors.gdelt.runner",
        description="Stateless public-ingress GDELT 2.0 Events collector CLI.",
    )
    parser.add_argument(
        "--dotenv",
        type=Path,
        default=None,
        help="Optional path to local untracked .env file loaded explicitly before execution.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    stage_cmd = sub.add_parser(
        "stage-events",
        help="Stream and filter GDELT 2.0 Events into monthly Hive Zstd Parquet.",
    )
    stage_cmd.add_argument("--staging-root", type=Path, required=True, help="Target staging directory.")
    stage_cmd.add_argument("--batch-id", type=str, required=True, help="Unique batch identifier.")
    stage_cmd.add_argument(
        "--source-dir",
        type=Path,
        default=None,
        help="Optional local file or directory of .export.CSV.zip/.CSV archives (offline mode).",
    )
    stage_cmd.add_argument(
        "--start-date",
        type=date.fromisoformat,
        default=None,
        help="Inclusive UTC start date (YYYY-MM-DD) for HTTP backfill and event filtering.",
    )
    stage_cmd.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=None,
        help="Inclusive UTC end date (YYYY-MM-DD) for HTTP backfill and event filtering.",
    )
    stage_cmd.add_argument(
        "--masterfilelist",
        type=Path,
        default=None,
        help="Optional cached local masterfilelist.txt path.",
    )
    stage_cmd.add_argument(
        "--ledger-path",
        type=Path,
        default=None,
        help=f"Optional checkpoint ledger JSON path (default: <staging-root>/{DEFAULT_GDELT_LEDGER_FILENAME}).",
    )
    stage_cmd.add_argument("--min-mentions", type=int, default=None, help="Minimum NumMentions threshold.")
    stage_cmd.add_argument(
        "--quad-classes",
        type=str,
        default=None,
        help="Comma-separated CAMEO QuadClass filter (1..4, e.g. '3,4').",
    )
    stage_cmd.add_argument(
        "--event-root-codes",
        type=str,
        default=None,
        help="Comma-separated CAMEO EventRootCode filter (e.g. '14,16,17,19,20').",
    )
    stage_cmd.add_argument(
        "--country-codes",
        type=str,
        default=None,
        help="Comma-separated country code filter matched across Actor1, Actor2, or ActionGeo.",
    )
    stage_cmd.add_argument(
        "--min-abs-goldstein",
        type=float,
        default=None,
        help="Minimum absolute GoldsteinScale severity threshold (0.0..10.0).",
    )
    stage_cmd.add_argument(
        "--root-events-only",
        action="store_true",
        help="Keep only IsRootEvent == 1 records.",
    )
    stage_cmd.add_argument(
        "--continue-on-error",
        action="store_true",
        help="Record failed UTC days in the checkpoint ledger and continue processing remaining days.",
    )
    stage_cmd.add_argument(
        "--no-verify-md5",
        action="store_true",
        help="Skip MD5 checksum verification on downloaded .export.CSV.zip payloads.",
    )
    stage_cmd.add_argument(
        "--no-merge-manifest",
        action="store_true",
        help="Overwrite existing manifest.json on the first write of this run.",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.dotenv is not None:
        load_local_env(args.dotenv)

    if args.command == "stage-events":
        quad_classes = _parse_quad_classes(args.quad_classes)
        event_root_codes = _split_tokens(args.event_root_codes)
        country_codes = _split_tokens(args.country_codes)

        event_filter: Optional[GdeltEventFilter] = None
        if any(
            x is not None
            for x in (
                args.start_date,
                args.end_date,
                args.min_mentions,
                quad_classes,
                event_root_codes,
                country_codes,
                args.min_abs_goldstein,
            )
        ) or args.root_events_only:
            event_filter = GdeltEventFilter.build(
                start_date=args.start_date,
                end_date=args.end_date,
                min_mentions=args.min_mentions,
                quad_classes=quad_classes,
                event_root_codes=event_root_codes,
                country_codes=country_codes,
                min_abs_goldstein=args.min_abs_goldstein,
                root_events_only=args.root_events_only,
            )

        result = stage_gdelt_events(
            args.staging_root,
            batch_id=args.batch_id,
            source_dir=args.source_dir,
            start_date=args.start_date,
            end_date=args.end_date,
            masterfilelist_path=args.masterfilelist,
            ledger_path=args.ledger_path,
            event_filter=event_filter,
            verify_md5=not args.no_verify_md5,
            continue_on_error=args.continue_on_error,
            merge_existing_manifest=not args.no_merge_manifest,
        )
        print(
            f"Staged {result.total_events_written} GDELT events across {len(result.processed_days)} day(s) "
            f"(skipped={len(result.skipped_days)}, failed={len(result.failed_days)}) -> {result.manifest_path}"
        )
        return 0

    parser.error(f"Unknown command: {args.command}")  # pragma: no cover
    return 2  # pragma: no cover


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "DEFAULT_GDELT_LEDGER_FILENAME",
    "GdeltStageResult",
    "build_arg_parser",
    "main",
    "stage_gdelt_events",
]
