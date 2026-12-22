"""Resumable SEC EDGAR batch staging runner, checkpoint ledger, and CLI (ADR-00009).

Coordinates multi-identifier, multi-form SEC EDGAR public harvesting into atomic,
SHA-256-verified `StagingManifest` (`stream="sec"`) drops with per-identifier crash/resume
checkpointing and optional `company_tickers.json` / XBRL `companyfacts` bundling.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime, timezone
import json
import logging
from pathlib import Path
import re
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from collectors.config import load_local_env
from collectors.contracts.base import ensure_utc_datetime, sha256_file
from collectors.contracts.kafka import EnvelopePublisher, KafkaEnvelopePublisher
from collectors.contracts.sec import SecFilingEnvelope, normalize_cik
from collectors.contracts.staging import (
    ArtifactEntry,
    StagingManifest,
    atomic_write_bytes,
    atomic_write_json_envelope,
    verify_staging_manifest,
    write_staging_manifest,
)
from collectors.sec.canon import SECFormType, normalize_form_type
from collectors.sec.client import DEFAULT_SEC_RPS, EdgarClient
from collectors.sec.emitter import (
    INLINE_EXHIBIT_MAX_BYTES,
    SEC_COMPANYFACTS_SCHEMA_VERSION,
    SEC_COMPANY_TICKERS_SCHEMA_VERSION,
    build_sec_filing_envelope,
    emit_company_tickers_drop,
    publish_filings_to_kafka,
)


logger = logging.getLogger("collectors.sec.runner")

DEFAULT_SEC_STAGE_LEDGER_NAME: str = ".sec_stage_ledger.json"
_TOKEN_SPLIT_RE = re.compile(r"[\s,;]+")
_FORM_SPLIT_RE = re.compile(r"[,;]+")


@dataclass(frozen=True)
class SecStageResult:
    """Summary of a `stage_sec_filings` batch execution."""

    manifest_path: Optional[Path]
    total_filings: int
    total_artifacts: int
    resumed_identifiers: Tuple[str, ...]
    completed_identifiers: Tuple[str, ...]
    failed_identifiers: Tuple[str, ...]


def _utc_now(explicit: Optional[datetime]) -> datetime:
    if explicit is not None:
        return ensure_utc_datetime(explicit)
    return datetime.now(timezone.utc)


def resolve_identifier_list(
    explicit_identifiers: Optional[Sequence[str]] = None,
    symbols_file: Optional[Path | str] = None,
) -> Tuple[str, ...]:
    """Resolve and deduplicate uppercase tickers or 10-digit CIKs from CLI args and/or a file."""
    raw_tokens: List[str] = []
    if explicit_identifiers is not None:
        for entry in explicit_identifiers:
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
    seen: Set[str] = set()
    for token in raw_tokens:
        stripped = token.strip()
        if not stripped:
            continue
        norm = normalize_cik(stripped) if stripped.isdigit() else stripped.upper().replace(".", "-")
        if norm not in seen:
            seen.add(norm)
            cleaned.append(norm)

    if not cleaned:
        raise ValueError("Resolved identifier list must contain at least one ticker or CIK")
    return tuple(cleaned)


def resolve_forms_list(raw_forms: Sequence[str | SECFormType]) -> Tuple[str, ...]:
    """Normalize and deduplicate SEC form codes (splitting comma/semicolon lists)."""
    cleaned: List[str] = []
    seen: Set[str] = set()
    for item in raw_forms:
        if isinstance(item, SECFormType):
            parts = [item.value]
        else:
            parts = _FORM_SPLIT_RE.split(str(item))
        for part in parts:
            stripped = part.strip()
            if not stripped:
                continue
            norm = normalize_form_type(stripped)
            if norm and norm not in seen:
                seen.add(norm)
                cleaned.append(norm)

    if not cleaned:
        raise ValueError("forms must contain at least one valid SEC form code")
    return tuple(cleaned)


def _load_stage_ledger(ledger_path: Path) -> Dict[str, Dict[str, Any]]:
    if not ledger_path.is_file():
        return {}
    try:
        parsed = json.loads(ledger_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Ignoring unreadable SEC staging ledger %s: %s", ledger_path, exc)
        return {}
    if not isinstance(parsed, Mapping):
        return {}
    entries_raw = parsed.get("identifiers")
    if not isinstance(entries_raw, Mapping):
        return {}
    result: Dict[str, Dict[str, Any]] = {}
    for key, val in entries_raw.items():
        if isinstance(key, str) and isinstance(val, Mapping):
            result[key] = dict(val)
    return result


def _save_stage_ledger(
    ledger_path: Path,
    *,
    query_signature: str,
    entries: Mapping[str, Mapping[str, Any]],
) -> None:
    payload = {
        "schema_version": "sec_stage_ledger.v1",
        "query_signature": query_signature,
        "identifiers": {k: dict(entries[k]) for k in sorted(entries.keys())},
    }
    atomic_write_bytes(
        ledger_path,
        (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8"),
    )


def _verify_cached_identifier_entry(
    staging_root: Path,
    entry_data: Mapping[str, Any],
    *,
    expected_signature: str,
) -> Optional[Tuple[int, Tuple[str, ...], Tuple[ArtifactEntry, ...]]]:
    if entry_data.get("query_signature") != expected_signature:
        return None
    raw_artifacts = entry_data.get("artifacts")
    if not isinstance(raw_artifacts, list):
        return None
    filing_count_raw = entry_data.get("filing_count", 0)
    if not isinstance(filing_count_raw, int) or filing_count_raw < 0:
        return None

    ciks_raw = entry_data.get("ciks", [])
    ciks: List[str] = []
    if isinstance(ciks_raw, list):
        for c in ciks_raw:
            if isinstance(c, str) and c.strip():
                ciks.append(normalize_cik(c))

    verified_artifacts: List[ArtifactEntry] = []
    root_resolved = staging_root.resolve()
    for raw_art in raw_artifacts:
        if not isinstance(raw_art, Mapping):
            return None
        try:
            art = ArtifactEntry.model_validate(dict(raw_art))
        except Exception:
            return None
        candidate = (root_resolved / art.relative_path).resolve()
        if not candidate.is_relative_to(root_resolved) or not candidate.is_file():
            return None
        if candidate.stat().st_size != art.byte_size:
            return None
        if sha256_file(candidate) != art.sha256:
            return None
        verified_artifacts.append(art)

    return filing_count_raw, tuple(ciks), tuple(verified_artifacts)


def _stage_company_tickers_artifact(
    staging_root: Path,
    raw_json: bytes,
) -> ArtifactEntry:
    try:
        parsed = json.loads(raw_json.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Invalid SEC company_tickers.json payload: {exc}") from exc

    record_count = len(parsed) if isinstance(parsed, (dict, list)) else 1
    rel_path = "reference/company_tickers.json"
    dest = staging_root.resolve() / rel_path
    digest, byte_size = atomic_write_bytes(dest, raw_json)
    return ArtifactEntry(
        relative_path=rel_path,
        sha256=digest,
        byte_size=byte_size,
        record_count=record_count,
        envelope_schema_version=SEC_COMPANY_TICKERS_SCHEMA_VERSION,
    )


def _stage_companyfacts_artifact(
    staging_root: Path,
    cik: str | int,
    raw_json: bytes,
) -> ArtifactEntry:
    canonical_cik = normalize_cik(cik)
    try:
        parsed = json.loads(raw_json.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(
            f"Invalid SEC companyfacts JSON payload for CIK {canonical_cik}: {exc}"
        ) from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"Expected JSON object for SEC companyfacts CIK {canonical_cik}")

    rel_path = f"xbrl/CIK{canonical_cik}.json"
    dest = staging_root.resolve() / rel_path
    digest, byte_size = atomic_write_bytes(dest, raw_json)
    return ArtifactEntry(
        relative_path=rel_path,
        sha256=digest,
        byte_size=byte_size,
        record_count=1,
        envelope_schema_version=SEC_COMPANYFACTS_SCHEMA_VERSION,
    )


def stage_sec_filings(
    staging_root: Path | str,
    *,
    identifiers: Sequence[str],
    forms: Sequence[str | SECFormType],
    batch_id: str,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    limit_per_identifier: Optional[int] = None,
    include_exhibits: bool = True,
    include_company_tickers: bool = False,
    include_companyfacts: bool = False,
    resume: bool = True,
    ledger_path: Optional[Path | str] = None,
    continue_on_error: bool = False,
    inline_max_bytes: int = INLINE_EXHIBIT_MAX_BYTES,
    max_requests_per_second: float = DEFAULT_SEC_RPS,
    client: Optional[EdgarClient] = None,
    publisher: Optional[EnvelopePublisher] = None,
    kafka_topic: Optional[str] = None,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
) -> SecStageResult:
    """Harvest SEC filings across `identifiers` with atomic checkpointing and manifest verification."""
    if start_date is not None and end_date is not None and end_date < start_date:
        raise ValueError(f"end_date ({end_date}) must be >= start_date ({start_date})")
    if limit_per_identifier is not None and limit_per_identifier < 1:
        raise ValueError("limit_per_identifier must be >= 1 when specified")

    resolved_ids = resolve_identifier_list(identifiers)
    resolved_forms = resolve_forms_list(forms)
    root = Path(staging_root)
    root.mkdir(parents=True, exist_ok=True)
    drop_ts = _utc_now(created_at_utc)

    active_ledger_path = (
        Path(ledger_path)
        if ledger_path is not None
        else (root / DEFAULT_SEC_STAGE_LEDGER_NAME)
    )
    query_sig = json.dumps(
        {
            "forms": list(resolved_forms),
            "start_date": start_date.isoformat() if start_date else None,
            "end_date": end_date.isoformat() if end_date else None,
            "limit_per_identifier": limit_per_identifier,
            "include_exhibits": include_exhibits,
            "inline_max_bytes": inline_max_bytes,
        },
        sort_keys=True,
    )
    ledger_entries: Dict[str, Dict[str, Any]] = (
        _load_stage_ledger(active_ledger_path) if resume else {}
    )

    edgar_client: Optional[EdgarClient] = client
    artifacts_by_path: Dict[str, ArtifactEntry] = {}
    discovered_ciks: Set[str] = set()
    resumed_ids: List[str] = []
    completed_ids: List[str] = []
    failed_ids: List[str] = []
    total_filings = 0

    for ident in resolved_ids:
        if resume and ident in ledger_entries:
            cached = _verify_cached_identifier_entry(
                root,
                ledger_entries[ident],
                expected_signature=query_sig,
            )
            if cached is not None:
                f_count, cached_ciks, cached_arts = cached
                total_filings += f_count
                discovered_ciks.update(cached_ciks)
                for art in cached_arts:
                    artifacts_by_path[art.relative_path] = art
                resumed_ids.append(ident)
                completed_ids.append(ident)
                continue

        if edgar_client is None:
            edgar_client = EdgarClient(max_requests_per_second=max_requests_per_second)

        try:
            raw_filings = edgar_client.fetch_filings(
                ident,
                resolved_forms,
                start_date=start_date,
                end_date=end_date,
                limit=limit_per_identifier,
                include_exhibits=include_exhibits,
            )
        except Exception as exc:
            if not continue_on_error:
                raise
            logger.warning("SEC filing harvest failed for %s: %s", ident, exc)
            failed_ids.append(ident)
            continue

        ident_artifacts: List[ArtifactEntry] = []
        ident_envelopes: List[SecFilingEnvelope] = []
        ident_ciks: Set[str] = set()
        if ident.isdigit():
            ident_ciks.add(normalize_cik(ident))

        for raw in raw_filings:
            envelope, sidecars = build_sec_filing_envelope(
                raw,
                staging_root=root,
                inline_max_bytes=inline_max_bytes,
                ingested_at_utc=drop_ts,
            )
            env_rel_path = f"filings/{envelope.cik}/{envelope.accession_number}.json"
            env_art = atomic_write_json_envelope(root, env_rel_path, envelope)
            ident_envelopes.append(envelope)
            ident_ciks.add(envelope.cik)
            for sc in sidecars:
                ident_artifacts.append(sc)
                artifacts_by_path[sc.relative_path] = sc
            ident_artifacts.append(env_art)
            artifacts_by_path[env_art.relative_path] = env_art

        if publisher is not None and ident_envelopes:
            publish_filings_to_kafka(publisher, ident_envelopes, topic=kafka_topic)

        total_filings += len(ident_envelopes)
        discovered_ciks.update(ident_ciks)
        completed_ids.append(ident)

        ledger_entries[ident] = {
            "query_signature": query_sig,
            "filing_count": len(ident_envelopes),
            "ciks": sorted(ident_ciks),
            "artifacts": [json.loads(a.to_canonical_json()) for a in ident_artifacts],
        }
        _save_stage_ledger(
            active_ledger_path,
            query_signature=query_sig,
            entries=ledger_entries,
        )

    if include_company_tickers:
        if edgar_client is None:
            edgar_client = EdgarClient(max_requests_per_second=max_requests_per_second)
        tickers_bytes = edgar_client.fetch_company_tickers_json()
        tickers_art = _stage_company_tickers_artifact(root, tickers_bytes)
        artifacts_by_path[tickers_art.relative_path] = tickers_art

    if include_companyfacts and discovered_ciks:
        if edgar_client is None:
            edgar_client = EdgarClient(max_requests_per_second=max_requests_per_second)
        for cik_code in sorted(discovered_ciks):
            try:
                facts_bytes = edgar_client.fetch_companyfacts_json(cik_code)
                facts_art = _stage_companyfacts_artifact(root, cik_code, facts_bytes)
                artifacts_by_path[facts_art.relative_path] = facts_art
            except Exception as exc:
                if not continue_on_error:
                    raise
                logger.warning("SEC companyfacts download failed for CIK %s: %s", cik_code, exc)

    if not artifacts_by_path:
        return SecStageResult(
            manifest_path=None,
            total_filings=0,
            total_artifacts=0,
            resumed_identifiers=tuple(resumed_ids),
            completed_identifiers=tuple(completed_ids),
            failed_identifiers=tuple(failed_ids),
        )

    ordered_artifacts = tuple(
        artifacts_by_path[rel] for rel in sorted(artifacts_by_path.keys())
    )
    manifest = StagingManifest(
        batch_id=batch_id,
        stream="sec",
        created_at_utc=drop_ts,
        artifacts=ordered_artifacts,
    )
    manifest_path = write_staging_manifest(root, manifest, manifest_name=manifest_name)
    verify_staging_manifest(manifest_path, staging_root=root)

    return SecStageResult(
        manifest_path=manifest_path,
        total_filings=total_filings,
        total_artifacts=len(ordered_artifacts),
        resumed_identifiers=tuple(resumed_ids),
        completed_identifiers=tuple(completed_ids),
        failed_identifiers=tuple(failed_ids),
    )


def stage_company_tickers(
    staging_root: Path | str,
    *,
    batch_id: str,
    max_requests_per_second: float = DEFAULT_SEC_RPS,
    client: Optional[EdgarClient] = None,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
) -> Path:
    """Download, stage, and SHA-256-verify SEC `company_tickers.json`."""
    root = Path(staging_root)
    active_client = client or EdgarClient(max_requests_per_second=max_requests_per_second)
    raw_bytes = active_client.fetch_company_tickers_json()
    mpath = emit_company_tickers_drop(
        root,
        raw_bytes,
        batch_id=batch_id,
        created_at_utc=created_at_utc,
        manifest_name=manifest_name,
    )
    verify_staging_manifest(mpath, staging_root=root)
    return mpath


def stage_companyfacts(
    staging_root: Path | str,
    *,
    ciks: Sequence[str | int],
    batch_id: str,
    max_requests_per_second: float = DEFAULT_SEC_RPS,
    continue_on_error: bool = False,
    client: Optional[EdgarClient] = None,
    created_at_utc: Optional[datetime] = None,
    manifest_name: str = "manifest.json",
) -> Path:
    """Download, stage, and SHA-256-verify one or more SEC XBRL `companyfacts` payloads."""
    normalized_ciks = tuple(dict.fromkeys(normalize_cik(c) for c in ciks))
    if not normalized_ciks:
        raise ValueError("ciks must contain at least one CIK")

    root = Path(staging_root)
    root.mkdir(parents=True, exist_ok=True)
    active_client = client or EdgarClient(max_requests_per_second=max_requests_per_second)
    drop_ts = _utc_now(created_at_utc)

    artifacts: List[ArtifactEntry] = []
    for cik_code in normalized_ciks:
        try:
            raw_bytes = active_client.fetch_companyfacts_json(cik_code)
            artifacts.append(_stage_companyfacts_artifact(root, cik_code, raw_bytes))
        except Exception as exc:
            if not continue_on_error:
                raise
            logger.warning("Skipping failed SEC companyfacts CIK %s: %s", cik_code, exc)

    if not artifacts:
        raise RuntimeError("No SEC companyfacts artifacts were staged")

    manifest = StagingManifest(
        batch_id=batch_id,
        stream="sec",
        created_at_utc=drop_ts,
        artifacts=tuple(sorted(artifacts, key=lambda a: a.relative_path)),
    )
    mpath = write_staging_manifest(root, manifest, manifest_name=manifest_name)
    verify_staging_manifest(mpath, staging_root=root)
    return mpath


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="collectors.sec.runner",
        description="Stateless SEC EDGAR public collector & SHA-256 staging drop CLI.",
    )
    parser.add_argument(
        "--dotenv",
        type=Path,
        default=None,
        help="Optional local untracked .env file path loaded via collectors.config.load_local_env.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    filings_cmd = sub.add_parser(
        "stage-filings",
        help="Harvest SEC filings across symbols/CIKs into a verified sec.v1 staging drop.",
    )
    filings_cmd.add_argument(
        "--symbols",
        type=str,
        default=None,
        help="Comma-separated ticker symbols or CIKs.",
    )
    filings_cmd.add_argument(
        "--symbols-file",
        type=Path,
        default=None,
        help="Path to newline/comma-delimited ticker/CIK file (# comments supported).",
    )
    filings_cmd.add_argument(
        "--forms",
        type=str,
        default="10-K,20-F,40-F,8-K,6-K",
        help="Comma-separated SEC form types (default: 10-K,20-F,40-F,8-K,6-K).",
    )
    filings_cmd.add_argument(
        "--start-date",
        type=date.fromisoformat,
        default=None,
        help="Optional inclusive filing start date (YYYY-MM-DD).",
    )
    filings_cmd.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=None,
        help="Optional inclusive filing end date (YYYY-MM-DD).",
    )
    filings_cmd.add_argument(
        "--limit-per-symbol",
        type=int,
        default=None,
        help="Optional maximum filings fetched per symbol/CIK.",
    )
    filings_cmd.add_argument(
        "--no-exhibits",
        action="store_true",
        help="Skip downloading attached text exhibits.",
    )
    filings_cmd.add_argument(
        "--include-company-tickers",
        action="store_true",
        help="Also fetch and include reference/company_tickers.json in the staging manifest.",
    )
    filings_cmd.add_argument(
        "--include-companyfacts",
        action="store_true",
        help="Also fetch and include XBRL companyfacts/CIK*.json for discovered CIKs.",
    )
    filings_cmd.add_argument(
        "--no-resume",
        action="store_true",
        help="Ignore existing checkpoint ledger and re-fetch all requested identifiers.",
    )
    filings_cmd.add_argument(
        "--ledger-path",
        type=Path,
        default=None,
        help="Optional explicit checkpoint ledger JSON path.",
    )
    filings_cmd.add_argument(
        "--continue-on-error",
        action="store_true",
        help="Log and continue if an individual symbol or companyfacts fetch fails.",
    )
    filings_cmd.add_argument(
        "--publish-kafka",
        action="store_true",
        help="Also publish fetched SecFilingEnvelopes to Kafka.",
    )
    filings_cmd.add_argument(
        "--topic",
        type=str,
        default=None,
        help="Optional Kafka topic override when --publish-kafka is set.",
    )
    filings_cmd.add_argument(
        "--rps",
        type=float,
        default=DEFAULT_SEC_RPS,
        help=f"SEC Fair-Access max requests/second <= 10.0 (default: {DEFAULT_SEC_RPS}).",
    )
    filings_cmd.add_argument(
        "--staging-root",
        type=Path,
        required=True,
        help="Target diode staging directory.",
    )
    filings_cmd.add_argument(
        "--batch-id",
        type=str,
        required=True,
        help="Unique batch identifier recorded in manifest.json.",
    )

    tickers_cmd = sub.add_parser(
        "stage-company-tickers",
        help="Download and stage official SEC company_tickers.json into a verified manifest.",
    )
    tickers_cmd.add_argument("--staging-root", type=Path, required=True, help="Target diode staging directory.")
    tickers_cmd.add_argument("--batch-id", type=str, required=True, help="Unique batch identifier.")
    tickers_cmd.add_argument("--rps", type=float, default=DEFAULT_SEC_RPS, help="Max requests/second <= 10.0.")

    facts_cmd = sub.add_parser(
        "stage-companyfacts",
        help="Download and stage SEC XBRL companyfacts JSON payloads for one or more CIKs.",
    )
    facts_cmd.add_argument("--ciks", type=str, required=True, help="Comma-separated CIK list.")
    facts_cmd.add_argument("--staging-root", type=Path, required=True, help="Target diode staging directory.")
    facts_cmd.add_argument("--batch-id", type=str, required=True, help="Unique batch identifier.")
    facts_cmd.add_argument("--continue-on-error", action="store_true", help="Continue on per-CIK failure.")
    facts_cmd.add_argument("--rps", type=float, default=DEFAULT_SEC_RPS, help="Max requests/second <= 10.0.")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    load_local_env(args.dotenv)

    if args.command == "stage-filings":
        if args.symbols is None and args.symbols_file is None:
            parser.error("stage-filings requires --symbols and/or --symbols-file")
        explicit = [args.symbols] if args.symbols is not None else None
        identifiers = resolve_identifier_list(explicit, args.symbols_file)
        forms = resolve_forms_list([args.forms])

        publisher: Optional[KafkaEnvelopePublisher] = (
            KafkaEnvelopePublisher() if args.publish_kafka else None
        )
        try:
            res = stage_sec_filings(
                args.staging_root,
                identifiers=identifiers,
                forms=forms,
                batch_id=args.batch_id,
                start_date=args.start_date,
                end_date=args.end_date,
                limit_per_identifier=args.limit_per_symbol,
                include_exhibits=not args.no_exhibits,
                include_company_tickers=args.include_company_tickers,
                include_companyfacts=args.include_companyfacts,
                resume=not args.no_resume,
                ledger_path=args.ledger_path,
                continue_on_error=args.continue_on_error,
                max_requests_per_second=args.rps,
                publisher=publisher,
                kafka_topic=args.topic,
            )
        finally:
            if publisher is not None:
                publisher.close()

        print(
            f"Staged {res.total_filings} SEC filing(s) ({res.total_artifacts} artifact(s), "
            f"{len(res.resumed_identifiers)} resumed) -> {res.manifest_path}"
        )
        return 0

    if args.command == "stage-company-tickers":
        mpath = stage_company_tickers(
            args.staging_root,
            batch_id=args.batch_id,
            max_requests_per_second=args.rps,
        )
        print(f"Staged SEC company_tickers.json -> {mpath}")
        return 0

    if args.command == "stage-companyfacts":
        cik_tokens = [tok for tok in _TOKEN_SPLIT_RE.split(args.ciks) if tok.strip()]
        mpath = stage_companyfacts(
            args.staging_root,
            ciks=cik_tokens,
            batch_id=args.batch_id,
            max_requests_per_second=args.rps,
            continue_on_error=args.continue_on_error,
        )
        print(f"Staged SEC companyfacts -> {mpath}")
        return 0

    parser.error(f"Unknown command: {args.command}")  # pragma: no cover
    return 2  # pragma: no cover


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "DEFAULT_SEC_STAGE_LEDGER_NAME",
    "SecStageResult",
    "build_arg_parser",
    "main",
    "resolve_forms_list",
    "resolve_identifier_list",
    "stage_company_tickers",
    "stage_companyfacts",
    "stage_sec_filings",
]
