"""Multi-source equity split & reverse-split adapters and reconciler (ADR-00007 Stage 7b).

Provides stateless, universe-neutral public split collection and reconciliation:
1. `fetch_yfinance_splits`: Lazily imports `yfinance` behind an injectable `SplitActionsFetcher`
   protocol to harvest exchange `ex_date` forward/reverse split series.
2. `extract_sec_xbrl_splits` & `extract_sec_8k_splits`: Parses statutory split ratios and filing
   provenance (`cik`, `declared_date`, `accepted_at_utc`, `accession_number`) from SEC EDGAR
   XBRL `companyfacts` JSON payloads and Form 8-K (`Item 5.03` / `Item 8.01`) disclosures.
3. `load_reference_splits` & `reconcile_equity_splits`: Loads caller-supplied JSON/NDJSON archival
   split tables and reconciles duplicate observations across providers without collapsing distinct
   dual-class symbols sharing a single SEC CIK.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
import json
import math
from pathlib import Path
import re
from typing import (
    Any,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Tuple,
    Union,
)

from collectors.contracts.base import ensure_utc_datetime
from collectors.contracts.market import (
    EquitySplitEnvelope,
    SplitSourceProvider,
    ratio_to_split_fraction,
)
from collectors.contracts.sec import (
    SEC_ACCESSION_RE,
    SecFilingEnvelope,
    normalize_cik,
)
from collectors.market.yfinance_ref import to_yfinance_symbol
from collectors.sec.client import RawSecFiling


_XBRL_SPLIT_CONCEPT: str = "StockholdersEquityNoteStockSplitConversionRatio1"

_PROVIDER_PRIORITY: Mapping[SplitSourceProvider, int] = {
    "reference_table": 0,
    "massive_splits": 1,
    "yfinance_actions": 2,
    "sec_edgar_8k": 3,
    "sec_edgar_xbrl": 4,
}

_NUMBER_WORDS: Mapping[str, int] = {
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
    "ten": 10,
    "eleven": 11,
    "twelve": 12,
    "thirteen": 13,
    "fourteen": 14,
    "fifteen": 15,
    "sixteen": 16,
    "seventeen": 17,
    "eighteen": 18,
    "nineteen": 19,
    "twenty": 20,
    "twenty-five": 25,
    "thirty": 30,
    "forty": 40,
    "fifty": 50,
    "hundred": 100,
}

_MONTH_NUMBERS: Mapping[str, int] = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}

_NUM_TOKEN_PATTERN = (
    r"(?:\d+|twenty-five|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|"
    r"eighteen|nineteen|twenty|thirty|forty|fifty|hundred|one|two|three|four|five|"
    r"six|seven|eight|nine|ten)"
)

_SPLIT_RATIO_RE = re.compile(
    rf"\b(?P<pre_rev>reverse\s+)?"
    rf"(?P<num>{_NUM_TOKEN_PATTERN})\s*(?:-for-|\s+for\s+|:)\s*(?P<den>{_NUM_TOKEN_PATTERN})"
    rf"\s+(?:(?P<kind>forward|reverse)\s+)?(?:stock|share)\s+split\b",
    re.IGNORECASE,
)

_MONTH_NAMES_PATTERN = "|".join(_MONTH_NUMBERS.keys())
_DATE_TOKEN_PATTERN = (
    rf"(?:\d{{4}}-\d{{2}}-\d{{2}}|(?:{_MONTH_NAMES_PATTERN})\s+\d{{1,2}},\s*\d{{4}})"
)

_EFFECTIVE_DATE_CUE_RE = re.compile(
    rf"(?:split-adjusted\s+basis|ex-dividend\s+date|ex-date|commencing|beginning|"
    rf"open(?:ing)?\s+of\s+(?:trading|market)|effective(?:\s+as\s+of|\s+date)?)"
    rf"[^.;\n]{{0,90}}?(?P<dt>{_DATE_TOKEN_PATTERN})",
    re.IGNORECASE,
)

_IMMEDIATE_EFFECTIVE_RE = re.compile(
    r"\beffective\s+(?:immediately|today|upon\s+filing)\b",
    re.IGNORECASE,
)

_SPLIT_8K_ITEMS = frozenset({"3.03", "5.03", "7.01", "8.01"})


@dataclass(frozen=True)
class RawSplitActionRow:
    """Provider-neutral corporate-action split observation prior to envelope normalization."""

    symbol: str
    ex_date: date
    ratio: float


class SplitActionsFetcher(Protocol):
    """Injectable fetcher transport for exchange corporate-action split series."""

    def __call__(self, symbols: Sequence[str], /) -> Iterable[RawSplitActionRow]: ...


def _utc_now(explicit: Optional[datetime]) -> datetime:
    if explicit is not None:
        return ensure_utc_datetime(explicit)
    return datetime.now(timezone.utc)


def _coerce_date(raw_val: object) -> Optional[date]:
    if isinstance(raw_val, datetime):
        return raw_val.date()
    if isinstance(raw_val, date):
        return raw_val
    date_method = getattr(raw_val, "date", None)
    if callable(date_method):
        res = date_method()
        if isinstance(res, date) and not isinstance(res, datetime):
            return res
    text = str(raw_val).strip()
    if not text:
        return None
    if len(text) >= 10 and text[4:5] == "-" and text[7:8] == "-":
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            return None
    m = re.match(
        rf"^(?P<month>{_MONTH_NAMES_PATTERN})\s+(?P<day>\d{{1,2}}),\s*(?P<year>\d{{4}})$",
        text,
        re.IGNORECASE,
    )
    if m is not None:
        month_num = _MONTH_NUMBERS[m.group("month").lower()]
        try:
            return date(int(m.group("year")), month_num, int(m.group("day")))
        except ValueError:
            return None
    return None


def _parse_int_or_word(token: str) -> Optional[int]:
    cleaned = token.strip().lower()
    if cleaned.isdigit():
        val = int(cleaned)
        return val if val > 0 else None
    return _NUMBER_WORDS.get(cleaned)


def _default_yfinance_splits_fetcher(symbols: Sequence[str], /) -> List[RawSplitActionRow]:
    try:
        import yfinance as yf
    except ImportError as exc:
        raise RuntimeError(
            "yfinance is required for fetch_yfinance_splits default fetcher; "
            'install it with `pip install "collectors[market]"`'
        ) from exc

    rows: List[RawSplitActionRow] = []
    for raw_sym in symbols:
        sym = raw_sym.strip().upper()
        if not sym:
            continue
        series = yf.Ticker(to_yfinance_symbol(sym)).splits
        if series is None or getattr(series, "empty", True):
            continue
        for idx, raw_ratio in series.items():
            td = _coerce_date(idx)
            if td is None:
                continue
            try:
                ratio_val = float(raw_ratio)
            except (TypeError, ValueError):
                continue
            if not math.isfinite(ratio_val) or ratio_val <= 0.0:
                continue
            rows.append(RawSplitActionRow(symbol=sym, ex_date=td, ratio=ratio_val))
    return rows


def fetch_yfinance_splits(
    symbols: Sequence[str],
    *,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    cik_by_symbol: Optional[Mapping[str, str | int]] = None,
    ingested_at_utc: Optional[datetime] = None,
    fetcher: Optional[SplitActionsFetcher] = None,
) -> Tuple[EquitySplitEnvelope, ...]:
    """Fetch and normalize corporate-action split series into canonical `EquitySplitEnvelope`s."""
    cleaned_symbols = tuple(dict.fromkeys(s.strip().upper() for s in symbols if s.strip()))
    if not cleaned_symbols:
        raise ValueError("symbols must contain at least one non-empty ticker")
    if start_date is not None and end_date is not None and end_date < start_date:
        raise ValueError(f"end_date ({end_date}) cannot precede start_date ({start_date})")

    normalized_ciks: Dict[str, str] = {}
    if cik_by_symbol is not None:
        for k, v in cik_by_symbol.items():
            sym_key = k.strip().upper()
            if sym_key and str(v).strip():
                normalized_ciks[sym_key] = normalize_cik(v)

    ingest_ts = _utc_now(ingested_at_utc)
    active_fetcher = fetcher if fetcher is not None else _default_yfinance_splits_fetcher
    allowset = frozenset(cleaned_symbols)

    deduped: Dict[Tuple[str, date], EquitySplitEnvelope] = {}
    for row in active_fetcher(cleaned_symbols):
        sym = row.symbol.strip().upper()
        if sym not in allowset:
            continue
        if start_date is not None and row.ex_date < start_date:
            continue
        if end_date is not None and row.ex_date > end_date:
            continue
        if not math.isfinite(row.ratio) or row.ratio <= 0.0 or abs(row.ratio - 1.0) <= 1e-6:
            continue
        try:
            num, den = ratio_to_split_fraction(row.ratio)
        except ValueError:
            continue
        env = EquitySplitEnvelope.from_fraction(
            symbol=sym,
            cik=normalized_ciks.get(sym),
            ex_date=row.ex_date,
            split_numerator=num,
            split_denominator=den,
            source_provider="yfinance_actions",
            ingested_at_utc=ingest_ts,
        )
        deduped[(env.symbol, env.ex_date)] = env

    ordered = sorted(
        deduped.values(),
        key=lambda e: (e.symbol, e.ex_date.isoformat(), e.cik or ""),
    )
    return tuple(ordered)


def extract_sec_xbrl_splits(
    companyfacts_payload: Union[bytes, bytearray, str, Mapping[str, Any]],
    *,
    symbol: str,
    cik: Optional[str | int] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    ingested_at_utc: Optional[datetime] = None,
) -> Tuple[EquitySplitEnvelope, ...]:
    """Extract `us-gaap:StockholdersEquityNoteStockSplitConversionRatio1` facts from SEC JSON."""
    clean_sym = symbol.strip().upper()
    if not clean_sym:
        raise ValueError("symbol must be a non-empty ticker string")
    if start_date is not None and end_date is not None and end_date < start_date:
        raise ValueError(f"end_date ({end_date}) cannot precede start_date ({start_date})")

    payload: Mapping[str, Any]
    if isinstance(companyfacts_payload, (bytes, bytearray)):
        parsed = json.loads(bytes(companyfacts_payload).decode("utf-8"))
        if not isinstance(parsed, Mapping):
            raise ValueError("companyfacts JSON root must be an object")
        payload = parsed
    elif isinstance(companyfacts_payload, str):
        parsed = json.loads(companyfacts_payload)
        if not isinstance(parsed, Mapping):
            raise ValueError("companyfacts JSON root must be an object")
        payload = parsed
    elif isinstance(companyfacts_payload, Mapping):
        payload = companyfacts_payload
    else:
        raise ValueError(f"Unsupported companyfacts_payload type: {type(companyfacts_payload).__name__}")

    resolved_cik: Optional[str] = None
    if cik is not None and str(cik).strip():
        resolved_cik = normalize_cik(cik)
    elif payload.get("cik") is not None and str(payload.get("cik")).strip():
        resolved_cik = normalize_cik(str(payload["cik"]))

    facts_obj = payload.get("facts")
    if not isinstance(facts_obj, Mapping):
        return ()
    us_gaap = facts_obj.get("us-gaap")
    if not isinstance(us_gaap, Mapping):
        return ()
    concept_obj = us_gaap.get(_XBRL_SPLIT_CONCEPT)
    if not isinstance(concept_obj, Mapping):
        return ()
    units_obj = concept_obj.get("units")
    if not isinstance(units_obj, Mapping):
        return ()

    ingest_ts = _utc_now(ingested_at_utc)
    # 1. Collect all valid XBRL split facts first (before start_date/end_date slicing) so
    #    comparative balance-sheet restatements across consecutive quarters collapse to their
    #    earliest statutory period-end instead of leaking post-window echoes.
    raw_candidates: List[EquitySplitEnvelope] = []

    for unit_entries in units_obj.values():
        if not isinstance(unit_entries, Sequence) or isinstance(unit_entries, (str, bytes)):
            continue
        for item in unit_entries:
            if not isinstance(item, Mapping):
                continue
            raw_val = item.get("val")
            if isinstance(raw_val, bool) or not isinstance(raw_val, (int, float)):
                continue
            ratio_val = float(raw_val)
            if not math.isfinite(ratio_val) or ratio_val <= 0.0 or abs(ratio_val - 1.0) <= 1e-6:
                continue
            try:
                num, den = ratio_to_split_fraction(ratio_val)
            except ValueError:
                continue

            ex_dt = _coerce_date(item.get("end")) or _coerce_date(item.get("start"))
            if ex_dt is None:
                continue

            filed_dt = _coerce_date(item.get("filed"))
            raw_accn = str(item.get("accn") or "").strip()
            accn = raw_accn if SEC_ACCESSION_RE.match(raw_accn) else None

            raw_candidates.append(
                EquitySplitEnvelope.from_fraction(
                    symbol=clean_sym,
                    cik=resolved_cik,
                    ex_date=ex_dt,
                    split_numerator=num,
                    split_denominator=den,
                    declared_date=filed_dt,
                    accession_number=accn,
                    source_provider="sec_edgar_xbrl",
                    ingested_at_utc=ingest_ts,
                )
            )

    # 2. Collapse exact-date duplicates first (earliest filed), then collapse comparative
    #    quarter-end restatements of the same (numerator, denominator) within 370 days.
    best_by_date: Dict[Tuple[date, int, int], EquitySplitEnvelope] = {}
    for candidate in raw_candidates:
        dkey = (candidate.ex_date, candidate.split_numerator, candidate.split_denominator)
        existing = best_by_date.get(dkey)
        if existing is None:
            best_by_date[dkey] = candidate
        else:
            cand_rank = (
                candidate.declared_date or date.max,
                0 if candidate.accession_number is not None else 1,
                candidate.accession_number or "",
            )
            exist_rank = (
                existing.declared_date or date.max,
                0 if existing.accession_number is not None else 1,
                existing.accession_number or "",
            )
            if cand_rank < exist_rank:
                best_by_date[dkey] = candidate

    collapsed_by_ratio: Dict[Tuple[int, int], List[EquitySplitEnvelope]] = {}
    for cand in sorted(best_by_date.values(), key=lambda e: (e.ex_date, e.declared_date or date.max)):
        rkey = (cand.split_numerator, cand.split_denominator)
        bucket = collapsed_by_ratio.setdefault(rkey, [])
        if not bucket or (cand.ex_date - bucket[-1].ex_date).days > 370:
            bucket.append(cand)

    filtered: List[EquitySplitEnvelope] = []
    for bucket in collapsed_by_ratio.values():
        for env in bucket:
            if start_date is not None and env.ex_date < start_date:
                continue
            if end_date is not None and env.ex_date > end_date:
                continue
            filtered.append(env)

    filtered.sort(key=lambda e: (e.ex_date, e.split_numerator, e.split_denominator))
    return tuple(filtered)


def _extract_8k_text_and_fields(
    filing: Union[RawSecFiling, SecFilingEnvelope],
) -> Optional[Tuple[str, str, Optional[str], Tuple[str, ...], date, datetime, str, str]]:
    if isinstance(filing, RawSecFiling):
        form = filing.form_type.strip().upper()
        if not form.startswith("8-K"):
            return None
        parts = [filing.headline or "", filing.full_text]
        parts.extend(filing.raw_sections.values())
        for ex in filing.exhibits:
            parts.append(ex.text)
        combined = "\n".join(p for p in parts if p)
        return (
            filing.accession_number,
            filing.cik,
            filing.ticker,
            filing.items,
            filing.filing_date,
            filing.accepted_at_utc,
            form,
            combined,
        )

    form = filing.form_type.strip().upper()
    if not form.startswith("8-K"):
        return None
    parts_env = [filing.headline or ""]
    parts_env.extend(filing.raw_sections.values())
    for ex_rec in filing.exhibits:
        if ex_rec.inline_text:
            parts_env.append(ex_rec.inline_text)
    combined_env = "\n".join(p for p in parts_env if p)
    return (
        filing.accession_number,
        filing.cik,
        filing.ticker,
        filing.items,
        filing.filing_date,
        filing.accepted_at_utc,
        form,
        combined_env,
    )


def extract_sec_8k_splits(
    filings: Iterable[Union[RawSecFiling, SecFilingEnvelope]],
    *,
    symbol_override: Optional[str] = None,
    ingested_at_utc: Optional[datetime] = None,
) -> Tuple[EquitySplitEnvelope, ...]:
    """Extract unambiguous forward/reverse stock-split declarations from Form 8-K filings."""
    ingest_ts = _utc_now(ingested_at_utc)
    override_clean = symbol_override.strip().upper() if symbol_override and symbol_override.strip() else None

    extracted: Dict[Tuple[str, date, int, int], EquitySplitEnvelope] = {}
    for filing in filings:
        unpacked = _extract_8k_text_and_fields(filing)
        if unpacked is None:
            continue
        accn, cik, ticker, items, filing_date, accepted_at_utc, _form, text = unpacked
        sym = override_clean or (ticker.strip().upper() if ticker and ticker.strip() else None)
        if not sym or not text.strip():
            continue

        if items:
            normalized_items = {re.sub(r"(?i)^item\s+", "", it.strip()) for it in items if it.strip()}
            if not (normalized_items & _SPLIT_8K_ITEMS):
                continue

        ratio_match = _SPLIT_RATIO_RE.search(text)
        if ratio_match is None:
            continue

        num_raw = _parse_int_or_word(ratio_match.group("num"))
        den_raw = _parse_int_or_word(ratio_match.group("den"))
        if num_raw is None or den_raw is None or num_raw == den_raw:
            continue

        is_reverse_cue = bool(ratio_match.group("pre_rev")) or (
            (ratio_match.group("kind") or "").lower() == "reverse"
        )
        if is_reverse_cue and num_raw > den_raw:
            # Reject ambiguous "N-for-1 reverse split" phrasing rather than guessing inversion
            continue

        ex_dt: Optional[date] = None
        cue_match = _EFFECTIVE_DATE_CUE_RE.search(text)
        if cue_match is not None:
            ex_dt = _coerce_date(cue_match.group("dt"))
        elif _IMMEDIATE_EFFECTIVE_RE.search(text) is not None:
            ex_dt = filing_date

        if ex_dt is None:
            continue

        env = EquitySplitEnvelope.from_fraction(
            symbol=sym,
            cik=cik,
            ex_date=ex_dt,
            split_numerator=num_raw,
            split_denominator=den_raw,
            declared_date=filing_date,
            accepted_at_utc=accepted_at_utc,
            accession_number=accn,
            source_provider="sec_edgar_8k",
            ingested_at_utc=ingest_ts,
        )
        max_utc = datetime.max.replace(tzinfo=timezone.utc)
        key = (env.symbol, env.ex_date, env.split_numerator, env.split_denominator)
        existing = extracted.get(key)
        if existing is None or (env.accepted_at_utc or max_utc) < (existing.accepted_at_utc or max_utc):
            extracted[key] = env

    ordered = sorted(
        extracted.values(),
        key=lambda e: (e.symbol, e.ex_date.isoformat(), e.cik or ""),
    )
    return tuple(ordered)


def _parse_reference_record(
    raw: Mapping[str, Any],
    *,
    ingest_ts: datetime,
) -> EquitySplitEnvelope:
    if raw.get("schema_version") == "equity_split.v1" and "split_factor" in raw and "split_type" in raw:
        payload = dict(raw)
        payload.setdefault("source_provider", "reference_table")
        payload.setdefault("ingested_at_utc", ingest_ts)
        return EquitySplitEnvelope.model_validate(payload)

    sym = str(raw.get("symbol") or raw.get("ticker") or "").strip()
    ex_dt = _coerce_date(raw.get("ex_date"))
    if not sym or ex_dt is None:
        raise ValueError(f"Reference split entry requires non-empty symbol and valid ex_date: {raw!r}")

    provider_raw = str(raw.get("source_provider") or "reference_table").strip()
    if provider_raw not in _PROVIDER_PRIORITY:
        raise ValueError(f"Unsupported SplitSourceProvider {provider_raw!r} in reference record")
    provider: SplitSourceProvider = provider_raw  # type: ignore[assignment]

    cik_val: Optional[str | int] = None
    if raw.get("cik") is not None and str(raw.get("cik")).strip():
        cik_val = str(raw["cik"]).strip()

    decl_dt = _coerce_date(raw.get("declared_date")) if raw.get("declared_date") is not None else None
    acc_utc: Optional[datetime] = None
    if raw.get("accepted_at_utc") is not None:
        acc_raw = raw["accepted_at_utc"]
        if isinstance(acc_raw, datetime):
            acc_utc = ensure_utc_datetime(acc_raw)
        elif isinstance(acc_raw, str) and acc_raw.strip():
            acc_utc = ensure_utc_datetime(datetime.fromisoformat(acc_raw.strip().replace("Z", "+00:00")))

    accn = str(raw["accession_number"]).strip() if raw.get("accession_number") else None
    rec_ingested = ingest_ts
    if raw.get("ingested_at_utc") is not None:
        ing_raw = raw["ingested_at_utc"]
        if isinstance(ing_raw, datetime):
            rec_ingested = ensure_utc_datetime(ing_raw)
        elif isinstance(ing_raw, str) and ing_raw.strip():
            rec_ingested = ensure_utc_datetime(
                datetime.fromisoformat(ing_raw.strip().replace("Z", "+00:00"))
            )

    if raw.get("split_numerator") is not None and raw.get("split_denominator") is not None:
        return EquitySplitEnvelope.from_fraction(
            symbol=sym,
            cik=cik_val,
            ex_date=ex_dt,
            split_numerator=int(raw["split_numerator"]),
            split_denominator=int(raw["split_denominator"]),
            declared_date=decl_dt,
            accepted_at_utc=acc_utc,
            accession_number=accn,
            source_provider=provider,
            ingested_at_utc=rec_ingested,
        )

    if raw.get("ratio") is not None or raw.get("split_factor") is not None:
        ratio_num = float(
            raw["ratio"] if raw.get("ratio") is not None else raw["split_factor"]
        )
        return EquitySplitEnvelope.from_ratio(
            symbol=sym,
            cik=cik_val,
            ex_date=ex_dt,
            ratio=ratio_num,
            declared_date=decl_dt,
            accepted_at_utc=acc_utc,
            accession_number=accn,
            source_provider=provider,
            ingested_at_utc=rec_ingested,
        )

    raise ValueError(
        f"Reference split record must specify (split_numerator, split_denominator) or ratio: {raw!r}"
    )


def load_reference_splits(
    path: Union[Path, str],
    *,
    ingested_at_utc: Optional[datetime] = None,
) -> Tuple[EquitySplitEnvelope, ...]:
    """Load archival/delisted split records from a JSON array or NDJSON (`.jsonl`) file."""
    target = Path(path)
    raw_text = target.read_text(encoding="utf-8").strip()
    if not raw_text:
        return ()

    ingest_ts = _utc_now(ingested_at_utc)
    records: List[Mapping[str, Any]] = []
    if raw_text.startswith("["):
        parsed = json.loads(raw_text)
        if not isinstance(parsed, list):
            raise ValueError(f"Expected JSON array in {target}, got {type(parsed).__name__}")
        for idx, item in enumerate(parsed):
            if not isinstance(item, Mapping):
                raise ValueError(f"Expected JSON object at index {idx} in {target}")
            records.append(item)
    else:
        for line_no, line in enumerate(raw_text.splitlines(), start=1):
            stripped = line.strip()
            if not stripped:
                continue
            item = json.loads(stripped)
            if not isinstance(item, Mapping):
                raise ValueError(f"Expected JSON object on line {line_no} of {target}")
            records.append(item)

    envelopes = [_parse_reference_record(rec, ingest_ts=ingest_ts) for rec in records]
    envelopes.sort(key=lambda e: (e.symbol, e.ex_date.isoformat(), e.cik or ""))
    return tuple(envelopes)


def _ciks_compatible(cik_a: Optional[str], cik_b: Optional[str]) -> bool:
    return cik_a is None or cik_b is None or cik_a == cik_b


def _is_sec_provider(provider: SplitSourceProvider) -> bool:
    return provider in ("sec_edgar_8k", "sec_edgar_xbrl")


def reconcile_equity_splits(
    envelopes: Iterable[EquitySplitEnvelope],
    *,
    sec_match_window_days: int = 10,
    xbrl_match_window_days: int = 100,
    authoritative_symbols: Optional[Iterable[str]] = None,
) -> Tuple[EquitySplitEnvelope, ...]:
    """Reconcile multi-source split observations while preserving dual-class `(cik, symbol)` identity."""
    if sec_match_window_days < 0:
        raise ValueError(f"sec_match_window_days must be >= 0, got {sec_match_window_days}")
    if xbrl_match_window_days < 0:
        raise ValueError(f"xbrl_match_window_days must be >= 0, got {xbrl_match_window_days}")

    auth_set: Optional[frozenset[str]] = (
        frozenset(s.strip().upper() for s in authoritative_symbols if s and s.strip())
        if authoritative_symbols is not None
        else None
    )

    by_symbol: Dict[str, List[EquitySplitEnvelope]] = {}
    for env in envelopes:
        by_symbol.setdefault(env.symbol, []).append(env)

    reconciled: List[EquitySplitEnvelope] = []
    for sym, items in sorted(by_symbol.items(), key=lambda kv: kv[0]):
        ordered = sorted(
            items,
            key=lambda e: (
                _PROVIDER_PRIORITY[e.source_provider],
                e.ex_date.isoformat(),
                (e.declared_date or date.max).isoformat(),
                e.accession_number or "",
            ),
        )
        clusters: List[List[EquitySplitEnvelope]] = []
        for cand in ordered:
            matched_cluster: Optional[List[EquitySplitEnvelope]] = None
            for cluster in clusters:
                anchor = cluster[0]
                if (
                    cand.split_numerator != anchor.split_numerator
                    or cand.split_denominator != anchor.split_denominator
                ):
                    continue
                if not all(_ciks_compatible(cand.cik, member.cik) for member in cluster):
                    continue
                day_diff = abs((cand.ex_date - anchor.ex_date).days)
                allowed_window = (
                    xbrl_match_window_days
                    if ("sec_edgar_xbrl" in (cand.source_provider, anchor.source_provider))
                    else sec_match_window_days
                )
                if day_diff == 0 or (
                    day_diff <= allowed_window
                    and (_is_sec_provider(cand.source_provider) or _is_sec_provider(anchor.source_provider))
                ):
                    matched_cluster = cluster
                    break
            if matched_cluster is not None:
                matched_cluster.append(cand)
            else:
                clusters.append([cand])

        for cluster in clusters:
            primary = cluster[0]
            if auth_set is not None and sym in auth_set and _is_sec_provider(primary.source_provider):
                # Authoritative exchange feed covered this symbol over the window with no matching split;
                # drop orphan SEC XBRL/8-K echoes rather than inventing synthetic ex-dates.
                continue
            merged_cik = primary.cik
            merged_declared = primary.declared_date
            merged_accepted = primary.accepted_at_utc
            merged_accession = primary.accession_number

            # Enrich missing statutory provenance from earliest-filed member in cluster
            provenance_ordered = sorted(
                cluster,
                key=lambda e: (
                    e.accepted_at_utc or datetime.max.replace(tzinfo=timezone.utc),
                    e.declared_date or date.max,
                    _PROVIDER_PRIORITY[e.source_provider],
                ),
            )
            for member in provenance_ordered:
                if merged_cik is None and member.cik is not None:
                    merged_cik = member.cik
                if merged_declared is None and member.declared_date is not None:
                    merged_declared = member.declared_date
                if merged_accepted is None and member.accepted_at_utc is not None:
                    merged_accepted = member.accepted_at_utc
                if merged_accession is None and member.accession_number is not None:
                    merged_accession = member.accession_number

            reconciled.append(
                EquitySplitEnvelope(
                    symbol=primary.symbol,
                    cik=merged_cik,
                    ex_date=primary.ex_date,
                    split_numerator=primary.split_numerator,
                    split_denominator=primary.split_denominator,
                    split_factor=primary.split_factor,
                    split_type=primary.split_type,
                    declared_date=merged_declared,
                    accepted_at_utc=merged_accepted,
                    accession_number=merged_accession,
                    source_provider=primary.source_provider,
                    ingested_at_utc=primary.ingested_at_utc,
                )
            )

    reconciled.sort(key=lambda e: (e.symbol, e.ex_date.isoformat(), e.cik or ""))
    return tuple(reconciled)


__all__ = [
    "RawSplitActionRow",
    "SplitActionsFetcher",
    "extract_sec_8k_splits",
    "extract_sec_xbrl_splits",
    "fetch_yfinance_splits",
    "load_reference_splits",
    "reconcile_equity_splits",
]
