"""Fair-Access SEC EDGAR client and public SEC JSON fetchers (ADR-00004 Stage 4c).

Enforces SEC EDGAR Fair Access policy (<= 10 requests/second and mandatory descriptive
`User-Agent` configured lazily via `SEC_EDGAR_USER_AGENT`) while maintaining:
- Zero import-time environment reads or network calls.
- Lossless text and exhibit extraction (zero 50k truncation, zero domain stoplists).
- Objective UTC `accepted_at_utc` + `filing_date` timestamps (zero exchange-calendar snapping).
- Injectable HTTP and `edgartools` backends for deterministic offline unit tests.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
import logging
from pathlib import Path
from threading import Lock
import time
from typing import Any, Callable, Dict, List, Mapping, Optional, Protocol, Sequence, Tuple
import urllib.request
from zoneinfo import ZoneInfo

from collectors.config import optional_env, require_env
from collectors.contracts.base import ensure_utc_datetime
from collectors.contracts.sec import normalize_cik
from collectors.sec.canon import SECFormType, normalize_form_type
from collectors.sec.slicer import (
    extract_8k_item_codes,
    is_text_exhibit,
    slice_filing_sections,
    strip_html_to_text,
)


SEC_FAIR_ACCESS_MAX_RPS: float = 10.0
DEFAULT_SEC_RPS: float = 8.0
SEC_COMPANY_TICKERS_URL: str = "https://www.sec.gov/files/company_tickers.json"
SEC_COMPANYFACTS_URL_TEMPLATE: str = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
_SEC_EASTERN_TZ = ZoneInfo("America/New_York")
logger = logging.getLogger("collectors.sec.client")


class TokenBucketRateLimiter:
    """Thread-safe token bucket enforcing SEC EDGAR Fair-Access request ceilings."""

    def __init__(
        self,
        *,
        max_requests_per_second: float = DEFAULT_SEC_RPS,
        burst: int = 1,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_requests_per_second <= 0.0 or max_requests_per_second > SEC_FAIR_ACCESS_MAX_RPS:
            raise ValueError(
                f"max_requests_per_second must be in (0, {SEC_FAIR_ACCESS_MAX_RPS}], "
                f"got {max_requests_per_second}"
            )
        if burst < 1:
            raise ValueError(f"burst must be >= 1, got {burst}")

        self._rate: float = float(max_requests_per_second)
        self._capacity: float = float(burst)
        self._tokens: float = float(burst)
        self._clock: Callable[[], float] = clock
        self._sleeper: Callable[[float], None] = sleeper
        self._last_refill: float = self._clock()
        self._lock = Lock()

    def _refill(self, now: float) -> None:
        elapsed = max(0.0, now - self._last_refill)
        if elapsed > 0.0:
            self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
            self._last_refill = now

    def acquire(self, tokens: float = 1.0) -> float:
        """Consume `tokens`, sleeping if needed to stay within the rate ceiling.

        Returns:
            Total sleep duration in seconds incurred while acquiring tokens.
        """
        if tokens <= 0.0 or tokens > self._capacity:
            raise ValueError(f"tokens must be in (0, {self._capacity}], got {tokens}")

        total_slept = 0.0
        while True:
            wait_seconds = 0.0
            with self._lock:
                now = self._clock()
                self._refill(now)
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return total_slept
                wait_seconds = (tokens - self._tokens) / self._rate
            self._sleeper(wait_seconds)
            total_slept += wait_seconds


@dataclass(frozen=True)
class RawSecExhibit:
    """Objective extracted exhibit payload prior to inline/sidecar diode packaging."""

    exhibit_type: str
    description: str
    filename: Optional[str]
    text: str


@dataclass(frozen=True)
class RawSecFiling:
    """Objective extracted SEC filing record prior to `SecFilingEnvelope` assembly."""

    accession_number: str
    cik: str
    ticker: Optional[str]
    company_name: str
    form_type: str
    filing_date: date
    accepted_at_utc: datetime
    items: Tuple[str, ...]
    headline: Optional[str]
    full_text: str
    raw_sections: Dict[str, str]
    exhibits: Tuple[RawSecExhibit, ...]
    source_url: Optional[str]


class HttpGetter(Protocol):
    """Minimal injectable HTTP GET transport returning raw response bytes."""

    def __call__(
        self,
        url: str,
        headers: Mapping[str, str],
        timeout_seconds: float,
    ) -> bytes: ...


class EdgarBackend(Protocol):
    """Minimal adapter boundary isolating `edgartools` from `EdgarClient`."""

    def configure(self, *, user_agent: str, local_data_dir: Optional[Path]) -> None: ...

    def fetch_company_filings(
        self,
        identifier: str,
        forms: Tuple[str, ...],
        *,
        start_date: Optional[date],
        end_date: Optional[date],
        limit: Optional[int],
    ) -> Sequence[Any]: ...


def _default_http_get(
    url: str,
    headers: Mapping[str, str],
    timeout_seconds: float,
) -> bytes:
    request = urllib.request.Request(url, headers=dict(headers), method="GET")
    with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
        payload: bytes = response.read()
        return payload


class _EdgartoolsBackend:
    """Lazy `edgartools` adapter failing fast if the `sec` extra is not installed."""

    def _import_edgar(self) -> Any:
        try:
            import edgar
        except ImportError as exc:
            raise RuntimeError(
                'edgartools is required for SEC filing downloads; install with `pip install "collectors[sec]"`'
            ) from exc
        return edgar

    def configure(self, *, user_agent: str, local_data_dir: Optional[Path]) -> None:
        edgar = self._import_edgar()
        edgar.set_identity(user_agent)
        if local_data_dir is not None and hasattr(edgar, "use_local_storage"):
            edgar.use_local_storage(str(local_data_dir))

    def fetch_company_filings(
        self,
        identifier: str,
        forms: Tuple[str, ...],
        *,
        start_date: Optional[date],
        end_date: Optional[date],
        limit: Optional[int],
    ) -> Sequence[Any]:
        edgar = self._import_edgar()
        company = edgar.Company(identifier)
        filter_kwargs: Dict[str, Any] = {"form": list(forms)}
        if start_date is not None or end_date is not None:
            start_str = start_date.isoformat() if start_date is not None else ""
            end_str = end_date.isoformat() if end_date is not None else ""
            filter_kwargs["date"] = f"{start_str}:{end_str}"
        filings = company.get_filings(**filter_kwargs)
        results: List[Any] = []
        for idx, filing in enumerate(filings):
            if limit is not None and idx >= limit:
                break
            results.append(filing)
        return results


def _parse_filing_date(raw_value: Any) -> date:
    if isinstance(raw_value, datetime):
        return raw_value.date()
    if isinstance(raw_value, date):
        return raw_value
    if isinstance(raw_value, str) and raw_value.strip():
        return date.fromisoformat(raw_value.strip()[:10])
    raise ValueError(f"Unsupported SEC filing_date value: {raw_value!r}")


def _normalize_edgar_acceptance_utc(raw_acceptance: Any, filing_date: date) -> datetime:
    """Normalize SEC acceptance timestamp strictly to UTC.

    - Timezone-aware datetimes / ISO strings convert directly to UTC.
    - Naive SEC EDGAR `ACCEPTANCE-DATETIME` values are interpreted in `America/New_York`
      (SEC EDGAR's statutory clock) and converted to UTC.
    - When absent on legacy filings, falls back conservatively to end-of-day UTC on `filing_date`
      to prevent look-ahead leakage without snapping to an exchange calendar.
    """
    if raw_acceptance is None or (isinstance(raw_acceptance, str) and not raw_acceptance.strip()):
        return datetime(filing_date.year, filing_date.month, filing_date.day, 23, 59, 59, tzinfo=timezone.utc)

    parsed: datetime
    if isinstance(raw_acceptance, datetime):
        parsed = raw_acceptance
    elif isinstance(raw_acceptance, str):
        cleaned = raw_acceptance.strip()
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        parsed = datetime.fromisoformat(cleaned)
    else:
        raise ValueError(f"Unsupported acceptance_datetime value: {raw_acceptance!r}")

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=_SEC_EASTERN_TZ).astimezone(timezone.utc)
    return ensure_utc_datetime(parsed)


def _extract_filing_text(filing_obj: Any) -> str:
    text_attr = getattr(filing_obj, "text", None)
    if callable(text_attr):
        raw = text_attr()
        if isinstance(raw, str) and raw.strip():
            return strip_html_to_text(raw)
    elif isinstance(text_attr, str) and text_attr.strip():
        return strip_html_to_text(text_attr)

    html_attr = getattr(filing_obj, "html", None)
    if callable(html_attr):
        raw_html = html_attr()
        if isinstance(raw_html, str) and raw_html.strip():
            return strip_html_to_text(raw_html)
    elif isinstance(html_attr, str) and html_attr.strip():
        return strip_html_to_text(html_attr)

    return ""


def _extract_filing_exhibits(
    filing_obj: Any,
    rate_limiter: TokenBucketRateLimiter,
) -> Tuple[RawSecExhibit, ...]:
    attachments = getattr(filing_obj, "attachments", None)
    if attachments is None:
        return ()

    raw_items = getattr(attachments, "exhibits", attachments)
    if not raw_items:
        return ()

    exhibits: List[RawSecExhibit] = []
    for attachment in raw_items:
        doc_type = str(
            getattr(attachment, "document_type", None)
            or getattr(attachment, "type", None)
            or ""
        ).strip()
        filename_val = getattr(attachment, "document", None) or getattr(attachment, "filename", None)
        filename = str(filename_val).strip() if filename_val else None
        if not doc_type or not is_text_exhibit(doc_type, filename):
            continue

        description = str(getattr(attachment, "description", "") or "").strip()
        rate_limiter.acquire()
        try:
            text = _extract_filing_text(attachment)
        except Exception as exc:
            logger.warning("Skipping unreadable SEC exhibit %s (%s): %s", doc_type, filename, exc)
            continue
        if not text:
            continue
        exhibits.append(
            RawSecExhibit(
                exhibit_type=doc_type.upper(),
                description=description,
                filename=filename,
                text=text,
            )
        )
    return tuple(exhibits)


class EdgarClient:
    """Stateless, Fair-Access SEC EDGAR client and public SEC JSON fetcher."""

    def __init__(
        self,
        *,
        user_agent: Optional[str] = None,
        local_data_dir: Optional[Path | str] = None,
        max_requests_per_second: float = DEFAULT_SEC_RPS,
        timeout_seconds: float = 30.0,
        rate_limiter: Optional[TokenBucketRateLimiter] = None,
        http_get: Optional[HttpGetter] = None,
        backend: Optional[EdgarBackend] = None,
    ) -> None:
        if timeout_seconds <= 0.0:
            raise ValueError("timeout_seconds must be positive")
        resolved_ua = user_agent.strip() if user_agent is not None else require_env("SEC_EDGAR_USER_AGENT")
        if not resolved_ua:
            raise ValueError("SEC_EDGAR_USER_AGENT must be a non-empty descriptive string")

        resolved_dir: Optional[Path]
        if local_data_dir is not None:
            resolved_dir = Path(local_data_dir)
        else:
            env_dir = optional_env("EDGAR_LOCAL_DATA_DIR")
            resolved_dir = Path(env_dir) if env_dir is not None else None

        self._user_agent: str = resolved_ua
        self._local_data_dir: Optional[Path] = resolved_dir
        self._timeout_seconds: float = timeout_seconds
        self._rate_limiter: TokenBucketRateLimiter = (
            rate_limiter
            if rate_limiter is not None
            else TokenBucketRateLimiter(max_requests_per_second=max_requests_per_second)
        )
        self._http_get: HttpGetter = http_get if http_get is not None else _default_http_get
        self._backend: EdgarBackend = backend if backend is not None else _EdgartoolsBackend()
        self._backend_configured: bool = False

    @property
    def user_agent(self) -> str:
        return self._user_agent

    def _sec_headers(self) -> Dict[str, str]:
        return {
            "User-Agent": self._user_agent,
            "Accept": "application/json",
            "Accept-Encoding": "identity",
        }

    def fetch_company_tickers_json(self) -> bytes:
        """Download official raw SEC `company_tickers.json` bytes under Fair-Access throttling."""
        self._rate_limiter.acquire()
        return self._http_get(SEC_COMPANY_TICKERS_URL, self._sec_headers(), self._timeout_seconds)

    def fetch_companyfacts_json(self, cik: str | int) -> bytes:
        """Download raw SEC XBRL `companyfacts/CIK{cik}.json` bytes under Fair-Access throttling."""
        canonical_cik = normalize_cik(cik)
        url = SEC_COMPANYFACTS_URL_TEMPLATE.format(cik=canonical_cik)
        self._rate_limiter.acquire()
        return self._http_get(url, self._sec_headers(), self._timeout_seconds)

    def fetch_filings(
        self,
        identifier: str | int,
        forms: Sequence[str | SECFormType],
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        limit: Optional[int] = None,
        include_exhibits: bool = True,
    ) -> List[RawSecFiling]:
        """Fetch raw untruncated SEC filings and text exhibits for `identifier` (ticker or CIK)."""
        normalized_forms = tuple(
            normalize_form_type(f.value if isinstance(f, SECFormType) else f)
            for f in forms
        )
        normalized_forms = tuple(f for f in normalized_forms if f)
        if not normalized_forms:
            raise ValueError("forms must contain at least one SEC form code")

        if not self._backend_configured:
            self._backend.configure(user_agent=self._user_agent, local_data_dir=self._local_data_dir)
            self._backend_configured = True

        clean_ident = str(identifier).strip()
        fallback_ticker = (
            clean_ident.upper().replace(".", "-")
            if clean_ident and not clean_ident.isdigit()
            else None
        )

        self._rate_limiter.acquire()
        raw_objects = self._backend.fetch_company_filings(
            clean_ident,
            normalized_forms,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )

        filings: List[RawSecFiling] = []
        for obj in raw_objects:
            accession = str(
                getattr(obj, "accession_no", None)
                or getattr(obj, "accession_number", "")
            ).strip()
            cik = normalize_cik(getattr(obj, "cik"))
            raw_ticker = getattr(obj, "ticker", None)
            ticker = (
                str(raw_ticker).strip().upper().replace(".", "-")
                if raw_ticker
                else fallback_ticker
            )
            company_name = str(
                getattr(obj, "company", None)
                or getattr(obj, "company_name", "")
            ).strip()
            form_code = normalize_form_type(getattr(obj, "form", None) or getattr(obj, "form_type", ""))
            f_date = _parse_filing_date(getattr(obj, "filing_date"))
            accepted_utc = _normalize_edgar_acceptance_utc(
                getattr(obj, "acceptance_datetime", None),
                f_date,
            )

            self._rate_limiter.acquire()
            full_text = _extract_filing_text(obj)
            raw_sections = slice_filing_sections(full_text, form_code)

            reported_items_raw = getattr(obj, "items", ()) or ()
            if isinstance(reported_items_raw, str):
                reported_items: Tuple[str, ...] = (reported_items_raw,)
            else:
                reported_items = tuple(str(i) for i in reported_items_raw)
            items = extract_8k_item_codes(full_text, reported_items) if form_code.startswith("8-K") else ()

            exhibits = (
                _extract_filing_exhibits(obj, self._rate_limiter)
                if include_exhibits
                else ()
            )
            source_url_val = getattr(obj, "filing_url", None) or getattr(obj, "url", None)
            source_url = str(source_url_val).strip() if source_url_val else None
            headline_val = getattr(obj, "headline", None)
            headline = str(headline_val).strip() if headline_val else None

            filings.append(
                RawSecFiling(
                    accession_number=accession,
                    cik=cik,
                    ticker=ticker,
                    company_name=company_name,
                    form_type=form_code,
                    filing_date=f_date,
                    accepted_at_utc=accepted_utc,
                    items=items,
                    headline=headline,
                    full_text=full_text,
                    raw_sections=raw_sections,
                    exhibits=exhibits,
                    source_url=source_url,
                )
            )
        return filings


__all__ = [
    "DEFAULT_SEC_RPS",
    "EdgarBackend",
    "EdgarClient",
    "HttpGetter",
    "RawSecExhibit",
    "RawSecFiling",
    "SEC_COMPANYFACTS_URL_TEMPLATE",
    "SEC_COMPANY_TICKERS_URL",
    "SEC_FAIR_ACCESS_MAX_RPS",
    "TokenBucketRateLimiter",
]
