"""GDELT 2.0 Events 61-column parser, masterfilelist index, and HTTP client (ADR-00011 Stage 11e)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
import hashlib
import io
import logging
import math
from pathlib import Path
import re
import time
from typing import (
    Callable,
    FrozenSet,
    Iterable,
    Iterator,
    List,
    Literal,
    Optional,
    Protocol,
    Tuple,
    cast,
)
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
import zipfile

from pydantic import ValidationError

from collectors.config import optional_env
from collectors.contracts.base import ensure_utc_datetime
from collectors.contracts.gdelt import GdeltEventEnvelope, QuadClass

logger = logging.getLogger("collectors.gdelt.events")

DEFAULT_GDELT_MASTERFILELIST_URL: str = "http://data.gdeltproject.org/gdeltv2/masterfilelist.txt"
DEFAULT_GDELT_TIMEOUT_SECONDS: float = 30.0
DEFAULT_GDELT_MAX_RETRIES: int = 3
DEFAULT_GDELT_BACKOFF_BASE_SECONDS: float = 1.0
GDELT_EVENTS_COLUMN_COUNT: int = 61

GdeltFileKind = Literal["export", "mentions", "gkg"]

_MASTERFILE_FILENAME_RE = re.compile(
    r"/(?P<ts>\d{14})\.(?P<kind>export|mentions|gkg)\.csv\.zip$",
    re.IGNORECASE,
)
_MD5_HEX_RE = re.compile(r"^[0-9a-fA-F]{32}$")
_RETRYABLE_STATUS_CODES: FrozenSet[int] = frozenset({429, 500, 502, 503, 504})


class GdeltHttpError(RuntimeError):
    """Raised when a GDELT HTTP download fails after retries."""

    def __init__(self, message: str, *, status_code: Optional[int] = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class GdeltChecksumError(ValueError):
    """Raised when downloaded GDELT archive bytes fail MD5 verification."""


class BytesHttpGetter(Protocol):
    """Injectable transport fetching raw bytes from an HTTP URL."""

    def __call__(self, url: str, timeout_seconds: float, /) -> bytes: ...


def resolve_masterfilelist_url(explicit_url: Optional[str] = None) -> str:
    """Resolve GDELT 2.0 masterfilelist URL from explicit arg, env override, or canonical default."""
    if explicit_url is not None:
        cleaned = explicit_url.strip()
        if not cleaned:
            raise ValueError("masterfilelist_url must be a non-empty URL when set")
        return cleaned
    override = optional_env("GDELT_MASTERFILELIST_URL")
    if override is not None:
        return override
    return DEFAULT_GDELT_MASTERFILELIST_URL


@dataclass(frozen=True)
class GdeltEventFilter:
    """Caller-supplied filter applied row-by-row during GDELT 2.0 Events streaming."""

    start_date: Optional[date] = None
    end_date: Optional[date] = None
    min_mentions: Optional[int] = None
    quad_classes: Optional[FrozenSet[QuadClass]] = None
    event_root_codes: Optional[FrozenSet[str]] = None
    country_codes: Optional[FrozenSet[str]] = None
    min_abs_goldstein: Optional[float] = None
    root_events_only: bool = False

    def __post_init__(self) -> None:
        if (
            self.start_date is not None
            and self.end_date is not None
            and self.start_date > self.end_date
        ):
            raise ValueError(
                f"start_date ({self.start_date.isoformat()}) must be <= end_date ({self.end_date.isoformat()})"
            )
        if self.min_mentions is not None and self.min_mentions < 0:
            raise ValueError(f"min_mentions must be >= 0, got {self.min_mentions}")
        if self.min_abs_goldstein is not None and (
            not math.isfinite(self.min_abs_goldstein) or self.min_abs_goldstein < 0.0
        ):
            raise ValueError(
                f"min_abs_goldstein must be a finite number >= 0.0, got {self.min_abs_goldstein}"
            )

    @classmethod
    def build(
        cls,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        min_mentions: Optional[int] = None,
        quad_classes: Optional[Iterable[int]] = None,
        event_root_codes: Optional[Iterable[str]] = None,
        country_codes: Optional[Iterable[str]] = None,
        min_abs_goldstein: Optional[float] = None,
        root_events_only: bool = False,
    ) -> GdeltEventFilter:
        resolved_quads: Optional[FrozenSet[QuadClass]] = None
        if quad_classes is not None:
            parsed_quads: List[QuadClass] = []
            for q in quad_classes:
                if q not in (1, 2, 3, 4):
                    raise ValueError(f"quad_classes values must be in 1..4, got {q!r}")
                parsed_quads.append(cast(QuadClass, int(q)))
            if not parsed_quads:
                raise ValueError("quad_classes must be non-empty when provided")
            resolved_quads = frozenset(parsed_quads)

        resolved_roots: Optional[FrozenSet[str]] = None
        if event_root_codes is not None:
            roots = frozenset(code.strip().upper() for code in event_root_codes if code.strip())
            if not roots:
                raise ValueError("event_root_codes must be non-empty when provided")
            resolved_roots = roots

        resolved_countries: Optional[FrozenSet[str]] = None
        if country_codes is not None:
            countries = frozenset(code.strip().upper() for code in country_codes if code.strip())
            if not countries:
                raise ValueError("country_codes must be non-empty when provided")
            resolved_countries = countries

        return cls(
            start_date=start_date,
            end_date=end_date,
            min_mentions=min_mentions,
            quad_classes=resolved_quads,
            event_root_codes=resolved_roots,
            country_codes=resolved_countries,
            min_abs_goldstein=min_abs_goldstein,
            root_events_only=root_events_only,
        )

    def matches(
        self,
        *,
        added_date: date,
        is_root_event: bool,
        event_root_code: str,
        quad_class: QuadClass,
        goldstein_scale: Optional[float],
        num_mentions: int,
        actor1_country_code: Optional[str],
        actor2_country_code: Optional[str],
        action_geo_country_code: Optional[str],
    ) -> bool:
        """Return True when a parsed GDELT 2.0 Events row satisfies all active filter criteria."""
        if self.start_date is not None and added_date < self.start_date:
            return False
        if self.end_date is not None and added_date > self.end_date:
            return False
        if self.root_events_only and not is_root_event:
            return False
        if self.min_mentions is not None and num_mentions < self.min_mentions:
            return False
        if self.quad_classes is not None and quad_class not in self.quad_classes:
            return False
        if self.event_root_codes is not None and event_root_code not in self.event_root_codes:
            return False
        if self.min_abs_goldstein is not None:
            if goldstein_scale is None or abs(goldstein_scale) < self.min_abs_goldstein:
                return False
        if self.country_codes is not None:
            row_countries = {
                c
                for c in (actor1_country_code, actor2_country_code, action_geo_country_code)
                if c is not None
            }
            if not (row_countries & self.country_codes):
                return False
        return True


@dataclass(frozen=True)
class GdeltMasterFileEntry:
    """Single archive record parsed from GDELT 2.0 `masterfilelist.txt`."""

    byte_size: int
    md5: str
    url: str
    timestamp_utc: datetime
    file_kind: GdeltFileKind


def _parse_gdelt_timestamp_14(raw: str) -> Optional[datetime]:
    cleaned = raw.strip()
    if len(cleaned) != 14 or not cleaned.isdigit():
        return None
    try:
        return datetime(
            int(cleaned[0:4]),
            int(cleaned[4:6]),
            int(cleaned[6:8]),
            int(cleaned[8:10]),
            int(cleaned[10:12]),
            int(cleaned[12:14]),
            tzinfo=timezone.utc,
        )
    except ValueError:
        return None


def _parse_sqldate(raw: str) -> Optional[str]:
    cleaned = raw.strip()
    if len(cleaned) != 8 or not cleaned.isdigit():
        return None
    try:
        parsed = date(int(cleaned[0:4]), int(cleaned[4:6]), int(cleaned[6:8]))
    except ValueError:
        return None
    return parsed.isoformat()


def parse_masterfilelist(
    text: str,
    *,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    file_kind: Optional[GdeltFileKind] = "export",
) -> Tuple[GdeltMasterFileEntry, ...]:
    """Parse GDELT 2.0 `masterfilelist.txt` entries filtered by file kind and UTC date range."""
    if start_date is not None and end_date is not None and start_date > end_date:
        raise ValueError(
            f"start_date ({start_date.isoformat()}) must be <= end_date ({end_date.isoformat()})"
        )

    entries: List[GdeltMasterFileEntry] = []
    for raw_line in text.splitlines():
        parts = raw_line.strip().split()
        if len(parts) < 3:
            continue
        size_raw, md5_raw, url_raw = parts[0], parts[1], parts[2]
        if not size_raw.isdigit() or not _MD5_HEX_RE.match(md5_raw):
            continue
        match = _MASTERFILE_FILENAME_RE.search(url_raw)
        if not match:
            continue
        kind = cast(GdeltFileKind, match.group("kind").lower())
        if file_kind is not None and kind != file_kind:
            continue
        ts_utc = _parse_gdelt_timestamp_14(match.group("ts"))
        if ts_utc is None:
            continue
        entry_date = ts_utc.date()
        if start_date is not None and entry_date < start_date:
            continue
        if end_date is not None and entry_date > end_date:
            continue
        entries.append(
            GdeltMasterFileEntry(
                byte_size=int(size_raw),
                md5=md5_raw.lower(),
                url=url_raw,
                timestamp_utc=ts_utc,
                file_kind=kind,
            )
        )

    entries.sort(key=lambda e: (e.timestamp_utc, e.file_kind, e.url))
    return tuple(entries)


def _opt_str(raw: str) -> Optional[str]:
    cleaned = raw.strip()
    return cleaned if cleaned else None


def _opt_upper(raw: str) -> Optional[str]:
    cleaned = raw.strip().upper()
    return cleaned if cleaned else None


def _opt_int(raw: str) -> Optional[int]:
    cleaned = raw.strip()
    if not cleaned:
        return None
    try:
        return int(cleaned)
    except ValueError:
        return None


def _opt_float(raw: str) -> Optional[float]:
    cleaned = raw.strip()
    if not cleaned:
        return None
    try:
        val = float(cleaned)
    except ValueError:
        return None
    return val if math.isfinite(val) else None


def parse_gdelt_events_tsv(
    lines: Iterable[str],
    *,
    event_filter: Optional[GdeltEventFilter] = None,
    ingested_at_utc: Optional[datetime] = None,
) -> Iterator[GdeltEventEnvelope]:
    """Stream canonical `GdeltEventEnvelope` records from 61-column GDELT 2.0 Events TSV lines."""
    ingested_ts = (
        ensure_utc_datetime(ingested_at_utc)
        if ingested_at_utc is not None
        else datetime.now(timezone.utc)
    )

    for line_no, raw_line in enumerate(lines, start=1):
        stripped = raw_line.rstrip("\r\n")
        if not stripped:
            continue
        cols = stripped.split("\t")
        if len(cols) < GDELT_EVENTS_COLUMN_COUNT:
            logger.debug(
                "Skipping GDELT row %d with %d columns (expected >= %d)",
                line_no,
                len(cols),
                GDELT_EVENTS_COLUMN_COUNT,
            )
            continue

        event_id = _opt_int(cols[0])
        event_date = _parse_sqldate(cols[1])
        added_at_utc = _parse_gdelt_timestamp_14(cols[59])
        quad_raw = _opt_int(cols[29])
        event_code = _opt_upper(cols[26])
        event_root_code = _opt_upper(cols[28])
        num_mentions = _opt_int(cols[31])
        num_sources = _opt_int(cols[32])
        num_articles = _opt_int(cols[33])

        if (
            event_id is None
            or event_id < 1
            or event_date is None
            or added_at_utc is None
            or quad_raw not in (1, 2, 3, 4)
            or event_code is None
            or event_root_code is None
            or num_mentions is None
            or num_mentions < 0
            or num_sources is None
            or num_sources < 0
            or num_articles is None
            or num_articles < 0
        ):
            logger.debug("Skipping malformed GDELT row %d (event_id=%r)", line_no, cols[0])
            continue

        is_root_event = cols[25].strip() == "1"
        quad_class = cast(QuadClass, quad_raw)
        goldstein_scale = _opt_float(cols[30])
        actor1_country = _opt_upper(cols[7])
        actor2_country = _opt_upper(cols[17])
        action_geo_country = _opt_upper(cols[53])

        if event_filter is not None and not event_filter.matches(
            added_date=added_at_utc.date(),
            is_root_event=is_root_event,
            event_root_code=event_root_code,
            quad_class=quad_class,
            goldstein_scale=goldstein_scale,
            num_mentions=num_mentions,
            actor1_country_code=actor1_country,
            actor2_country_code=actor2_country,
            action_geo_country_code=action_geo_country,
        ):
            continue

        geo_type = _opt_int(cols[51])
        if geo_type is not None and not (1 <= geo_type <= 5):
            geo_type = None

        try:
            env = GdeltEventEnvelope(
                global_event_id=event_id,
                event_date=event_date,
                added_at_utc=added_at_utc,
                ingested_at_utc=ingested_ts,
                actor1_code=_opt_upper(cols[5]),
                actor1_name=_opt_str(cols[6]),
                actor1_country_code=actor1_country,
                actor1_type_code=_opt_upper(cols[12]),
                actor2_code=_opt_upper(cols[15]),
                actor2_name=_opt_str(cols[16]),
                actor2_country_code=actor2_country,
                actor2_type_code=_opt_upper(cols[22]),
                is_root_event=is_root_event,
                event_code=event_code,
                event_base_code=_opt_upper(cols[27]),
                event_root_code=event_root_code,
                quad_class=quad_class,
                goldstein_scale=goldstein_scale,
                num_mentions=num_mentions,
                num_sources=num_sources,
                num_articles=num_articles,
                avg_tone=_opt_float(cols[34]),
                action_geo_type=geo_type,
                action_geo_fullname=_opt_str(cols[52]),
                action_geo_country_code=action_geo_country,
                action_geo_adm1_code=_opt_upper(cols[54]),
                action_geo_lat=_opt_float(cols[56]),
                action_geo_lon=_opt_float(cols[57]),
                source_url=_opt_str(cols[60]),
            )
        except ValidationError as exc:
            logger.debug("Skipping out-of-range GDELT row %d (event_id=%d): %s", line_no, event_id, exc)
            continue

        yield env


def parse_gdelt_events_zip(
    source: Path | str | bytes,
    *,
    event_filter: Optional[GdeltEventFilter] = None,
    ingested_at_utc: Optional[datetime] = None,
) -> Iterator[GdeltEventEnvelope]:
    """Stream `GdeltEventEnvelope`s from a `.export.CSV.zip` file, raw zip bytes, or plain TSV file."""
    ingested_ts = (
        ensure_utc_datetime(ingested_at_utc)
        if ingested_at_utc is not None
        else datetime.now(timezone.utc)
    )

    if isinstance(source, bytes):
        with zipfile.ZipFile(io.BytesIO(source)) as zf:
            for member in sorted(zf.namelist()):
                if member.endswith("/"):
                    continue
                with zf.open(member, "r") as raw_stream:
                    text_stream = io.TextIOWrapper(raw_stream, encoding="utf-8", errors="replace")
                    yield from parse_gdelt_events_tsv(
                        text_stream,
                        event_filter=event_filter,
                        ingested_at_utc=ingested_ts,
                    )
        return

    path = Path(source)
    if not path.is_file():
        raise FileNotFoundError(f"GDELT events archive not found: {path}")

    if path.suffix.lower() == ".zip":
        with zipfile.ZipFile(path, "r") as zf:
            for member in sorted(zf.namelist()):
                if member.endswith("/"):
                    continue
                with zf.open(member, "r") as raw_stream:
                    text_stream = io.TextIOWrapper(raw_stream, encoding="utf-8", errors="replace")
                    yield from parse_gdelt_events_tsv(
                        text_stream,
                        event_filter=event_filter,
                        ingested_at_utc=ingested_ts,
                    )
        return

    with path.open("r", encoding="utf-8", errors="replace") as handle:
        yield from parse_gdelt_events_tsv(
            handle,
            event_filter=event_filter,
            ingested_at_utc=ingested_ts,
        )


def _default_bytes_http_get(url: str, timeout_seconds: float, /) -> bytes:
    request = Request(url, headers={"User-Agent": "collectors-gdelt/0.1"})
    try:
        with urlopen(request, timeout=timeout_seconds) as response:
            data = response.read()
            if not isinstance(data, (bytes, bytearray)):
                raise GdeltHttpError(f"Unexpected non-bytes HTTP response from {url}")
            return bytes(data)
    except HTTPError as exc:
        raise GdeltHttpError(
            f"HTTP {exc.code} fetching {url}: {exc.reason}",
            status_code=exc.code,
        ) from exc
    except URLError as exc:
        raise GdeltHttpError(f"Network error fetching {url}: {exc.reason}") from exc


class GdeltHttpClient:
    """Stateless HTTP client for GDELT 2.0 `masterfilelist.txt` and 15-minute event archives."""

    def __init__(
        self,
        *,
        masterfilelist_url: Optional[str] = None,
        timeout_seconds: float = DEFAULT_GDELT_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_GDELT_MAX_RETRIES,
        backoff_base_seconds: float = DEFAULT_GDELT_BACKOFF_BASE_SECONDS,
        http_get: Optional[BytesHttpGetter] = None,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if timeout_seconds <= 0.0:
            raise ValueError(f"timeout_seconds must be positive, got {timeout_seconds}")
        if max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {max_retries}")
        if backoff_base_seconds < 0.0:
            raise ValueError(f"backoff_base_seconds must be >= 0.0, got {backoff_base_seconds}")

        self._masterfilelist_url = resolve_masterfilelist_url(masterfilelist_url)
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries
        self._backoff_base_seconds = backoff_base_seconds
        self._http_get: BytesHttpGetter = http_get or _default_bytes_http_get
        self._sleeper = sleeper

    @property
    def masterfilelist_url(self) -> str:
        return self._masterfilelist_url

    def _get_with_retry(self, url: str) -> bytes:
        attempt = 0
        while True:
            try:
                return self._http_get(url, self._timeout_seconds)
            except GdeltHttpError as exc:
                retryable = exc.status_code is None or exc.status_code in _RETRYABLE_STATUS_CODES
                if not retryable or attempt >= self._max_retries:
                    raise
                delay = self._backoff_base_seconds * (2**attempt)
                if delay > 0.0:
                    self._sleeper(delay)
                attempt += 1

    def fetch_masterfilelist(
        self,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        file_kind: Optional[GdeltFileKind] = "export",
    ) -> Tuple[GdeltMasterFileEntry, ...]:
        """Download and parse `masterfilelist.txt` filtered to the requested kind and UTC window."""
        raw = self._get_with_retry(self._masterfilelist_url)
        text = raw.decode("utf-8", errors="replace")
        return parse_masterfilelist(
            text,
            start_date=start_date,
            end_date=end_date,
            file_kind=file_kind,
        )

    def download_entry_bytes(
        self,
        entry: GdeltMasterFileEntry,
        *,
        verify_md5: bool = True,
    ) -> bytes:
        """Download a single `masterfilelist.txt` archive into memory and optionally verify MD5."""
        raw = self._get_with_retry(entry.url)
        if verify_md5:
            actual_md5 = hashlib.md5(raw).hexdigest().lower()
            if actual_md5 != entry.md5.lower():
                raise GdeltChecksumError(
                    f"MD5 mismatch for {entry.url}: expected {entry.md5.lower()}, got {actual_md5}"
                )
        return raw


__all__ = [
    "BytesHttpGetter",
    "DEFAULT_GDELT_BACKOFF_BASE_SECONDS",
    "DEFAULT_GDELT_MASTERFILELIST_URL",
    "DEFAULT_GDELT_MAX_RETRIES",
    "DEFAULT_GDELT_TIMEOUT_SECONDS",
    "GDELT_EVENTS_COLUMN_COUNT",
    "GdeltChecksumError",
    "GdeltEventFilter",
    "GdeltFileKind",
    "GdeltHttpClient",
    "GdeltHttpError",
    "GdeltMasterFileEntry",
    "parse_gdelt_events_tsv",
    "parse_gdelt_events_zip",
    "parse_masterfilelist",
    "resolve_masterfilelist_url",
]
