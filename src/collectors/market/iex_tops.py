"""Pluggable IEX TOPS 1.6 HIST PCAP decoder, multi-interval aggregator & catalog client (ADR-00006 Stage 6b).

Deprecated (ADR-00010): Active IEX TOPS collection is deprecated in favor of Massive
Consolidated U.S. SIP Level I. This module is retained frozen strictly for ADR-00006
compatibility and offline contract tests.

Decouples binary packet decoding behind `IexTopsDecoder` while providing a zero-build
streaming stdlib decoder (`StdlibIexTopsDecoder`) supporting gzipped and uncompressed
libpcap captures containing Ethernet/802.1Q/IPv4/UDP/IEX-TP frames and TOPS 1.6 messages
(`0x51` Quote Update, `0x54` Trade Report, `0x48` Trading Status).
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timezone
import gzip
import json
import logging
import os
from pathlib import Path
import struct
import tempfile
from typing import (
    AbstractSet,
    Any,
    Dict,
    FrozenSet,
    IO,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Tuple,
    Union,
)
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

from collectors.contracts.base import ensure_utc_datetime
from collectors.contracts.market import BarInterval, MarketBarEnvelope, bar_interval_duration
from collectors.contracts.venues import VenueCatalog, load_venue_catalog, session_bounds_utc


logger = logging.getLogger("collectors.market.iex_tops")

IEX_HIST_API_URL: str = "https://iextrading.com/api/1.0/hist"
IEX_PRICE_SCALE: float = 10_000.0
DEFAULT_IEX_FEED_VENUE: str = "iex_tops"
DEFAULT_HTTP_TIMEOUT_SECONDS: float = 30.0
DEFAULT_DOWNLOAD_CHUNK_BYTES: int = 1 << 20

IEX_TOPS_MSG_QUOTE_UPDATE: int = 0x51
IEX_TOPS_MSG_TRADE_REPORT: int = 0x54
IEX_TOPS_MSG_TRADING_STATUS: int = 0x48

_PCAP_GLOBAL_HDR_LEN = 24
_PCAP_PKT_HDR_LEN = 16
_ETH_HDR_LEN = 14
_VLAN_TPIDS = (0x8100, 0x88A8)
_ETHERTYPE_IPV4 = 0x0800
_IP_PROTO_UDP = 17
_UDP_HDR_LEN = 8
_IEXTP_HDR_LEN = 40

_IEXTP_STRUCT = struct.Struct("<BBHIIHHqqq")
_MSG_LEN_STRUCT = struct.Struct("<H")
_QUOTE_UPDATE_STRUCT = struct.Struct("<BBq8sIqqI")
_TRADE_REPORT_STRUCT = struct.Struct("<BBq8sIqq")
_TRADING_STATUS_STRUCT = struct.Struct("<BBq8s4s")

_NY_TZ = ZoneInfo("America/New_York")


@dataclass(frozen=True)
class IexTradeEvent:
    """Decoded IEX TOPS 1.6 Trade Report (`0x54`)."""

    ts_ns: int
    symbol: str
    size: int
    price: float
    flags: int
    trade_id: int


@dataclass(frozen=True)
class IexQuoteUpdateEvent:
    """Decoded IEX TOPS 1.6 Quote Update (`0x51`)."""

    ts_ns: int
    symbol: str
    bid_size: int
    bid_price: float
    ask_price: float
    ask_size: int
    flags: int


@dataclass(frozen=True)
class IexTradingStatusEvent:
    """Decoded IEX TOPS 1.6 Trading Status (`0x48`)."""

    ts_ns: int
    symbol: str
    status: str
    reason: str


IexEvent = Union[IexTradeEvent, IexQuoteUpdateEvent, IexTradingStatusEvent]


@dataclass(frozen=True)
class IexHistArchiveEntry:
    """Metadata descriptor for a historical IEX TOPS 1.6 capture returned by IEX HIST API."""

    trading_date: date
    feed: str
    version: str
    protocol: str
    link: str
    size: int


class IexTopsDecoder(Protocol):
    """Pluggable decoder seam for streaming IEX TOPS 1.6 events from raw capture files."""

    def iter_events(
        self,
        pcap_path: Path,
        *,
        symbols: Optional[AbstractSet[str]] = None,
    ) -> Iterator[IexEvent]: ...


class JsonHttpGetter(Protocol):
    """Minimal injectable HTTP GET JSON transport for offline catalog testing."""

    def __call__(self, url: str, timeout_seconds: float, /) -> Any: ...


class ArchiveDownloader(Protocol):
    """Injectable binary file downloader `(url, dest_path, timeout_seconds) -> None`."""

    def __call__(self, url: str, dest_path: Path, timeout_seconds: float, /) -> None: ...


def _normalize_symbol_allowlist(symbols: Optional[AbstractSet[str]]) -> Optional[FrozenSet[str]]:
    if symbols is None:
        return None
    cleaned = frozenset(sym.strip().upper() for sym in symbols if sym.strip())
    return cleaned


def _decode_symbol(raw: bytes) -> str:
    return raw.rstrip(b"\x00 ").decode("ascii", errors="replace").strip().upper()


def _read_exact(stream: Union[IO[bytes], gzip.GzipFile], size: int) -> bytes:
    buf = stream.read(size)
    if len(buf) < size:
        chunks = [buf] if buf else []
        remaining = size - len(buf)
        while remaining > 0:
            part = stream.read(remaining)
            if not part:
                break
            chunks.append(part)
            remaining -= len(part)
        return b"".join(chunks)
    return buf


def _open_pcap_stream(pcap_path: Path) -> Union[IO[bytes], gzip.GzipFile]:
    with pcap_path.open("rb") as probe:
        magic = probe.read(2)
    if magic == b"\x1f\x8b":
        return gzip.open(pcap_path, "rb")
    return pcap_path.open("rb")


def _extract_udp_payload(packet: bytes, linktype: int) -> Optional[memoryview]:
    view = memoryview(packet)
    offset = 0

    if linktype == 1:
        if len(view) < _ETH_HDR_LEN:
            return None
        ethertype = struct.unpack_from("!H", view, 12)[0]
        offset = _ETH_HDR_LEN
        while ethertype in _VLAN_TPIDS:
            if len(view) < offset + 4:
                return None
            ethertype = struct.unpack_from("!H", view, offset + 2)[0]
            offset += 4
        if ethertype != _ETHERTYPE_IPV4:
            return None
    elif linktype == 101:
        if not view:
            return None
        if (view[0] >> 4) != 4:
            return None
    else:
        raise ValueError(f"Unsupported pcap linktype {linktype}; expected Ethernet (1) or Raw IP (101)")

    if len(view) < offset + 20:
        return None
    ver_ihl = view[offset]
    version = ver_ihl >> 4
    ihl = (ver_ihl & 0x0F) * 4
    if version != 4 or ihl < 20 or len(view) < offset + ihl + _UDP_HDR_LEN:
        return None
    proto = view[offset + 9]
    if proto != _IP_PROTO_UDP:
        return None

    udp_offset = offset + ihl
    _, _, udp_len, _ = struct.unpack_from("!HHHH", view, udp_offset)
    payload_start = udp_offset + _UDP_HDR_LEN
    if udp_len >= _UDP_HDR_LEN and payload_start + (udp_len - _UDP_HDR_LEN) <= len(view):
        payload_end = payload_start + (udp_len - _UDP_HDR_LEN)
        return view[payload_start:payload_end]
    return view[payload_start:]


class StdlibIexTopsDecoder:
    """Streaming pure-Python stdlib libpcap + IEX-TP + TOPS 1.6 decoder (`gzip` + `struct`)."""

    def iter_events(
        self,
        pcap_path: Path,
        *,
        symbols: Optional[AbstractSet[str]] = None,
    ) -> Iterator[IexEvent]:
        allowlist = _normalize_symbol_allowlist(symbols)
        if allowlist is not None and not allowlist:
            return

        with _open_pcap_stream(pcap_path) as stream:
            global_hdr = _read_exact(stream, _PCAP_GLOBAL_HDR_LEN)
            if len(global_hdr) != _PCAP_GLOBAL_HDR_LEN:
                raise ValueError(
                    f"Truncated libpcap global header in {pcap_path.name}: expected {_PCAP_GLOBAL_HDR_LEN} bytes, got {len(global_hdr)}"
                )

            magic_le = struct.unpack_from("<I", global_hdr, 0)[0]
            magic_be = struct.unpack_from(">I", global_hdr, 0)[0]
            if magic_le in (0xA1B2C3D4, 0xA1B23C4D):
                endian = "<"
            elif magic_be in (0xA1B2C3D4, 0xA1B23C4D):
                endian = ">"
            else:
                raise ValueError(
                    f"Unrecognized libpcap magic bytes in {pcap_path.name}: {global_hdr[:4].hex()}"
                )

            _, _, _, _, _, _, linktype = struct.unpack(f"{endian}IHHIIII", global_hdr)
            if linktype not in (1, 101):
                raise ValueError(
                    f"Unsupported libpcap linktype {linktype} in {pcap_path.name}; expected 1 or 101"
                )
            pkt_hdr_struct = struct.Struct(f"{endian}IIII")

            while True:
                pkt_hdr = _read_exact(stream, _PCAP_PKT_HDR_LEN)
                if not pkt_hdr:
                    break
                if len(pkt_hdr) != _PCAP_PKT_HDR_LEN:
                    raise ValueError(
                        f"Truncated libpcap packet header in {pcap_path.name}: got {len(pkt_hdr)} bytes"
                    )
                _, _, incl_len, _ = pkt_hdr_struct.unpack(pkt_hdr)
                pkt_data = _read_exact(stream, incl_len)
                if len(pkt_data) != incl_len:
                    raise ValueError(
                        f"Truncated libpcap packet payload in {pcap_path.name}: expected {incl_len} bytes, got {len(pkt_data)}"
                    )

                payload = _extract_udp_payload(pkt_data, linktype)
                if payload is None or len(payload) < _IEXTP_HDR_LEN:
                    continue

                (
                    tp_version,
                    _,
                    _,
                    _,
                    _,
                    tp_payload_len,
                    msg_count,
                    _,
                    _,
                    _,
                ) = _IEXTP_STRUCT.unpack_from(payload, 0)
                if tp_version != 1 or msg_count == 0:
                    continue

                pos = _IEXTP_HDR_LEN
                limit = (
                    min(len(payload), _IEXTP_HDR_LEN + tp_payload_len)
                    if tp_payload_len > 0
                    else len(payload)
                )

                for _ in range(msg_count):
                    if pos + 2 > limit:
                        break
                    (msg_len,) = _MSG_LEN_STRUCT.unpack_from(payload, pos)
                    pos += 2
                    if msg_len == 0 or pos + msg_len > limit:
                        break
                    msg = payload[pos : pos + msg_len]
                    pos += msg_len

                    msg_type = msg[0]
                    if msg_type == IEX_TOPS_MSG_QUOTE_UPDATE and msg_len >= _QUOTE_UPDATE_STRUCT.size:
                        _, flags, ts_ns, sym_raw, bid_sz, bid_raw, ask_raw, ask_sz = (
                            _QUOTE_UPDATE_STRUCT.unpack_from(msg, 0)
                        )
                        sym = _decode_symbol(sym_raw)
                        if not sym or (allowlist is not None and sym not in allowlist):
                            continue
                        yield IexQuoteUpdateEvent(
                            ts_ns=ts_ns,
                            symbol=sym,
                            bid_size=bid_sz,
                            bid_price=bid_raw / IEX_PRICE_SCALE,
                            ask_price=ask_raw / IEX_PRICE_SCALE,
                            ask_size=ask_sz,
                            flags=flags,
                        )
                    elif msg_type == IEX_TOPS_MSG_TRADE_REPORT and msg_len >= _TRADE_REPORT_STRUCT.size:
                        _, flags, ts_ns, sym_raw, size, price_raw, trade_id = (
                            _TRADE_REPORT_STRUCT.unpack_from(msg, 0)
                        )
                        sym = _decode_symbol(sym_raw)
                        if not sym or (allowlist is not None and sym not in allowlist):
                            continue
                        yield IexTradeEvent(
                            ts_ns=ts_ns,
                            symbol=sym,
                            size=size,
                            price=price_raw / IEX_PRICE_SCALE,
                            flags=flags,
                            trade_id=trade_id,
                        )
                    elif (
                        msg_type == IEX_TOPS_MSG_TRADING_STATUS
                        and msg_len >= _TRADING_STATUS_STRUCT.size
                    ):
                        _, status_byte, ts_ns, sym_raw, reason_raw = (
                            _TRADING_STATUS_STRUCT.unpack_from(msg, 0)
                        )
                        sym = _decode_symbol(sym_raw)
                        if not sym or (allowlist is not None and sym not in allowlist):
                            continue
                        yield IexTradingStatusEvent(
                            ts_ns=ts_ns,
                            symbol=sym,
                            status=chr(status_byte).upper(),
                            reason=reason_raw.rstrip(b"\x00 ").decode("ascii", errors="replace").strip(),
                        )


@dataclass
class _BucketAccumulator:
    ts_utc: datetime
    ts_close_utc: datetime
    bucket_start_ns: int
    bucket_end_ns: int
    open_px: Optional[float] = None
    open_ts_ns: int = 0
    high_px: Optional[float] = None
    low_px: Optional[float] = None
    close_px: Optional[float] = None
    close_ts_ns: int = -1
    volume: int = 0
    trade_count: int = 0
    notional_sum: float = 0.0
    quotes: Optional[List[Tuple[int, float, float]]] = None
    halt_count: int = 0

    def add_trade(self, ev: IexTradeEvent) -> None:
        if ev.price <= 0.0 or ev.size <= 0:
            return
        if self.open_px is None or ev.ts_ns < self.open_ts_ns:
            self.open_px = ev.price
            self.open_ts_ns = ev.ts_ns
        if self.close_px is None or ev.ts_ns >= self.close_ts_ns:
            self.close_px = ev.price
            self.close_ts_ns = ev.ts_ns
        self.high_px = ev.price if self.high_px is None else max(self.high_px, ev.price)
        self.low_px = ev.price if self.low_px is None else min(self.low_px, ev.price)
        self.volume += ev.size
        self.trade_count += 1
        self.notional_sum += ev.price * ev.size

    def add_quote(self, ev: IexQuoteUpdateEvent) -> None:
        if self.quotes is None:
            self.quotes = []
        self.quotes.append((ev.ts_ns, ev.bid_price, ev.ask_price))

    def add_status(self, ev: IexTradingStatusEvent) -> None:
        if ev.status in {"H", "P"}:
            self.halt_count += 1

    def _compute_quote_metrics(
        self,
    ) -> Tuple[Optional[float], Optional[float], Optional[float]]:
        if not self.quotes:
            return None, None, None

        ordered = sorted(self.quotes, key=lambda q: q[0])
        bid_weighted_sum = 0.0
        bid_weight_ns = 0
        bid_simple_sum = 0.0
        bid_simple_count = 0

        ask_weighted_sum = 0.0
        ask_weight_ns = 0
        ask_simple_sum = 0.0
        ask_simple_count = 0

        spread_weighted_sum = 0.0
        spread_weight_ns = 0
        spread_simple_sum = 0.0
        spread_simple_count = 0

        for idx, (q_ns, bid_px, ask_px) in enumerate(ordered):
            next_ns = ordered[idx + 1][0] if idx + 1 < len(ordered) else self.bucket_end_ns
            eff_start = max(self.bucket_start_ns, q_ns)
            eff_end = min(self.bucket_end_ns, next_ns)
            dur_ns = max(0, eff_end - eff_start)

            if bid_px > 0.0:
                bid_simple_sum += bid_px
                bid_simple_count += 1
                if dur_ns > 0:
                    bid_weighted_sum += bid_px * dur_ns
                    bid_weight_ns += dur_ns

            if ask_px > 0.0:
                ask_simple_sum += ask_px
                ask_simple_count += 1
                if dur_ns > 0:
                    ask_weighted_sum += ask_px * dur_ns
                    ask_weight_ns += dur_ns

            if bid_px > 0.0 and ask_px > 0.0:
                mid = 0.5 * (bid_px + ask_px)
                spread_bps = ((ask_px - bid_px) / mid) * 10_000.0
                spread_simple_sum += spread_bps
                spread_simple_count += 1
                if dur_ns > 0:
                    spread_weighted_sum += spread_bps * dur_ns
                    spread_weight_ns += dur_ns

        twap_bid = (
            bid_weighted_sum / bid_weight_ns
            if bid_weight_ns > 0
            else (bid_simple_sum / bid_simple_count if bid_simple_count > 0 else None)
        )
        twap_ask = (
            ask_weighted_sum / ask_weight_ns
            if ask_weight_ns > 0
            else (ask_simple_sum / ask_simple_count if ask_simple_count > 0 else None)
        )
        mean_spread_bps = (
            spread_weighted_sum / spread_weight_ns
            if spread_weight_ns > 0
            else (spread_simple_sum / spread_simple_count if spread_simple_count > 0 else None)
        )
        return twap_bid, twap_ask, mean_spread_bps

    def to_envelope(
        self,
        *,
        symbol: str,
        bar_interval: BarInterval,
        feed_venue: str,
        ingested_at_utc: datetime,
    ) -> Optional[MarketBarEnvelope]:
        twap_bid, twap_ask, mean_spread_bps = self._compute_quote_metrics()
        if self.trade_count == 0 and twap_bid is None and twap_ask is None and self.halt_count == 0:
            return None

        vwap = (self.notional_sum / self.volume) if self.volume > 0 else None
        return MarketBarEnvelope(
            symbol=symbol,
            bar_interval=bar_interval,
            ts_utc=self.ts_utc,
            ts_close_utc=self.ts_close_utc,
            open=self.open_px,
            high=self.high_px,
            low=self.low_px,
            close=self.close_px,
            volume=self.volume,
            vwap=vwap,
            trade_count=self.trade_count,
            twap_bid=twap_bid,
            twap_ask=twap_ask,
            mean_spread_bps=mean_spread_bps,
            halt_count=self.halt_count,
            feed_venue=feed_venue,
            adjustment_basis="unadjusted",
            ingested_at_utc=ingested_at_utc,
        )


def _datetime_to_ns(dt: datetime) -> int:
    utc_dt = ensure_utc_datetime(dt)
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta = utc_dt - epoch
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


def _bucket_bounds_for_event(
    ts_ns: int,
    interval: BarInterval,
    *,
    catalog: VenueCatalog,
) -> Tuple[datetime, datetime, int, int]:
    if interval != "1d":
        td = bar_interval_duration(interval)
        interval_ns = int(td.total_seconds()) * 1_000_000_000
        bucket_start_ns = (ts_ns // interval_ns) * interval_ns
        bucket_end_ns = bucket_start_ns + interval_ns
        sec_open, nsec_open = divmod(bucket_start_ns, 1_000_000_000)
        ts_utc = datetime.fromtimestamp(sec_open, tz=timezone.utc).replace(
            microsecond=nsec_open // 1_000
        )
        ts_close_utc = ts_utc + td
        return ts_utc, ts_close_utc, bucket_start_ns, bucket_end_ns

    sec, nsec = divmod(ts_ns, 1_000_000_000)
    ev_utc = datetime.fromtimestamp(sec, tz=timezone.utc).replace(microsecond=nsec // 1_000)
    local_date = ev_utc.astimezone(_NY_TZ).date()
    ts_utc, ts_close_utc = session_bounds_utc("iex", local_date, session_name=None, catalog=catalog)
    return ts_utc, ts_close_utc, _datetime_to_ns(ts_utc), _datetime_to_ns(ts_close_utc)


def aggregate_iex_events(
    events: Iterable[IexEvent],
    *,
    bar_intervals: Sequence[BarInterval] = ("1m",),
    ingested_at_utc: Optional[datetime] = None,
    feed_venue: str = DEFAULT_IEX_FEED_VENUE,
    catalog: Optional[VenueCatalog] = None,
) -> Dict[BarInterval, Tuple[MarketBarEnvelope, ...]]:
    """Aggregate streaming IEX TOPS 1.6 events into one or more `BarInterval` bar sets."""
    if not bar_intervals:
        raise ValueError("bar_intervals must contain at least one BarInterval")
    intervals = tuple(dict.fromkeys(bar_intervals))
    for iv in intervals:
        bar_interval_duration(iv)

    venue_clean = feed_venue.strip().lower()
    if not venue_clean:
        raise ValueError("feed_venue must be a non-empty string")

    ingest_ts = (
        ensure_utc_datetime(ingested_at_utc)
        if ingested_at_utc is not None
        else datetime.now(timezone.utc)
    )
    resolved_catalog = catalog if catalog is not None else load_venue_catalog()

    buckets: Dict[BarInterval, Dict[Tuple[str, datetime], _BucketAccumulator]] = {
        iv: {} for iv in intervals
    }

    for ev in events:
        if ev.ts_ns < 0:
            continue
        sym = ev.symbol.strip().upper()
        if not sym:
            continue

        for iv in intervals:
            ts_utc, ts_close_utc, b_start_ns, b_end_ns = _bucket_bounds_for_event(
                ev.ts_ns, iv, catalog=resolved_catalog
            )
            key = (sym, ts_utc)
            iv_map = buckets[iv]
            acc = iv_map.get(key)
            if acc is None:
                acc = _BucketAccumulator(
                    ts_utc=ts_utc,
                    ts_close_utc=ts_close_utc,
                    bucket_start_ns=b_start_ns,
                    bucket_end_ns=b_end_ns,
                )
                iv_map[key] = acc

            if isinstance(ev, IexTradeEvent):
                acc.add_trade(ev)
            elif isinstance(ev, IexQuoteUpdateEvent):
                acc.add_quote(ev)
            else:
                acc.add_status(ev)

    result: Dict[BarInterval, Tuple[MarketBarEnvelope, ...]] = {}
    for iv in intervals:
        envelopes: List[MarketBarEnvelope] = []
        for (sym, _), acc in sorted(buckets[iv].items(), key=lambda item: item[0]):
            env = acc.to_envelope(
                symbol=sym,
                bar_interval=iv,
                feed_venue=venue_clean,
                ingested_at_utc=ingest_ts,
            )
            if env is not None:
                envelopes.append(env)
        result[iv] = tuple(envelopes)
    return result


def _default_json_http_get(url: str, timeout_seconds: float, /) -> Any:
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _default_archive_downloader(url: str, dest_path: Path, timeout_seconds: float, /) -> None:
    req = urllib.request.Request(url)
    with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
        with dest_path.open("wb") as out:
            while True:
                chunk = resp.read(DEFAULT_DOWNLOAD_CHUNK_BYTES)
                if not chunk:
                    break
                out.write(chunk)
            out.flush()
            os.fsync(out.fileno())


def _parse_hist_date(raw_key: str) -> date:
    text = raw_key.strip()
    if len(text) == 8 and text.isdigit():
        return date(int(text[0:4]), int(text[4:6]), int(text[6:8]))
    return date.fromisoformat(text)


class IexHistCatalogClient:
    """Client for listing and atomically downloading IEX TOPS 1.6 HIST PCAP captures."""

    def __init__(
        self,
        *,
        api_url: str = IEX_HIST_API_URL,
        timeout_seconds: float = DEFAULT_HTTP_TIMEOUT_SECONDS,
        http_get: Optional[JsonHttpGetter] = None,
        downloader: Optional[ArchiveDownloader] = None,
    ) -> None:
        cleaned_url = api_url.strip()
        if not cleaned_url:
            raise ValueError("api_url must be non-empty")
        if timeout_seconds <= 0.0:
            raise ValueError("timeout_seconds must be positive")
        self._api_url = cleaned_url
        self._timeout_seconds = timeout_seconds
        self._http_get = http_get or _default_json_http_get
        self._downloader = downloader or _default_archive_downloader

    def list_tops_archives(
        self,
        *,
        trading_date: Optional[date] = None,
    ) -> Tuple[IexHistArchiveEntry, ...]:
        """List available TOPS 1.6 PCAP entries from the IEX HIST metadata endpoint."""
        target_url = self._api_url
        if trading_date is not None:
            sep = "&" if "?" in target_url else "?"
            query = urllib.parse.urlencode({"date": trading_date.strftime("%Y%m%d")})
            target_url = f"{target_url}{sep}{query}"

        payload = self._http_get(target_url, self._timeout_seconds)
        entries: List[IexHistArchiveEntry] = []

        if isinstance(payload, Mapping):
            items_iter: Iterable[Tuple[date, Sequence[Any]]] = (
                (_parse_hist_date(str(date_key)), feed_list)
                for date_key, feed_list in payload.items()
                if isinstance(feed_list, list)
            )
        elif isinstance(payload, list):
            if trading_date is None:
                raise ValueError("List-shaped IEX HIST response requires explicit trading_date")
            items_iter = ((trading_date, payload),)
        else:
            raise ValueError(f"Unexpected IEX HIST JSON response type: {type(payload).__name__}")

        for entry_date, feed_list in items_iter:
            for item in feed_list:
                if not isinstance(item, Mapping):
                    continue
                feed = str(item.get("feed", "")).strip().upper()
                version = str(item.get("version", "")).strip()
                if feed != "TOPS" or version != "1.6":
                    continue
                link = str(item.get("link", "")).strip()
                if not link:
                    continue
                protocol = str(item.get("protocol", "")).strip() or "IEXTP1"
                raw_size = item.get("size", 0)
                size = int(raw_size) if raw_size is not None else 0
                entries.append(
                    IexHistArchiveEntry(
                        trading_date=entry_date,
                        feed=feed,
                        version=version,
                        protocol=protocol,
                        link=link,
                        size=max(0, size),
                    )
                )

        entries.sort(key=lambda e: (e.trading_date, e.link))
        return tuple(entries)

    def download_archive(self, entry: IexHistArchiveEntry, dest_path: Path | str) -> Path:
        """Download `entry.link` atomically to `dest_path` via same-directory temp file + replace."""
        dest = Path(dest_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp_path: Optional[Path] = None
        try:
            with tempfile.NamedTemporaryFile(
                dir=dest.parent,
                prefix=f".tmp-{dest.name}-",
                delete=False,
            ) as handle:
                tmp_path = Path(handle.name)
            self._downloader(entry.link, tmp_path, self._timeout_seconds)
            os.replace(tmp_path, dest)
            tmp_path = None
        finally:
            if tmp_path is not None and tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
        return dest


__all__ = [
    "ArchiveDownloader",
    "DEFAULT_IEX_FEED_VENUE",
    "IEX_HIST_API_URL",
    "IEX_PRICE_SCALE",
    "IEX_TOPS_MSG_QUOTE_UPDATE",
    "IEX_TOPS_MSG_TRADE_REPORT",
    "IEX_TOPS_MSG_TRADING_STATUS",
    "IexEvent",
    "IexHistArchiveEntry",
    "IexHistCatalogClient",
    "IexQuoteUpdateEvent",
    "IexTopsDecoder",
    "IexTradeEvent",
    "IexTradingStatusEvent",
    "JsonHttpGetter",
    "StdlibIexTopsDecoder",
    "aggregate_iex_events",
]
