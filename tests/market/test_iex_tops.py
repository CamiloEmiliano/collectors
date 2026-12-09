"""Unit tests for pluggable IEX TOPS 1.6 PCAP decoder & multi-interval aggregator (ADR-00006 Stage 6b)."""

from __future__ import annotations

from datetime import date, datetime, timezone
import gzip
from pathlib import Path
import struct
from typing import Any, List, Sequence

import pytest

from collectors.market.iex_tops import (
    IEX_PRICE_SCALE,
    IEX_TOPS_MSG_QUOTE_UPDATE,
    IEX_TOPS_MSG_TRADE_REPORT,
    IEX_TOPS_MSG_TRADING_STATUS,
    IexEvent,
    IexHistArchiveEntry,
    IexHistCatalogClient,
    IexQuoteUpdateEvent,
    IexTradeEvent,
    IexTradingStatusEvent,
    StdlibIexTopsDecoder,
    aggregate_iex_events,
)


def _ns(dt: datetime) -> int:
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta = dt.astimezone(timezone.utc) - epoch
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


def _encode_quote_msg(
    ts_ns: int,
    symbol: str,
    bid_size: int,
    bid_price: float,
    ask_price: float,
    ask_size: int,
    flags: int = 0,
) -> bytes:
    return struct.pack(
        "<BBq8sIqqI",
        IEX_TOPS_MSG_QUOTE_UPDATE,
        flags,
        ts_ns,
        symbol.encode("ascii").ljust(8, b" "),
        bid_size,
        int(round(bid_price * IEX_PRICE_SCALE)),
        int(round(ask_price * IEX_PRICE_SCALE)),
        ask_size,
    )


def _encode_trade_msg(
    ts_ns: int,
    symbol: str,
    size: int,
    price: float,
    trade_id: int,
    flags: int = 0,
) -> bytes:
    return struct.pack(
        "<BBq8sIqq",
        IEX_TOPS_MSG_TRADE_REPORT,
        flags,
        ts_ns,
        symbol.encode("ascii").ljust(8, b" "),
        size,
        int(round(price * IEX_PRICE_SCALE)),
        trade_id,
    )


def _encode_status_msg(ts_ns: int, symbol: str, status: str, reason: str = "") -> bytes:
    return struct.pack(
        "<BBq8s4s",
        IEX_TOPS_MSG_TRADING_STATUS,
        ord(status),
        ts_ns,
        symbol.encode("ascii").ljust(8, b" "),
        reason.encode("ascii").ljust(4, b" ")[:4],
    )


def _encode_system_event_msg(ts_ns: int, event_code: str = "O") -> bytes:
    # IEX TOPS System Event (0x53): msg_type(1) + event_code(1) + ts(8) = 10 bytes
    return struct.pack("<BBq", 0x53, ord(event_code), ts_ns)


def _wrap_iextp_udp_packet(
    messages: Sequence[bytes],
    *,
    send_ts_ns: int,
    vlan_tag: bool = False,
) -> bytes:
    payload_parts = [struct.pack("<H", len(m)) + m for m in messages]
    payload = b"".join(payload_parts)
    iextp_hdr = struct.pack(
        "<BBHIIHHqqq",
        1,  # version
        0,  # reserved
        0x8003,  # TOPS 1.6 message protocol ID
        1,  # channel_id
        1,  # session_id
        len(payload),
        len(messages),
        0,  # stream_offset
        1,  # first_seq
        send_ts_ns,
    )
    udp_payload = iextp_hdr + payload
    udp_hdr = struct.pack("!HHHH", 10377, 10378, 8 + len(udp_payload), 0)
    ip_hdr = struct.pack(
        "!BBHHHBBH4s4s",
        0x45,
        0,
        20 + len(udp_hdr) + len(udp_payload),
        1,
        0,
        64,
        17,  # UDP
        0,
        b"\x7f\x00\x00\x01",
        b"\xe9\xd7\x15\x01",
    )
    if vlan_tag:
        eth_hdr = struct.pack("!6s6sHHH", b"\x01" * 6, b"\x02" * 6, 0x8100, 100, 0x0800)
    else:
        eth_hdr = struct.pack("!6s6sH", b"\x01" * 6, b"\x02" * 6, 0x0800)
    return eth_hdr + ip_hdr + udp_hdr + udp_payload


def _build_pcap_bytes(
    packets: Sequence[bytes],
    *,
    endian: str = "<",
    nanosecond: bool = False,
) -> bytes:
    magic = 0xA1B23C4D if nanosecond else 0xA1B2C3D4
    global_hdr = struct.pack(f"{endian}IHHIIII", magic, 2, 4, 0, 0, 65535, 1)
    chunks: List[bytes] = [global_hdr]
    for idx, pkt in enumerate(packets):
        pkt_hdr = struct.pack(f"{endian}IIII", 1_700_000_000 + idx, 0, len(pkt), len(pkt))
        chunks.append(pkt_hdr)
        chunks.append(pkt)
    return b"".join(chunks)


def test_stdlib_decoder_parses_gzip_vlan_unknown_msgs_and_filters_symbols(tmp_path: Path) -> None:
    t0 = _ns(datetime(2026, 1, 15, 14, 30, 5, tzinfo=timezone.utc))
    msgs_pkt1 = [
        _encode_system_event_msg(t0, "S"),  # unknown message type -> skipped cleanly
        _encode_quote_msg(t0 + 1_000_000_000, "AAPL", 200, 185.10, 185.20, 300),
        _encode_trade_msg(t0 + 2_000_000_000, "TSLA", 150, 240.00, 1001),
    ]
    msgs_pkt2 = [
        _encode_trade_msg(t0 + 5_000_000_000, "AAPL", 100, 185.15, 1002),
        _encode_status_msg(t0 + 6_000_000_000, "MSFT", "H", "LULD"),
    ]
    pkt1 = _wrap_iextp_udp_packet(msgs_pkt1, send_ts_ns=t0, vlan_tag=False)
    pkt2 = _wrap_iextp_udp_packet(msgs_pkt2, send_ts_ns=t0, vlan_tag=True)

    gz_path = tmp_path / "sample.pcap.gz"
    gz_path.write_bytes(gzip.compress(_build_pcap_bytes([pkt1, pkt2], endian="<", nanosecond=False)))

    decoder = StdlibIexTopsDecoder()
    all_events = list(decoder.iter_events(gz_path))
    assert len(all_events) == 4
    assert isinstance(all_events[0], IexQuoteUpdateEvent) and all_events[0].symbol == "AAPL"
    assert all_events[0].bid_price == pytest.approx(185.10)
    assert all_events[0].ask_price == pytest.approx(185.20)
    assert isinstance(all_events[1], IexTradeEvent) and all_events[1].symbol == "TSLA"
    assert isinstance(all_events[2], IexTradeEvent) and all_events[2].symbol == "AAPL"
    assert isinstance(all_events[3], IexTradingStatusEvent)
    assert all_events[3].symbol == "MSFT" and all_events[3].status == "H" and all_events[3].reason == "LULD"

    # Symbol allowlist drops TSLA early
    filtered = list(decoder.iter_events(gz_path, symbols={"aapl", "msft"}))
    assert [ev.symbol for ev in filtered] == ["AAPL", "AAPL", "MSFT"]

    # Also test uncompressed big-endian nanosecond PCAP variant
    raw_pcap = tmp_path / "sample_be_ns.pcap"
    raw_pcap.write_bytes(_build_pcap_bytes([pkt2], endian=">", nanosecond=True))
    be_events = list(decoder.iter_events(raw_pcap))
    assert [ev.symbol for ev in be_events] == ["AAPL", "MSFT"]


def test_stdlib_decoder_rejects_corrupt_or_truncated_pcap(tmp_path: Path) -> None:
    bad_path = tmp_path / "bad.pcap"
    bad_path.write_bytes(b"\x00\x01\x02")
    decoder = StdlibIexTopsDecoder()
    with pytest.raises(ValueError, match="Truncated libpcap global header"):
        list(decoder.iter_events(bad_path))


def test_aggregate_iex_events_multi_interval_twap_crossed_quotes_and_halt_bars() -> None:
    base = datetime(2026, 1, 15, 14, 30, 0, tzinfo=timezone.utc)
    ingest_ts = datetime(2026, 1, 15, 22, 5, 0, tzinfo=timezone.utc)
    b0 = _ns(base)

    events: List[IexEvent] = [
        # MSFT events emitted out of symbol order to test (symbol, ts_utc) sorting
        IexTradingStatusEvent(ts_ns=b0 + 15_000_000_000, symbol="MSFT", status="H", reason="T1"),
        # AAPL 14:30:00..14:31:00 minute: two trades, plus two quotes at t=10s (20s dur) & t=30s (30s dur)
        IexQuoteUpdateEvent(
            ts_ns=b0 + 10_000_000_000,
            symbol="AAPL",
            bid_size=100,
            bid_price=100.0,
            ask_price=100.2,
            ask_size=100,
            flags=0,
        ),
        IexTradeEvent(ts_ns=b0 + 12_000_000_000, symbol="AAPL", size=100, price=100.0, flags=0, trade_id=1),
        IexQuoteUpdateEvent(
            ts_ns=b0 + 30_000_000_000,
            symbol="AAPL",
            bid_size=100,
            bid_price=101.0,
            ask_price=100.8,  # crossed book inside 1m bucket
            ask_size=100,
            flags=0,
        ),
        IexTradeEvent(ts_ns=b0 + 45_000_000_000, symbol="AAPL", size=300, price=102.0, flags=0, trade_id=2),
        # AAPL next minute (14:31:00): quote-only bar (zero trades)
        IexQuoteUpdateEvent(
            ts_ns=b0 + 70_000_000_000,
            symbol="AAPL",
            bid_size=100,
            bid_price=101.5,
            ask_price=101.7,
            ask_size=100,
            flags=0,
        ),
    ]

    out = aggregate_iex_events(
        events,
        bar_intervals=("10s", "1m", "1d"),
        ingested_at_utc=ingest_ts,
    )
    assert set(out.keys()) == {"10s", "1m", "1d"}

    # Check 1m sorted bars: (AAPL 14:30, AAPL 14:31, MSFT 14:30)
    bars_1m = out["1m"]
    assert [(b.symbol, b.ts_utc) for b in bars_1m] == [
        ("AAPL", datetime(2026, 1, 15, 14, 30, tzinfo=timezone.utc)),
        ("AAPL", datetime(2026, 1, 15, 14, 31, tzinfo=timezone.utc)),
        ("MSFT", datetime(2026, 1, 15, 14, 30, tzinfo=timezone.utc)),
    ]

    aapl_m0 = bars_1m[0]
    assert aapl_m0.open == pytest.approx(100.0)
    assert aapl_m0.high == pytest.approx(102.0)
    assert aapl_m0.low == pytest.approx(100.0)
    assert aapl_m0.close == pytest.approx(102.0)
    assert aapl_m0.volume == 400
    assert aapl_m0.trade_count == 2
    assert aapl_m0.vwap == pytest.approx((100 * 100.0 + 300 * 102.0) / 400.0)
    # 20s @ 100.0 + 30s @ 101.0 = 100.6
    assert aapl_m0.twap_bid == pytest.approx(100.6)
    # 20s @ 100.2 + 30s @ 100.8 = 100.56
    assert aapl_m0.twap_ask == pytest.approx(100.56)
    # Spread_1 (20s): +0.2 / 100.1 * 10000; Spread_2 (30s): -0.2 / 100.9 * 10000 (crossed)
    expected_spread = (
        20.0 * ((0.2 / 100.1) * 10_000.0) + 30.0 * ((-0.2 / 100.9) * 10_000.0)
    ) / 50.0
    assert aapl_m0.mean_spread_bps == pytest.approx(expected_spread)
    assert aapl_m0.adjustment_basis == "unadjusted"

    # AAPL 14:31 quote-only bar: OHLC all None, quotes preserved
    aapl_m1 = bars_1m[1]
    assert aapl_m1.open is None and aapl_m1.close is None
    assert aapl_m1.trade_count == 0 and aapl_m1.volume == 0 and aapl_m1.vwap is None
    assert aapl_m1.twap_bid == pytest.approx(101.5)
    assert aapl_m1.twap_ask == pytest.approx(101.7)

    # MSFT 14:30 halt-only bar
    msft_m0 = bars_1m[2]
    assert msft_m0.open is None and msft_m0.halt_count == 1

    # Check 10s resolution produced finer buckets
    bars_10s = out["10s"]
    assert any(b.bar_interval == "10s" and b.symbol == "AAPL" for b in bars_10s)

    # Check 1d IEX bar covers full IEX 08:00-17:00 ET window in UTC (EST: 13:00-22:00 UTC)
    bars_1d = out["1d"]
    assert len(bars_1d) == 2
    assert bars_1d[0].symbol == "AAPL"
    assert bars_1d[0].ts_utc == datetime(2026, 1, 15, 13, 0, tzinfo=timezone.utc)
    assert bars_1d[0].ts_close_utc == datetime(2026, 1, 15, 22, 0, tzinfo=timezone.utc)


def test_iex_hist_catalog_client_lists_and_downloads_atomically(tmp_path: Path) -> None:
    seen_urls: List[str] = []

    def fake_get(url: str, timeout: float) -> Any:
        seen_urls.append(url)
        return {
            "20260115": [
                {"feed": "DEEP", "version": "1.0", "protocol": "IEXTP1", "link": "https://example.invalid/deep.gz", "size": 10},
                {"feed": "TOPS", "version": "1.6", "protocol": "IEXTP1", "link": "https://example.invalid/tops16.pcap.gz", "size": 2048},
            ]
        }

    def fake_download(url: str, dest: Path, timeout: float) -> None:
        dest.write_bytes(b"synthetic-pcap-gz-bytes")

    client = IexHistCatalogClient(http_get=fake_get, downloader=fake_download)
    entries = client.list_tops_archives(trading_date=date(2026, 1, 15))
    assert seen_urls == ["https://iextrading.com/api/1.0/hist?date=20260115"]
    assert entries == (
        IexHistArchiveEntry(
            trading_date=date(2026, 1, 15),
            feed="TOPS",
            version="1.6",
            protocol="IEXTP1",
            link="https://example.invalid/tops16.pcap.gz",
            size=2048,
        ),
    )

    out_path = client.download_archive(entries[0], tmp_path / "dl" / "tops16.pcap.gz")
    assert out_path.read_bytes() == b"synthetic-pcap-gz-bytes"
