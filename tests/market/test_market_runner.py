"""End-to-end offline tests for stateless market runner CLI & package exports (ADR-00006 Stage 6d)."""

from __future__ import annotations

from datetime import date, datetime, timezone
import gzip
from pathlib import Path
import struct

import pytest

from collectors.contracts.kafka import InMemoryPublisher
from collectors.contracts.staging import verify_staging_manifest
import collectors.market as market_pkg
from collectors.market import (
    IEX_PRICE_SCALE,
    IEX_TOPS_MSG_QUOTE_UPDATE,
    IEX_TOPS_MSG_TRADE_REPORT,
    RawDailyOhlcvRow,
    ingest_iex_pcap,
    load_market_ledger,
    make_ledger_key,
    resolve_symbol_allowlist,
    stage_yfinance_reference,
)
from collectors.market.runner import main as runner_main


def _write_sample_pcap_gz(dest: Path) -> Path:
    dt = datetime(2026, 1, 15, 14, 30, 5, tzinfo=timezone.utc)
    t0 = int(dt.timestamp() * 1_000_000_000)
    msgs = [
        struct.pack(
            "<BBq8sIqqI",
            IEX_TOPS_MSG_QUOTE_UPDATE,
            0,
            t0,
            b"AAPL    ",
            100,
            int(185.00 * IEX_PRICE_SCALE),
            int(185.10 * IEX_PRICE_SCALE),
            100,
        ),
        struct.pack(
            "<BBq8sIqq",
            IEX_TOPS_MSG_TRADE_REPORT,
            0,
            t0 + 1_000_000_000,
            b"AAPL    ",
            200,
            int(185.05 * IEX_PRICE_SCALE),
            1,
        ),
        struct.pack(
            "<BBq8sIqq",
            IEX_TOPS_MSG_TRADE_REPORT,
            0,
            t0 + 2_000_000_000,
            b"TSLA    ",
            150,
            int(240.00 * IEX_PRICE_SCALE),
            2,
        ),
    ]
    payload = b"".join(struct.pack("<H", len(m)) + m for m in msgs)
    iextp = struct.pack("<BBHIIHHqqq", 1, 0, 0x8003, 1, 1, len(payload), len(msgs), 0, 1, t0)
    udp_payload = iextp + payload
    udp_hdr = struct.pack("!HHHH", 10377, 10378, 8 + len(udp_payload), 0)
    ip_hdr = struct.pack(
        "!BBHHHBBH4s4s",
        0x45,
        0,
        20 + len(udp_hdr) + len(udp_payload),
        1,
        0,
        64,
        17,
        0,
        b"\x7f\x00\x00\x01",
        b"\xe9\xd7\x15\x01",
    )
    eth_hdr = struct.pack("!6s6sH", b"\x01" * 6, b"\x02" * 6, 0x0800)
    pkt = eth_hdr + ip_hdr + udp_hdr + udp_payload
    raw_pcap = (
        struct.pack("<IHHIIII", 0xA1B2C3D4, 2, 4, 0, 0, 65535, 1)
        + struct.pack("<IIII", 1_700_000_000, 0, len(pkt), len(pkt))
        + pkt
    )
    dest.write_bytes(gzip.compress(raw_pcap))
    return dest


def test_resolve_symbol_allowlist_from_cli_and_file(tmp_path: Path) -> None:
    assert resolve_symbol_allowlist() is None
    sym_file = tmp_path / "tickers.txt"
    sym_file.write_text("# Sample watchlist\naapl, msft\nGOOGL\naapl\n", encoding="utf-8")
    resolved = resolve_symbol_allowlist(["nvda, aapl"], sym_file)
    assert resolved == ("NVDA", "AAPL", "MSFT", "GOOGL")


def test_ingest_iex_pcap_e2e_ledger_idempotency_and_verified_raw_cleanup(tmp_path: Path) -> None:
    pcap_gz = _write_sample_pcap_gz(tmp_path / "20260115.pcap.gz")
    staging = tmp_path / "staging"
    ledger_file = tmp_path / "state" / "iex_ingest_ledger.json"
    pub = InMemoryPublisher()

    res = ingest_iex_pcap(
        pcap_gz,
        staging,
        batch_id="iex-20260115",
        trading_date=date(2026, 1, 15),
        bar_intervals=("1m", "1d"),
        symbols=("AAPL",),
        ledger_path=ledger_file,
        delete_raw_after_verify=True,
        publisher=pub,
    )
    assert res.manifest_path is not None
    assert res.total_bars == 2  # 1x 1m + 1x 1d for AAPL (TSLA excluded)
    assert res.skipped_intervals == ()
    assert res.raw_deleted is True
    assert not pcap_gz.exists()

    manifest = verify_staging_manifest(res.manifest_path, staging_root=staging)
    assert manifest.stream == "market"
    assert [a.record_count for a in manifest.artifacts] == [1, 1]
    assert len(pub.messages) == 2 and all(m.key == b"AAPL" for m in pub.messages)

    ledger = load_market_ledger(ledger_file)
    assert ledger.is_completed(make_ledger_key("iex_tops", date(2026, 1, 15), "1m"))
    assert ledger.is_completed(make_ledger_key("iex_tops", date(2026, 1, 15), "1d"))

    # Re-running with same ledger + trading_date is an idempotent no-op (even if dummy file exists)
    dummy_pcap = _write_sample_pcap_gz(tmp_path / "dummy.pcap.gz")
    noop = ingest_iex_pcap(
        dummy_pcap,
        staging,
        batch_id="iex-20260115-retry",
        trading_date=date(2026, 1, 15),
        bar_intervals=("1m", "1d"),
        ledger_path=ledger_file,
        delete_raw_after_verify=True,
    )
    assert noop.manifest_path is None
    assert noop.total_bars == 0
    assert noop.skipped_intervals == ("1m", "1d")
    assert noop.raw_deleted is False
    assert dummy_pcap.exists()


def test_ingest_iex_pcap_never_deletes_raw_on_empty_or_corrupt_capture(tmp_path: Path) -> None:
    empty_pcap = _write_sample_pcap_gz(tmp_path / "only_tsla.pcap.gz")
    staging = tmp_path / "staging"
    with pytest.raises(ValueError, match="No IEX TOPS market bars decoded"):
        ingest_iex_pcap(
            empty_pcap,
            staging,
            batch_id="empty-batch",
            symbols=("NVDA",),
            delete_raw_after_verify=True,
        )
    assert empty_pcap.exists()

    corrupt_pcap = tmp_path / "corrupt.pcap"
    corrupt_pcap.write_bytes(struct.pack("<I", 0xDEADBEEF) + b"\x00" * 20)
    with pytest.raises(ValueError, match="Unrecognized libpcap"):
        ingest_iex_pcap(corrupt_pcap, staging, batch_id="corrupt", delete_raw_after_verify=True)
    assert corrupt_pcap.exists()


def test_cli_iex_pcap_and_stage_yfinance_reference(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    pcap_gz = _write_sample_pcap_gz(tmp_path / "cli.pcap.gz")
    sym_file = tmp_path / "syms.txt"
    sym_file.write_text("AAPL\n", encoding="utf-8")
    staging = tmp_path / "cli_staging"
    ledger_file = tmp_path / "ledger.json"

    rc = runner_main(
        [
            "iex-pcap",
            "--pcap",
            str(pcap_gz),
            "--staging-root",
            str(staging),
            "--batch-id",
            "cli-iex",
            "--intervals",
            "1m,1d",
            "--symbols-file",
            str(sym_file),
            "--ledger-path",
            str(ledger_file),
            "--delete-raw",
        ]
    )
    assert rc == 0
    assert not pcap_gz.exists()
    captured = capsys.readouterr()
    assert "Staged 2 IEX market bars" in captured.out

    ref_staging = tmp_path / "ref_staging"
    ref_res = stage_yfinance_reference(
        ref_staging,
        symbols=("AAPL",),
        start_date=date(2026, 1, 15),
        end_date=date(2026, 1, 15),
        batch_id="ref-batch",
        fetcher=lambda syms, s, e, adj: [
            RawDailyOhlcvRow("AAPL", date(2026, 1, 15), 185.0, 186.5, 184.5, 186.0, 50_000)
        ],
    )
    assert ref_res.total_bars == 1
    assert verify_staging_manifest(ref_res.manifest_path, staging_root=ref_staging).stream == "market"
    assert hasattr(market_pkg, "ingest_iex_pcap")
