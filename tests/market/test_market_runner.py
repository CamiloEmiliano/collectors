"""End-to-end offline tests for stateless market runner CLI & package exports (ADR-00006 Stage 6d)."""

from __future__ import annotations

from datetime import date, datetime, timezone
import gzip
from pathlib import Path
import struct
from typing import Any, List, Mapping

import pytest

from collectors.contracts.kafka import InMemoryPublisher
from collectors.contracts.staging import verify_staging_manifest
import collectors.market as market_pkg
from collectors.market import (
    IEX_PRICE_SCALE,
    IEX_TOPS_MSG_QUOTE_UPDATE,
    IEX_TOPS_MSG_TRADE_REPORT,
    MassiveRestClient,
    MassiveS3FlatFileClient,
    RawDailyOhlcvRow,
    ingest_iex_pcap,
    ingest_massive_flatfiles,
    load_market_ledger,
    make_ledger_key,
    resolve_symbol_allowlist,
    stage_massive_aggs,
    stage_massive_splits,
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


def _write_massive_minute_gz(dest: Path, trading_date: date, ticker: str, px: float) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    dt = datetime(trading_date.year, trading_date.month, trading_date.day, 14, 30, tzinfo=timezone.utc)
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta = dt - epoch
    ns = (delta.days * 86_400 + delta.seconds) * 1_000_000_000
    payload = (
        "ticker,volume,open,close,high,low,window_start,transactions\n"
        f"{ticker},500,{px:.2f},{px + 0.2:.2f},{px + 0.5:.2f},{px - 0.1:.2f},{ns},12\n"
    )
    dest.write_bytes(gzip.compress(payload.encode("utf-8")))
    return dest


def test_ingest_massive_flatfiles_local_cli_and_s3_resume_holiday_skip(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # 1. Local --source-dir mode via CLI
    local_src = tmp_path / "flat_src" / "2026" / "01"
    f1 = _write_massive_minute_gz(local_src / "2026-01-15.csv.gz", date(2026, 1, 15), "AAPL", 185.0)
    f2 = _write_massive_minute_gz(local_src / "2026-01-16.csv.gz", date(2026, 1, 16), "AAPL", 186.0)
    staging = tmp_path / "lake"
    ledger_file = tmp_path / "state" / "massive_ledger.json"

    rc = runner_main(
        [
            "massive-flatfiles",
            "--source-dir",
            str(tmp_path / "flat_src"),
            "--staging-root",
            str(staging),
            "--batch-id",
            "local-sip",
            "--symbols",
            "AAPL",
            "--ledger-path",
            str(ledger_file),
            "--delete-raw",
        ]
    )
    assert rc == 0
    assert not f1.exists() and not f2.exists()
    assert "Ingested 2 Massive SIP bars across 2 dates" in capsys.readouterr().out
    manifest = verify_staging_manifest(staging / "manifest.json", staging_root=staging)
    assert len(manifest.artifacts) == 2

    # 2. Mocked S3 range mode spanning Thu Jan 15 .. Tue Jan 20, 2026
    #    (Skips Sat Jan 17, Sun Jan 18, MLK holiday Mon Jan 19, and already-done Jan 15 & 16;
    #     downloads only Tue Jan 20)
    downloaded_keys: List[str] = []

    def fake_dl(bucket: str, key: str, dest: Path) -> None:
        downloaded_keys.append(key)
        _write_massive_minute_gz(dest, date(2026, 1, 20), "AAPL", 190.0)

    s3 = MassiveS3FlatFileClient(downloader=fake_dl)
    res = ingest_massive_flatfiles(
        staging,
        batch_id="s3-sip",
        start_date=date(2026, 1, 15),
        end_date=date(2026, 1, 20),
        scratch_dir=tmp_path / "scratch",
        symbols=("AAPL",),
        s3_client=s3,
        ledger_path=ledger_file,
        delete_raw_after_verify=True,
    )
    assert downloaded_keys == ["us_stocks_sip/minute_aggs_v1/2026/01/2026-01-20.csv.gz"]
    assert res.skipped_dates == (date(2026, 1, 15), date(2026, 1, 16))
    assert res.processed_dates == (date(2026, 1, 20),)
    assert res.failed_dates == ()
    assert res.raw_deleted_count == 1

    # 3. continue_on_error records failed date in ledger without aborting
    def fail_dl(bucket: str, key: str, dest: Path) -> None:
        raise RuntimeError("s3 timeout")

    res_err = ingest_massive_flatfiles(
        staging,
        batch_id="s3-err",
        start_date=date(2026, 1, 21),
        end_date=date(2026, 1, 21),
        scratch_dir=tmp_path / "scratch",
        s3_client=MassiveS3FlatFileClient(downloader=fail_dl),
        ledger_path=ledger_file,
        continue_on_error=True,
    )
    assert res_err.failed_dates == (date(2026, 1, 21),)
    ledger = load_market_ledger(ledger_file)
    failed_entry = ledger.entries[make_ledger_key("sip", date(2026, 1, 21), "1m")]
    assert failed_entry.status == "failed"
    assert failed_entry.error == "s3 timeout"


def test_stage_massive_aggs_and_splits_merge_into_lake_manifest(tmp_path: Path) -> None:
    t_ms = int(datetime(2026, 1, 22, 14, 30, tzinfo=timezone.utc).timestamp() * 1000)

    def aggs_get(url: str, headers: Mapping[str, str], timeout: float) -> Any:
        return {
            "results": [
                {"t": t_ms, "o": 200.0, "h": 201.0, "l": 199.5, "c": 200.5, "v": 1500, "vw": 200.2, "n": 20}
            ]
        }

    def splits_get(url: str, headers: Mapping[str, str], timeout: float) -> Any:
        return {
            "results": [
                {"ticker": "AAPL", "execution_date": "2020-08-31", "split_from": 1, "split_to": 4}
            ]
        }

    staging = tmp_path / "lake"
    aggs_res = stage_massive_aggs(
        staging,
        symbols=("AAPL",),
        start_date=date(2026, 1, 22),
        end_date=date(2026, 1, 22),
        batch_id="rest-aggs",
        rest_client=MassiveRestClient(api_key="k", http_get=aggs_get),
    )
    assert aggs_res.total_bars == 1
    assert aggs_res.symbols_processed == ("AAPL",)

    splits_res = stage_massive_splits(
        staging,
        batch_id="rest-splits",
        symbols=("AAPL",),
        cik_by_symbol={"AAPL": "320193"},
        rest_client=MassiveRestClient(api_key="k", http_get=splits_get),
        merge_existing_manifest=True,
    )
    assert splits_res.total_splits == 1
    manifest = verify_staging_manifest(staging / "manifest.json", staging_root=staging)
    assert [a.relative_path for a in manifest.artifacts] == [
        "bars/feed=sip/interval=1m/year=2026/month=01/date=2026-01-22.parquet",
        "splits/rest-splits_massive_splits.parquet",
    ]
