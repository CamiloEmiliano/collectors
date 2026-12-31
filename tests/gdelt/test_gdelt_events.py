"""Offline unit tests for GDELT 2.0 Events parser, masterfilelist index, and HTTP client (ADR-00011 11e)."""

from __future__ import annotations

from datetime import date, datetime, timezone
import hashlib
import io
from pathlib import Path
from typing import Dict, List
import zipfile

import pytest

from collectors.gdelt import (
    DEFAULT_GDELT_MASTERFILELIST_URL,
    GDELT_EVENTS_COLUMN_COUNT,
    GdeltChecksumError,
    GdeltEventFilter,
    GdeltHttpClient,
    GdeltHttpError,
    parse_gdelt_events_tsv,
    parse_gdelt_events_zip,
    parse_masterfilelist,
    resolve_masterfilelist_url,
)


def _build_gdelt_row(overrides: Dict[int, str]) -> str:
    cols = [""] * GDELT_EVENTS_COLUMN_COUNT
    defaults: Dict[int, str] = {
        0: "1084920011",
        1: "20221007",
        2: "202210",
        3: "2022",
        4: "2022.7671",
        5: "USAGOV",
        6: "UNITED STATES",
        7: "USA",
        12: "GOV",
        15: "CHNBUS",
        16: "CHINA",
        17: "CHN",
        22: "BUS",
        25: "1",
        26: "163",
        27: "163",
        28: "16",
        29: "4",
        30: "-8.0",
        31: "45",
        32: "12",
        33: "40",
        34: "-4.5",
        51: "1",
        52: "China",
        53: "CH",
        54: "CH22",
        56: "39.9042",
        57: "116.4074",
        59: "20221007141500",
        60: "https://example.org/chip-controls",
    }
    defaults.update(overrides)
    for idx, val in defaults.items():
        cols[idx] = val
    return "\t".join(cols)


def _make_zip_bytes(member_name: str, payload: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(member_name, payload.encode("utf-8"))
    return buf.getvalue()


def test_parse_gdelt_events_zip_and_filters(tmp_path: Path) -> None:
    ingested = datetime(2026, 12, 31, 6, 0, 0, tzinfo=timezone.utc)
    row_high_impact = _build_gdelt_row({})
    row_low_mentions = _build_gdelt_row({0: "1084920012", 31: "3", 29: "4", 30: "-7.0"})
    row_cooperation = _build_gdelt_row({0: "1084920013", 25: "0", 28: "04", 29: "1", 30: "3.5", 31: "30"})
    row_malformed = "only\tfew\tcols"
    row_bad_goldstein = _build_gdelt_row({0: "1084920014", 30: "-99.0"})

    tsv_payload = "\n".join(
        [row_high_impact, row_low_mentions, row_cooperation, row_malformed, row_bad_goldstein]
    )
    zip_bytes = _make_zip_bytes("20221007141500.export.CSV", tsv_payload)

    # Unfiltered parse yields all 3 valid rows and skips malformed / out-of-range rows
    unfiltered = list(parse_gdelt_events_zip(zip_bytes, ingested_at_utc=ingested))
    assert [e.global_event_id for e in unfiltered] == [1084920011, 1084920012, 1084920013]
    first = unfiltered[0]
    assert first.event_date == "2022-10-07"
    assert first.added_at_utc == datetime(2022, 10, 7, 14, 15, 0, tzinfo=timezone.utc)
    assert first.actor1_country_code == "USA"
    assert first.actor2_type_code == "BUS"
    assert first.action_geo_lat == pytest.approx(39.9042)
    assert first.action_geo_lon == pytest.approx(116.4074)
    assert first.source_url == "https://example.org/chip-controls"

    # Filtered parse from disk zip file clips on mentions, quad class, root events, goldstein, country
    zip_path = tmp_path / "20221007141500.export.CSV.zip"
    zip_path.write_bytes(zip_bytes)
    flt = GdeltEventFilter.build(
        start_date=date(2022, 10, 1),
        end_date=date(2022, 10, 31),
        min_mentions=10,
        quad_classes=(3, 4),
        event_root_codes=("16",),
        country_codes=("ch",),
        min_abs_goldstein=5.0,
        root_events_only=True,
    )
    filtered = list(parse_gdelt_events_zip(zip_path, event_filter=flt, ingested_at_utc=ingested))
    assert [e.global_event_id for e in filtered] == [1084920011]

    # Plain TSV file also parses cleanly
    tsv_path = tmp_path / "20221007141500.export.CSV"
    tsv_path.write_text(row_high_impact + "\n", encoding="utf-8")
    assert len(list(parse_gdelt_events_zip(tsv_path, ingested_at_utc=ingested))) == 1
    assert len(list(parse_gdelt_events_tsv([row_high_impact], ingested_at_utc=ingested))) == 1

    with pytest.raises(FileNotFoundError):
        list(parse_gdelt_events_zip(tmp_path / "missing.zip"))


def test_parse_masterfilelist_filters_kind_and_date_window() -> None:
    md5_a = "a" * 32
    md5_b = "b" * 32
    md5_c = "c" * 32
    master_text = "\n".join(
        [
            f"1024 {md5_a} http://data.gdeltproject.org/gdeltv2/20221006234500.export.CSV.zip",
            f"2048 {md5_b} http://data.gdeltproject.org/gdeltv2/20221007000000.export.CSV.zip",
            f"4096 {md5_c} http://data.gdeltproject.org/gdeltv2/20221007000000.mentions.CSV.zip",
            f"8192 {md5_c} http://data.gdeltproject.org/gdeltv2/20221007000000.gkg.csv.zip",
            f"3072 {md5_b} http://data.gdeltproject.org/gdeltv2/20221008001500.export.CSV.zip",
            "malformed line skipped",
        ]
    )

    exports = parse_masterfilelist(
        master_text,
        start_date=date(2022, 10, 7),
        end_date=date(2022, 10, 7),
        file_kind="export",
    )
    assert len(exports) == 1
    assert exports[0].byte_size == 2048
    assert exports[0].md5 == md5_b
    assert exports[0].timestamp_utc == datetime(2022, 10, 7, 0, 0, 0, tzinfo=timezone.utc)
    assert exports[0].file_kind == "export"

    all_kinds = parse_masterfilelist(
        master_text,
        start_date=date(2022, 10, 7),
        end_date=date(2022, 10, 7),
        file_kind=None,
    )
    assert {e.file_kind for e in all_kinds} == {"export", "mentions", "gkg"}


def test_gdelt_http_client_retries_verifies_md5_and_honors_env_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("GDELT_MASTERFILELIST_URL", raising=False)
    assert resolve_masterfilelist_url() == DEFAULT_GDELT_MASTERFILELIST_URL
    monkeypatch.setenv("GDELT_MASTERFILELIST_URL", "https://mirror.example.org/masterfilelist.txt")
    assert resolve_masterfilelist_url() == "https://mirror.example.org/masterfilelist.txt"

    payload_bytes = _make_zip_bytes("20221007141500.export.CSV", _build_gdelt_row({}))
    good_md5 = hashlib.md5(payload_bytes).hexdigest()
    bad_md5 = "0" * 32
    good_url = "http://data.gdeltproject.org/gdeltv2/20221007141500.export.CSV.zip"
    bad_url = "http://data.gdeltproject.org/gdeltv2/20221007143000.export.CSV.zip"
    master_bytes = (
        f"{len(payload_bytes)} {good_md5} {good_url}\n"
        f"{len(payload_bytes)} {bad_md5} {bad_url}\n"
    ).encode("utf-8")

    attempts: Dict[str, int] = {}
    sleeps: List[float] = []

    def _stub_http_get(url: str, _timeout: float) -> bytes:
        attempts[url] = attempts.get(url, 0) + 1
        if url.endswith("masterfilelist.txt"):
            if attempts[url] == 1:
                raise GdeltHttpError("rate limited", status_code=429)
            return master_bytes
        return payload_bytes

    client = GdeltHttpClient(
        masterfilelist_url="https://mirror.example.org/masterfilelist.txt",
        max_retries=2,
        backoff_base_seconds=0.5,
        http_get=_stub_http_get,
        sleeper=sleeps.append,
    )
    entries = client.fetch_masterfilelist(start_date=date(2022, 10, 7), end_date=date(2022, 10, 7))
    assert len(entries) == 2
    assert sleeps == [0.5]

    # Valid MD5 succeeds
    raw = client.download_entry_bytes(entries[0], verify_md5=True)
    assert raw == payload_bytes

    # Mismatched MD5 raises GdeltChecksumError
    with pytest.raises(GdeltChecksumError, match="MD5 mismatch"):
        client.download_entry_bytes(entries[1], verify_md5=True)

    # Non-retryable 404 fails immediately without sleeping
    def _not_found(_url: str, _timeout: float) -> bytes:
        raise GdeltHttpError("missing", status_code=404)

    sleeps_404: List[float] = []
    client_404 = GdeltHttpClient(http_get=_not_found, max_retries=3, sleeper=sleeps_404.append)
    with pytest.raises(GdeltHttpError, match="missing"):
        client_404.fetch_masterfilelist()
    assert sleeps_404 == []
