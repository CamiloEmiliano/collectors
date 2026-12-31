"""Offline unit tests for resumable GDELT 2.0 Events runner, atomic day ledger, and CLI (ADR-00011 11g)."""

from __future__ import annotations

from datetime import date
import hashlib
import io
from pathlib import Path
from typing import Dict
import zipfile

import pytest

from collectors.contracts.staging import verify_staging_manifest
from collectors.gdelt import (
    GDELT_EVENTS_COLUMN_COUNT,
    GdeltEventFilter,
    GdeltHttpClient,
    GdeltHttpError,
    load_gdelt_ledger,
    make_gdelt_ledger_key,
    stage_gdelt_events,
)
from collectors.gdelt.runner import main


def _build_row(event_id: int, added_ts_14: str, *, num_mentions: int = 20, quad: int = 4) -> str:
    cols = [""] * GDELT_EVENTS_COLUMN_COUNT
    cols[0] = str(event_id)
    cols[1] = added_ts_14[:8]
    cols[5] = "USAGOV"
    cols[7] = "USA"
    cols[15] = "CHNGOV"
    cols[17] = "CHN"
    cols[25] = "1"
    cols[26] = "163"
    cols[27] = "163"
    cols[28] = "16"
    cols[29] = str(quad)
    cols[30] = "-8.0"
    cols[31] = str(num_mentions)
    cols[32] = "4"
    cols[33] = str(num_mentions)
    cols[34] = "-4.0"
    cols[51] = "1"
    cols[52] = "China"
    cols[53] = "CH"
    cols[56] = "39.9042"
    cols[57] = "116.4074"
    cols[59] = added_ts_14
    cols[60] = f"https://example.org/events/{event_id}"
    return "\t".join(cols)


def _zip_bytes(name: str, text: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(name, text.encode("utf-8"))
    return buf.getvalue()


def test_stage_gdelt_events_local_dir_cli(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow.parquet")

    src_dir = tmp_path / "raw_gdelt"
    src_dir.mkdir()
    (src_dir / "20221007141500.export.CSV.zip").write_bytes(
        _zip_bytes(
            "20221007141500.export.CSV",
            "\n".join(
                [
                    _build_row(101, "20221007141500", num_mentions=25, quad=4),
                    _build_row(102, "20221007141500", num_mentions=2, quad=4),
                    _build_row(103, "20221007141500", num_mentions=30, quad=1),
                ]
            ),
        )
    )

    staging_root = tmp_path / "staging" / "gdelt"
    rc = main(
        [
            "stage-events",
            "--source-dir",
            str(src_dir),
            "--staging-root",
            str(staging_root),
            "--batch-id",
            "gdelt-local-test",
            "--min-mentions",
            "10",
            "--quad-classes",
            "3,4",
            "--root-events-only",
        ]
    )
    assert rc == 0
    manifest = verify_staging_manifest(staging_root / "manifest.json")
    assert manifest.stream == "gdelt"
    assert [a.relative_path for a in manifest.artifacts] == ["events/year=2022/month=10/part.parquet"]
    assert manifest.artifacts[0].record_count == 1


def test_stage_gdelt_events_http_range_resume_continue_on_error_and_overwrite_preservation(
    tmp_path: Path,
) -> None:
    pytest.importorskip("pyarrow.parquet")

    url_day1 = "http://data.gdeltproject.org/gdeltv2/20221007141500.export.CSV.zip"
    url_day2 = "http://data.gdeltproject.org/gdeltv2/20221008141500.export.CSV.zip"
    url_day3 = "http://data.gdeltproject.org/gdeltv2/20221101141500.export.CSV.zip"

    z_day1 = _zip_bytes("20221007141500.export.CSV", _build_row(201, "20221007141500", num_mentions=25))
    z_day2 = _zip_bytes("20221008141500.export.CSV", _build_row(202, "20221008141500", num_mentions=25))
    # Day 3 has only low-mention event (filtered out -> quiet day still checkpoints completed!)
    z_day3 = _zip_bytes("20221101141500.export.CSV", _build_row(203, "20221101141500", num_mentions=1))

    master_text = "\n".join(
        [
            f"{len(z_day1)} {hashlib.md5(z_day1).hexdigest()} {url_day1}",
            f"{len(z_day2)} {hashlib.md5(z_day2).hexdigest()} {url_day2}",
            f"{len(z_day3)} {hashlib.md5(z_day3).hexdigest()} {url_day3}",
        ]
    )
    master_file = tmp_path / "masterfilelist.txt"
    master_file.write_text(master_text, encoding="utf-8")

    payloads: Dict[str, bytes] = {url_day1: z_day1, url_day2: z_day2, url_day3: z_day3}
    fail_day2 = True
    downloaded_urls: list[str] = []

    def _stub_get(url: str, _timeout: float) -> bytes:
        downloaded_urls.append(url)
        if url == url_day2 and fail_day2:
            raise GdeltHttpError("temporary failure", status_code=503)
        return payloads[url]

    client = GdeltHttpClient(http_get=_stub_get, max_retries=0, sleeper=lambda _s: None)
    staging_root = tmp_path / "staging" / "gdelt"
    ledger_path = staging_root / ".gdelt_events_ledger.json"
    flt = GdeltEventFilter.build(min_mentions=10, quad_classes=(3, 4))

    # Run 1: Day 1 succeeds, Day 2 fails (recorded in ledger), Day 3 succeeds with 0 events
    res_1 = stage_gdelt_events(
        staging_root,
        batch_id="gdelt-http-run-1",
        start_date=date(2022, 10, 7),
        end_date=date(2022, 11, 1),
        masterfilelist_path=master_file,
        ledger_path=ledger_path,
        event_filter=flt,
        client=client,
        continue_on_error=True,
        merge_existing_manifest=False,
    )
    assert res_1.processed_days == (date(2022, 10, 7), date(2022, 11, 1))
    assert res_1.failed_days == (date(2022, 10, 8),)
    assert res_1.skipped_days == ()
    assert res_1.total_events_written == 1
    assert res_1.manifest_path is not None

    ledger_after_1 = load_gdelt_ledger(ledger_path)
    assert ledger_after_1.is_completed(make_gdelt_ledger_key(date(2022, 10, 7))) is True
    assert ledger_after_1.is_completed(make_gdelt_ledger_key(date(2022, 10, 8))) is False
    assert ledger_after_1.is_completed(make_gdelt_ledger_key(date(2022, 11, 1))) is True

    # Run 2 (Resume): Day 1 & Day 3 skipped cleanly; only Day 2 retried & merged into 2022/10!
    fail_day2 = False
    downloaded_urls.clear()
    res_2 = stage_gdelt_events(
        staging_root,
        batch_id="gdelt-http-run-2",
        start_date=date(2022, 10, 7),
        end_date=date(2022, 11, 1),
        masterfilelist_path=master_file,
        ledger_path=ledger_path,
        event_filter=flt,
        client=client,
        continue_on_error=False,
    )
    assert downloaded_urls == [url_day2]
    assert res_2.processed_days == (date(2022, 10, 8),)
    assert res_2.skipped_days == (date(2022, 10, 7), date(2022, 11, 1))
    assert res_2.failed_days == ()
    assert res_2.total_events_written == 1
    assert res_2.manifest_path is not None

    final_manifest = verify_staging_manifest(res_2.manifest_path)
    assert final_manifest.stream == "gdelt"
    assert [a.relative_path for a in final_manifest.artifacts] == ["events/year=2022/month=10/part.parquet"]
    assert final_manifest.artifacts[0].record_count == 2  # Day 1 + Day 2 merged cleanly!
