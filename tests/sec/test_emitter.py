"""Tests for Stage 4d stateless SEC diode staging & Kafka emitter (ADR-00004)."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from collectors.contracts import (
    InMemoryPublisher,
    SecFilingEnvelope,
    sha256_bytes,
    verify_staging_manifest,
)
from collectors.sec import (
    INLINE_EXHIBIT_MAX_BYTES,
    RawSecExhibit,
    RawSecFiling,
    build_sec_filing_envelope,
    emit_company_tickers_drop,
    emit_companyfacts_drop,
    emit_filings_staging_drop,
    publish_filings_to_kafka,
)


def _utc(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 1, 15, hour, minute, 0, tzinfo=timezone.utc)


def _raw_filing(exhibits: tuple[RawSecExhibit, ...]) -> RawSecFiling:
    return RawSecFiling(
        accession_number="0000320193-26-000012",
        cik="0000320193",
        ticker="AAPL",
        company_name="Apple Inc.",
        form_type="8-K",
        filing_date=date(2026, 1, 15),
        accepted_at_utc=_utc(21, 5),
        items=("Item 1.01", "Item 9.01"),
        headline="Material supply contract executed",
        full_text="Full filing narrative",
        raw_sections={"Item 1.01 - Entry into Material Agreement": "Full filing narrative"},
        exhibits=exhibits,
        source_url="https://www.sec.gov/Archives/edgar/data/320193/000032019326000012/index.htm",
    )


def test_emit_filings_drop_handles_inline_and_lossless_sidecar_exhibits(tmp_path: Path) -> None:
    small_text = "Compact press release under 100 KiB."
    large_text = "Unabridged long-term supply contract text. " * 3_500  # > 150 KiB
    assert len(large_text.encode("utf-8")) > INLINE_EXHIBIT_MAX_BYTES

    raw = _raw_filing(
        (
            RawSecExhibit("EX-99.1", "Press Release", "ex99_1.htm", small_text),
            RawSecExhibit("EX-10.1", "Master Supply Agreement", "ex10_1.htm", large_text),
        )
    )
    staging_root = tmp_path / "staging_drop" / "sec"
    manifest_path, envelopes = emit_filings_staging_drop(
        staging_root,
        (raw,),
        batch_id="sec-batch-20260115-01",
        created_at_utc=_utc(21, 10),
    )

    verified = verify_staging_manifest(manifest_path)
    assert verified.stream == "sec"
    assert len(verified.artifacts) == 2  # 1 sidecar exhibit + 1 envelope JSON
    assert len(envelopes) == 1

    env = envelopes[0]
    assert env.verify_payload_sha256() is True
    assert len(env.exhibits) == 2

    # Exhibit 0 (<= 100 KiB): inline verbatim
    ex_small = env.exhibits[0]
    assert ex_small.inline_text == small_text
    assert ex_small.artifact_relative_path is None
    assert ex_small.sha256 == sha256_bytes(small_text.encode("utf-8"))

    # Exhibit 1 (> 100 KiB): lossless sidecar file verified in manifest
    ex_large = env.exhibits[1]
    assert ex_large.inline_text is None
    assert ex_large.artifact_relative_path == "exhibits/0000320193-26-000012_01_EX-10_1.txt"
    sidecar_file = staging_root / ex_large.artifact_relative_path
    assert sidecar_file.read_text(encoding="utf-8") == large_text
    assert ex_large.sha256 == sha256_bytes(large_text.encode("utf-8"))

    # Reloaded envelope from disk matches verbatim
    reloaded = SecFilingEnvelope.model_validate_json(
        (staging_root / "filings" / "0000320193" / "0000320193-26-000012.json").read_text(encoding="utf-8")
    )
    assert reloaded == env
    assert reloaded.verify_payload_sha256() is True


def test_oversized_exhibit_without_staging_root_fails_fast_never_truncates() -> None:
    oversized = "X" * (INLINE_EXHIBIT_MAX_BYTES + 1)
    raw = _raw_filing((RawSecExhibit("EX-10.1", "Huge Contract", "ex10.txt", oversized),))
    with pytest.raises(ValueError, match="exceeds inline_max_bytes"):
        build_sec_filing_envelope(raw, staging_root=None)


def test_emit_company_tickers_and_companyfacts_drops_verify_cleanly(tmp_path: Path) -> None:
    tickers_root = tmp_path / "tickers"
    tickers_payload = b'{"0":{"cik_str":320193,"ticker":"AAPL","title":"Apple Inc."}}'
    t_manifest = emit_company_tickers_drop(
        tickers_root,
        tickers_payload,
        batch_id="tickers-20260115",
        created_at_utc=_utc(22, 0),
    )
    verified_t = verify_staging_manifest(t_manifest)
    assert verified_t.artifacts[0].relative_path == "reference/company_tickers.json"
    assert verified_t.artifacts[0].record_count == 1

    facts_root = tmp_path / "facts"
    facts_payload = b'{"cik":320193,"entityName":"Apple Inc.","facts":{}}'
    f_manifest = emit_companyfacts_drop(
        facts_root,
        "320193",
        facts_payload,
        batch_id="facts-0000320193",
        created_at_utc=_utc(22, 1),
    )
    verified_f = verify_staging_manifest(f_manifest)
    assert verified_f.artifacts[0].relative_path == "xbrl/CIK0000320193.json"

    with pytest.raises(ValueError, match="Invalid SEC company_tickers.json"):
        emit_company_tickers_drop(tickers_root, b"{not-json", batch_id="bad")

    with pytest.raises(ValueError, match="Expected JSON object"):
        emit_companyfacts_drop(facts_root, "320193", b"[1,2,3]", batch_id="bad")


def test_publish_filings_to_kafka_routes_by_cik(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KAFKA_SEC_TOPIC", raising=False)
    raw = _raw_filing((RawSecExhibit("EX-99.1", "Release", "ex99.htm", "Compact release"),))
    envelope, _ = build_sec_filing_envelope(raw, ingested_at_utc=_utc(21, 10))

    pub = InMemoryPublisher()
    sent = publish_filings_to_kafka(pub, (envelope,))

    assert len(sent) == 1
    assert sent[0].topic == "sec_filings_raw"
    assert sent[0].key == b"0000320193"
    assert dict(sent[0].headers)["schema_version"] == b"sec.v1"
    assert len(pub.messages) == 1
