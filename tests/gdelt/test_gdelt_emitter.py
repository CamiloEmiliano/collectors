"""Offline unit tests for GDELT 2.0 monthly Hive Zstd Parquet emitter & Kafka publisher (ADR-00011 11f)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from collectors.contracts.gdelt import (
    GDELT_EVENT_PARQUET_COLUMNS,
    GDELT_EVENT_SCHEMA_VERSION,
    GdeltEventEnvelope,
)
from collectors.contracts.kafka import InMemoryPublisher
from collectors.contracts.staging import ManifestIntegrityError, verify_staging_manifest
from collectors.gdelt import (
    emit_gdelt_events_parquet_drop,
    gdelt_events_parquet_relative_path,
    publish_gdelt_events_to_kafka,
)


def _make_event(
    event_id: int,
    *,
    event_date: str = "2022-02-24",
    added_at_utc: datetime = datetime(2022, 2, 24, 12, 0, 0, tzinfo=timezone.utc),
    num_mentions: int = 20,
) -> GdeltEventEnvelope:
    return GdeltEventEnvelope(
        global_event_id=event_id,
        event_date=event_date,
        added_at_utc=added_at_utc,
        ingested_at_utc=datetime(2026, 12, 31, 6, 0, 0, tzinfo=timezone.utc),
        actor1_code="RUS",
        actor1_name="RUSSIA",
        actor1_country_code="RUS",
        actor1_type_code="GOV",
        actor2_code="UKR",
        actor2_name="UKRAINE",
        actor2_country_code="UKR",
        actor2_type_code="GOV",
        is_root_event=True,
        event_code="190",
        event_base_code="190",
        event_root_code="19",
        quad_class=4,
        goldstein_scale=-10.0,
        num_mentions=num_mentions,
        num_sources=5,
        num_articles=18,
        avg_tone=-6.5,
        action_geo_type=1,
        action_geo_fullname="Ukraine",
        action_geo_country_code="UP",
        action_geo_adm1_code="UP12",
        action_geo_lat=50.4501,
        action_geo_lon=30.5234,
        source_url=f"https://example.org/events/{event_id}",
    )


def test_emit_gdelt_events_parquet_partitions_strictly_by_added_at_utc_and_merges(
    tmp_path: Path,
) -> None:
    pq = pytest.importorskip("pyarrow.parquet")

    # Retroactive SQLDATE (2014-03-18) reported in Feb 2022 MUST partition under 2022/02!
    evt_retro = _make_event(
        1001,
        event_date="2014-03-18",
        added_at_utc=datetime(2022, 2, 24, 10, 15, 0, tzinfo=timezone.utc),
    )
    evt_feb_2 = _make_event(
        1002,
        event_date="2022-02-24",
        added_at_utc=datetime(2022, 2, 24, 12, 30, 0, tzinfo=timezone.utc),
    )
    evt_mar = _make_event(
        2001,
        event_date="2022-03-02",
        added_at_utc=datetime(2022, 3, 2, 8, 0, 0, tzinfo=timezone.utc),
    )

    assert (
        gdelt_events_parquet_relative_path(evt_retro.added_at_utc)
        == "events/year=2022/month=02/part.parquet"
    )

    staging_root = tmp_path / "staging" / "gdelt"
    manifest_path, total_1 = emit_gdelt_events_parquet_drop(
        staging_root,
        [evt_feb_2, evt_retro, evt_retro, evt_mar],
        batch_id="gdelt-run-1",
        flush_threshold=1,
        created_at_utc=datetime(2026, 12, 31, 6, 5, 0, tzinfo=timezone.utc),
    )
    assert total_1 == 3

    manifest_1 = verify_staging_manifest(manifest_path)
    assert manifest_1.stream == "gdelt"
    assert [a.relative_path for a in manifest_1.artifacts] == [
        "events/year=2022/month=02/part.parquet",
        "events/year=2022/month=03/part.parquet",
    ]
    assert all(a.envelope_schema_version == GDELT_EVENT_SCHEMA_VERSION for a in manifest_1.artifacts)

    feb_table = pq.read_table(staging_root / "events/year=2022/month=02/part.parquet")
    assert tuple(feb_table.schema.names) == tuple(name for name, _ in GDELT_EVENT_PARQUET_COLUMNS)
    feb_rows = feb_table.to_pylist()
    assert [r["global_event_id"] for r in feb_rows] == [1001, 1002]
    assert feb_rows[0]["event_date"] == "2014-03-18"  # Preserved as column without polluting year=2014!

    # Second run updates event 1002 with higher mentions + adds 1003; cumulative manifest retains 2022/03
    evt_feb_2_updated = _make_event(
        1002,
        event_date="2022-02-24",
        added_at_utc=datetime(2022, 2, 24, 12, 30, 0, tzinfo=timezone.utc),
        num_mentions=99,
    )
    evt_feb_3 = _make_event(
        1003,
        event_date="2022-02-25",
        added_at_utc=datetime(2022, 2, 25, 9, 0, 0, tzinfo=timezone.utc),
    )
    manifest_path_2, total_2 = emit_gdelt_events_parquet_drop(
        staging_root,
        [evt_feb_2_updated, evt_feb_3],
        batch_id="gdelt-run-2",
        created_at_utc=datetime(2026, 12, 31, 6, 10, 0, tzinfo=timezone.utc),
    )
    assert total_2 == 3
    manifest_2 = verify_staging_manifest(manifest_path_2)
    counts = {a.relative_path: a.record_count for a in manifest_2.artifacts}
    assert counts == {
        "events/year=2022/month=02/part.parquet": 3,
        "events/year=2022/month=03/part.parquet": 1,
    }
    updated_rows = pq.read_table(staging_root / "events/year=2022/month=02/part.parquet").to_pylist()
    mentions_by_id = {r["global_event_id"]: r["num_mentions"] for r in updated_rows}
    assert mentions_by_id[1002] == 99

    # Tampering fails verification
    feb_file = staging_root / "events/year=2022/month=02/part.parquet"
    feb_file.write_bytes(feb_file.read_bytes() + b"x")
    with pytest.raises(ManifestIntegrityError):
        verify_staging_manifest(manifest_path_2)


def test_publish_gdelt_events_to_kafka_dedupes_and_honors_topic_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("KAFKA_GDELT_TOPIC", raising=False)
    e1 = _make_event(501)
    e2 = _make_event(502)

    pub = InMemoryPublisher()
    msgs = publish_gdelt_events_to_kafka([e1, e1, e2], pub)
    assert len(msgs) == 2
    assert pub.flushed == 1
    assert msgs[0].topic == "gdelt_events_raw"
    assert msgs[0].key == b"501"
    assert dict(msgs[0].headers)["schema_version"] == b"gdelt_event.v1"

    monkeypatch.setenv("KAFKA_GDELT_TOPIC", "custom_gdelt_topic")
    pub2 = InMemoryPublisher()
    msgs2 = publish_gdelt_events_to_kafka([e1], pub2, flush=False)
    assert msgs2[0].topic == "custom_gdelt_topic"
    assert pub2.flushed == 0
