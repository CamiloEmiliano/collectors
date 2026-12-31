"""Unit tests for Kafka ingress framing, partition keys, DLT, and publishers (ADR-00003 Stage 3d)."""

from __future__ import annotations

import builtins
from datetime import date, datetime, timezone
from typing import Any, List, Optional, Sequence, Tuple

import pytest

from collectors.config import MissingEnvVarError
from collectors.contracts import (
    DEFAULT_EQUITY_SPLITS_TOPIC,
    DeadLetterRecord,
    EquitySplitEnvelope,
    GdeltEventEnvelope,
    InMemoryPublisher,
    KafkaEnvelopePublisher,
    MarketBarEnvelope,
    NewsEnvelope,
    SecFilingEnvelope,
    envelope_headers,
    partition_key_for_envelope,
    resolve_bootstrap_servers,
    resolve_dlt_topic,
    resolve_splits_topic,
    resolve_stream_topic,
)


def _utc(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 1, 15, hour, minute, 0, tzinfo=timezone.utc)


def _sample_sec() -> SecFilingEnvelope:
    return SecFilingEnvelope.build(
        accession_number="0000320193-26-000012",
        cik="320193",
        ticker="AAPL",
        company_name="Apple Inc.",
        form_type="8-K",
        filing_date=date(2026, 1, 15),
        accepted_at_utc=_utc(21, 5),
        ingested_at_utc=_utc(21, 6),
    )


def _sample_news(tickers: Sequence[str]) -> NewsEnvelope:
    return NewsEnvelope.build(
        source_provider="finnhub",
        published_at_utc=_utc(14, 0),
        ingested_at_utc=_utc(14, 1),
        tickers=tickers,
        headline="Supply chain alert",
    )


def _sample_bar() -> MarketBarEnvelope:
    return MarketBarEnvelope(
        symbol="NVDA",
        bar_interval="1m",
        ts_utc=_utc(14, 30),
        open=140.0,
        high=141.0,
        low=139.5,
        close=140.5,
        volume=5000,
        feed_venue="iex_tops",
        ingested_at_utc=_utc(14, 31),
    )


def test_topic_and_bootstrap_resolution(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KAFKA_SEC_TOPIC", raising=False)
    monkeypatch.delenv("KAFKA_NEWS_TOPIC", raising=False)
    monkeypatch.delenv("KAFKA_MARKET_TOPIC", raising=False)
    monkeypatch.delenv("KAFKA_GDELT_TOPIC", raising=False)

    assert resolve_stream_topic("sec") == "sec_filings_raw"
    assert resolve_stream_topic("news") == "financial_news_raw"
    assert resolve_stream_topic("market") == "market_bars_raw"
    assert resolve_stream_topic("gdelt") == "gdelt_events_raw"
    assert resolve_dlt_topic("sec_filings_raw") == "sec_filings_raw.dlt"

    monkeypatch.setenv("KAFKA_NEWS_TOPIC", "custom_news_ingress")
    assert resolve_stream_topic("news") == "custom_news_ingress"
    monkeypatch.setenv("KAFKA_GDELT_TOPIC", "custom_gdelt_ingress")
    assert resolve_stream_topic("gdelt") == "custom_gdelt_ingress"

    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    with pytest.raises(MissingEnvVarError, match="KAFKA_BOOTSTRAP_SERVERS"):
        resolve_bootstrap_servers()

    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker1:9092, broker2:9092")
    assert resolve_bootstrap_servers() == ("broker1:9092", "broker2:9092")

    monkeypatch.delenv("KAFKA_SPLITS_TOPIC", raising=False)
    assert resolve_splits_topic() == DEFAULT_EQUITY_SPLITS_TOPIC
    monkeypatch.setenv("KAFKA_SPLITS_TOPIC", "custom_splits_ingress")
    assert resolve_splits_topic() == "custom_splits_ingress"


def test_deterministic_partition_keys_and_headers() -> None:
    sec_env = _sample_sec()
    news_with_ticker = _sample_news(("MSFT", "AAPL"))
    news_without_ticker = _sample_news(())
    bar_env = _sample_bar()

    assert partition_key_for_envelope(sec_env) == b"0000320193"
    assert partition_key_for_envelope(news_with_ticker) == b"MSFT"
    assert partition_key_for_envelope(news_without_ticker) == news_without_ticker.source_hash.encode("utf-8")
    assert partition_key_for_envelope(bar_env) == b"NVDA"

    hdrs = dict(envelope_headers(sec_env))
    assert hdrs["schema_version"] == b"sec.v1"
    assert hdrs["content_sha256"] == sec_env.canonical_sha256().encode("utf-8")

    split_env = EquitySplitEnvelope.from_ratio(
        symbol="GOOGL",
        cik="0001652044",
        ex_date=date(2022, 7, 18),
        ratio=20.0,
        source_provider="yfinance_actions",
        ingested_at_utc=_utc(15, 0),
    )
    assert partition_key_for_envelope(split_env) == b"GOOGL"
    split_hdrs = dict(envelope_headers(split_env))
    assert split_hdrs["schema_version"] == b"equity_split.v1"

    gdelt_env = GdeltEventEnvelope(
        global_event_id=987654321,
        event_date="2023-11-19",
        added_at_utc=_utc(16, 0),
        ingested_at_utc=_utc(16, 5),
        is_root_event=True,
        event_code="163",
        event_root_code="16",
        quad_class=4,
        num_mentions=25,
        num_sources=4,
        num_articles=20,
    )
    assert partition_key_for_envelope(gdelt_env) == b"987654321"
    gdelt_hdrs = dict(envelope_headers(gdelt_env))
    assert gdelt_hdrs["schema_version"] == b"gdelt_event.v1"


def test_in_memory_publisher_publish_dlt_and_lifecycle() -> None:
    pub = InMemoryPublisher()
    sec_env = _sample_sec()
    msg = pub.publish("sec_filings_raw", sec_env)

    assert len(pub.messages) == 1
    assert msg.topic == "sec_filings_raw"
    assert msg.key == b"0000320193"
    assert msg.value == sec_env.to_canonical_bytes()

    dlt = DeadLetterRecord(
        failed_at_utc=_utc(21, 7),
        original_topic="sec_filings_raw",
        reason="schema_error",
        error="missing cik",
        raw_payload={"bad": True},
    )
    dlt_msg = pub.publish_dlt("sec_filings_raw.dlt", dlt)
    assert len(pub.dlt_messages) == 1
    assert dict(dlt_msg.headers)["schema_version"] == b"dlt.v1"

    pub.flush()
    assert pub.flushed == 1
    pub.close()
    assert pub.closed is True

    with pytest.raises(RuntimeError, match="closed"):
        pub.publish("sec_filings_raw", sec_env)


class _StubFuture:
    def __init__(self, record: Tuple[str, Optional[bytes], Optional[bytes], Any]) -> None:
        self.record = record
        self.timeouts: List[Optional[float]] = []

    def get(self, timeout: Optional[float] = None) -> Any:
        self.timeouts.append(timeout)
        return self.record


class _StubKafkaClient:
    def __init__(self, servers: Sequence[str]) -> None:
        self.servers = tuple(servers)
        self.sent: List[Tuple[str, Optional[bytes], Optional[bytes], Optional[List[Tuple[str, bytes]]]]] = []
        self.flushed = 0
        self.closed = 0

    def send(
        self,
        topic: str,
        value: Optional[bytes] = None,
        key: Optional[bytes] = None,
        headers: Optional[List[Tuple[str, bytes]]] = None,
    ) -> _StubFuture:
        item = (topic, key, value, headers)
        self.sent.append(item)
        return _StubFuture(item)

    def flush(self, timeout: Optional[float] = None) -> None:
        self.flushed += 1

    def close(self, timeout: Optional[float] = None) -> None:
        self.closed += 1


def test_kafka_envelope_publisher_frames_and_dispatches_via_factory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-ingress:9092")
    created_clients: List[_StubKafkaClient] = []

    def _factory(servers: Sequence[str]) -> _StubKafkaClient:
        client = _StubKafkaClient(servers)
        created_clients.append(client)
        return client

    pub = KafkaEnvelopePublisher(send_timeout_seconds=15.0, producer_factory=_factory)
    bar = _sample_bar()
    msg = pub.publish("market_bars_raw", bar)
    pub.flush()
    pub.close()

    assert len(created_clients) == 1
    client = created_clients[0]
    assert client.servers == ("kafka-ingress:9092",)
    assert len(client.sent) == 1
    sent_topic, sent_key, sent_value, sent_headers = client.sent[0]
    assert sent_topic == "market_bars_raw"
    assert sent_key == b"NVDA"
    assert sent_value == bar.to_canonical_bytes()
    assert sent_headers == list(msg.headers)
    assert client.flushed == 1
    assert client.closed == 1

    with pytest.raises(RuntimeError, match="closed"):
        pub.publish("market_bars_raw", bar)


def test_kafka_envelope_publisher_fails_fast_when_kafka_python_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_import = builtins.__import__

    def _blocked_kafka_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "kafka" or name.startswith("kafka."):
            raise ImportError("No module named 'kafka'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _blocked_kafka_import)
    with pytest.raises(RuntimeError, match="kafka-python is required"):
        KafkaEnvelopePublisher(bootstrap_servers=("broker:9092",))
