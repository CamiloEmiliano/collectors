"""Kafka ingress framing, deterministic partition keying, and publisher protocol (ADR-00003 Stage 3d)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, List, Literal, Mapping, Optional, Protocol, Sequence, Tuple, Union

from collectors.config import optional_env, require_env_list
from collectors.contracts.base import DiodeModel, NonEmptyStr, UtcDatetime
from collectors.contracts.gdelt import GdeltEventEnvelope
from collectors.contracts.market import EquitySplitEnvelope, MarketBarEnvelope
from collectors.contracts.news import NewsEnvelope
from collectors.contracts.sec import SecFilingEnvelope
from collectors.contracts.staging import StreamName


DLT_SCHEMA_VERSION: Literal["dlt.v1"] = "dlt.v1"

DEFAULT_KAFKA_TOPICS: Mapping[StreamName, str] = {
    "sec": "sec_filings_raw",
    "news": "financial_news_raw",
    "market": "market_bars_raw",
    "gdelt": "gdelt_events_raw",
}

KAFKA_TOPIC_ENV_OVERRIDES: Mapping[StreamName, str] = {
    "sec": "KAFKA_SEC_TOPIC",
    "news": "KAFKA_NEWS_TOPIC",
    "market": "KAFKA_MARKET_TOPIC",
    "gdelt": "KAFKA_GDELT_TOPIC",
}

DEFAULT_EQUITY_SPLITS_TOPIC: str = "equity_splits_raw"
KAFKA_SPLITS_TOPIC_ENV: str = "KAFKA_SPLITS_TOPIC"

DiodeEnvelope = Union[
    SecFilingEnvelope,
    NewsEnvelope,
    MarketBarEnvelope,
    EquitySplitEnvelope,
    GdeltEventEnvelope,
]


def resolve_stream_topic(stream: StreamName) -> str:
    """Resolve the Kafka ingress topic for `stream` (honoring optional env override)."""
    override = optional_env(KAFKA_TOPIC_ENV_OVERRIDES[stream])
    if override is not None:
        return override
    return DEFAULT_KAFKA_TOPICS[stream]


def resolve_splits_topic() -> str:
    """Resolve the Kafka ingress topic for `equity_split.v1` envelopes (honoring optional env override)."""
    override = optional_env(KAFKA_SPLITS_TOPIC_ENV)
    if override is not None:
        return override
    return DEFAULT_EQUITY_SPLITS_TOPIC


def resolve_dlt_topic(topic: str) -> str:
    """Return the canonical dead-letter topic sibling `<topic>.dlt`."""
    cleaned = topic.strip()
    if not cleaned:
        raise ValueError("Kafka topic must be a non-empty string")
    return f"{cleaned}.dlt"


def resolve_bootstrap_servers() -> Tuple[str, ...]:
    """Lazily resolve `KAFKA_BOOTSTRAP_SERVERS` via `require_env_list` (zero literal defaults)."""
    return require_env_list("KAFKA_BOOTSTRAP_SERVERS")


def partition_key_for_envelope(envelope: DiodeEnvelope) -> bytes:
    """Compute the deterministic Kafka partition key for a canonical diode envelope."""
    if isinstance(envelope, SecFilingEnvelope):
        return envelope.cik.encode("utf-8")
    if isinstance(envelope, NewsEnvelope):
        key_text = envelope.tickers[0] if envelope.tickers else envelope.source_hash
        return key_text.encode("utf-8")
    if isinstance(envelope, GdeltEventEnvelope):
        return str(envelope.global_event_id).encode("utf-8")
    return envelope.symbol.encode("utf-8")


def envelope_headers(envelope: DiodeModel) -> Tuple[Tuple[str, bytes], ...]:
    """Build standard Kafka transport headers carrying `schema_version` and `content_sha256`."""
    version = getattr(envelope, "schema_version", None)
    if not isinstance(version, str) or not version.strip():
        raise ValueError(
            f"Envelope {type(envelope).__name__} must define a non-empty string 'schema_version'"
        )
    return (
        ("schema_version", version.strip().encode("utf-8")),
        ("content_sha256", envelope.canonical_sha256().encode("utf-8")),
    )


class DeadLetterRecord(DiodeModel):
    """Canonical dead-letter envelope (`dlt.v1`) for malformed or rejected ingress messages."""

    schema_version: Literal["dlt.v1"] = DLT_SCHEMA_VERSION
    failed_at_utc: UtcDatetime
    original_topic: NonEmptyStr
    reason: NonEmptyStr
    error: Optional[str] = None
    raw_payload: Any


@dataclass(frozen=True)
class PublishedMessage:
    """Immutable record of a framed message dispatched to Kafka or an in-memory sink."""

    topic: str
    key: Optional[bytes]
    value: bytes
    headers: Tuple[Tuple[str, bytes], ...]


class EnvelopePublisher(Protocol):
    """Transport-agnostic publisher interface for versioned diode envelopes and DLT records."""

    def publish(
        self,
        topic: str,
        envelope: DiodeEnvelope,
        *,
        key: Optional[bytes] = None,
    ) -> PublishedMessage: ...

    def publish_dlt(
        self,
        dlt_topic: str,
        record: DeadLetterRecord,
        *,
        key: Optional[bytes] = None,
    ) -> PublishedMessage: ...

    def flush(self) -> None: ...

    def close(self) -> None: ...


class InMemoryPublisher:
    """Deterministic offline `EnvelopePublisher` recorder for unit and contract tests."""

    def __init__(self) -> None:
        self.messages: List[PublishedMessage] = []
        self.dlt_messages: List[PublishedMessage] = []
        self.flushed: int = 0
        self.closed: bool = False

    def _ensure_open(self) -> None:
        if self.closed:
            raise RuntimeError("Cannot publish to a closed publisher")

    def publish(
        self,
        topic: str,
        envelope: DiodeEnvelope,
        *,
        key: Optional[bytes] = None,
    ) -> PublishedMessage:
        self._ensure_open()
        cleaned_topic = topic.strip()
        if not cleaned_topic:
            raise ValueError("Kafka topic must be a non-empty string")
        msg = PublishedMessage(
            topic=cleaned_topic,
            key=key if key is not None else partition_key_for_envelope(envelope),
            value=envelope.to_canonical_bytes(),
            headers=envelope_headers(envelope),
        )
        self.messages.append(msg)
        return msg

    def publish_dlt(
        self,
        dlt_topic: str,
        record: DeadLetterRecord,
        *,
        key: Optional[bytes] = None,
    ) -> PublishedMessage:
        self._ensure_open()
        cleaned_topic = dlt_topic.strip()
        if not cleaned_topic:
            raise ValueError("Kafka DLT topic must be a non-empty string")
        msg = PublishedMessage(
            topic=cleaned_topic,
            key=key,
            value=record.to_canonical_bytes(),
            headers=envelope_headers(record),
        )
        self.dlt_messages.append(msg)
        return msg

    def flush(self) -> None:
        self._ensure_open()
        self.flushed += 1

    def close(self) -> None:
        self.closed = True


class _KafkaSendFuture(Protocol):
    def get(self, timeout: Optional[float] = None) -> Any: ...


class _KafkaClientLike(Protocol):
    def send(
        self,
        topic: str,
        value: Optional[bytes] = None,
        key: Optional[bytes] = None,
        headers: Optional[List[Tuple[str, bytes]]] = None,
    ) -> _KafkaSendFuture: ...

    def flush(self, timeout: Optional[float] = None) -> None: ...

    def close(self, timeout: Optional[float] = None) -> None: ...


def _default_kafka_producer_factory(bootstrap_servers: Sequence[str]) -> _KafkaClientLike:
    try:
        from kafka import KafkaProducer
    except ImportError as exc:
        raise RuntimeError(
            "kafka-python is required for KafkaEnvelopePublisher; "
            'install it with `pip install "collectors[kafka]"`'
        ) from exc

    kwargs: dict[str, Any] = {
        "bootstrap_servers": list(bootstrap_servers),
        "acks": "all",
        "retries": 3,
    }
    try:
        producer: _KafkaClientLike = KafkaProducer(enable_idempotence=True, **kwargs)
    except TypeError:
        producer = KafkaProducer(**kwargs)
    return producer


class KafkaEnvelopePublisher:
    """Fail-fast Kafka ingress publisher wrapping `kafka-python` with canonical diode framing."""

    def __init__(
        self,
        *,
        bootstrap_servers: Optional[Sequence[str]] = None,
        send_timeout_seconds: float = 30.0,
        producer_factory: Optional[Callable[[Sequence[str]], _KafkaClientLike]] = None,
    ) -> None:
        if send_timeout_seconds <= 0.0:
            raise ValueError("send_timeout_seconds must be positive")
        servers = (
            tuple(s.strip() for s in bootstrap_servers if s.strip())
            if bootstrap_servers is not None
            else resolve_bootstrap_servers()
        )
        if not servers:
            raise ValueError("bootstrap_servers must contain at least one broker address")

        factory = producer_factory or _default_kafka_producer_factory
        self._bootstrap_servers: Tuple[str, ...] = servers
        self._send_timeout_seconds: float = send_timeout_seconds
        self._producer: _KafkaClientLike = factory(servers)
        self._closed: bool = False

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("Cannot publish to a closed KafkaEnvelopePublisher")

    def publish(
        self,
        topic: str,
        envelope: DiodeEnvelope,
        *,
        key: Optional[bytes] = None,
    ) -> PublishedMessage:
        self._ensure_open()
        cleaned_topic = topic.strip()
        if not cleaned_topic:
            raise ValueError("Kafka topic must be a non-empty string")
        msg = PublishedMessage(
            topic=cleaned_topic,
            key=key if key is not None else partition_key_for_envelope(envelope),
            value=envelope.to_canonical_bytes(),
            headers=envelope_headers(envelope),
        )
        self._producer.send(
            msg.topic,
            value=msg.value,
            key=msg.key,
            headers=list(msg.headers),
        ).get(timeout=self._send_timeout_seconds)
        return msg

    def publish_dlt(
        self,
        dlt_topic: str,
        record: DeadLetterRecord,
        *,
        key: Optional[bytes] = None,
    ) -> PublishedMessage:
        self._ensure_open()
        cleaned_topic = dlt_topic.strip()
        if not cleaned_topic:
            raise ValueError("Kafka DLT topic must be a non-empty string")
        msg = PublishedMessage(
            topic=cleaned_topic,
            key=key,
            value=record.to_canonical_bytes(),
            headers=envelope_headers(record),
        )
        self._producer.send(
            msg.topic,
            value=msg.value,
            key=msg.key,
            headers=list(msg.headers),
        ).get(timeout=self._send_timeout_seconds)
        return msg

    def flush(self) -> None:
        self._ensure_open()
        self._producer.flush(timeout=self._send_timeout_seconds)

    def close(self) -> None:
        if not self._closed:
            self._producer.close(timeout=self._send_timeout_seconds)
            self._closed = True
