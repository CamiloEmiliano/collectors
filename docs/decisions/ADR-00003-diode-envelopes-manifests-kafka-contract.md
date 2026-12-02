# ADR-00003: Versioned Diode Staging Envelopes, SHA-256 Manifests & Kafka Ingress Contracts

- **ADR ID**: ADR-00003
- **Filename**: `ADR-00003-diode-envelopes-manifests-kafka-contract.md`
- **Date**: 2026-12-02 04:37 UTC
- **Status**: ACCEPTED
- **Target Subsystem**: `contracts` / `staging` / `kafka`
- **Linked Commits**: [`209c27b`](../../src/collectors/contracts/base.py), [`2abf49e`](../../src/collectors/contracts/sec.py), [`2abf49e`](../../src/collectors/contracts/news.py), [`2abf49e`](../../src/collectors/contracts/market.py), [`ed8076b`](../../src/collectors/contracts/staging.py), [`b7826cb`](../../src/collectors/contracts/kafka.py)

---

## 1. Context & Problem Statement

With repository governance ([`ADR-00001`](ADR-00001-record-architecture-decisions-and-rules-.md)) and packaging, lazy configuration, boundary invariants, and CI gates ([`ADR-00002`](ADR-00002-package-layout-env-policy-and-ci-gates--.md)) accepted, `collectors` needs a single, strongly typed, versioned **diode contract layer** before porting or building any individual collector (`sec`, `news`, or `market`).

In a two-zone architecture, `collectors` operates strictly as an internet-facing public-ingress producer feeding one or more downstream consumers across two narrow one-way boundaries:

1. **Batch file staging volumes** (`staging_drop/<stream>/`, mounted read-write in the collector zone and read-only in downstream consumer zones).
2. **Real-time ingress topics** (Kafka topics `sec_filings_raw`, `financial_news_raw`, and `market_bars_raw`, with dead-letter sibling topics `<topic>.dlt`).

Without a unified contract package enforced at the emitter boundary, four recurring failure modes appear across collectors and consumers:

1. **Ad-hoc schema drift & silent missing fields**: Collectors emit inconsistent keys (`text` vs. `content`, omitted `cik`/`ticker`, un-normalized item codes), causing silent entity misclassification or dropped records downstream.
2. **Temporal & look-ahead ambiguity**: Naive datetimes, mixed local timezones, or conflating publication/acceptance timestamps with ingestion timestamps corrupt downstream point-in-time (`as_of`) replay guarantees.
3. **Torn / partial staging reads**: Writing batch JSON or Parquet files directly into watched staging directories lets read-only consumers observe truncated files or corrupted uploads.
4. **Unverified diode crossings & cross-repo breakage**: Without explicit `schema_version` tags and cryptographic `SHA-256` manifests, downstream consumers cannot deterministically verify artifact integrity or safely detect breaking schema changes.

---

## 2. Decision Drivers & Invariants

1. **Explicit Major Schema Versioning**: Every emitted envelope and manifest declares a strict literal `schema_version` (`sec.v1`, `news.v1`, `market_bar.v1`, `manifest.v1`). Additive optional fields stay backwards-compatible within a major version; breaking changes increment the major version.
2. **Strict UTC Temporal Discipline**: All timestamps (`accepted_at_utc`, `published_at_utc`, `ingested_at_utc`, `ts_utc`, `created_at_utc`) MUST be timezone-aware and normalized to UTC. Naive timestamps fail validation immediately.
3. **Deterministic Canonical Serialization & `SHA-256` Digests**: Canonical JSON serialization (UTF-8, sorted keys, compact separators, `allow_nan=False`) ensures identical payloads always produce identical lowercase 64-hex `SHA-256` digests across Python runs and operating systems.
4. **Strict Emitter Validation (`extra="forbid"`)**: Envelopes reject undeclared keys and NaN/Inf floats at construction time so typos or stray debug metadata never cross the diode.
5. **Atomic Crash-Safe Staging Drops**: Staging artifacts use write-temp $\rightarrow$ `fsync` $\rightarrow$ atomic `os.replace`, followed by writing the `SHA-256` manifest last as the batch commit marker. Manifest verification strictly blocks relative path-traversal escapes (`..`) and symlinks outside the staging root.
6. **Zero-Literal Configuration & Boundary Compliance**: Kafka broker addresses and topic overrides resolve lazily via [`src/collectors/config.py`](../../src/collectors/config.py) ([`.agents/rules/env_policy.md`](../../.agents/rules/env_policy.md)). Base `collectors` keeps Kafka client imports lazy so offline tests and non-Kafka deployments require zero broker dependencies, while maintaining full compliance with [`.agents/rules/data_sources.md`](../../.agents/rules/data_sources.md).

---

## 3. Considered Alternatives & Rejection Rationale

- **Alternative A: Define separate ad-hoc dataclasses or dicts inside each stream collector (`sec`, `news`, `market`).** Rejected. Duplicates UTC validation, canonical hashing, atomic staging logic, and schema-version conventions across three modules and invites cross-stream drift.
- **Alternative B: Use Avro / Protobuf + an external Schema Registry service from day one.** Rejected. Introduces heavy operational infrastructure (Schema Registry + codegen toolchain) for a lightweight public-ingress library; strict Pydantic v2 models paired with canonical JSON, explicit `schema_version`, and Parquet-aligned column definitions deliver strong contract guarantees with zero extra services, while leaving future wire-format adapters open.
- **Alternative C: Write staging files directly in place and rely on filename polling without manifests.** Rejected. Vulnerable to torn reads under concurrent read-only consumers and lacks end-to-end cryptographic verification across air-gapped volume transfers.
- **Alternative D: Provide a silent no-op Kafka fallback when `kafka-python` is unavailable.** Rejected. Silent no-ops hide misconfigured production deployments; tests should inject an explicit `InMemoryPublisher` conforming to the `EnvelopePublisher` protocol, while `KafkaEnvelopePublisher` fails fast when the `kafka` extra is not installed.

---

## 4. Decision Outcome

Introduce a cohesive contracts subpackage under `src/collectors/contracts/` covering four tightly coupled components:

### 4.1 Base Envelope Primitives, UTC Normalization & Canonical Hashing (`src/collectors/contracts/base.py`)

- **`DiodeModel(BaseModel)`**: Frozen (`frozen=True`), strict extra-key rejection (`extra="forbid"`), whitespace stripping where appropriate, and deterministic serialization via `.to_canonical_json() -> str` and `.to_canonical_bytes() -> bytes`.
- **UTC Validator Helpers**:
  - `ensure_utc_datetime(value: datetime) -> datetime`: rejects naive datetimes (`tzinfo is None` or `utcoffset() is None`) and converts timezone-aware inputs to `timezone.utc`.
  - `UtcDatetime`: annotated Pydantic type applying `ensure_utc_datetime` uniformly across all envelopes and manifests.
- **Deterministic Hashing & JSON Primitives**:
  - `canonical_json_bytes(payload: Mapping[str, Any]) -> bytes`: encodes via `json.dumps(..., sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")`.
  - `sha256_bytes(data: bytes) -> str` and `sha256_file(path: Path, *, chunk_size: int = 1 << 20) -> str`: lowercase 64-character hex `SHA-256` digests.
  - `SHA256Hex`: annotated string type validating `^[0-9a-f]{64}$`.

### 4.2 Canonical Public-Stream Envelopes

1. **Stream 1 — Regulatory Disclosures (`src/collectors/contracts/sec.py`, `SecFilingEnvelope`, `schema_version="sec.v1"`)**:
   - Models both batch filings (`staging_drop/sec/`) and live current reports (Kafka `sec_filings_raw`, e.g., Form 8-K, 6-K, Form 4).
   - **`SecExhibitRecord(DiodeModel)`**:
     - `exhibit_type: str` (e.g., `"EX-10.1"`, `"EX-21"`, `"EX-99.1"`)
     - `description: str`
     - `filename: Optional[str]`
     - `sha256: SHA256Hex`
     - `inline_text: Optional[str]` and `artifact_relative_path: Optional[str]` (at least one populated; supports inline text for compact press releases or sidecar artifact links for large Exhibit 10/21 filings without bloating JSON envelopes).
   - **`SecFilingEnvelope(DiodeModel)`**:
     - `schema_version: Literal["sec.v1"] = "sec.v1"`
     - `accession_number: str` (validated `^\d{10}-\d{2}-\d{6}$`)
     - `cik: str` (normalized zero-padded 10-digit string `^\d{10}$`)
     - `ticker: Optional[str]` (uppercased when present; optional for non-US/unlisted registrants)
     - `company_name: str` (non-empty)
     - `form_type: str` (canonical uppercase form identifier, e.g., `"10-K"`, `"10-Q"`, `"8-K"`, `"20-F"`, `"6-K"`, `"4"`)
     - `filing_date: date`
     - `accepted_at_utc: UtcDatetime` (SEC EDGAR acceptance timestamp — authoritative knowledge cutoff)
     - `ingested_at_utc: UtcDatetime`
     - `items: Tuple[str, ...] = ()` (normalized item list for current reports, e.g., `("Item 1.01", "Item 8.01")`)
     - `headline: Optional[str] = None`
     - `raw_sections: Dict[str, str]` (canonical section key $\rightarrow$ extracted narrative text)
     - `exhibits: Tuple[SecExhibitRecord, ...] = ()`
     - `source_url: Optional[str] = None`
     - `payload_sha256: SHA256Hex` (computed deterministically over canonical filing content fields)
   - Factory helper `SecFilingEnvelope.build(...)` computes `payload_sha256` automatically from canonical content so emitters cannot forget or miscalculate the digest, and `verify_payload_sha256()` lets consumers re-verify it.

2. **Stream 2 — Financial News (`src/collectors/contracts/news.py`, `NewsEnvelope`, `schema_version="news.v1"`)**:
   - Models live production streaming (Finnhub $\rightarrow$ Kafka `financial_news_raw`) and reproducible historical news archives (SEC 8-K / FNSPID $\rightarrow$ `staging_drop/news/`).
   - **`NewsEnvelope(DiodeModel)`**:
     - `schema_version: Literal["news.v1"] = "news.v1"`
     - `source_provider: str` (non-empty lowercase identifier, e.g., `"finnhub"`, `"fnspid"`, `"sec_8k"`)
     - `external_id: Optional[str] = None`
     - `published_at_utc: UtcDatetime`
     - `ingested_at_utc: UtcDatetime`
     - `tickers: Tuple[str, ...] = ()` (deduplicated, uppercased)
     - `headline: str` (non-empty)
     - `body: str = ""` (explicit empty string when headline-only; never `None`)
     - `source_url: Optional[str] = None`
     - `source_hash: SHA256Hex` (deterministic deduplication hash over canonical `(source_provider, published_at_utc, headline, body)`)
   - Factory helper `NewsEnvelope.build(...)` computes `source_hash` automatically, paired with `verify_source_hash()`.

3. **Stream 3 — Market Bars & Microstructure Diode Output (`src/collectors/contracts/market.py`, `MarketBarEnvelope`, `schema_version="market_bar.v1"`)**:
   - Models compact diode bars (`staging_drop/market/bars_1m/`, `bars_1d/`, and Kafka `market_bars_raw`) across both IEX TOPS 1.6 and reference feeds (`yfinance`, consolidated SIP).
   - **`MarketBarEnvelope(DiodeModel)`**:
     - `schema_version: Literal["market_bar.v1"] = "market_bar.v1"`
     - `symbol: str` (non-empty uppercase ticker)
     - `bar_interval: Literal["1m", "1d"]`
     - `ts_utc: UtcDatetime` (canonical UTC **bar open** timestamp, matching Polygon/Alpaca/Parquet quant lake conventions for `[ts_utc, ts_utc + interval)`)
     - `ts_close_utc: Optional[UtcDatetime] = None` (optional exact UTC bar or session close timestamp for look-ahead-free point-in-time cutoffs, e.g., handling early-close sessions; when present, validated `ts_close_utc > ts_utc`)
     - `open: float`, `high: float`, `low: float`, `close: float` (finite, strictly $> 0$, enforcing `low <= min(open, close)` and `max(open, close) <= high`)
     - `volume: int` ($\ge 0$)
     - `vwap: Optional[float] = None` (when present: finite and $> 0$)
     - `trade_count: int = 0` ($\ge 0$)
     - `twap_bid: Optional[float] = None` (when present: finite and $> 0$)
     - `twap_ask: Optional[float] = None` (when present: finite and $> 0$; **raw exchange values preserved** — occasional crossed books where `twap_ask < twap_bid` are permitted so valid trade/halt bars are never dropped)
     - `mean_spread_bps: Optional[float] = None` (when present: finite; signed values permitted to reflect raw crossed-quote bars faithfully)
     - `halt_count: int = 0` ($\ge 0$; counts IEX TOPS `0x48` Trading Status halts and LULD pauses within the bar)
     - `feed_venue: str` (non-empty lowercase venue provenance, e.g., `"iex_tops"`, `"sip"`, `"yfinance"`)
     - `adjustment_basis: Literal["unadjusted", "split_adjusted", "total_return"] = "unadjusted"`
     - `ingested_at_utc: UtcDatetime`
   - Declares `MARKET_BAR_PARQUET_COLUMNS` (ordered column-name and logical-type specification) so the compiled native IEX TOPS 1.6 parser (`ADR-00006`) emits Zstd Parquet files matching `MarketBarEnvelope` 1-to-1 without per-row Python serialization.

### 4.3 Atomic Staging Drop Writer & SHA-256 Manifest Verifier (`src/collectors/contracts/staging.py`)

- **`ArtifactEntry(DiodeModel)`**:
  - `relative_path: str` (strictly relative POSIX path; forbids leading `/`, drive prefixes, and `..` traversal components)
  - `sha256: SHA256Hex`
  - `byte_size: int` ($\ge 0$)
  - `record_count: int` ($\ge 0$)
  - `envelope_schema_version: str` (e.g., `"sec.v1"`, `"news.v1"`, `"market_bar.v1"`)
- **`StagingManifest(DiodeModel)`**:
  - `schema_version: Literal["manifest.v1"] = "manifest.v1"`
  - `batch_id: str` (non-empty unique batch identifier)
  - `stream: Literal["sec", "news", "market"]`
  - `created_at_utc: UtcDatetime`
  - `producer_version: str` (populated from `collectors.__version__`)
  - `artifacts: Tuple[ArtifactEntry, ...]` (non-empty)
- **Atomic Write Primitives**:
  - `atomic_write_bytes(dest: Path, data: bytes) -> Tuple[str, int]`: writes to a same-directory temporary file, flushes + `os.fsync()`, atomically swaps via `os.replace()`, cleans up temp file on exception, and returns `(sha256, byte_size)`.
  - `atomic_write_json_envelope(dest: Path, envelope: DiodeModel) -> ArtifactEntry`: serializes via `envelope.to_canonical_bytes()` and writes atomically.
  - `atomic_write_ndjson_envelopes(dest: Path, envelopes: Sequence[DiodeModel]) -> ArtifactEntry`: writes deterministic canonical newline-delimited JSON atomically for multi-record batches.
  - `write_staging_manifest(staging_root: Path, manifest: StagingManifest, *, manifest_name: str = "manifest.json") -> Path`: validates all referenced artifacts exist inside `staging_root` and writes the manifest atomically last.
- **Consumer-Side Verification (`verify_staging_manifest`)**:
  - `ManifestIntegrityError(RuntimeError)`: raised on schema failure, missing artifact, path-traversal / symlink escape outside `staging_root`, byte-size mismatch, or `SHA-256` digest mismatch.
  - `verify_staging_manifest(manifest_path: Path, *, staging_root: Optional[Path] = None) -> StagingManifest`: validates manifest JSON, resolves every artifact strictly inside `staging_root`, verifies byte size and `SHA-256` digest, and returns the validated `StagingManifest`.

### 4.4 Kafka Ingress Framing, Partition Keying & Publisher Protocol (`src/collectors/contracts/kafka.py`)

- **Canonical Stream Routing & Partition Keying**:
  - Stream-to-default-topic roles (`sec` $\rightarrow$ `sec_filings_raw`, `news` $\rightarrow$ `financial_news_raw`, `market` $\rightarrow$ `market_bars_raw`) with dead-letter suffix `<topic>.dlt`.
  - Topic resolution helper reads explicit runtime overrides lazily via `optional_env(...)` and broker connection strings strictly via `require_env("KAFKA_BOOTSTRAP_SERVERS")` — zero hardcoded hostnames or ports.
  - Deterministic `partition_key_for_envelope(envelope) -> bytes`:
    - `SecFilingEnvelope` $\rightarrow$ `cik` (preserves per-issuer filing order)
    - `NewsEnvelope` $\rightarrow$ `tickers[0]` when present, else `source_hash`
    - `MarketBarEnvelope` $\rightarrow$ `symbol` (preserves per-symbol bar order)
- **Message Framing & Dead-Letter Record**:
  - Kafka message value = `envelope.to_canonical_bytes()`.
  - Kafka message headers = `[("schema_version", ...), ("content_sha256", ...)]`.
  - `DeadLetterRecord(DiodeModel)` (`schema_version="dlt.v1"`) captures `failed_at_utc`, `original_topic`, `reason`, `error`, and `raw_payload` for deterministic DLT routing.
- **Transport Protocol & Implementations**:
  - `EnvelopePublisher(Protocol)`: `publish(topic, envelope, *, key=None)`, `publish_dlt(dlt_topic, record)`, `flush()`, `close()`.
  - `InMemoryPublisher`: lightweight deterministic recorder for offline unit and integration tests.
  - `KafkaEnvelopePublisher`: lazily imports `kafka.KafkaProducer` inside `__init__` (`acks="all"`, `retries=3`, idempotence when supported) and fails fast with a clear `RuntimeError` if the `kafka` extra is not installed.

---

## 5. Staged Implementation Plan & Verification Gate

Per [`.agents/rules/workflow.md`](../../.agents/rules/workflow.md), this ADR remains `PROPOSED` across the following four self-contained, bite-sized stages, transitioning to `ACCEPTED` in a final backfill commit linking every stage's commit hash:

- **Stage 3a — Base Envelope Primitives, UTC Discipline & SHA-256 Helpers**:
  - Scope: `src/collectors/contracts/__init__.py`, `src/collectors/contracts/base.py`, `tests/contracts/test_base.py` (3 files).
  - Gate: `mypy` + `pytest tests/contracts/test_base.py -v`.
- **Stage 3b — Public-Stream Envelope Schemas (`sec`, `news`, `market`)**:
  - Scope: `src/collectors/contracts/sec.py`, `src/collectors/contracts/news.py`, `src/collectors/contracts/market.py`, `tests/contracts/test_envelopes.py` (4 files).
  - Gate: `mypy` + `pytest tests/contracts/test_envelopes.py -v`.
- **Stage 3c — Atomic Staging Drop Writer & SHA-256 Manifest Verifier**:
  - Scope: `src/collectors/contracts/staging.py`, `tests/contracts/test_staging.py` (2 files).
  - Gate: `mypy` + `pytest tests/contracts/test_staging.py -v` (covering atomic writes, tamper detection, and path-traversal rejection).
- **Stage 3d — Kafka Ingress Publisher Protocol, Partition Keying & DLT Framing**:
  - Scope: `src/collectors/contracts/kafka.py`, `tests/contracts/test_kafka.py`, plus top-level exports in `src/collectors/contracts/__init__.py` (3 files).
  - Gate: `mypy` + full `pytest -v` (verifying zero env-policy violations, zero boundary violations, and ADR integrity).

*(Final step after Stage 3d review: backfill `ADR-00003` and [`docs/decisions/index.md`](index.md) to `ACCEPTED` with all stage commit hashes per [`.agents/skills/adr-implementation/SKILL.md`](../../.agents/skills/adr-implementation/SKILL.md).)*

---

## 6. Consequences & Risks

- **Positive Guarantees**:
  - Gives downstream air-gapped consumers a single versioned, cryptographically verified contract layer usable independently of any upstream fetcher.
  - Eliminates silent naive-timestamp drift, torn staging reads, and schema mismatch bugs before any stream collector is ported.
- **Trade-offs & Mitigations**:
  - *Strict `extra="forbid"`*: Upstream APIs adding unexpected fields will fail validation if passed straight into envelopes without explicit mapping; mitigated by having each stream collector (`ADR-00004`–`ADR-00006`) explicitly map raw provider payloads into canonical envelope constructors.
  - *Crossed quotes preserved faithfully*: Allowing `twap_ask < twap_bid` and signed `mean_spread_bps` preserves lossless exchange ground truth for trade/halt bars without dropping data; downstream consumers that require strictly positive spreads filter or flag negative-spread bars explicitly.
  - *Per-row overhead for high-volume tick data*: `MarketBarEnvelope` targets compact `1m`/`1d` diode bars (~1–5 MB/day) and Kafka alerts, **not** raw tick/quote Parquet lakes, which the native IEX TOPS parser writes directly to Zstd Parquet using the aligned Arrow schema.
