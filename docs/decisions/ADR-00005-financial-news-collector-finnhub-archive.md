# ADR-00005: Financial News Public Collector — Live Finnhub Streamer & Historical Archive Normalizers

- **Date**: 2026-12-02 20:39 UTC
- **Status**: ACCEPTED
- **Deciders**: Repository Maintainers
- **Subsystem**: `news` / `contracts` / `kafka` / `tests`
- **Linked Commits**: [`f627da2`](../../src/collectors/news/finnhub.py), [`f19e3f4`](../../src/collectors/news/archives.py), [`01c04f5`](../../src/collectors/news/emitter.py), [`4cc938e`](../../src/collectors/news/runner.py)

---

## 1. Context & Problem Statement

Following [`ADR-00003`](ADR-00003-diode-envelopes-manifests-kafka-contract.md) (`NewsEnvelope` / `news.v1`, `StagingManifest`, `EnvelopePublisher`) and [`ADR-00004`](ADR-00004-sec-edgar-collector-registry-and-emitter.md) (SEC EDGAR public collector), the second public-ingress stream required by the air-gapped two-zone architecture is **Financial News**:

1. **Live forward news streaming** from the Finnhub company-news REST endpoint (`/api/v1/company-news`) throttled to free-tier quotas ($\le 60\text{ req/min}$) and published to the canonical Kafka ingress topic (`financial_news_raw`).
2. **Historical multi-year news archive normalization** (`2018–2025+`) from local reproducible archives — specifically **FNSPID** Parquet / JSONL / CSV datasets and **SEC Form 8-K / 6-K** staged JSON disclosures — emitted as SHA-256-verified staging drops (`staging_drop/news/`).

Per [`.agents/rules/data_sources.md`](../../.agents/rules/data_sources.md), Finnhub is strictly prohibited for multi-year historical backfills (its free tier spans $\approx 1$ year), and ephemeral web scrapers or `yfinance.Ticker.news` are excluded from reproducible historical collection. Equally, per the **Zero A Priori Decisions** principle established in [`ADR-00004`](ADR-00004-sec-edgar-collector-registry-and-emitter.md), `collectors.news` MUST remain strictly lossless and brand-neutral:

- **No downstream universe filtering** (no S&P 500 point-in-time constituent drop logic).
- **No editorial or content policy filtering** (no clickbait blacklists, no Motley Fool / Seeking Alpha disclaimer regexes, no 40-word paywall/stub truncation, no sentiment scoring).
- **No database drivers or downstream state** (zero PostgreSQL, Memgraph, Neo4j, or LLM imports).

---

## 2. Decision Drivers

1. **Strict Live-vs-Historical Partitioning**: Enforce at the client boundary that Finnhub is only queried over a bounded forward-streaming lookback window (default `7` days, hard maximum `30` days), preventing accidental multi-year backfill requests against Finnhub.
2. **Zero-Literal Configuration & Lazy Secret Access**: `FINNHUB_API_KEY` must be resolved lazily via `collectors.config.require_env("FINNHUB_API_KEY")` (never at import time, never with fallback literals), while `FINNHUB_TICKERS` uses `optional_env_list("FINNHUB_TICKERS")`.
3. **Deterministic Content Hashing & Deduplication**: Every emitted `NewsEnvelope` computes its canonical `source_hash` via `NewsEnvelope.build(...)` (`collectors.contracts.news.compute_news_source_hash`) over `(source_provider, published_at_utc, headline, body)` with UTC normalization.
4. **Scalable Historical Diode Staging**: Multi-year FNSPID archives contain tens to hundreds of thousands of articles. Writing one `.json` file per article would exhaust inodes and bloat `StagingManifest`; chunked NDJSON (`.jsonl`) shards tracked by SHA-256 and `record_count` in `StagingManifest` keep memory bounded and verification fast.
5. **100% Offline Deterministic Verification**: Every HTTP client, clock/sleep call, Kafka publisher, and archive reader must accept clean dependency injection so all unit tests run offline (`pytest` default without `-m live_network`) and pass `mypy --strict`.

---

## 3. Proposed Design

### 3.1 Package Architecture (`src/collectors/news/`)

Create a dedicated, brand-neutral `collectors.news` subpackage containing four cohesive modules:

1. **`collectors.news.finnhub` (Live Forward Finnhub Client & Rate Limiter)**:
   - `FinnhubTokenBucket`: Thread-safe continuous-refill token bucket ($b(t) = \min(B, b(t_0) + r(t - t_0))$) defaulting to $B = 60$ tokens per $60\text{ s}$ ($r = 1.0\text{ token/s}$) with injectable `clock` (`time.monotonic`) and `sleeper` (`time.sleep`).
   - `FINNHUB_COMPANY_NEWS_URL = "https://finnhub.io/api/v1/company-news"` and `MAX_LIVE_LOOKBACK_DAYS = 30`.
   - `FinnhubNewsClient`:
     - Lazy credential loading via `require_env("FINNHUB_API_KEY")` (or explicit `api_key` constructor injection for tests).
     - Injectable `http_get: JsonHttpGetter` (stdlib `urllib.request` default with bounded timeout and retry/backoff on transient 429/5xx).
     - `fetch_company_news(ticker, *, lookback_days=7, as_of_utc=None) -> Tuple[NewsEnvelope, ...]`:
       - Validates `1 <= lookback_days <= MAX_LIVE_LOOKBACK_DAYS` (raises `ValueError` on historical backfill attempts exceeding `30` days).
       - Throttles via `FinnhubTokenBucket.acquire()`.
       - Normalizes Finnhub response objects (`id`, `headline`, `summary`, `url`, `datetime`, `related`) into canonical `NewsEnvelope` (`source_provider="finnhub"`, `external_id=str(id)`, `published_at_utc` from Unix epoch, `body=summary`, `tickers` normalized to include the queried ticker plus any valid `related` tickers).
       - Preserves all items verbatim without editorial, paywall, or clickbait filtering.
2. **`collectors.news.archives` (Lossless Historical FNSPID & Form 8-K/6-K Normalizers)**:
   - `normalize_archive_record(record, *, default_provider, ingested_at_utc=None) -> Optional[NewsEnvelope]`:
     - Schema-tolerant field normalization across common FNSPID and staged 8-K/6-K column names:
       - Headline: `headline`, `title`, `Article_title`
       - Body: `body`, `text`, `article`, `Article`, `content`, `summary`
       - Published timestamp: `published_at_utc`, `published_at`, `published`, `Date`, `date`, `timestamp`, `filing_date` (parsed to UTC; date-only `YYYY-MM-DD` stamped at `00:00:00Z`)
       - Tickers: `tickers`, `ticker_symbols`, `ticker`, `symbol`, `Stock_symbol` (str or sequence, comma/space split, uppercased, deduplicated)
       - Provider: `source_provider`, `provider`, `publisher`, `Publisher`, `source` (falling back to `default_provider`)
       - URL / External ID: `source_url` / `url` / `Url` / `link`, `external_id` / `doc_id` / `accession_number` / `id`
     - Skips strictly malformed rows lacking a non-empty headline or parseable timestamp (logging/counting drops transparently without silent mutation), while retaining 100% of valid rows verbatim.
   - `iter_fnspid_parquet_envelopes(path, *, batch_size=1024, ingested_at_utc=None) -> Iterator[NewsEnvelope]` (optional `pyarrow` dependency imported lazily so base installs stay lightweight; raises clear `RuntimeError` if `pyarrow` is absent).
   - `iter_jsonl_news_envelopes(path, *, default_provider="archive", ingested_at_utc=None) -> Iterator[NewsEnvelope]` (pure stdlib NDJSON reader for FNSPID JSONL exports and staged Form 8-K / 6-K catalogs).
   - `iter_staged_8k_news_envelopes(path, *, ingested_at_utc=None) -> Iterator[NewsEnvelope]` (reads single-object JSON or JSON-array / JSONL Form 8-K/6-K news records with `default_provider="sec_edgar_8k"`).
3. **`collectors.news.emitter` (Stateless Kafka Publisher & Chunked NDJSON Staging Drop Emitter)**:
   - `NEWS_NDJSON_SCHEMA_VERSION = "news.v1"` (reuses `NEWS_SCHEMA_VERSION` from `collectors.contracts.news`).
   - `DEFAULT_NEWS_SHARD_RECORDS = 5_000`.
   - `publish_news_to_kafka(envelopes, publisher, *, topic=None, dedupe_in_batch=True) -> Tuple[PublishedMessage, ...]`:
     - Resolves canonical topic via `resolve_stream_topic("news")` (`financial_news_raw` or `KAFKA_TOPIC_NEWS` override).
     - Keys messages by primary ticker (`envelope.tickers[0]`) when present, else `envelope.source_hash`, and deduplicates identical `source_hash` within the batch when `dedupe_in_batch=True`.
   - `emit_news_staging_drop(staging_root, envelopes, *, batch_id, max_records_per_shard=DEFAULT_NEWS_SHARD_RECORDS, created_at_utc=None, manifest_name="manifest.json") -> Tuple[Path, int]`:
     - Streams `NewsEnvelope` iterables into atomic chunked NDJSON files (`shards/{batch_id}_{idx:05d}.jsonl`) using `atomic_write_bytes`, tracking exact SHA-256, `byte_size`, `record_count`, and `envelope_schema_version="news.v1"` in `StagingManifest(stream="news", ...)`.
     - Deduplicates identical `source_hash` values across the emitted batch.
4. **`collectors.news.runner` (Stateless Live Polling & Archive Export CLI)**:
   - `poll_finnhub_once(client, publisher, tickers, *, lookback_days=7, seen_hashes=None, topic=None) -> PollRunStats`:
     - Stateless single-pass live poll across `tickers`, suppressing already-seen `source_hash` values in memory across loop iterations and publishing new `NewsEnvelope`s to Kafka.
   - `run_finnhub_polling_loop(...)`: Clean SIGINT/SIGTERM-aware loop with configurable interval and optional `max_cycles` for deterministic testing (zero APScheduler or database coupling).
   - CLI entry points (`python -m collectors.news.runner poll-finnhub ...` and `stage-archive ...`).

---

## 4. Resolved Design Choices

1. **Live Finnhub Full-Text vs. API-Native (`headline` + `summary`) — Locked to Option A**:
   - `collectors.news.finnhub` stays strictly API-native (`headline` + Finnhub `summary` only, zero third-party HTML scraping). Avoids paywall/anti-bot fragility, third-party scraping liability, and redundant dependencies; deep operational detail comes from SEC 8-K/6-K disclosures and transcripts.
2. **Historical Staging Format (`emit_news_staging_drop`) — Locked to Option A**:
   - Chunked NDJSON shards (`shards/{batch_id}_{idx:05d}.jsonl`, default `5_000` envelopes/shard) tracked in `StagingManifest` with SHA-256 and `record_count` — stdlib-only, streaming-friendly, zero inode bloat on multi-year FNSPID drops.

---

## 5. Staged Implementation & Commit Ledger

Executed strictly one self-contained stage at a time while keeping `ADR-00005` in `PROPOSED`, then backfilled on transition to `ACCEPTED`:

- **Stage `5a` — Live Finnhub Client & Rate Limiter** ([`f627da2`](../../src/collectors/news/finnhub.py)): Added [`src/collectors/news/finnhub.py`](../../src/collectors/news/finnhub.py) (`FinnhubTokenBucket`, `FinnhubNewsClient`, live-only 30-day lookback ceiling) + [`tests/news/test_finnhub.py`](../../tests/news/test_finnhub.py).
- **Stage `5b` — Historical Archive Normalizers (FNSPID & Form 8-K/6-K)** ([`f19e3f4`](../../src/collectors/news/archives.py)): Added [`src/collectors/news/archives.py`](../../src/collectors/news/archives.py) (`normalize_archive_record`, `iter_jsonl_news_envelopes`, `iter_csv_news_envelopes`, `iter_staged_8k_news_envelopes`, lazy `iter_fnspid_parquet_envelopes`) + [`tests/news/test_archives.py`](../../tests/news/test_archives.py).
- **Stage `5c` — Stateless Kafka Publisher & Chunked NDJSON Staging Emitter** ([`01c04f5`](../../src/collectors/news/emitter.py)): Added [`src/collectors/news/emitter.py`](../../src/collectors/news/emitter.py) (`publish_news_to_kafka`, `emit_news_staging_drop`) + [`tests/news/test_news_emitter.py`](../../tests/news/test_news_emitter.py).
- **Stage `5d` — Stateless Runner CLI, Package Exports & Packaging** ([`4cc938e`](../../src/collectors/news/runner.py)): Added [`src/collectors/news/runner.py`](../../src/collectors/news/runner.py), [`src/collectors/news/__init__.py`](../../src/collectors/news/__init__.py), tightened `[project.optional-dependencies].news` in [`pyproject.toml`](../../pyproject.toml), + [`tests/news/test_news_runner.py`](../../tests/news/test_news_runner.py).
- **Final Backfill**: Flipped `ADR-00005` and [`docs/decisions/index.md`](index.md) to `ACCEPTED` with all 4 stage hashes so downstream consumers can cut over onto `collectors.news`.

---

## 6. Verification Plan

Every stage must pass inside `collectors`:
- `mypy` (`strict = true`, zero errors)
- `pytest -q` (offline default, including `tests/docs/test_adr_integrity.py`, `tests/test_env_policy_invariants.py`, `tests/test_boundary_invariants.py`, and all `tests/news/` suites)
- Zero brand/downstream leakage and zero non-empty `os.getenv` fallback literals.
