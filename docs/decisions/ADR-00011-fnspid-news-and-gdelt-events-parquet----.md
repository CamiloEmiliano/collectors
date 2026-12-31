# ADR-00011: Filtered FNSPID News & GDELT 2.0 Events Hive Parquet Collectors

- **Date**: 2026-12-31 05:58 UTC
- **Status**: ACCEPTED
- **Deciders**: Repository Maintainers
- **Subsystem**: `contracts` / `news` / `gdelt` / `tests`
- **Linked Commits**: [`84488d9`](../../src/collectors/contracts/gdelt.py), [`635a2c2`](../../src/collectors/news/archives.py), [`063b225`](../../src/collectors/news/emitter.py), [`23abc95`](../../src/collectors/news/runner.py), [`95dafe3`](../../src/collectors/gdelt/events.py), [`ed59a14`](../../src/collectors/gdelt/emitter.py), [`912f98f`](../../src/collectors/gdelt/runner.py)

---

## 1. Context & Problem Statement

[`ADR-00005`](ADR-00005-financial-news-collector-finnhub-archive.md) established the founding `news.v1` diode contract and local archive normalizers (`src/collectors/news/archives.py`, `src/collectors/news/emitter.py`, `src/collectors/news/runner.py`), while [`ADR-00010`](ADR-00010-massive-sip-l1-market-lake-and-splits---.md) introduced Hive-partitioned Zstd Parquet staging backed by atomic cumulative `StagingManifest` merges and resumable JSON ingest ledgers for multi-year market history.

Scaling historical event collection continuously across multi-year research windows (e.g., **2018-01-01 through 2023-12-31**, 72 monthly blocks) across both **company-level news archives (FNSPID)** and **geopolitical / macro event streams (GDELT 2.0 Events)** exposes four concrete gaps in `collectors`:

1. **Unfiltered & Uncompressed FNSPID Staging Bottlenecks ([`src/collectors/news/archives.py`](../../src/collectors/news/archives.py), [`src/collectors/news/emitter.py`](../../src/collectors/news/emitter.py), [`src/collectors/news/runner.py`](../../src/collectors/news/runner.py))**:
   - Full FNSPID news exports (`nasdaq_exteral_data.csv` at ~23.2 GB plus `All_external.csv`) span 1999–2023 across ~4,775 tickers and include four redundant extractive summary columns (`Lsa_summary`, `Luhn_summary`, `Textrank_summary`, `Lexrank_summary`) that account for over half of the raw CSV payload.
   - `stage_news_archive` currently accepts only a single local file path, lacks caller-supplied date-window (`--start-date`, `--end-date`) and ticker-allowlist (`--symbols`, `--symbols-file`) clipping during streaming, writes uncompressed NDJSON shards (`shards/*.jsonl`), overwrites `manifest.json` on each run, and maintains an unbounded in-memory `seen_hashes` set across the entire archive.
   - Combining both `All_external.csv` (dense in 2018–2020) and `nasdaq_exteral_data.csv` (dense full text in 2020–December 2023) into one deduplicated, monthly Hive-partitioned Zstd Parquet drop requires multi-input support, optional stdlib HTTP streaming (avoiding a mandatory 23 GB local raw download), and bounded-memory monthly upsert deduplication.
2. **Absence of a Canonical Geopolitical Event Stream (`gdelt_event.v1`)**:
   - GDELT 2.0 Events (`*.export.CSV.zip`, 15-minute UTC cadence from February 19, 2015 onward) provides structured CAMEO-coded geopolitical, trade, sanction, strike, blockade, and conflict records (`Actor1`, `Actor2`, `EventCode`, `QuadClass`, `GoldsteinScale`, `NumMentions`, `AvgTone`, exact `ActionGeo` coordinates, `DATEADDED`, and `SOURCEURL`).
   - Unlike GDELT GKG (~2.5 TB/year raw due largely to `V2GCAM`), GDELT 2.0 Events is compact (~2–10 MB/day zipped) and shrinks to roughly **100–250 MB** of Zstd Parquet across 2018–2023 when callers clip on minimum mentions, CAMEO quad classes, or severity thresholds during streaming.
   - `NewsEnvelope` (`news.v1`) models headline-plus-article prose and cannot faithfully represent structured CAMEO actor/action/geolocation records without lossy flattening.
3. **Point-in-Time Partitioning Semantics for GDELT 2.0 Events**:
   - Each GDELT 2.0 Event row carries two dates: `SQLDATE` (the calendar date the text states an event occurred, which can retroactively reference events from years or decades earlier) and `DATEADDED` (`YYYYMMDDHHMMSS` UTC, the exact 15-minute publish window when the event entered global news media).
   - Partitioning Parquet files by `SQLDATE` would scatter stray historical references into dozens of bogus legacy year folders and violate non-retroactive point-in-time alignment. Monthly partitions MUST key on **`added_at_utc` (`DATEADDED`)** while preserving `event_date` (`SQLDATE`) as an explicit column.
4. **Resumable, Low-Scratch Ingestion Over 15-Minute Zip Archives**:
   - Five to six years of GDELT 2.0 Events span ~175,000–210,000 individual 15-minute `.export.CSV.zip` files indexed in `http://data.gdeltproject.org/gdeltv2/masterfilelist.txt` (each carrying byte size and MD5 checksum).
   - Ingesting date ranges safely requires MD5 verification, day-level atomic JSON checkpointing (`GdeltIngestLedger`), bounded scratch/memory usage (streaming and discarding each `.zip` immediately after parsing), and offline local-directory ingestion (`--source-dir`) for pre-downloaded fixtures or mirrors.

---

## 2. Decision Drivers & Constraints

1. **Literal, Self-Documenting Schemas & Paths**:
   - All modules, envelope models, Parquet column names, CLI flags, and Hive partition paths must use plain, literal names stating directly what they hold (`articles/provider=<provider>/year=<YYYY>/month=<MM>/part.parquet` and `events/year=<YYYY>/month=<MM>/part.parquet`).
2. **Monthly Hive Partitioning Aligned with Walk-Forward Splits**:
   - Partitioning both historical news and GDELT events by `year=YYYY/month=MM/part.parquet` (sorted by UTC timestamp inside each partition) keeps file counts small (72 partitions across 2018–2023), supports instant month-wise fold pruning, and enables fast week-wise predicate pushdown via Parquet row-group min/max statistics on `published_at_utc` / `added_at_utc`.
3. **Zero Schema Breakage for Existing `news.v1` Consumers**:
   - `NEWS_SCHEMA_VERSION = "news.v1"`, `NewsEnvelope`, `emit_news_staging_drop` (chunked NDJSON), and existing `stage-archive --layout ndjson` behavior remain strictly backward-compatible.
4. **Strict Zone A Boundary, Env Policy & Zero Forbidden Dependencies**:
   - Keep `collectors` strictly stateless with zero database drivers, zero downstream branding, zero hardcoded domain filter lists (all clipping thresholds/symbols/dates are caller-supplied parameters), zero non-empty environment fallback literals ([`src/collectors/config.py`](../../src/collectors/config.py)), and zero forbidden ML/Hub packages (HTTP streaming uses stdlib `urllib.request`, never `huggingface_hub`).
5. **100% Offline Verification & Strict Static Typing**:
   - Every HTTP stream reader, `masterfilelist.txt` fetcher, zip parser, Parquet emitter, and resumable runner accepts narrow injectable `Protocol` transports so `mypy` (`strict = true`) and `pytest -v` verify all logic 100% offline.

---

## 3. Considered Alternatives & Rejection Rationale

- **Alternative A: Ingest GDELT 2.0 GKG (and Mentions / GEG) in the same initial ADR.** Rejected. Uncompressed GKG approaches ~2.5 TB/year (~75% `V2GCAM` dictionary scores) and adds heavy schema complexity before the core news + geopolitical event linkage is proven. Starting with compact `GDELT 2.0 Events` (`gdelt_event.v1`) delivers full 2015–present geopolitical coverage in ~100–250 MB; GKG or Mentions can be added cleanly as separate future adapters under `src/collectors/gdelt/` without breaking `gdelt_event.v1`.
- **Alternative B: Map GDELT 2.0 Events into `NewsEnvelope` (`news.v1`).** Rejected. Squeezing structured CAMEO actor codes, `QuadClass`, `GoldsteinScale`, `NumMentions`, `AvgTone`, and `ActionGeo` lat/lon into free-text `headline`/`body` strings destroys columnar predicate pushdown and type safety.
- **Alternative C: Use `huggingface_hub` / `datasets` to pull FNSPID.** Rejected. `huggingface_hub` is explicitly prohibited in `collectors` by [`tests/test_boundary_invariants.py`](../../tests/test_boundary_invariants.py) (`ADR-00002`); streaming plain CSV bytes over stdlib `urllib.request` (or reading local files) requires zero extra dependencies.
- **Alternative D: Partition historical news and GDELT events one Parquet file per calendar day (`date=YYYY-MM-DD.parquet`).** Rejected. Six years of daily files (~2,190 partitions per stream) produces small-file overhead for datasets whose total 6-year clipped footprint is ~1–2 GB; monthly partitions keep each file in the optimal multi-megabyte range while preserving intra-month row-group pruning.

---

## 4. Decision Outcome

### 4.1 Contracts: `NEWS_PARQUET_COLUMNS`, `StreamName`, and `GdeltEventEnvelope` (`gdelt_event.v1`)

1. **`NEWS_PARQUET_COLUMNS` ([`src/collectors/contracts/news.py`](../../src/collectors/contracts/news.py))**:
   - Leave `NEWS_SCHEMA_VERSION = "news.v1"` and `NewsEnvelope` fields strictly unchanged.
   - Define canonical 10-column `NEWS_PARQUET_COLUMNS` mapping 1-to-1 to `NewsEnvelope`:
     - `schema_version` (`string`), `source_provider` (`string`), `external_id` (`string`), `published_at_utc` (`timestamp[ns, tz=UTC]`), `ingested_at_utc` (`timestamp[ns, tz=UTC]`), `tickers` (`list<string>`), `headline` (`string`), `body` (`string`), `source_url` (`string`), `source_hash` (`string`).
2. **Extend `StreamName` & Kafka Registry ([`src/collectors/contracts/staging.py`](../../src/collectors/contracts/staging.py), [`src/collectors/contracts/kafka.py`](../../src/collectors/contracts/kafka.py))**:
   - Extend `StreamName = Literal["sec", "news", "market", "gdelt"]`.
   - Register `DEFAULT_KAFKA_TOPICS["gdelt"] = "gdelt_events_raw"` and `KAFKA_TOPIC_ENV_OVERRIDES["gdelt"] = "KAFKA_GDELT_TOPIC"`.
   - Add `GdeltEventEnvelope` to `DiodeEnvelope` with deterministic Kafka partition key `str(envelope.global_event_id).encode("utf-8")`.
3. **`GdeltEventEnvelope` (`src/collectors/contracts/gdelt.py`, `gdelt_event.v1`)**:
   - Define `GDELT_EVENT_SCHEMA_VERSION: Literal["gdelt_event.v1"] = "gdelt_event.v1"`, `QuadClass = Literal[1, 2, 3, 4]`, `GdeltEventEnvelope(DiodeModel)`, and canonical 30-column `GDELT_EVENT_PARQUET_COLUMNS` aligned 1-to-1 with GDELT 2.0 Events 61-column tab-delimited exports (0-based column indices in parentheses):
     - **Identity & Timestamps**: `schema_version`, `global_event_id: int` (col 0, `>= 1`), `event_date: str` (`YYYY-MM-DD` parsed from col 1 `SQLDATE`), `added_at_utc: UtcDatetime` (parsed from col 59 `DATEADDED` `YYYYMMDDHHMMSS`), `ingested_at_utc: UtcDatetime`.
     - **Actor 1**: `actor1_code: Optional[str]` (col 5), `actor1_name: Optional[str]` (col 6), `actor1_country_code: Optional[str]` (col 7), `actor1_type_code: Optional[str]` (col 12 `Actor1Type1Code`).
     - **Actor 2**: `actor2_code: Optional[str]` (col 15), `actor2_name: Optional[str]` (col 16), `actor2_country_code: Optional[str]` (col 17), `actor2_type_code: Optional[str]` (col 22 `Actor2Type1Code`).
     - **CAMEO Action & Impact**: `is_root_event: bool` (col 25), `event_code: NonEmptyStr` (col 26), `event_base_code: Optional[str]` (col 27), `event_root_code: NonEmptyStr` (col 28), `quad_class: QuadClass` (col 29, `1..4`), `goldstein_scale: Optional[FiniteFloat]` (col 30, bounded `[-10.0, +10.0]`), `num_mentions: int` (col 31, `>= 0`), `num_sources: int` (col 32, `>= 0`), `num_articles: int` (col 33, `>= 0`), `avg_tone: Optional[FiniteFloat]` (col 34, bounded `[-100.0, +100.0]`).
     - **Action Geolocation & Provenance**: `action_geo_type: Optional[int]` (col 51, `1..5`), `action_geo_fullname: Optional[str]` (col 52), `action_geo_country_code: Optional[str]` (col 53, FIPS 10-4), `action_geo_adm1_code: Optional[str]` (col 54), `action_geo_lat: Optional[FiniteFloat]` (col 56, `[-90.0, 90.0]`), `action_geo_lon: Optional[FiniteFloat]` (col 57, `[-180.0, 180.0]`), `source_url: Optional[str]` (col 60).
   - Re-export all new contract symbols from [`src/collectors/contracts/__init__.py`](../../src/collectors/contracts/__init__.py).

### 4.2 Filtered Multi-Input & Streaming HTTP News Archive Readers ([`src/collectors/news/archives.py`](../../src/collectors/news/archives.py))

1. **`NewsArchiveFilter` (Immutable Caller Filter)**:
   - `@dataclass(frozen=True) class NewsArchiveFilter`:
     - `start_date: Optional[date] = None` (inclusive UTC publication date lower bound)
     - `end_date: Optional[date] = None` (inclusive UTC publication date upper bound)
     - `symbols: Optional[frozenset[str]] = None` (uppercase ticker allowlist; when non-empty, keeps only records sharing at least one ticker with `symbols`, retaining only matching or full record tickers — preserving all extracted tickers on matching rows so co-mentioned equities are never silently dropped).
   - Applied **prior to `NewsEnvelope.build(...)`** inside `normalize_archive_record(..., archive_filter=None)` so out-of-range dates and non-matching tickers never pay SHA-256 hashing or Pydantic model allocation overhead.
   - FNSPID's four redundant extractive summary columns (`Lsa_summary`, `Luhn_summary`, `Textrank_summary`, `Lexrank_summary`) are ignored automatically by `_BODY_KEYS` (`"body", "text", "article", "Article", "content", "summary"`), keeping only canonical headline + article body.
2. **Stdlib HTTP CSV Streaming (`iter_http_csv_news_envelopes`)**:
   - Narrow `HttpTextStreamOpener` `Protocol` (`(url: str, timeout_seconds: float) -> ContextManager[TextIO]`) with stdlib `urllib.request.urlopen` + UTF-8 `io.TextIOWrapper` (`errors="replace"`) default.
   - Streams remote CSV archives (e.g., direct HTTP URLs to FNSPID `nasdaq_exteral_data.csv` / `All_external.csv`) line-by-line via `csv.DictReader` with `csv.field_size_limit` raised cleanly for long articles, zero temporary 23 GB disk copy, and zero `huggingface_hub` dependency.
3. **Backward Compatibility**:
   - All existing `iter_*_news_envelopes` functions accept optional keyword-only `archive_filter: Optional[NewsArchiveFilter] = None` (default `None`, preserving 100% lossless behavior when omitted).

### 4.3 Monthly Hive Zstd Parquet News Emitter & Multi-Input Runner ([`src/collectors/news/emitter.py`](../../src/collectors/news/emitter.py), [`src/collectors/news/runner.py`](../../src/collectors/news/runner.py))

1. **Hive-Partitioned News Parquet Layout (`emit_news_parquet_drop`)**:
   - Deterministic partition helper `news_parquet_relative_path(source_provider: str, published_at_utc: datetime) -> str`:
     - `articles/provider=<sanitized_provider>/year=<YYYY>/month=<MM>/part.parquet`
   - Bounded-memory flushing: groups incoming `NewsEnvelope`s by `(provider_slug, year, month)` and flushes partitions atomically when buffered records exceed `flush_threshold` (default `50_000`), avoiding an unbounded global `seen_hashes` RAM set on 15M+ row archives.
   - Monthly upsert merge (`merge_existing_monthly=True`): when a target monthly `part.parquet` already exists, reads existing rows, merges and deduplicates by `source_hash` (with incoming rows winning deterministically), sorts by `(published_at_utc, source_hash)`, writes atomically via temp file + `fsync` + `os.replace` with `compression="zstd"`, and verifies PyArrow metadata `num_rows`.
   - Cumulative `StagingManifest(stream="news")` merge (`merge_existing_manifest=True`): cryptographically verifies any existing `manifest.json` via `verify_staging_manifest`, preserves unmodified partition entries, updates rewritten monthly partitions, sorts by `relative_path`, and commits atomically via `write_staging_manifest`.
2. **CLI Extensions on `python -m collectors.news.runner stage-archive`**:
   - Repeatable `--input` (accepts one or more local file/directory paths or `http://`/`https://` CSV URLs so `All_external.csv` and `nasdaq_exteral_data.csv` can be staged together in a single command).
   - `--layout ndjson|parquet` (default `"ndjson"` for backward compatibility; `"parquet"` routes to `emit_news_parquet_drop`).
   - `--start-date YYYY-MM-DD`, `--end-date YYYY-MM-DD`, `--symbols TICKER,...`, `--symbols-file <path>` (reads newline/comma-separated tickers or a JSON list/constituent file containing `"ticker"` entries), `--no-merge-manifest`.

### 4.4 GDELT 2.0 Events Collector Package (`src/collectors/gdelt/`)

Create a dedicated, literal, self-documenting package `src/collectors/gdelt/` mirroring `src/collectors/market/` and `src/collectors/sec/`:

1. **`src/collectors/gdelt/events.py` (Parser, Filter, `masterfilelist.txt`, HTTP Client)**:
   - `DEFAULT_GDELT_MASTERFILELIST_URL = "http://data.gdeltproject.org/gdeltv2/masterfilelist.txt"` (overridable via `optional_env("GDELT_MASTERFILELIST_URL")` or explicit argument; zero hardcoded non-empty env fallback inside `optional_env`).
   - `GdeltEventFilter`: caller-supplied immutable filter (`start_date`, `end_date` evaluated against `added_at_utc.date()`, `min_mentions`, `quad_classes`, `event_root_codes`, `country_codes` matching `action_geo_country_code` or `actor1_country_code` or `actor2_country_code`, `min_abs_goldstein`, `root_events_only`).
   - `GdeltMasterFileEntry(byte_size: int, md5: str, url: str, timestamp_utc: datetime, file_kind: str)` and `parse_masterfilelist(text, *, start_date=None, end_date=None, file_kind="export") -> Tuple[GdeltMasterFileEntry, ...]`.
   - `parse_gdelt_events_tsv(lines, *, event_filter=None, ingested_at_utc=None) -> Iterator[GdeltEventEnvelope]` and `parse_gdelt_events_zip(source: Path | bytes, *, event_filter=None, ingested_at_utc=None) -> Iterator[GdeltEventEnvelope]` parsing the 61-column headerless tab-delimited format (`0..60`), validating field ranges, and skipping malformed lines with debug logging.
   - `GdeltHttpClient`: narrow injectable `BytesHttpGetter` `Protocol` with stdlib `urllib.request` default, exponential backoff on HTTP `429`/`5xx`, and mandatory MD5 verification of downloaded `.export.CSV.zip` bytes against the `masterfilelist.txt` checksum before parsing.
2. **`src/collectors/gdelt/emitter.py` (Monthly Hive Zstd Parquet Emitter & Kafka Publisher)**:
   - `gdelt_events_parquet_relative_path(added_at_utc: datetime) -> str`:
     - `events/year=<YYYY>/month=<MM>/part.parquet` (strictly partitioned by `added_at_utc`, never retroactive `SQLDATE`).
   - `gdelt_events_to_arrow_table(events)` aligned 1-to-1 with `GDELT_EVENT_PARQUET_COLUMNS`, sorted deterministically by `(added_at_utc, global_event_id)`.
   - `emit_gdelt_events_parquet_drop(staging_root, events, *, batch_id, compression="zstd", merge_existing_monthly=True, merge_existing_manifest=True, ...)` with atomic write, row-count verification, deduplication by `global_event_id` on monthly upsert, and cumulative `StagingManifest(stream="gdelt")`.
   - `publish_gdelt_events_to_kafka(events, publisher, *, topic=None, dedupe_in_batch=True, flush=True)` onto `gdelt_events_raw` (or `KAFKA_GDELT_TOPIC`).
3. **`src/collectors/gdelt/ledger.py` (Atomic Day-Level Checkpoint Ledger)**:
   - `GdeltLedgerEntry` (`key="gdelt_events:<YYYY-MM-DD>"`, `status="completed"|"failed"`, `files_processed`, `events_written`, `updated_at_utc`, `error`), `load_gdelt_ledger`, `save_gdelt_ledger` (temp file + `fsync` + `os.replace`).
4. **`src/collectors/gdelt/runner.py` (Resumable Batch Runner & CLI `python -m collectors.gdelt.runner`)**:
   - `stage_gdelt_events(...)` supporting two seamless modes:
     - **Local directory mode (`--source-dir`)**: recursively scans local `*.export.CSV.zip` / `*.export.CSV` files offline, filters, and emits monthly Hive Zstd Parquet.
     - **Streaming HTTP date-range mode (`--start-date`, `--end-date`, optional cached `--masterfilelist`)**: fetches and filters `masterfilelist.txt` to `*.export.CSV.zip`, groups entries by UTC calendar day, skips days already `completed` in `GdeltIngestLedger`, downloads and parses each 15-minute zip in memory (zero persistent raw zip sprawl; peak scratch/memory stays tiny), commits each completed UTC day into the monthly Hive Zstd Parquet lake + cumulative `manifest.json`, and records `completed`/`failed` in the ledger (`--continue-on-error` supported).
   - CLI flags: `--staging-root`, `--batch-id`, `--source-dir`, `--start-date`, `--end-date`, `--masterfilelist`, `--ledger-path`, `--min-mentions`, `--quad-classes`, `--event-root-codes`, `--country-codes`, `--min-abs-goldstein`, `--root-events-only`, `--continue-on-error`, `--no-merge-manifest`.
5. **Packaging & Attribution ([`pyproject.toml`](../../pyproject.toml), [`NOTICE`](../../NOTICE))**:
   - Add `gdelt = ["pyarrow>=14.0.0"]` optional extra in [`pyproject.toml`](../../pyproject.toml) and update project description.
   - Add a GDELT Project third-party attribution & compliance paragraph to [`NOTICE`](../../NOTICE).

---

## 5. Granular Staged Implementation & Commit Plan

Decomposed into **seven small, single-responsibility stages (`11a`–`11g`)** committed sequentially while `ADR-00011` remains `PROPOSED`, followed by the acceptance backfill commit:

- **Stage `11a` — `NEWS_PARQUET_COLUMNS`, `gdelt` Stream & `GdeltEventEnvelope` Contract** ([`84488d9`](../../src/collectors/contracts/gdelt.py)):
  - Updated [`src/collectors/contracts/news.py`](../../src/collectors/contracts/news.py), [`src/collectors/contracts/staging.py`](../../src/collectors/contracts/staging.py), [`src/collectors/contracts/kafka.py`](../../src/collectors/contracts/kafka.py), [`src/collectors/contracts/__init__.py`](../../src/collectors/contracts/__init__.py), and created [`src/collectors/contracts/gdelt.py`](../../src/collectors/contracts/gdelt.py).
  - Verified in [`tests/contracts/test_envelopes.py`](../../tests/contracts/test_envelopes.py), [`tests/contracts/test_kafka.py`](../../tests/contracts/test_kafka.py), and [`tests/contracts/test_staging.py`](../../tests/contracts/test_staging.py).
- **Stage `11b` — Filtered News Archive Reader & Stdlib HTTP CSV Streamer** ([`635a2c2`](../../src/collectors/news/archives.py)):
  - Updated [`src/collectors/news/archives.py`](../../src/collectors/news/archives.py) and [`src/collectors/news/__init__.py`](../../src/collectors/news/__init__.py) with `NewsArchiveFilter`, pre-envelope date/symbol clipping, and `iter_http_csv_news_envelopes` (injectable stream opener, zero `huggingface_hub`).
  - Verified in [`tests/news/test_archives.py`](../../tests/news/test_archives.py) (FNSPID `All_external` + `nasdaq_exteral_data` fixtures, redundant summary columns ignored, date/symbol filtering, mocked HTTP CSV streaming).
- **Stage `11c` — Monthly Hive Zstd Parquet News Emitter & Cumulative Manifest** ([`063b225`](../../src/collectors/news/emitter.py)):
  - Updated [`src/collectors/news/emitter.py`](../../src/collectors/news/emitter.py) and [`src/collectors/news/__init__.py`](../../src/collectors/news/__init__.py) with `news_parquet_relative_path`, `news_envelopes_to_arrow_table`, and `emit_news_parquet_drop` (bounded flush, monthly upsert dedupe by `source_hash`, cumulative manifest merge).
  - Verified in [`tests/news/test_news_emitter.py`](../../tests/news/test_news_emitter.py) (PyArrow schema parity, multi-batch monthly merge + deduplication, cumulative manifest preservation).
- **Stage `11d` — Filtered Multi-Input News Archive Runner & CLI** ([`23abc95`](../../src/collectors/news/runner.py)):
  - Updated [`src/collectors/news/runner.py`](../../src/collectors/news/runner.py) and [`src/collectors/news/__init__.py`](../../src/collectors/news/__init__.py) with repeatable `--input` (files + HTTP URLs), `--layout ndjson|parquet`, `--start-date`, `--end-date`, `--symbols`, `--symbols-file`, `--no-merge-manifest`.
  - Verified in [`tests/news/test_news_runner.py`](../../tests/news/test_news_runner.py) (multi-file FNSPID merge into monthly Parquet lake, symbol-file parsing from text & constituent JSON, legacy NDJSON compatibility).
- **Stage `11e` — GDELT 2.0 Events Parser, `masterfilelist.txt` Index & Injectable HTTP Client** ([`95dafe3`](../../src/collectors/gdelt/events.py)):
  - Created [`src/collectors/gdelt/__init__.py`](../../src/collectors/gdelt/__init__.py) and [`src/collectors/gdelt/events.py`](../../src/collectors/gdelt/events.py) (`GdeltEventFilter`, 61-column TSV/zip parsers, `parse_masterfilelist`, `GdeltHttpClient` with MD5 check & `429`/`5xx` retry).
  - Verified in [`tests/gdelt/test_gdelt_events.py`](../../tests/gdelt/test_gdelt_events.py) (exact 61-column synthetic `.export.CSV.zip` fixtures, `SQLDATE` vs `DATEADDED` UTC parsing, filter combinations, MD5 mismatch rejection, retry handling).
- **Stage `11f` — GDELT 2.0 Monthly Hive Zstd Parquet Emitter & Kafka Publisher** ([`ed59a14`](../../src/collectors/gdelt/emitter.py)):
  - Created [`src/collectors/gdelt/emitter.py`](../../src/collectors/gdelt/emitter.py) and updated [`src/collectors/gdelt/__init__.py`](../../src/collectors/gdelt/__init__.py) (`gdelt_events_parquet_relative_path` keyed strictly by `added_at_utc`, `gdelt_events_to_arrow_table`, `emit_gdelt_events_parquet_drop` with `global_event_id` upsert & cumulative manifest, `publish_gdelt_events_to_kafka`).
  - Verified in [`tests/gdelt/test_gdelt_emitter.py`](../../tests/gdelt/test_gdelt_emitter.py) (retroactive `SQLDATE` placed in `added_at_utc` month partition, monthly upsert dedupe, cumulative `StagingManifest(stream="gdelt")`, Kafka partition key).
- **Stage `11g` — Resumable GDELT Events Runner, Atomic Day Ledger, CLI & Attribution** ([`912f98f`](../../src/collectors/gdelt/runner.py)):
  - Created [`src/collectors/gdelt/ledger.py`](../../src/collectors/gdelt/ledger.py) and [`src/collectors/gdelt/runner.py`](../../src/collectors/gdelt/runner.py), updated [`src/collectors/gdelt/__init__.py`](../../src/collectors/gdelt/__init__.py), [`pyproject.toml`](../../pyproject.toml), and [`NOTICE`](../../NOTICE).
  - Verified in [`tests/gdelt/test_gdelt_runner.py`](../../tests/gdelt/test_gdelt_runner.py) (offline `--source-dir` ingest, mocked HTTP `masterfilelist` date-range ingest, crash resume via `GdeltIngestLedger`, `--continue-on-error`, CLI flag parsing).

---

## 6. Verification Plan & Invariants

Every stage MUST pass inside `collectors`:
1. `mypy` (`strict = true`, zero errors across `src/` and `tests/`).
2. `pytest -v` (full offline corpus including [`tests/docs/test_adr_integrity.py`](../../tests/docs/test_adr_integrity.py), [`tests/test_env_policy_invariants.py`](../../tests/test_env_policy_invariants.py), [`tests/test_boundary_invariants.py`](../../tests/test_boundary_invariants.py), and all `tests/contracts/`, `tests/news/`, and `tests/gdelt/` suites).
3. Zero downstream branding leaks, zero database drivers, zero forbidden ML/Hub imports (`huggingface_hub` prohibited), zero absolute host filesystem paths, and zero non-empty environment fallback literals.
