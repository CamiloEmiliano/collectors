# ADR-00010: Massive Consolidated SIP Level I Market Lake, Flat-File / REST Adapters & Splits

- **Date**: 2026-12-26 23:30 UTC
- **Status**: ACCEPTED
- **Deciders**: Repository Maintainers
- **Subsystem**: `contracts` / `market` / `tests`
- **Linked Commits**: [`32103e0`](../../src/collectors/contracts/market.py), [`a650869`](../../src/collectors/market/emitter.py), [`7f99c56`](../../src/collectors/market/massive.py), [`a6bb7ac`](../../src/collectors/market/massive.py), [`3592726`](../../src/collectors/market/runner.py), [`a21ec4c`](../../src/collectors/market/yfinance_ref.py)

---

## 1. Context & Problem Statement

[`ADR-00006`](ADR-00006-market-collector-iex-tops-venues-and-ref.md), [`ADR-00007`](ADR-00007-equity-split-corporate-actions-collector.md), and [`ADR-00008`](ADR-00008-venue-holidays-early-close-23-5-rollover.md) established the founding single-batch market collector (`market_bar.v1`, `equity_split.v1`, `yfinance` daily reference OHLCV, U.S. equity venue calendars, and an initial IEX TOPS 1.6 PCAP prototype).

Evaluating multi-decade historical research requirements (**2006–2026**, spanning the 2007–2009 Great Financial Crisis, the 2010s, and current markets at **1-minute** and **daily** resolution without survivorship bias) exposes fundamental limitations in the original IEX TOPS strategy and reveals three structural gaps in [`src/collectors/market/`](../../src/collectors/market/__init__.py):

1. **Abandonment of IEX TOPS as an Active Collection Feed**:
   - IEX did not become a registered exchange until September 2016 (no 2006–2015 history exists even commercially), free public IEX HIST retains only a rolling ~12-month window, IEX captures only ~2–5% of U.S. equity volume, and decoding ~3 GB/day raw PCAP files adds high CPU overhead for single-venue partial volume.
   - By contrast, **Massive (formerly Polygon.io)** delivers **Consolidated U.S. SIP Level I** data across all major U.S. exchanges (NYSE, Nasdaq, NYSE Arca, Cboe, TRF) going back to **September 10, 2003**—including **delisted equities** (e.g., 2008 financial-crisis bankruptcies and subsequent M&A removals)—via both bulk **S3 Flat Files** (`https://files.massive.com`, bucket `flatfiles`: `us_stocks_sip/minute_aggs_v1` and `us_stocks_sip/day_aggs_v1`) and **REST APIs** (`https://api.massive.com`: `/v2/aggs/...` and `/v3/reference/splits`).
   - Crucially, Massive S3 flat files (`ticker,volume,open,close,high,low,window_start,transactions`) are **strictly unadjusted** (`adjustment_basis="unadjusted"`), matching `collectors`' lossless Zone A / Zone B split-adjustment boundary natively and mapping 1-to-1 onto the existing frozen 19-column `market_bar.v1` schema (`feed_venue="sip"`).
2. **Flat Staging Layout & Manifest Overwrite in [`src/collectors/market/emitter.py`](../../src/collectors/market/emitter.py)**:
   - `emit_market_staging_drop` currently writes flat paths (`bars_{interval}/{batch_id}_{feed_venue}.parquet`) and overwrites `manifest.json` on every invocation. Ingesting 5–20 years of daily and 1-minute consolidated SIP bars requires a **Hive-partitioned Parquet lake** with an **atomic cumulative `StagingManifest`** so DuckDB, Polars, PyArrow Dataset, and downstream diode readers can prune partitions directly off disk without a database server.
3. **Delisted Split Coverage & Reference Adapter Edge Cases**:
   - `yfinance` cannot fetch corporate-action split histories for delisted equities (2006–2025 bankruptcies/acquisitions), creating survivorship bias unless authoritative historical splits from Massive (`/v3/reference/splits`, covering active + delisted stocks back to 2003) are normalized into `equity_split.v1`.
   - Auditing [`src/collectors/market/yfinance_ref.py`](../../src/collectors/market/yfinance_ref.py) and [`src/collectors/market/splits.py`](../../src/collectors/market/splits.py) also surfaced two concrete bugs: `_default_yfinance_fetcher` crashes with `ValueError` on `NaN` volume (`int(series.get("Volume", 0) or 0)` because `float("nan")` is truthy), and neither adapter translates dotted share-class tickers (`BRK.B` $\leftrightarrow$ `BRK-B`) for Yahoo queries.

---

## 2. Decision Drivers & Constraints

1. **Pivot to Consolidated U.S. SIP Level I (Abandon IEX TOPS)**:
   - Formally deprecate `collectors.market.iex_tops` for active collection (leaving [`src/collectors/market/iex_tops.py`](../../src/collectors/market/iex_tops.py) frozen and untouched strictly to preserve [`ADR-00006`](ADR-00006-market-collector-iex-tops-venues-and-ref.md) historical link integrity and regression tests) and standardize active market collection on **Massive Consolidated U.S. SIP Level I** (`feed_venue="sip"`).
2. **Zero Schema Breakage — Frozen 19-Column `market_bar.v1`**:
   - Keep `MARKET_BAR_SCHEMA_VERSION = "market_bar.v1"` and `MARKET_BAR_PARQUET_COLUMNS` (19 columns) strictly unchanged. Massive `minute_aggs_v1` (`1m`), `day_aggs_v1` (`1d`), and REST `/v2/aggs` (`open`, `high`, `low`, `close`, `volume`, `vwap`, `trade_count`) populate `market_bar.v1` natively with zero downstream schema migration.
3. **Strict Unadjusted Zone A Fidelity**:
   - Always ingest Massive flat files (inherently unadjusted) and query Massive REST aggregates strictly with `adjusted=false` (`adjustment_basis="unadjusted"`), keeping all retroactive corporate-action price math isolated in downstream consumers paired with `equity_split.v1` ([`ADR-00007`](ADR-00007-equity-split-corporate-actions-collector.md)).
4. **Zero-Database Hive-Partitioned Analytical Lake**:
   - Preserve `collectors`' zero-database invariant ([`ADR-00002`](ADR-00002-package-layout-env-policy-and-ci-gates--.md)) while emitting optimally sized Hive-partitioned Zstd Parquet files (`year/month/date` for intraday `1m` bars; `year` for `1d` daily bars to avoid the Parquet small-files problem) backed by an atomic cumulative `StagingManifest` and crash-safe `MarketIngestLedger`.
5. **Strict Env Policy, Optional Vendor Dependencies & 100% Offline Verification**:
   - Zero hardcoded environment fallback literals (`MASSIVE_API_KEY`, `MASSIVE_ACCESS_KEY`, `MASSIVE_SECRET_KEY`, optional `MASSIVE_API_BASE_URL` / `MASSIVE_S3_ENDPOINT` resolved strictly through [`src/collectors/config.py`](../../src/collectors/config.py) or explicit CLI/function arguments).
   - Keep `boto3` strictly optional/lazy (declared in a `massive` optional extra in [`pyproject.toml`](../../pyproject.toml)) and allow local-directory flat-file ingestion (`rclone`/`aws s3` pre-synced folders) with zero S3 SDK dependency.
   - All adapters accept injectable transports so `mypy --strict` and `pytest -v` execute 100% offline with zero brand leakage.

---

## 3. Considered Alternatives & Rejection Rationale

- **Alternative A: Continue hardening IEX TOPS 1.6 (`iex_tops.py`) and add `market_bar.v2` IEX quote fields.** Rejected. IEX lacks 2006–2015 history altogether, limits free archives to 12 months, and covers only ~2–5% of U.S. equity volume; investing further engineering effort into IEX PCAP parsing diverges from consolidated NYSE/Nasdaq Level I history.
- **Alternative B: Use Tiingo, Alpaca, or IBKR for 2006–2026 1-minute history.** Rejected. Tiingo intraday (`1m`) begins ~2017–2019 and enforces a 40 GB/month bandwidth cap; Alpaca intraday begins ~2018–2019; IBKR drops all delisted equities and takes ~40–50 days of throttled chunk requests for 500 stocks.
- **Alternative C: Fetch 20 years of `1m` bars exclusively via Massive REST `/v2/aggs` ticker-by-ticker.** Rejected for bulk historical backfills. While Massive REST is ideal for targeted ticker gap-fills, daily increments, and `vwap`-enriched queries, bulk 2003–2026 backfill via S3 flat files (`us_stocks_sip/minute_aggs_v1` & `day_aggs_v1`) downloads all active and delisted U.S. equities in ~1–2 hours with zero per-ticker pagination loops. Supporting **both** S3/local flat files (bulk) and REST (incremental/splits) provides the best operational ergonomics.
- **Alternative D: Partition daily (`1d`) bars one file per trading day (`date=YYYY-MM-DD.parquet`).** Rejected. Twenty years of daily bars (~5,000 sessions) would create ~5,000 tiny ~15 KB files; partitioning intraday (`1s`–`1h`) by `year/month/date` and daily (`1d`) by `year` keeps every Parquet partition in the optimal multi-megabyte scan band.

---

## 4. Decision Outcome

### 4.1 Contract Extension & Explicit IEX Deprecation ([`src/collectors/contracts/market.py`](../../src/collectors/contracts/market.py))

1. **Freeze `market_bar.v1`**: Leave `MARKET_BAR_SCHEMA_VERSION = "market_bar.v1"`, `MARKET_BAR_PARQUET_COLUMNS` (19 columns), and `MarketBarEnvelope` completely unchanged.
2. **Add `"massive_splits"` Provider to `equity_split.v1`**:
   - Extend `SplitSourceProvider` in [`src/collectors/contracts/market.py`](../../src/collectors/contracts/market.py) with `"massive_splits"`:
     ```python
     SplitSourceProvider = Literal[
         "massive_splits",
         "yfinance_actions",
         "sec_edgar_xbrl",
         "sec_edgar_8k",
         "reference_table",
     ]
     ```
   - Assign `"massive_splits"` top authoritative reconciliation priority alongside `"reference_table"` in [`src/collectors/market/splits.py`](../../src/collectors/market/splits.py) so Massive's active + delisted corporate-action feed takes precedence over secondary SEC text/XBRL heuristics while preserving statutory provenance enrichment (`cik`, `declared_date`, `accepted_at_utc`, `accession_number`).
3. **Formal Deprecation of `collectors.market.iex_tops`**:
   - Annotate [`src/collectors/market/iex_tops.py`](../../src/collectors/market/iex_tops.py) clearly as **deprecated in favor of Massive Consolidated SIP (`ADR-00010`)**, preserving existing code and unit tests intact strictly for historical compatibility with [`ADR-00006`](ADR-00006-market-collector-iex-tops-venues-and-ref.md).

### 4.2 Hive-Partitioned `market_bar.v1` Lake Emitter & Cumulative Manifest ([`src/collectors/market/emitter.py`](../../src/collectors/market/emitter.py))

- Add `emit_market_lake_drop(staging_root, bars, *, batch_id, compression="zstd", created_at_utc=None, manifest_name="manifest.json", merge_existing_manifest=True, merge_existing_yearly=True) -> Tuple[Path, int]`:
  - Resolves each bar's exchange Trade Date via `resolve_trade_date(bar.feed_venue, bar.ts_utc)` ([`src/collectors/contracts/venues.py`](../../src/collectors/contracts/venues.py), falling back to `"us_consolidated"`).
  - Writes deterministic Hive-partitioned Zstd Parquet paths sorted by `(symbol, ts_utc)`:
    - **Intraday (`1s`–`1h`)**: `bars/feed=<venue>/interval=<iv>/year=<YYYY>/month=<MM>/date=<YYYY-MM-DD>.parquet`
    - **Daily (`1d`)**: `bars/feed=<venue>/interval=1d/year=<YYYY>/part.parquet` (when `merge_existing_yearly=True` and the year partition already exists, reads existing rows, upserts by `(symbol, ts_utc, bar_interval, feed_venue)` with newly ingested rows winning, and writes atomically).
  - **Cumulative Manifest Merge**: When `merge_existing_manifest=True` and `staging_root / manifest_name` already exists, cryptographically verifies the existing manifest via `verify_staging_manifest`, retains all existing `ArtifactEntry` records whose `relative_path` was not rewritten in this batch (including prior dates/years and `equity_split.v1` artifacts), replaces rewritten paths with fresh `(sha256, byte_size, record_count)` entries, sorts deterministically by `relative_path`, and commits atomically via `write_staging_manifest`.
- Preserve `emit_market_staging_drop(...)` unchanged for legacy flat single-batch callers and tests.
- Add optional `merge_existing_manifest: bool = False` on `emit_equity_splits_staging_drop(...)` so split drops can also merge cleanly into a shared market-lake `manifest.json` when desired.

### 4.3 Massive Consolidated SIP Flat-File & REST Client (`src/collectors/market/massive.py`)

Create a cohesive, zero-DB module `src/collectors/market/massive.py` with injectable offline transports:

1. **Flat-File Streaming Parser (`parse_massive_flatfile_bars`)**:
   - Streams gzipped (`.csv.gz`) or uncompressed (`.csv`) daily Massive flat files (`us_stocks_sip/minute_aggs_v1/{YYYY}/{MM}/{YYYY-MM-DD}.csv.gz` and `us_stocks_sip/day_aggs_v1/{YYYY}/{MM}/{YYYY-MM-DD}.csv.gz`) using stdlib `gzip` + `csv.DictReader` (zero `pandas` dependency).
   - Expected canonical columns: `ticker`, `volume`, `open`, `close`, `high`, `low`, `window_start`, `transactions`.
   - Applies optional uppercase `symbols` allowlist immediately on `row["ticker"]` before numeric parsing to minimize CPU/memory overhead on full-market (~10,000 ticker) files.
   - Parses `window_start` nanosecond UTC epoch to `ts_utc`:
     - For intraday (`bar_interval="1m"`, etc.): `ts_close_utc = ts_utc + bar_interval_duration(bar_interval)`.
     - For daily (`bar_interval="1d"`): resolves `trading_date = resolve_trade_date("us_consolidated", ts_utc)` and sets canonical session bounds `(ts_utc, ts_close_utc) = session_bounds_utc("us_consolidated", trading_date, session_name="core")` (honoring `13:00 ET` early closes per [`ADR-00008`](ADR-00008-venue-holidays-early-close-23-5-rollover.md)).
   - Validates positive finite OHLC (`low <= min(open, close)`, `high >= max(open, close)`), non-negative integer `volume` (rounding exact float-encoded integer volumes cleanly) and `transactions` $\rightarrow$ `trade_count`, skipping strictly malformed rows transparently with debug logging.
   - Emits `MarketBarEnvelope` with `feed_venue="sip"` and `adjustment_basis="unadjusted"`.
2. **Optional S3 Flat-File Client (`MassiveS3FlatFileClient`)**:
   - Narrow `FlatFileDownloader` `Protocol` (`(s3_key, dest_path) -> None`) plus default `boto3` S3v4 implementation (lazily imported from optional extra `massive = ["boto3>=1.34.0"]` in [`pyproject.toml`](../../pyproject.toml)) targeting `https://files.massive.com`, bucket `"flatfiles"`, reading `MASSIVE_ACCESS_KEY` and `MASSIVE_SECRET_KEY` via [`src/collectors/config.py`](../../src/collectors/config.py) (`require_env`) or explicit constructor arguments.
   - Builds deterministic keys `us_stocks_sip/{dataset}/{YYYY}/{MM}/{YYYY-MM-DD}.csv.gz` (`dataset in {"minute_aggs_v1", "day_aggs_v1"}`) and writes atomically via temp file + `fsync` + `os.replace`.
3. **Level I REST Client (`MassiveRestClient`)**:
   - Narrow `JsonHttpGetter` `Protocol` with stdlib `urllib.request` default transport (`Authorization: Bearer <api_key>`, base URL `https://api.massive.com`, `MASSIVE_API_KEY` via `require_env` or explicit argument, configurable rate pacing / retry on HTTP `429` & `5xx`).
   - **`fetch_aggs(...)`**: Queries `GET /v2/aggs/ticker/{ticker}/range/{multiplier}/{timespan}/{from_date}/{to_date}?adjusted=false&sort=asc&limit=50000`, follows `next_url` cursor pagination cleanly, maps `o/h/l/c/v/vw/n/t` into `MarketBarEnvelope(feed_venue="sip", adjustment_basis="unadjusted", vwap=vw, trade_count=n)`. Supports `1m`, `5m`, `15m`, `30m`, `1h`, and `1d` intervals.
   - **`fetch_splits(...)`**: Queries `GET /v3/reference/splits` (optional `ticker`, `execution_date.gte`, `execution_date.lte`, `limit=1000`) following `next_url` pagination, mapping `split_to` (numerator) and `split_from` (denominator) via `EquitySplitEnvelope.from_fraction` (for exact integers) or `EquitySplitEnvelope.from_ratio(split_to / split_from)` (for fractional ratios like `3.5:1`), skipping unity `1:1` no-op records cleanly, emitting `source_provider="massive_splits"`.

### 4.4 Resumable Massive Runner & CLI ([`src/collectors/market/runner.py`](../../src/collectors/market/runner.py))

Add three orchestrators and CLI subcommands under `python -m collectors.market.runner`:

1. **`ingest_massive_flatfiles` (`massive-flatfiles`)**:
   - Supports **two seamless modes**:
     - **Local directory mode (`--source-dir`)**: Ingests pre-downloaded `.csv.gz`/`.csv` daily flat files (`YYYY/MM/YYYY-MM-DD.csv.gz` or flat `YYYY-MM-DD.csv.gz`) completely offline without `boto3` or S3 credentials.
     - **S3 date-range mode (`--start-date` & `--end-date` + `--scratch-dir`)**: Enumerates open U.S. trading days via `is_venue_trading_day("us_consolidated", d)`, skips dates already `completed` in `MarketIngestLedger` (`sip:<YYYY-MM-DD>:<interval>`), downloads one daily `.csv.gz` at a time via `MassiveS3FlatFileClient`, parses & emits into the Hive-partitioned cumulative lake, verifies SHA-256 + Parquet row count, updates the atomic JSON ledger (recording `failed` entries when `continue_on_error=True`), and deletes the raw `.csv.gz` strictly after verification when `delete_raw_after_verify=True`.
   - CLI flags: `--dataset minute_aggs_v1|day_aggs_v1`, `--source-dir`, `--start-date`, `--end-date`, `--scratch-dir`, `--staging-root`, `--batch-id`, `--symbols`, `--symbols-file`, `--ledger-path`, `--keep-raw`, `--continue-on-error`.
2. **`stage_massive_aggs` (`massive-aggs`)**:
   - Fetches incremental or gap-fill `1m`–`1d` unadjusted bars for caller-supplied symbols via `MassiveRestClient.fetch_aggs` and commits them into the Hive-partitioned cumulative lake (`layout="lake"` default).
3. **`stage_massive_splits` / `splits --include-massive` (`massive-splits`)**:
   - Fetches historical active + delisted splits via `MassiveRestClient.fetch_splits`, reconciles via `reconcile_equity_splits` (with optional SEC/reference enrichment), and stages verified `equity_split.v1` Zstd Parquet.

### 4.5 Reference & Splits Adapter Hardening ([`src/collectors/market/yfinance_ref.py`](../../src/collectors/market/yfinance_ref.py), [`src/collectors/market/splits.py`](../../src/collectors/market/splits.py))

1. **NaN-Safe Volume Parsing**: Guard `Volume` parsing in `_default_yfinance_fetcher` against `NaN`/non-finite floats so malformed rows are skipped cleanly by `_is_valid_raw_row` instead of raising `ValueError`.
2. **Dotted Share-Class Symbol Translation**: Add `to_yfinance_symbol(symbol)` (`BRK.B` $\rightarrow$ `BRK-B`, `BF.B` $\rightarrow$ `BF-B`) in `_default_yfinance_fetcher` and `_default_yfinance_splits_fetcher`, mapping returned rows back to the caller's exact canonical ticker.
3. **Lake Layout Option on `yfinance-ref`**: Add optional `layout: Literal["flat", "lake"] = "flat"` (CLI `--layout flat|lake`) on `stage_yfinance_reference` so fallback daily `yfinance` drops can also write directly into the unified Hive-partitioned lake (`bars/feed=yfinance/interval=1d/year=YYYY/part.parquet`).

---

## 5. Granular Staged Implementation & Commit Plan

Decomposed into **six single-responsibility, independently verifiable stages (`10a`–`10f`)** committed sequentially while `ADR-00010` remains `PROPOSED`, followed by the acceptance backfill commit:

- **Stage `10a` — `massive_splits` Contract Extension & IEX Deprecation Notice**:
  - Update [`src/collectors/contracts/market.py`](../../src/collectors/contracts/market.py) (`"massive_splits"` in `SplitSourceProvider`), [`src/collectors/market/splits.py`](../../src/collectors/market/splits.py) (`_PROVIDER_PRIORITY` entry), [`pyproject.toml`](../../pyproject.toml) (optional `massive` extra `boto3>=1.34.0`), and deprecation docstring in [`src/collectors/market/iex_tops.py`](../../src/collectors/market/iex_tops.py).
  - Verify in [`tests/contracts/test_envelopes.py`](../../tests/contracts/test_envelopes.py) and [`tests/market/test_splits.py`](../../tests/market/test_splits.py) (`massive_splits` validation and reconciliation priority over SEC/yfinance).
- **Stage `10b` — Hive-Partitioned `market_bar.v1` Lake Emitter & Cumulative Manifest**:
  - Update [`src/collectors/market/emitter.py`](../../src/collectors/market/emitter.py) and [`src/collectors/market/__init__.py`](../../src/collectors/market/__init__.py) with `emit_market_lake_drop` (intraday `year/month/date` + daily `year` Hive paths, yearly upsert merge, atomic cumulative `StagingManifest` merge) and optional `merge_existing_manifest` on `emit_equity_splits_staging_drop`.
  - Verify in [`tests/market/test_market_emitter.py`](../../tests/market/test_market_emitter.py) (multi-day cumulative manifest preserves earlier dates + splits, yearly `1d` upsert deduplication, PyArrow Hive partition round-trip).
- **Stage `10c` — Massive Consolidated SIP Flat-File Parser & Injectable S3 Client**:
  - Create `src/collectors/market/massive.py` with `parse_massive_flatfile_bars` (`.csv.gz` & `.csv` for `minute_aggs_v1` and `day_aggs_v1`, nanosecond `window_start`, symbol allowlist, `13:00 ET` early-close `1d` bounds) and `MassiveS3FlatFileClient` (`FlatFileDownloader` protocol, atomic temp-file download, env-policy-compliant credentials).
  - Verify in `tests/market/test_massive.py` with synthetic `.csv.gz` fixtures covering active + delisted symbols (e.g., `LEH`, `AAPL`), early-close daily bounds, malformed-row skipping, and mocked S3 downloads.
- **Stage `10d` — Massive Level I REST Client (Unadjusted Aggregates & Splits)**:
  - Extend `src/collectors/market/massive.py` with `MassiveRestClient` (`fetch_aggs` forcing `adjusted=false` with `vwap` + `trade_count` + `next_url` pagination; `fetch_splits` mapping `split_to`/`split_from` integer and fractional ratios + `next_url` pagination + `429`/retry backoff).
  - Verify in `tests/market/test_massive.py` (pagination, `adjusted=false` query enforcement, forward/reverse/fractional split ratios, 1:1 no-op skip, zero hardcoded env defaults).
- **Stage `10e` — Resumable Massive Runner & CLI (`massive-flatfiles`, `massive-aggs`, `massive-splits`)**:
  - Update [`src/collectors/market/runner.py`](../../src/collectors/market/runner.py) and [`src/collectors/market/__init__.py`](../../src/collectors/market/__init__.py) with `ingest_massive_flatfiles`, `stage_massive_aggs`, `stage_massive_splits`, holiday skipping via `is_venue_trading_day`, `MarketIngestLedger` resume, `continue_on_error`, verified raw `.csv.gz` cleanup, and CLI subcommands.
  - Verify in [`tests/market/test_market_runner.py`](../../tests/market/test_market_runner.py) (offline local-dir & mocked S3 range ingest, weekend/holiday skipping, crash resume, verified raw cleanup, REST aggs + splits CLI smoke tests).
- **Stage `10f` — `yfinance_ref.py` & `splits.py` Hardening (`NaN` Volume, Class Shares & Lake Layout)**:
  - Update [`src/collectors/market/yfinance_ref.py`](../../src/collectors/market/yfinance_ref.py), [`src/collectors/market/splits.py`](../../src/collectors/market/splits.py), and [`src/collectors/market/runner.py`](../../src/collectors/market/runner.py) (`NaN`-safe volume, `BRK.B` $\leftrightarrow$ `BRK-B` translation, `--layout flat|lake` on `yfinance-ref`).
  - Verify in [`tests/market/test_yfinance_ref.py`](../../tests/market/test_yfinance_ref.py) and [`tests/market/test_splits.py`](../../tests/market/test_splits.py).

---

## 6. Verification Plan & Invariants

Every stage MUST pass inside `collectors`:
1. `mypy` (`strict = true`, zero errors across `src/` and `tests/`).
2. `pytest -v` (full offline corpus including [`tests/docs/test_adr_integrity.py`](../../tests/docs/test_adr_integrity.py), [`tests/test_env_policy_invariants.py`](../../tests/test_env_policy_invariants.py), [`tests/test_boundary_invariants.py`](../../tests/test_boundary_invariants.py), and all `tests/contracts/` + `tests/market/` suites).
3. Zero downstream branding leaks, zero database drivers, zero absolute host filesystem paths, zero non-empty env fallback literals, and 100% preservation of frozen 19-column `market_bar.v1`.

---

## 7. Consequences & Downstream Impact

- **Positive / Guarantees**:
  - Enables fast (~1–2 hour), survivorship-bias-free ingestion of **20+ years (`2003–2026`)** of consolidated NYSE + Nasdaq Level I `1m` and `1d` bars + active/delisted splits directly into a zero-database Hive-partitioned Parquet lake (~28 GB for 20 years of S&P 500 `1m` bars).
  - Keeps `market_bar.v1` strictly frozen at 19 columns—zero breaking schema change across repositories.
  - Supports both bulk S3/local flat files (fast multi-decade historical backfill) and Massive REST (incremental updates, `vwap`, and delisted splits) under one unified contract.
- **Negative / Trade-offs**:
  - Historical 20-year Massive flat-file access requires a paid Massive Advanced subscription during backfill (or Starter for trailing 5 years); all parsing, ledger, and lake workflows remain 100% testable offline before activating any paid tier.
  - Leaving [`src/collectors/market/iex_tops.py`](../../src/collectors/market/iex_tops.py) in place as a deprecated module retains ~760 lines of legacy code strictly to preserve `ADR-00006` auditability; it imposes zero runtime dependencies or maintenance burden.
