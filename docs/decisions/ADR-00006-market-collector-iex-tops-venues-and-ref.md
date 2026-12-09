# ADR-00006: Market Data Public Collector — Venue Calendars, IEX TOPS 1.6 & Reference OHLCV

- **Date**: 2026-12-09 06:20 UTC
- **Status**: ACCEPTED
- **Deciders**: Repository Maintainers
- **Subsystem**: `market` / `contracts` / `kafka` / `tests`
- **Linked Commits**: [`f62388c`](../../src/collectors/contracts/venues.py), [`cce9e11`](../../src/collectors/market/iex_tops.py), [`9623941`](../../src/collectors/market/emitter.py), [`6b5ecc2`](../../src/collectors/market/runner.py)

---

## 1. Context & Problem Statement

Following [`ADR-00003`](ADR-00003-diode-envelopes-manifests-kafka-contract.md) (`MarketBarEnvelope` / `market_bar.v1`, `MARKET_BAR_PARQUET_COLUMNS`, `StagingManifest`, `EnvelopePublisher`), [`ADR-00004`](ADR-00004-sec-edgar-collector-registry-and-emitter.md) (SEC EDGAR public collector), and [`ADR-00005`](ADR-00005-financial-news-collector-finnhub-archive.md) (Financial News public collector), the third public-ingress stream is **Market Data & Microstructure**:

1. **Exchange-grade historical microstructure** from public **IEX TOPS 1.6 HIST PCAP** archives (`gzip`-compressed libpcap encapsulating Ethernet/IPv4/UDP/IEX-TP/TOPS 1.6), aggregated into configurable-interval OHLCV, top-of-book quote, and trading-status bars (`market_bar.v1`) with zero raw `.pcap.gz` retention.
2. **Historical daily reference OHLCV** from provider-agnostic public reference adapters (initially `yfinance`, `feed_venue="yfinance"`), emitted into the exact same canonical `market_bar.v1` contract.
3. **Declarative venue session calendars** (`venues.yaml` in `collectors.contracts.venues`) modeling effective-date-versioned market operating hours — including the December 2026 expansion of major US equity venues to 23/5 trading alongside venues retaining standard extended hours (such as IEX `08:00–17:00 ET`) — without hardcoding schedules in source code or duplicating configuration across packages.

Per [`.agents/rules/data_sources.md`](../../.agents/rules/data_sources.md) and the **Zero A Priori Decisions** principle established in [`ADR-00004`](ADR-00004-sec-edgar-collector-registry-and-emitter.md), `collectors.market` MUST remain strictly lossless, stateless, and brand-neutral:

- **No hardcoded ticker universes** (symbol filtering is strictly an optional caller-supplied runtime allowlist).
- **No synthetic price imputation or retroactive corporate-action mutation by default** (emit `unadjusted` bars, preserve crossed quotes faithfully, and distinguish quote/halt-only intervals from trade intervals).
- **No database drivers or embedded SQL engines** (zero relational, time-series, graph, or SQLite dependencies).

---

## 2. Decision Drivers

1. **Parameterized Multi-Resolution Aggregation**: Bar resolution MUST be an explicit runtime parameter (`bar_intervals`, defaulting to `("1m",)` for IEX TOPS) rather than fixed to a single interval. Widen `BarInterval` additively within `market_bar.v1` (`1s`, `5s`, `10s`, `30s`, `1m`, `5m`, `15m`, `30m`, `1h`, `1d`).
2. **Lossless Microstructure Fidelity on Zero-Trade Intervals**: Within short intraday intervals, an equity may register top-of-book quote updates (`0x51`) or trading halts (`0x48`) while recording zero trades (`trade_count == 0`). Dropping such intervals discards observed quote and halt state, whereas populating OHLC from quotes fabricates trade prints. Allowing `open`, `high`, `low`, and `close` to be `None` strictly when `trade_count == 0`, `volume == 0`, and quote or halt activity occurred preserves raw exchange ground truth while remaining backward-compatible with `market_bar.v1` Arrow `float64` columns.
3. **Declarative, Effective-Date-Versioned Venue Calendars**: Exchange operating hours evolve over time and constitute structured reference metadata rather than deployment secrets or environment variables. Storing them in a single git-tracked YAML catalog packaged inside `collectors.contracts` and validated via `yaml.safe_load` + Pydantic gives producers and consumers one shared source of truth.
4. **Single Canonical Staging Format & Deterministic Ordering**: Standardize all market providers onto one Zstd-compressed Parquet schema matching `MARKET_BAR_PARQUET_COLUMNS` and sorted deterministically by `(symbol, ts_utc)`, eliminating format fragmentation and enabling standard columnar row-group pruning.
5. **Pluggable Decoder Seam & Zero Raw PCAP Retention**: Decouple binary PCAP / IEX-TP / TOPS 1.6 packet parsing behind a narrow `IexTopsDecoder` `Protocol`, shipping a self-contained pure-Python stdlib reference decoder (`gzip` + `struct`) while allowing drop-in compiled native parser backends without altering aggregation, staging, or ledger code. Verify emitted Parquet row counts and SHA-256 digests before removing transient raw `.pcap.gz` files.
6. **Database-Free Idempotent Backfill State**: Track completed historical backfill partitions via a crash-safe atomic JSON ledger (`iex_ingest_ledger.json` written with `atomic_write_bytes`) rather than introducing SQLite or external database state.
7. **100% Offline Deterministic Verification**: Every HTTP/download helper, binary decoder, reference fetcher, clock, and Kafka publisher accepts explicit dependency injection so all tests execute offline under `mypy --strict` and `pytest -q`.

---

## 3. Proposed Design

### 3.1 Contract Extensions (`src/collectors/contracts/`)

1. **[`src/collectors/contracts/market.py`](../../src/collectors/contracts/market.py) (Backward-Compatible `market_bar.v1` Extensions)**:
   - Widen `BarInterval` to `Literal["1s", "5s", "10s", "30s", "1m", "5m", "15m", "30m", "1h", "1d"]` and export `BAR_INTERVAL_SECONDS` / `bar_interval_duration(interval) -> timedelta`.
   - Relax `open`, `high`, `low`, `close` from `PositiveFiniteFloat` to `Optional[PositiveFiniteFloat] = None` with a strict `@model_validator`:
     - **Trade bar**: All four OHLC fields are non-null and satisfy `low <= min(open, close)` and `high >= max(open, close)`.
     - **Quote/halt-only bar**: All four OHLC fields are `None`, `trade_count == 0`, `volume == 0`, `vwap is None`, and at least one of `(twap_bid is not None, twap_ask is not None, halt_count > 0)` is true.
     - Partially populated OHLC tuples and completely empty bars (no trades, no quotes, no halts) raise `ValidationError`.
   - `MARKET_BAR_PARQUET_COLUMNS` preserves identical column names, ordering, and Arrow logical types (`float64` natively supports null entries).
2. **`src/collectors/contracts/venues.yaml` & `src/collectors/contracts/venues.py` (Declarative Venue Session Catalog)**:
   - Add `"PyYAML>=6.0"` to base dependencies in [`pyproject.toml`](../../pyproject.toml) and bundle `"contracts/venues.yaml"` under `[tool.setuptools.package-data]` so the catalog ships inside standard wheel and editable installs.
   - Parse exclusively with `yaml.safe_load` into frozen `DiodeModel` Pydantic schemas:
     - `SessionLabel = Literal["overnight", "pre_market", "core", "post_market", "closed"]`
     - `SessionWindow`: `name`, `start_local: time`, `end_local: time`, `crosses_midnight: bool = False`
     - `ScheduleRegime`: `effective_from: date`, `effective_until: Optional[date]`, `timezone: str` (IANA tz name resolved via stdlib `zoneinfo.ZoneInfo`), `trading_days: Tuple[str, ...]`, `sessions: Tuple[SessionWindow, ...]`
     - `VenueCalendar`: `venue_id: NonEmptyStr`, `aliases: Tuple[str, ...]`, `regimes: Tuple[ScheduleRegime, ...]`
     - `VenueCatalog`: `schema_version: Literal["venues.v1"] = "venues.v1"`, `venues: Mapping[str, VenueCalendar]`
   - Initial effective-date-versioned schedules:
     - `iex` (alias `iex_tops`): `America/New_York`, Mon–Fri `pre_market` (`08:00–09:30`), `core` (`09:30–16:00`), `post_market` (`16:00–17:00`).
     - `nasdaq` and `nyse_arca`: prior regime (`effective_from: 2018-01-01`, `effective_until: 2026-12-05`) Mon–Fri `04:00–20:00 ET`; expanded 23/5 regime (`effective_from: 2026-12-06`) `overnight` (`21:00–04:00 ET`, Sunday–Thursday open crossing midnight), `pre_market` (`04:00–09:30 ET`), `core` (`09:30–16:00 ET`), `post_market` (`16:00–20:00 ET`), daily clearing pause `20:00–21:00 ET`.
     - `us_consolidated` (aliases `sip`, `yfinance`): `America/New_York`, Mon–Fri `core` (`09:30–16:00 ET`).
   - Public helpers re-exported from [`src/collectors/contracts/__init__.py`](../../src/collectors/contracts/__init__.py): `load_venue_catalog(path=None)`, `get_venue_regime(venue_id, as_of_date, *, catalog=None)`, and `classify_session(venue_id, ts_utc, *, catalog=None) -> SessionLabel`.

### 3.2 Package Architecture (`src/collectors/market/`)

Create a dedicated, brand-neutral `collectors.market` subpackage containing five cohesive modules:

1. **`src/collectors/market/iex_tops.py` (Pluggable IEX TOPS 1.6 Decoder & Streaming Aggregator)**:
   - Typed immutable events: `IexTradeEvent`, `IexQuoteUpdateEvent`, `IexTradingStatusEvent` (`ts_ns: int`, uppercase `symbol: str`, exact raw prices decoded from signed 64-bit fixed-point $10^{-4}$ USD integers).
   - `IexTopsDecoder(Protocol)`: `iter_events(pcap_path: Path, *, symbols: Optional[AbstractSet[str]] = None) -> Iterator[IexEvent]`.
   - `StdlibIexTopsDecoder`: Streaming stdlib decoder (`gzip` + `struct`) parsing libpcap (`0xa1b2c3d4` microsecond and `0xa1b23c4d` nanosecond headers, little- and big-endian) $\rightarrow$ Ethernet (with optional 802.1Q VLAN tags) $\rightarrow$ IPv4 $\rightarrow$ UDP $\rightarrow$ 40-byte IEX-TP header $\rightarrow$ length-prefixed TOPS 1.6 messages:
     - `0x51` Quote Update (bid/ask sizes and $10^{-4}$ USD prices)
     - `0x54` Trade Report (trade size, $10^{-4}$ USD price, sale flags)
     - `0x48` Trading Status (`H` halted, `P` paused/LULD, `O` released, `T` trading)
     - Applies optional `symbols` allowlist immediately after reading the 8-byte ASCII symbol field so excluded symbols avoid downstream object allocation.
   - `aggregate_iex_events(events, *, bar_intervals=("1m",), ingested_at_utc=None, feed_venue="iex_tops") -> Dict[BarInterval, Tuple[MarketBarEnvelope, ...]]`:
     - Computes per-`(symbol, bar_open_utc)` trade OHLCV, `vwap` ($\sum p_i q_i / \sum q_i$), time-weighted `twap_bid` / `twap_ask` and `mean_spread_bps` over active quote durations within `[ts_utc, ts_close_utc)`, and `halt_count` from `0x48` halt/pause events.
     - Preserves crossed quotes (`twap_ask < twap_bid`, negative `mean_spread_bps`) and emits quote/halt-only bars (`open=high=low=close=None, trade_count=0, volume=0`) when a bucket has quote or halt activity without trades.
     - Emits bars sorted deterministically by `(symbol, ts_utc)`.
   - `IexHistCatalogClient`: Queries the public IEX HIST metadata endpoint (`https://iextrading.com/api/1.0/hist`) via injectable HTTP getter/downloader to locate dated TOPS 1.6 `.pcap.gz` archives for streaming backfill.
2. **`src/collectors/market/yfinance_ref.py` (Daily Reference OHLCV Adapter)**:
   - Lazily imports `yfinance` inside the default fetcher so base installs and offline tests never require `yfinance` or network access; accepts an injectable `DailyOhlcvFetcher` protocol for deterministic unit testing.
   - `fetch_yfinance_daily_bars(symbols, *, start_date, end_date, auto_adjust=False, ingested_at_utc=None, feed_venue="yfinance", fetcher=None) -> Tuple[MarketBarEnvelope, ...]`:
     - Defaults to `auto_adjust=False` (`adjustment_basis="unadjusted"`), deriving canonical UTC session open (`ts_utc`) and close (`ts_close_utc`) timestamps from `collectors.contracts.venues` (`us_consolidated`), skipping strictly malformed rows transparently, and sorting by `(symbol, ts_utc)`.
3. **`src/collectors/market/ledger.py` (Atomic Zero-Database Backfill Ledger)**:
   - `IngestLedgerEntry(DiodeModel)` and `MarketIngestLedger(DiodeModel)` (`schema_version="market_ledger.v1"`), recording completed/failed `(feed_venue, trading_date, bar_interval)` keys alongside artifact relative path, SHA-256 digest, and row count.
   - `load_market_ledger(path)` and `save_market_ledger(path, ledger)` using `atomic_write_bytes` from [`src/collectors/contracts/staging.py`](../../src/collectors/contracts/staging.py) for crash-safe, zero-SQLite idempotency.
4. **`src/collectors/market/emitter.py` (Canonical Zstd Parquet Staging Emitter & Kafka Publisher)**:
   - Lazily imports `pyarrow` / `pyarrow.parquet` (matching `collectors.news.archives`), failing fast with an actionable `RuntimeError` if `pyarrow` is not installed.
   - `bars_to_arrow_table(bars)` and `write_market_bars_parquet(dest, bars, *, compression="zstd") -> Tuple[str, int, int]`: validates exact `MARKET_BAR_PARQUET_COLUMNS` schema alignment, sorts by `(symbol, ts_utc)`, writes via temp file $\rightarrow$ `fsync` $\rightarrow$ atomic `os.replace`, verifies round-trip Parquet row count and SHA-256 digest, and returns `(sha256, byte_size, row_count)`.
   - `emit_market_staging_drop(staging_root, bars, *, batch_id, created_at_utc=None, manifest_name="manifest.json") -> Tuple[Path, int]`: writes deterministic interval/venue Parquet files (`bars_{interval}/{batch_id}_{feed_venue}.parquet`) and commits `StagingManifest(stream="market", ...)` last via `write_staging_manifest`.
   - `publish_market_bars_to_kafka(bars, publisher, *, topic=None) -> Tuple[PublishedMessage, ...]`: resolves canonical topic via `resolve_stream_topic("market")` (`market_bars_raw` or `KAFKA_MARKET_TOPIC`) with per-symbol partition keying.
5. **`src/collectors/market/runner.py` (Stateless CLI & Orchestrator)**:
   - `ingest_iex_pcap(...)`: decodes a local `.pcap.gz` (with optional `symbols` allowlist and configurable `bar_intervals`), emits verified Zstd Parquet + `StagingManifest`, updates the optional atomic JSON ledger, and deletes the raw `.pcap.gz` only after manifest + Parquet verification succeeds when `delete_raw_after_verify=True`.
   - `stage_yfinance_reference(...)`: fetches daily reference bars for caller-supplied symbols and date range and emits a verified staging drop.
   - CLI subcommands (`python -m collectors.market.runner iex-pcap ...`, `iex-backfill ...`, `yfinance-ref ...`) accepting `--symbols`, `--symbols-file`, `--intervals`, `--staging-root`, and `--ledger-path`.

---

## 4. Resolved Design Choices

1. **Venue Session Configuration (`venues.yaml` in `collectors.contracts.venues`)**:
   - Store effective-date-versioned exchange schedules in a single git-tracked YAML file packaged inside `collectors.contracts` and validated with `PyYAML` (`yaml.safe_load`) + Pydantic, avoiding hardcoded schedule literals and environment-variable misuse.
2. **Nullable OHLC on Zero-Trade Quote/Halt Intervals (`market_bar.v1`)**:
   - Relax `open`/`high`/`low`/`close` to `Optional[PositiveFiniteFloat]` strictly when `trade_count == 0`, `volume == 0`, and quote or halt activity occurred, preserving raw microstructure fidelity without fabricating synthetic trade prices.
3. **Pluggable `IexTopsDecoder` Protocol with Pure-Python Stdlib Default**:
   - Ship a zero-build stdlib streaming decoder (`gzip` + `struct`) behind a 1-method `Protocol` so all environments work out of the box while allowing compiled native parser backends to drop in without modifying aggregation, staging, or ledger code.
4. **Atomic JSON Backfill Ledger (Zero SQLite)**:
   - Persist backfill idempotency checkpoints in a Pydantic-validated JSON ledger written via `atomic_write_bytes`, keeping `collectors` strictly free of SQL engines and database dependencies.
5. **Single Canonical `market_bar.v1` Zstd Parquet Output Sorted by `(symbol, ts_utc)`**:
   - Standardize all market providers onto one Zstd Parquet schema matching `MARKET_BAR_PARQUET_COLUMNS` with deterministic `(symbol, ts_utc)` sort order, preventing staging format sprawl and enabling direct columnar pruning without retaining raw tick lakes by default.

---

## 5. Staged Implementation & Commit Ledger

Executed strictly one self-contained stage at a time while keeping `ADR-00006` in `PROPOSED`, then backfilled on transition to `ACCEPTED`:

- **Stage `6a` — Contract Extensions & Declarative Venue Calendars** ([`f62388c`](../../src/collectors/contracts/venues.py)):
  - Updated [`src/collectors/contracts/market.py`](../../src/collectors/contracts/market.py) (widened `BarInterval`, duration helper, nullable quote/halt-only OHLC invariant), [`src/collectors/contracts/base.py`](../../src/collectors/contracts/base.py), added [`src/collectors/contracts/venues.yaml`](../../src/collectors/contracts/venues.yaml) and [`src/collectors/contracts/venues.py`](../../src/collectors/contracts/venues.py), exported helpers in [`src/collectors/contracts/__init__.py`](../../src/collectors/contracts/__init__.py), updated [`pyproject.toml`](../../pyproject.toml) (`PyYAML>=6.0` and package data), and added/expanded [`tests/contracts/test_envelopes.py`](../../tests/contracts/test_envelopes.py) and [`tests/contracts/test_venues.py`](../../tests/contracts/test_venues.py).
- **Stage `6b` — Pluggable IEX TOPS 1.6 Decoder & Multi-Interval Bar Aggregator** ([`cce9e11`](../../src/collectors/market/iex_tops.py)):
  - Added [`src/collectors/market/iex_tops.py`](../../src/collectors/market/iex_tops.py) (`IexTopsDecoder`, `StdlibIexTopsDecoder`, `aggregate_iex_events`, `IexHistCatalogClient`) and [`tests/market/test_iex_tops.py`](../../tests/market/test_iex_tops.py) (synthetic binary `.pcap.gz` fixtures covering `0x51`, `0x54`, `0x48`, VLAN frames, symbol filtering, multi-interval aggregation, quote/halt-only bars, and crossed quotes).
- **Stage `6c` — Daily Reference Adapter, Atomic Backfill Ledger & Parquet/Kafka Emitter** ([`9623941`](../../src/collectors/market/emitter.py)):
  - Added [`src/collectors/market/yfinance_ref.py`](../../src/collectors/market/yfinance_ref.py), [`src/collectors/market/ledger.py`](../../src/collectors/market/ledger.py), and [`src/collectors/market/emitter.py`](../../src/collectors/market/emitter.py), plus offline tests [`tests/market/test_yfinance_ref.py`](../../tests/market/test_yfinance_ref.py), [`tests/market/test_market_ledger.py`](../../tests/market/test_market_ledger.py), and [`tests/market/test_market_emitter.py`](../../tests/market/test_market_emitter.py).
- **Stage `6d` — Stateless Runner CLI & Package Exports** ([`6b5ecc2`](../../src/collectors/market/runner.py)):
  - Added [`src/collectors/market/runner.py`](../../src/collectors/market/runner.py), [`src/collectors/market/__init__.py`](../../src/collectors/market/__init__.py), and [`tests/market/test_market_runner.py`](../../tests/market/test_market_runner.py) (including end-to-end PCAP-to-Parquet staging, ledger idempotency, and verified raw PCAP deletion).
- **Final Backfill**: Flipped `ADR-00006` and [`docs/decisions/index.md`](index.md) to `ACCEPTED` with all 4 stage hashes so downstream consumers can cut over onto `collectors.market`.

---

## 6. Verification Plan

Every stage must pass inside `collectors`:
- `mypy` (`strict = true`, zero errors)
- `pytest -q` (offline default, including [`tests/docs/test_adr_integrity.py`](../../tests/docs/test_adr_integrity.py), `tests/test_env_policy_invariants.py`, [`tests/test_boundary_invariants.py`](../../tests/test_boundary_invariants.py), and all `tests/contracts/` and `tests/market/` suites)
- Zero brand/downstream leakage and zero non-empty `os.getenv` fallback literals.
