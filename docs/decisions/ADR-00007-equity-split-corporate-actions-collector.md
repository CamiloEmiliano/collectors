# ADR-00007: Equity Split & Reverse-Split Corporate Actions Public Collector & Diode Contract

- **Date**: 2026-12-19 07:38 UTC
- **Status**: ACCEPTED
- **Deciders**: Repository Maintainers
- **Subsystem**: `market` / `contracts` / `kafka` / `tests`
- **Linked Commits**: [`c9f3221`](../../src/collectors/contracts/market.py), [`c9f3221`](../../src/collectors/contracts/kafka.py), [`a3c6386`](../../src/collectors/market/splits.py), [`81ee6fe`](../../src/collectors/market/emitter.py), [`81ee6fe`](../../src/collectors/market/runner.py)

---

## 1. Context & Problem Statement

In [`ADR-00006`](ADR-00006-market-collector-iex-tops-venues-and-ref.md), `collectors.market` standardized both IEX TOPS 1.6 historical microstructure bars and daily `yfinance` reference OHLCV ([`src/collectors/market/yfinance_ref.py`](../../src/collectors/market/yfinance_ref.py)) onto `adjustment_basis="unadjusted"` (`auto_adjust=False`). Emitting unadjusted trade prices is essential for preserving contemporaneous nominal dollar prices and avoiding silent dividend-reinvestment distortion, as mandated by [`.agents/rules/data_sources.md`](../../.agents/rules/data_sources.md) Section 4.

To pair `unadjusted` price bars with reproducible point-in-time share-count adjustments, consumers require a companion public-ingress stream of **equity forward splits and reverse splits** satisfying four public-data realities:

1. **Exact Rational Ratios Over Lossy Floats**: Providers frequently report split multipliers as rounded floats (`0.333333`, `1.5`, `0.125`, `1.05` stock dividends). Storing exact reduced positive integers `(split_numerator, split_denominator)` ($N:D$, post-split shares per pre-split share) prevents cumulative floating-point drift across multi-split historical horizons.
2. **Announcement vs. Execution Bitemporality**: An exchange split factor takes mechanical effect at the regular-session open on `ex_date`, whereas the board declaration and statutory regulatory filing (`declared_date`, `accepted_at_utc`, `accession_number`) become public days or weeks earlier (or, in retrospective annual/quarterly XBRL notes, are reported after `ex_date`). Both timestamps must be preserved losslessly without assuming `declared_date <= ex_date`.
3. **Active, Delisted & Multi-Class Coverage**:
   - `yfinance` (`Ticker.splits`) provides clean `ex_date` split series for active listings (`source_provider="yfinance_actions"`) but omits delisted, acquired, or receivership symbols and lacks statutory SEC provenance.
   - Public SEC EDGAR XBRL `companyfacts` (`us-gaap:StockholdersEquityNoteStockSplitConversionRatio1`) and Form 8-K (`Item 5.03` / `Item 8.01`) disclosures ([`src/collectors/sec/client.py`](../../src/collectors/sec/client.py)) capture statutory provenance and historical issuers, while caller-supplied reference JSON/NDJSON tables (`source_provider="reference_table"`) allow deterministic archival backfills for delisted symbols without hardcoding any ticker universe inside `collectors`.
   - Multi-class issuers sharing a single 10-digit SEC CIK (e.g., dual-class voting/non-voting common shares splitting on the same `ex_date`) require composite `(cik, symbol, ex_date)` identity so distinct share classes never collide.
4. **Zero A Priori Decisions & Stateless Public Ingress**: Consistent with [`ADR-00002`](ADR-00002-package-layout-env-policy-and-ci-gates--.md), [`ADR-00004`](ADR-00004-sec-edgar-collector-registry-and-emitter.md), and [`ADR-00006`](ADR-00006-market-collector-iex-tops-venues-and-ref.md), `collectors` MUST NOT hardcode any index constituent list, embed database engines, or mutate historical `market_bar.v1` prices in place.

---

## 2. Decision Drivers

1. **Additive `equity_split.v1` Diode Schema Under `stream="market"`**: Keep [`StagingManifest`](../../src/collectors/contracts/staging.py) `StreamName = Literal["sec", "news", "market"]` stable by distinguishing split Parquet artifacts via `ArtifactEntry.envelope_schema_version == "equity_split.v1"` (`splits/{batch_id}_{source_provider}.parquet`), preserving 100% backward compatibility with existing `market_bar.v1` readers that filter by `envelope_schema_version`.
2. **Exact Integer Ratio Invariant**: Validate `split_numerator > 0`, `split_denominator > 0`, `split_numerator != split_denominator`, `math.gcd(split_numerator, split_denominator) == 1` (or canonical reduced form via bounded rational approximation), `split_type` (`FORWARD_SPLIT` when $N > D$; `REVERSE_SPLIT` when $N < D$), and `abs(split_factor - N / D) <= 1e-9`.
3. **Multi-Source Reconciliation Without Information Loss**: Support standalone emission from any single source (`yfinance_actions`, `sec_edgar_xbrl`, `sec_edgar_8k`, `reference_table`) as well as deterministic cross-source merging that enriches exchange `ex_date` split records with statutory SEC `cik`, `declared_date`, `accepted_at_utc`, and `accession_number` while preserving dual-class `(cik, symbol, ex_date)` distinctness.
4. **100% Offline Deterministic Testability**: Lazily import `yfinance` and `pyarrow` behind narrow injectable `Protocol`s and reuse [`EdgarClient`](../../src/collectors/sec/client.py) / raw JSON payload parsers so all unit tests run offline under `mypy` (`strict = true`) and `pytest -q`.

---

## 3. Proposed Design

### 3.1 Canonical Split Contract (`src/collectors/contracts/`)

1. **[`src/collectors/contracts/market.py`](../../src/collectors/contracts/market.py) (`equity_split.v1`)**:
   - Constants & types:
     - `EQUITY_SPLIT_SCHEMA_VERSION: Literal["equity_split.v1"] = "equity_split.v1"`
     - `SplitType = Literal["FORWARD_SPLIT", "REVERSE_SPLIT"]`
     - `SplitSourceProvider = Literal["yfinance_actions", "sec_edgar_xbrl", "sec_edgar_8k", "reference_table"]`
   - `ratio_to_split_fraction(ratio: float, *, max_denominator: int = 10_000, rel_tol: float = 1e-5) -> Tuple[int, int]`:
     - Converts a positive finite split multiplier ($N / D \neq 1$) into reduced `(split_numerator, split_denominator)` positive integers via `fractions.Fraction(ratio).limit_denominator(max_denominator)`, raising `ValueError` on non-finite, non-positive, unity (`1:1`), or poorly approximated values.
   - `EquitySplitEnvelope(DiodeModel)`:
     - `schema_version: Literal["equity_split.v1"] = EQUITY_SPLIT_SCHEMA_VERSION`
     - `symbol: NonEmptyStr` (uppercased canonical ticker symbol)
     - `cik: Optional[str] = None` (normalized 10-digit zero-padded SEC CIK via `normalize_cik` when present)
     - `ex_date: date` (effective split-adjusted trading date; serialized as `YYYY-MM-DD` ISO string in Parquet/JSON)
     - `split_numerator: int = Field(gt=0)`
     - `split_denominator: int = Field(gt=0)`
     - `split_factor: PositiveFiniteFloat`
     - `split_type: SplitType`
     - `declared_date: Optional[date] = None`
     - `accepted_at_utc: Optional[UtcDatetime] = None`
     - `accession_number: Optional[str] = None`
     - `source_provider: SplitSourceProvider`
     - `ingested_at_utc: UtcDatetime`
   - `EQUITY_SPLIT_PARQUET_COLUMNS: Tuple[Tuple[str, str], ...]`:
     - Ordered 1-to-1 Arrow column specification (`schema_version`, `symbol`, `cik`, `ex_date`, `split_numerator`, `split_denominator`, `split_factor`, `split_type`, `declared_date`, `accepted_at_utc`, `accession_number`, `source_provider`, `ingested_at_utc`) using `string`, `int64`, `float64`, and `timestamp[ns, tz=UTC]`.
2. **[`src/collectors/contracts/kafka.py`](../../src/collectors/contracts/kafka.py) & [`src/collectors/contracts/__init__.py`](../../src/collectors/contracts/__init__.py)**:
   - Widen `DiodeEnvelope` to `Union[SecFilingEnvelope, NewsEnvelope, MarketBarEnvelope, EquitySplitEnvelope]` with deterministic Kafka partition keying on `envelope.symbol.encode("utf-8")`.
   - Add `DEFAULT_EQUITY_SPLITS_TOPIC = "equity_splits_raw"` and optional env override `KAFKA_SPLITS_TOPIC` via `resolve_splits_topic()` (zero hardcoded broker defaults).
   - Re-export all new split contract symbols from `collectors.contracts`.

### 3.2 Multi-Source Split Adapters & Reconciler (`src/collectors/market/splits.py`)

Create `src/collectors/market/splits.py` providing three provider adapters and a lossless reconciler:

1. **`yfinance` Actions Adapter (`fetch_yfinance_splits`)**:
   - `RawSplitActionRow(symbol: str, ex_date: date, ratio: float)` and `SplitActionsFetcher(Protocol)` keeping `yfinance` lazily imported inside the default fetcher (`yf.Ticker(sym).splits`).
   - Converts each non-unity split action into a reduced `(split_numerator, split_denominator)` `EquitySplitEnvelope(source_provider="yfinance_actions")`, attaching optional normalized `cik` from a caller-supplied `cik_by_symbol` mapping and filtering by optional `[start_date, end_date]`.
2. **SEC EDGAR XBRL & Form 8-K Split Extractors (`extract_sec_xbrl_splits`, `extract_sec_8k_splits`)**:
   - `extract_sec_xbrl_splits(companyfacts_payload, *, symbol, cik=None, start_date=None, end_date=None, ingested_at_utc=None)`: parses `us-gaap:StockholdersEquityNoteStockSplitConversionRatio1` facts from raw SEC `companyfacts` JSON bytes/dicts (as returned by [`EdgarClient.fetch_companyfacts_json`](../../src/collectors/sec/client.py)), converting reported conversion ratios via `ratio_to_split_fraction` and recording `ex_date` (from `end` instant date), `declared_date` (`filed`), and canonical `accession_number` (`accn`).
   - `extract_sec_8k_splits(filings, *, symbol_override=None, ingested_at_utc=None)`: scans `RawSecFiling` or `SecFilingEnvelope` Form 8-K (`Item 5.03`, `Item 8.01`) text/headlines for unambiguous forward (`N-for-1`, `N-for-D`) and reverse (`1-for-D`) stock-split ratio declarations and explicit effective/ex-dates (falling back to `filing_date` only when an explicit effective date is stated as immediate), preserving objective `accepted_at_utc`, `declared_date=filing_date`, and `accession_number`.
3. **Caller-Supplied Reference Loader & Deterministic Reconciler (`load_reference_splits`, `reconcile_equity_splits`)**:
   - `load_reference_splits(path, *, ingested_at_utc=None)`: loads JSON array or NDJSON records of historical/delisted splits into validated `EquitySplitEnvelope` instances (`source_provider="reference_table"` unless explicitly specified).
   - `reconcile_equity_splits(envelopes, *, sec_match_window_days: int = 10) -> Tuple[EquitySplitEnvelope, ...]`:
     - Groups by canonical `symbol` (never collapsing distinct dual-class tickers sharing one `cik`, e.g., `GOOGL` vs. `GOOG`).
     - Deduplicates exact `(symbol, ex_date, split_numerator, split_denominator)` matches using deterministic precedence (`reference_table` > `yfinance_actions` > `sec_edgar_8k` > `sec_edgar_xbrl` for `ex_date` precision) while merging non-null statutory metadata (`cik`, `declared_date`, `accepted_at_utc`, `accession_number`) from matching SEC records whose `ex_date` / XBRL instant falls within `sec_match_window_days` and shares the identical `(split_numerator, split_denominator)`.
     - Returns envelopes sorted deterministically by `(symbol, ex_date.isoformat(), cik or "")`.

### 3.3 Parquet/Kafka Emission & Stateless CLI (`emitter.py` & `runner.py`)

1. **[`src/collectors/market/emitter.py`](../../src/collectors/market/emitter.py)**:
   - Add `splits_to_arrow_table(splits)`, `write_equity_splits_parquet(dest, splits, *, compression="zstd") -> Tuple[str, int, int]`, `emit_equity_splits_staging_drop(staging_root, splits, *, batch_id, compression="zstd", created_at_utc=None, manifest_name="manifest.json") -> Tuple[Path, int]` (writing `splits/{slug}_{provider_slug}.parquet` and committing `StagingManifest(stream="market", ...)`), and `publish_equity_splits_to_kafka(splits, publisher, *, topic=None, flush=True)`.
2. **[`src/collectors/market/runner.py`](../../src/collectors/market/runner.py) & [`src/collectors/market/__init__.py`](../../src/collectors/market/__init__.py)**:
   - Add `stage_equity_splits(...)` orchestrating optional `yfinance` symbol fetches, optional SEC EDGAR `companyfacts` / `8-K` enrichment via an injected or lazily constructed [`EdgarClient`](../../src/collectors/sec/client.py), and optional `--reference-path` JSON/NDJSON inputs through `reconcile_equity_splits` into `emit_equity_splits_staging_drop` (plus optional Kafka publishing).
   - Add CLI subcommand `python -m collectors.market.runner splits` accepting `--symbols`, `--symbols-file`, `--cik-map-file`, `--reference-path`, `--include-sec-xbrl`, `--include-sec-8k`, `--start-date`, `--end-date`, `--batch-id`, and `--staging-root`.

---

## 4. Staged Implementation Plan

Executed strictly one self-contained stage at a time while keeping `ADR-00007` in `PROPOSED`, then backfilled on transition to `ACCEPTED`:

- **Stage `7a` — `equity_split.v1` Diode Contract, Rational Ratio Algebra & Kafka Framing**:
  - Extend [`src/collectors/contracts/market.py`](../../src/collectors/contracts/market.py), [`src/collectors/contracts/kafka.py`](../../src/collectors/contracts/kafka.py), and [`src/collectors/contracts/__init__.py`](../../src/collectors/contracts/__init__.py).
  - Verify with [`tests/contracts/test_envelopes.py`](../../tests/contracts/test_envelopes.py) and `tests/contracts/test_kafka.py`.
- **Stage `7b` — Multi-Source Split Adapters (`yfinance`, SEC XBRL/8-K, Reference JSON) & Reconciler**:
  - Implement `src/collectors/market/splits.py` with injectable fetchers, SEC XBRL/8-K parsers, and dual-class-safe reconciliation.
  - Verify offline with `tests/market/test_splits.py`.
- **Stage `7c` — Zstd Parquet Staging Emitter, CLI `splits` Subcommand & Exports**:
  - Extend [`src/collectors/market/emitter.py`](../../src/collectors/market/emitter.py), [`src/collectors/market/runner.py`](../../src/collectors/market/runner.py), and [`src/collectors/market/__init__.py`](../../src/collectors/market/__init__.py).
  - Verify end-to-end offline staging and manifest round-trip with `tests/market/test_splits_runner.py`.

---

## 5. Verification Plan

Every stage must pass inside `collectors`:
- `mypy` (`strict = true`, zero errors across `src/` and `tests/`)
- `pytest -q` (offline default, including [`tests/docs/test_adr_integrity.py`](../../tests/docs/test_adr_integrity.py), `tests/test_env_policy_invariants.py`, [`tests/test_boundary_invariants.py`](../../tests/test_boundary_invariants.py), and all `tests/contracts/` and `tests/market/` suites)
- Zero downstream project references, zero hardcoded ticker universes, zero database dependencies, and zero non-empty `os.getenv` fallback literals.
