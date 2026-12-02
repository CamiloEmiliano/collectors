# ADR-00004: SEC EDGAR Public Collector, Canonical Registry & Lossless Diode Emitter

- **ADR ID**: ADR-00004
- **Filename**: `ADR-00004-sec-edgar-collector-registry-and-emitter.md`
- **Date**: 2026-12-02 06:19 UTC
- **Status**: ACCEPTED
- **Target Subsystem**: `sec` / `contracts` / `tests`
- **Linked Commits**: [`60ba534`](../../src/collectors/sec/canon.py), [`50a49b6`](../../src/collectors/sec/slicer.py), [`b49c313`](../../src/collectors/sec/client.py), [`a58a43f`](../../src/collectors/sec/emitter.py)

---

## 1. Context & Problem Statement

With repository governance ([`ADR-00001`](ADR-00001-record-architecture-decisions-and-rules-.md)), packaging and boundary invariants ([`ADR-00002`](ADR-00002-package-layout-env-policy-and-ci-gates--.md)), and the versioned diode contract layer ([`ADR-00003`](ADR-00003-diode-envelopes-manifests-kafka-contract.md)) accepted, `collectors` is ready for its first live data stream: **Stream 1 — SEC EDGAR Regulatory Disclosures (`src/collectors/sec/`)**.

Existing monolithic ingestion pipelines typically tangle public SEC HTTP retrieval with downstream analytical judgments — mixing EDGAR filing downloads with graph partition rules, LLM context-window truncation (e.g., 50,000-character caps), domain-specific exhibit stoplists, trading-session calendar snapping, distress classifiers, XBRL financial-ratio modeling, and direct database writes.

That coupling creates three concrete defects:

1. **Lossy collection**: Silent truncation or domain-specific exhibit filtering discards public regulatory text that other quantitative, legal, or governance consumers legitimately need.
2. **Outbound egress leaks in downstream zones**: Leaving raw JSON downloads (`companyfacts`, `company_tickers.json`) inside downstream analytics packages prevents consumer environments from operating truly air-gapped.
3. **Downstream IP & calendar leakage into public ingress**: Embedding graph layers, confidence priors, or single-exchange trading-session rules inside a public collector couples a general-purpose library to one downstream engine.

---

## 2. Decision Drivers & Invariants

1. **Zero A Priori Analytical Decisions (Lossless Collector Invariant)**:
   - `collectors.sec` faithfully retrieves, structurally slices, and packages **objective public SEC disclosures** without silent text truncation, domain-specific exhibit filtering (e.g., dropping employment or credit agreements), distress/disruption scoring, or LLM gleaning heuristics. All filtering, windowing, and modeling happen downstream inside air-gapped consumer zones.
2. **Pure Universal Regulatory Taxonomy Only**:
   - `collectors.sec.canon` encodes strictly federal securities law and EDGAR structural facts (form codes, statutory categories, Form 8-K item codes, and structural section/exhibit header grammars). Zero knowledge-graph layers, epistemic confidence priors, or contract-termination flags enter `collectors`.
3. **Objective UTC Timestamps Only (Exchange-Calendar-Agnostic)**:
   - Every emitted filing carries SEC's raw UTC `accepted_at_utc` and `filing_date` verbatim. Market-session snapping (e.g., NYSE 16:00 ET cutoffs vs. extended hours vs. non-US exchanges) is strictly a downstream consumer concern.
4. **Complete Elimination of Downstream SEC HTTP Calls**:
   - In addition to filing retrieval via `edgartools`, `collectors.sec` owns the pure public SEC JSON endpoints (`company_tickers.json` and XBRL `companyfacts/CIK{cik}.json`) so downstream zones require zero outbound access to `sec.gov`.
5. **SEC EDGAR Fair-Access Compliance & Zero-Literal Env Policy**:
   - Enforce a thread-safe rate limiter strictly $\le 10$ requests/second (default `8.0` req/s headroom) on all outbound SEC requests.
   - Resolve `SEC_EDGAR_USER_AGENT` lazily via `collectors.config.require_env()` and optional local cache paths via `optional_env("EDGAR_LOCAL_DATA_DIR")` ([`.agents/rules/env_policy.md`](../../.agents/rules/env_policy.md), [`.agents/rules/data_sources.md`](../../.agents/rules/data_sources.md)).
6. **Lossless Transport Sizing ($100\text{ KB}$ Inline vs. Sidecar Exhibit Spill)**:
   - Compact exhibits ($\le 102\_400$ UTF-8 bytes) sit inline in `SecExhibitRecord.inline_text`; larger exhibits ($> 102\_400$ UTF-8 bytes) spill losslessly to atomic sidecar files (`exhibits/<accession>_<exhibit>.txt`) tracked by `artifact_relative_path` + `sha256` inside the same `StagingManifest`. Zero bytes are discarded.

---

## 3. Considered Alternatives & Rejection Rationale

- **Alternative A: Port downstream graph layers, provenance weights, 50k truncation, and supply-chain exhibit allowlists directly into `collectors.sec`.** Rejected. Violates the zero-a-priori-decisions invariant, couples a public multi-project library to one consumer's LLM context window and graph schema, and leaks proprietary modeling choices into public ingress.
- **Alternative B: Keep `companyfacts` and `company_tickers.json` downloads inside downstream consumer modules.** Rejected. Leaves outbound HTTPS dependencies to `sec.gov` inside air-gapped consumer zones and duplicates Fair-Access rate-limiting logic.
- **Alternative C: Inline every SEC exhibit unconditionally inside `SecFilingEnvelope` JSON.** Rejected. Multi-megabyte `EX-10` contracts and `EX-21` tables bloat JSON envelopes and exceed standard Kafka broker message size limits (~1 MB); lossless sidecar spilling at $100\text{ KB}$ keeps envelopes lightweight while preserving every byte under `SHA-256` manifest verification.
- **Alternative D: Snap `accepted_at_utc` to NYSE trading sessions inside `collectors.sec`.** Rejected. Bakes one exchange calendar into a public collector used across US equities, foreign private issuers (`20-F`/`40-F`/`6-K`), and non-trading workflows.

---

## 4. Decision Outcome

Introduce `src/collectors/sec/` composed of four cohesive, strictly typed modules building directly on [`src/collectors/config.py`](../../src/collectors/config.py) and `src/collectors/contracts/` ([`ADR-00003`](ADR-00003-diode-envelopes-manifests-kafka-contract.md)):

### 4.1 Universal SEC Regulatory Registry (`src/collectors/sec/canon.py`)

Zero external dependencies (Python standard library only):

- **`SECFormCategory(str, Enum)`**: The 9 statutory disclosure categories (`CORE_PERIODIC`, `CURRENT_EVENT`, `CORPORATE_ACTION_MA_SPINOFF`, `FOREIGN_COUNTERPARTY`, `GOVERNANCE_PROXY`, `SECTOR_RAW_MATERIALS`, `DISTRESS_LATE_FILING`, `OWNERSHIP_INSIDER`, `CAPITAL_MARKETS_OFFERING`).
- **`SECFormType(str, Enum)`**: All 33 canonical SEC EDGAR form codes (`10-K`, `10-K/A`, `10-Q`, `10-Q/A`, `8-K`, `8-K/A`, `10`, `S-1`, `F-1`, `S-4`, `F-4`, `DEFM14A`, `SC TO-T`, `SC 14D-9`, `20-F`, `20-F/A`, `40-F`, `6-K`, `DEF 14A`, `SD`, `ARS`, `NT 10-K`, `NT 10-Q`, `25`, `4`, `13F-HR`, `SC 13D`, `SC 13G`, `S-3`, `424B2`, `424B5`, `FWP`, `D`).
- **`SECForm8KItem(str, Enum)` & `SEC_ITEM_DESCRIPTIONS`**: All 32 statutory Form 8-K item codes (`Item 1.01` through `Item 9.01`) with official SEC titles.
- **`SECFormSpec` & `SEC_FORM_CANON`**: Pure regulatory metadata (`form_type`, `category`, `tracked_exhibits`, `description`) — zero graph layers, zero confidence weights, zero LLM modes.
- **`SECExhibitSpec` & `SEC_EXHIBIT_CANON`**: Structural definitions of statutory exhibits (`Exhibit 2`, `Exhibit 8`, `Exhibit 10`, `Exhibit 21`, `Exhibit 95`, `Exhibit 96`, `Exhibit 99.1`, `XBRL CompanyFacts`).
- **`SECSectionSpec` & `SEC_SECTION_CANON`**: Compiled structural header regexes mapping statutory sections (e.g., `Item 1`, `Item 1A`, `Item 1C`, `Item 2`, `Item 3`, `Item 7`, Part-qualified `10-Q` items, `20-F` Items 3D/4/5) to their applicable forms.
- **Deterministic Helpers**: `normalize_form_type(raw)`, `get_form_spec(form)`, `get_forms_by_category(category)`, `get_section_patterns(form)`, and `normalize_8k_item_code(raw)`.

### 4.2 Lossless Structural Slicer & Text Extractor (`src/collectors/sec/slicer.py`)

Pure deterministic string/HTML/XML slicing with zero network calls, zero truncation, and zero domain filtering:

- **`slice_filing_sections(text: str, form_type: SECFormType) -> Dict[str, str]`**: Splits raw filing text along canonical `SEC_SECTION_CANON` headers while preserving full untruncated section bodies (falls back cleanly to `{"body": text}` when no structured headers match).
- **`extract_8k_item_codes(text: str, reported_items: Sequence[str] = ()) -> Tuple[str, ...]`**: Normalizes and deduplicates statutory `Item X.XX` codes from filing metadata and cover text into canonical `SECForm8KItem` strings.
- **`is_text_exhibit(exhibit_type: str, filename: Optional[str] = None) -> bool`**: Pure media-type filter excluding binary/non-narrative attachments (images `.jpg`/`.png`/`.gif`/`.svg`, archives `.zip`, `.pdf`, `.xlsx`, raw XBRL taxonomy attachments `EX-101`/`EX-104`) while retaining **all** narrative text/HTML/XML exhibits (`EX-2`, `EX-8`, `EX-10`, `EX-21`, `EX-95`, `EX-96`, `EX-99.x`, etc.) without domain stoplists.
- **`strip_html_to_text(raw_content: str) -> str`**: Lightweight deterministic HTML-to-text normalization (using `beautifulsoup4` when installed or stdlib `html.parser` fallback) preserving paragraph boundaries without stripping legal clauses or truncating content.

### 4.3 Fair-Access SEC EDGAR & Public JSON Client (`src/collectors/sec/client.py`)

- **`TokenBucketRateLimiter`**: Thread-safe token bucket enforcing SEC EDGAR Fair Access (`max_requests_per_second <= 10.0`, default `8.0` req/s; rejects rates `<= 0` or `> 10.0`).
- **Raw Data Transfer Records** (frozen dataclasses carrying objective fetched data before envelope assembly):
  - `RawSecExhibit(exhibit_type, description, filename, text)`
  - `RawSecFiling(accession_number, cik, ticker, company_name, form_type, filing_date, accepted_at_utc, items, headline, full_text, raw_sections, exhibits, source_url)`
- **`EdgarClient`**:
  - Resolves `SEC_EDGAR_USER_AGENT` lazily via `require_env("SEC_EDGAR_USER_AGENT")` (or explicit constructor injection) and optional `EDGAR_LOCAL_DATA_DIR` via `optional_env("EDGAR_LOCAL_DATA_DIR")`.
  - Lazily imports `edgar` (`edgartools`) only when filing methods execute — failing fast with `RuntimeError('edgartools is required; install with pip install "collectors[sec]"')` if absent.
  - Supports injectable HTTP transport (`HttpGetter` protocol) and injectable filing backend for 100% deterministic offline tests.
  - **Filing methods**: `fetch_filings(identifier, forms, *, start_date=None, end_date=None, limit=None) -> List[RawSecFiling]` normalizing `accepted_at_utc` strictly to UTC (never snapping to exchange sessions) and preserving full text + exhibits losslessly.
  - **Public SEC JSON methods** (under the same `TokenBucketRateLimiter` + `User-Agent` header):
    - `fetch_company_tickers_json() -> bytes` (`https://www.sec.gov/files/company_tickers.json`)
    - `fetch_companyfacts_json(cik: str | int) -> bytes` (`https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json`, zero-padded 10-digit CIK validated via `normalize_cik`).

### 4.4 Stateless Diode Staging & Kafka Ingress Emitter (`src/collectors/sec/emitter.py`)

Bridges `EdgarClient` directly onto `ADR-00003` contracts (`SecFilingEnvelope`, `StagingManifest`, `EnvelopePublisher`):

- **Lossless Exhibit Spill (`INLINE_EXHIBIT_MAX_BYTES = 102_400`)**:
  - `build_sec_filing_envelope(raw: RawSecFiling, *, staging_root: Optional[Path] = None, inline_max_bytes: int = 102_400, ingested_at_utc: Optional[datetime] = None) -> Tuple[SecFilingEnvelope, Tuple[ArtifactEntry, ...]]`:
    - Exhibits whose UTF-8 byte length is $\le$ `inline_max_bytes` (or when `staging_root is None` and the exhibit fits inline) populate `SecExhibitRecord.inline_text` + `sha256`.
    - Exhibits exceeding `inline_max_bytes` write atomically to `exhibits/<accession>_<index>_<safe_exhibit>.txt` under `staging_root` via `atomic_write_bytes`, populating `SecExhibitRecord.artifact_relative_path` + `sha256` and returning the corresponding `ArtifactEntry` for inclusion in the batch `StagingManifest`. (If an exhibit exceeds `inline_max_bytes` and `staging_root is None`, fails fast with `ValueError` rather than silently truncating!)
- **Batch Staging Drop Helpers**:
  - `emit_filings_staging_drop(staging_root: Path, filings: Sequence[RawSecFiling], *, batch_id: str, inline_max_bytes: int = 102_400, created_at_utc: Optional[datetime] = None) -> Path`: writes every `SecFilingEnvelope` (`filings/<cik>/<accession>.json`) and any spilled sidecar exhibits atomically, then commits `manifest.json` (`StagingManifest`, `stream="sec"`) last.
  - `emit_company_tickers_drop(staging_root: Path, raw_json: bytes, *, batch_id: str, created_at_utc: Optional[datetime] = None) -> Path`: validates JSON syntax, writes `reference/company_tickers.json` atomically, and commits `manifest.json` (`envelope_schema_version="sec_company_tickers.v1"`).
  - `emit_companyfacts_drop(staging_root: Path, cik: str | int, raw_json: bytes, *, batch_id: str, created_at_utc: Optional[datetime] = None) -> Path`: validates JSON syntax and 10-digit CIK, writes `xbrl/CIK<cik>.json` atomically, and commits `manifest.json` (`envelope_schema_version="sec_xbrl_companyfacts.v1"`).
- **Kafka Live Stream Helper**:
  - `publish_filings_to_kafka(publisher: EnvelopePublisher, envelopes: Sequence[SecFilingEnvelope], *, topic: Optional[str] = None) -> Tuple[PublishedMessage, ...]`: publishes each `SecFilingEnvelope` to `resolve_stream_topic("sec")` (`sec_filings_raw` by default) partitioned by `cik`.

---

## 5. Staged Implementation Plan & Verification Gate

Per [`.agents/rules/workflow.md`](../../.agents/rules/workflow.md), this ADR executed across four self-contained, bite-sized stages while `PROPOSED` and transitioned to `ACCEPTED` in a final backfill commit linking every stage's commit hash:

- **Stage 4a — Universal SEC Regulatory Registry (`canon.py`)**:
  - Scope: `src/collectors/sec/__init__.py`, `src/collectors/sec/canon.py`, `tests/sec/test_canon.py` (3 files).
  - Gate: `mypy` + `pytest tests/sec/test_canon.py -v` (verifying all 33 forms, 9 categories, 9 exhibits, 32 8-K items, 39 section regexes, and zero graph/LLM terminology).
- **Stage 4b — Lossless Structural Section & Exhibit Slicer (`slicer.py`)**:
  - Scope: `src/collectors/sec/slicer.py`, `tests/sec/test_slicer.py` (2 files).
  - Gate: `mypy` + `pytest tests/sec/test_slicer.py -v` (verifying full-length untruncated slicing across >100k-char synthetic filings, 8-K item extraction, HTML normalization, and binary-only exhibit filtering).
- **Stage 4c — Fair-Access `EdgarClient` & Public SEC JSON Fetchers (`client.py`)**:
  - Scope: `src/collectors/sec/client.py`, `tests/sec/test_client.py` (2 files).
  - Gate: `mypy` + `pytest tests/sec/test_client.py -v` (verifying rate-limiter cap $\le 10$ req/s, lazy `require_env("SEC_EDGAR_USER_AGENT")` fail-fast, mocked `edgartools` + `companyfacts`/`company_tickers` downloads, and zero naive timestamps).
- **Stage 4d — Stateless Diode Staging & Kafka Emitter (`emitter.py` + exports)**:
  - Scope: `src/collectors/sec/emitter.py`, `src/collectors/sec/__init__.py`, `tests/sec/test_emitter.py` (3 files).
  - Gate: `mypy` + full `pytest -v` (verifying inline vs. $>100\text{ KB}$ lossless sidecar exhibit spilling, end-to-end `verify_staging_manifest`, `companyfacts`/`company_tickers` drops, Kafka `InMemoryPublisher` routing, env-policy invariants, and boundary invariants).

*(Final step after Stage 4d review: backfill `ADR-00004` and [`docs/decisions/index.md`](index.md) to `ACCEPTED` with all four stage commit hashes per [`.agents/skills/adr-implementation/SKILL.md`](../../.agents/skills/adr-implementation/SKILL.md).)*

---

## 6. Consequences & Risks

- **Positive Guarantees**:
  - Establishes a completely lossless, brand-neutral, Fair-Access-compliant SEC EDGAR collector reusable across any financial research or production stack.
  - Eliminates every remaining outbound `sec.gov` HTTP call from downstream air-gapped zones once downstream consumers cut over to `staging_drop/sec/` manifests and `sec_filings_raw`.
- **Trade-offs & Mitigations**:
  - *Larger staged files on disk compared to 50k-truncated JSON*: Storing full untruncated `10-K` narratives and sidecar `EX-10` exhibits uses more staging volume space; mitigated by $100\text{ KB}$ sidecar spilling (keeping envelope JSON metadata compact) and ephemeral staging rotation once downstream consumers acknowledge manifests.
  - *Downstream policy migration required*: Downstream consumers that previously relied on `canon.py` for graph layers, confidence priors, 50k truncation, or trading-session snapping must keep those domain policies inside their own air-gapped zone (cleanly separated from `collectors.sec`).
  - *`edgartools` upstream API changes*: Upstream `edgartools` versions occasionally adjust filing attribute names; mitigated by isolating all `edgartools` interactions inside `client.py` behind a thin adapter protocol and keeping all other `sec` modules 100% independent of `edgartools`.
