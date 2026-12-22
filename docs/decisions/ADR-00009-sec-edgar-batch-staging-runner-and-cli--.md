# ADR-00009: Resumable SEC EDGAR Batch Staging Runner, Checkpoint Ledger & CLI

- **Date**: 2026-12-20 22:00 UTC
- **Status**: ACCEPTED
- **Deciders**: Repository Maintainers
- **Subsystem**: `sec` / `contracts` / `tests`
- **Linked Commits**: [`bdba37e`](../../src/collectors/sec/runner.py), [`bdba37e`](../../src/collectors/sec/client.py), [`bdba37e`](../../src/collectors/sec/__init__.py), [`bdba37e`](../../tests/sec/test_runner.py)

---

## 1. Context & Problem Statement

In [`ADR-00004`](ADR-00004-sec-edgar-collector-registry-and-emitter.md), `collectors.sec` established the canonical SEC form/section registry ([`src/collectors/sec/canon.py`](../../src/collectors/sec/canon.py)), Fair-Access client ([`src/collectors/sec/client.py`](../../src/collectors/sec/client.py)), and lossless `sec.v1` staging/Kafka emitter ([`src/collectors/sec/emitter.py`](../../src/collectors/sec/emitter.py)). Unlike [`src/collectors/news/runner.py`](../../src/collectors/news/runner.py) ([`ADR-00005`](ADR-00005-financial-news-collector-finnhub-archive.md)) and [`src/collectors/market/runner.py`](../../src/collectors/market/runner.py) ([`ADR-00006`](ADR-00006-market-collector-iex-tops-venues-and-ref.md), [`ADR-00007`](ADR-00007-equity-split-corporate-actions-collector.md)), `collectors.sec` did not yet expose a batch CLI runner (`python -m collectors.sec.runner`) capable of harvesting multi-symbol, multi-form historical SEC EDGAR cohorts into a single SHA-256-verified `StagingManifest` (`stream="sec"`).

Three operational requirements arise when running multi-issuer historical SEC EDGAR harvests in production:

1. **Per-Identifier Crash/Resume Checkpointing**: Multi-year EDGAR harvests across dozens or hundreds of registrants execute under strict Fair-Access throttling ($\le 10$ requests/second). If a run is interrupted mid-batch, restarting from scratch wastes EDGAR bandwidth. Each completed identifier's envelopes and sidecar exhibits should commit atomically to `staging_root` with an atomic JSON checkpoint ledger verified via SHA-256 on resume.
2. **Unified `stream="sec"` Staging Manifests**: Downstream offline readers frequently need `sec.v1` filing envelopes, `sec_exhibit_text.v1` sidecars, `sec_company_tickers.v1` (`reference/company_tickers.json`), and `sec_xbrl_companyfacts.v1` (`xbrl/CIK{cik}.json`) committed together in one cryptographically verified `StagingManifest`.
3. **Resilient Live `edgartools` Metadata & Exhibit Handling**: Upstream `edgartools` `Filing` objects retrieved via `Company(ticker)` sometimes omit a per-filing `.ticker` attribute (exposing only `.cik` and `.company`), and occasional malformed/binary EDGAR exhibit attachments can raise extraction errors that should not abort an entire multi-company harvest.

---

## 2. Decision Drivers

1. **CLI Parity Across All Three Collector Streams**: Align `python -m collectors.sec.runner` with `collectors.news.runner` and `collectors.market.runner` (`--dotenv` via `load_local_env`, `--symbols` / `--symbols-file`, `--staging-root`, `--batch-id`, and post-write `verify_staging_manifest`).
2. **Cryptographically Verified Resumability (Zero Database Coupling)**: Use an atomic JSON ledger (`.sec_stage_ledger.json` written via `atomic_write_bytes`) whose entries are re-verified on disk (`byte_size` and `sha256_file`) before skipping an identifier on resume—preserving the zero-database public-ingress boundary ([`ADR-00002`](ADR-00002-package-layout-env-policy-and-ci-gates--.md)).
3. **Additive `sec.v1` & `manifest.v1` Compatibility**: Keep all [`ADR-00003`](ADR-00003-diode-envelopes-manifests-kafka-contract.md) and [`ADR-00004`](ADR-00004-sec-edgar-collector-registry-and-emitter.md) schemas unchanged.

---

## 3. Proposed Design

1. **`EdgarClient` Live-Harvest Hardening ([`src/collectors/sec/client.py`](../../src/collectors/sec/client.py))**:
   - When `fetch_filings(identifier, ...)` is invoked with a non-numeric ticker symbol (e.g., `"AAPL"`, `"TSM"`) and the upstream filing object lacks a `.ticker` attribute, populate `RawSecFiling.ticker` from the normalized uppercase `identifier`.
   - Guard individual attachment text extraction inside `_extract_filing_exhibits` so an unreadable or malformed exhibit attachment logs a warning and is skipped rather than aborting the filing or batch.
2. **Resumable SEC Batch Runner & CLI ([`src/collectors/sec/runner.py`](../../src/collectors/sec/runner.py))**:
   - `resolve_identifier_list(explicit_identifiers=None, symbols_file=None) -> Tuple[str, ...]` and `resolve_forms_list(raw_forms) -> Tuple[str, ...]`.
   - `stage_sec_filings(staging_root, *, identifiers, forms, batch_id, start_date=None, end_date=None, limit_per_identifier=None, include_exhibits=True, include_company_tickers=False, include_companyfacts=False, resume=True, ledger_path=None, continue_on_error=False, inline_max_bytes=INLINE_EXHIBIT_MAX_BYTES, client=None, publisher=None, kafka_topic=None, created_at_utc=None) -> SecStageResult`:
     - Persists each identifier's `SecFilingEnvelope` JSON files (`filings/{cik}/{accession_number}.json`) and oversized exhibit sidecars (`exhibits/...`) atomically as each identifier completes, recording its `ArtifactEntry` list in the atomic JSON checkpoint ledger.
     - On `resume=True`, verifies every ledger-recorded artifact's on-disk existence, byte size, and SHA-256 digest before reusing it; if any artifact is missing or modified, re-fetches that identifier cleanly.
     - Optionally stages `reference/company_tickers.json` and `xbrl/CIK{cik}.json` for discovered CIKs into the same `StagingManifest(stream="sec")` and runs `verify_staging_manifest` before returning `SecStageResult`.
   - `stage_company_tickers(...)` and `stage_companyfacts(...)` convenience helpers + `python -m collectors.sec.runner` subcommands (`stage-filings`, `stage-company-tickers`, `stage-companyfacts`).
   - Re-export public runner symbols in [`src/collectors/sec/__init__.py`](../../src/collectors/sec/__init__.py).

---

## 4. Staged Implementation Plan

- **Stage `9a` — Resumable SEC Batch Staging Runner, `EdgarClient` Hardening & Offline CLI Tests**:
  - Update [`src/collectors/sec/client.py`](../../src/collectors/sec/client.py) and [`src/collectors/sec/__init__.py`](../../src/collectors/sec/__init__.py); add [`src/collectors/sec/runner.py`](../../src/collectors/sec/runner.py).
  - Add offline unit tests in [`tests/sec/test_runner.py`](../../tests/sec/test_runner.py) and [`tests/sec/test_client.py`](../../tests/sec/test_client.py) covering multi-symbol batch staging, sidecar exhibits, unified `company_tickers` + `companyfacts` manifests, crash/resume SHA-256 ledger validation, `--continue-on-error`, ticker fallback on symbol queries, and CLI argument handling.

---

## 5. Verification Plan

- `mypy --config-file mypy.ini src/collectors tests` (`strict = true`, zero errors).
- `pytest -q` across the full `collectors/tests` suite (including [`tests/docs/test_adr_integrity.py`](../../tests/docs/test_adr_integrity.py), [`tests/test_env_policy_invariants.py`](../../tests/test_env_policy_invariants.py), and [`tests/test_boundary_invariants.py`](../../tests/test_boundary_invariants.py)).
