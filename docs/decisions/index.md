# Architecture Decision Records (ADR) Registry

This directory maintains the immutable, chronological record of all high-consequence architectural decisions, data-contract invariants, and governance policies for the `collectors` public-ingress repository.

---

## Filename & Formatting Conventions

To preserve visual discipline, strict columnar alignment in directory listings, and predictable lexicographic sorting, every ADR filename MUST adhere to the following specification:

- **Format**: `ADR-[5_DIGIT_ID]-[40_CHARACTER_SLUG].md`
- **Total Filename Length**: Exactly **53 characters** (`4 + 5 + 1 + 40 + 3 = 53`).
- **Slug Padding Rule**: The descriptive slug must be exactly **40 characters** in length using lowercase alphanumeric characters (`a-z`, `0-9`) and hyphens (`-`). If the natural description is under 40 characters, pad it with trailing hyphens (`-`).

Example:
```text
ADR-00001-record-architecture-decisions-and-rules-.md  (53 chars)
ADR-00002-package-layout-env-policy-and-ci-gates--.md  (53 chars)
```

---

## Lifecycle Statuses

- **`PROPOSED`**: Under active review and verification; not yet accepted into the permanent baseline.
- **`ACCEPTED`**: Approved, implemented, commit-linked, and actively governing the repository.
- **`SUPERSEDED BY ADR-XXXXX`**: Formally replaced by a subsequent decision record.
- **`DEPRECATED`**: Obsolete; no longer enforced or maintained.
- **`REJECTED`**: Evaluated and formally declined as out of scope or superseded before implementation.

---

## Master Decision Index

| ID | Title | Date (YYYY-MM-DD HH:MM UTC) | Status | Subsystem | Linked Commits |
| :--- | :--- | :--- | :--- | :--- | :--- |
| [ADR-00001](ADR-00001-record-architecture-decisions-and-rules-.md) | Record Architecture Decisions, Agent Rules & Repo Foundations | 2026-12-02 00:04 UTC | `ACCEPTED` | `docs` / `.agents` / `tests` | [`881687b`](../../docs/decisions/index.md), [`881687b`](../../tests/docs/test_adr_integrity.py), [`881687b`](../../.agents/rules/workflow.md), [`881687b`](../../NOTICE), [`881687b`](../../README.md) |
| [ADR-00002](ADR-00002-package-layout-env-policy-and-ci-gates--.md) | Package Layout, Zero-Literal Config, Boundary Invariants & CI Gates | 2026-12-02 00:16 UTC | `ACCEPTED` | `packaging` / `config` / `tests` / `ci` | [`b7864e2`](../../pyproject.toml), [`b7864e2`](../../src/collectors/config.py), [`b7864e2`](../../tests/test_env_policy_invariants.py), [`b7864e2`](../../tests/test_boundary_invariants.py), [`b7864e2`](../../.githooks/pre-commit), [`b7864e2`](../../.github/workflows/ci.yml) |
| [ADR-00003](ADR-00003-diode-envelopes-manifests-kafka-contract.md) | Versioned Diode Staging Envelopes, SHA-256 Manifests & Kafka Ingress Contracts | 2026-12-02 04:37 UTC | `ACCEPTED` | `contracts` / `staging` / `kafka` | [`209c27b`](../../src/collectors/contracts/base.py), [`2abf49e`](../../src/collectors/contracts/sec.py), [`2abf49e`](../../src/collectors/contracts/news.py), [`2abf49e`](../../src/collectors/contracts/market.py), [`ed8076b`](../../src/collectors/contracts/staging.py), [`b7826cb`](../../src/collectors/contracts/kafka.py) |
| [ADR-00004](ADR-00004-sec-edgar-collector-registry-and-emitter.md) | SEC EDGAR Public Collector, Canonical Registry & Lossless Diode Emitter | 2026-12-02 06:19 UTC | `ACCEPTED` | `sec` / `contracts` / `tests` | [`60ba534`](../../src/collectors/sec/canon.py), [`50a49b6`](../../src/collectors/sec/slicer.py), [`b49c313`](../../src/collectors/sec/client.py), [`a58a43f`](../../src/collectors/sec/emitter.py) |
| [ADR-00005](ADR-00005-financial-news-collector-finnhub-archive.md) | Financial News Public Collector — Live Finnhub Streamer & Historical Archive Normalizers | 2026-12-02 20:39 UTC | `ACCEPTED` | `news` / `contracts` / `kafka` / `tests` | [`f627da2`](../../src/collectors/news/finnhub.py), [`f19e3f4`](../../src/collectors/news/archives.py), [`01c04f5`](../../src/collectors/news/emitter.py), [`4cc938e`](../../src/collectors/news/runner.py) |
| [ADR-00006](ADR-00006-market-collector-iex-tops-venues-and-ref.md) | Market Data Public Collector — Venue Calendars, IEX TOPS 1.6 & Reference OHLCV | 2026-12-09 06:20 UTC | `ACCEPTED` | `market` / `contracts` / `kafka` / `tests` | [`f62388c`](../../src/collectors/contracts/venues.py), [`cce9e11`](../../src/collectors/market/iex_tops.py), [`9623941`](../../src/collectors/market/emitter.py), [`6b5ecc2`](../../src/collectors/market/runner.py) |
| [ADR-00007](ADR-00007-equity-split-corporate-actions-collector.md) | Equity Split & Reverse-Split Corporate Actions Public Collector & Diode Contract | 2026-12-19 07:38 UTC | `ACCEPTED` | `market` / `contracts` / `kafka` / `tests` | [`c9f3221`](../../src/collectors/contracts/market.py), [`a3c6386`](../../src/collectors/market/splits.py), [`81ee6fe`](../../src/collectors/market/emitter.py), [`81ee6fe`](../../src/collectors/market/runner.py) |
| [ADR-00008](ADR-00008-venue-holidays-early-close-23-5-rollover.md) | US Equity Holiday Calendar, Early-Close Compression & 23/5 Trade-Date Rollover | 2026-12-20 07:45 UTC | `ACCEPTED` | `contracts` / `market` / `tests` | [`f5d96d5`](../../src/collectors/contracts/venues.py), [`f5d96d5`](../../src/collectors/contracts/venues.yaml), [`f5d96d5`](../../src/collectors/contracts/__init__.py), [`f5d96d5`](../../tests/contracts/test_venues.py), [`f5d96d5`](../../tests/market/test_yfinance_ref.py) |
| [ADR-00009](ADR-00009-sec-edgar-batch-staging-runner-and-cli--.md) | Resumable SEC EDGAR Batch Staging Runner, Checkpoint Ledger & CLI | 2026-12-20 22:00 UTC | `ACCEPTED` | `sec` / `contracts` / `tests` | [`bdba37e`](../../src/collectors/sec/runner.py), [`bdba37e`](../../src/collectors/sec/client.py), [`bdba37e`](../../src/collectors/sec/__init__.py), [`bdba37e`](../../tests/sec/test_runner.py) |
| [ADR-00010](ADR-00010-massive-sip-l1-market-lake-and-splits---.md) | Massive Consolidated SIP Level I Market Lake, Flat-File / REST Adapters & Splits | 2026-12-26 23:30 UTC | `ACCEPTED` | `contracts` / `market` / `tests` | [`32103e0`](../../src/collectors/contracts/market.py), [`a650869`](../../src/collectors/market/emitter.py), [`7f99c56`](../../src/collectors/market/massive.py), [`a6bb7ac`](../../src/collectors/market/massive.py), [`3592726`](../../src/collectors/market/runner.py), [`a21ec4c`](../../src/collectors/market/yfinance_ref.py) |
| [ADR-00011](ADR-00011-fnspid-news-and-gdelt-events-parquet----.md) | Filtered FNSPID News & GDELT 2.0 Events Hive Parquet Collectors | 2026-12-31 05:58 UTC | `ACCEPTED` | `contracts` / `news` / `gdelt` / `tests` | [`84488d9`](../../src/collectors/contracts/gdelt.py), [`635a2c2`](../../src/collectors/news/archives.py), [`063b225`](../../src/collectors/news/emitter.py), [`23abc95`](../../src/collectors/news/runner.py), [`95dafe3`](../../src/collectors/gdelt/events.py), [`ed59a14`](../../src/collectors/gdelt/emitter.py), [`912f98f`](../../src/collectors/gdelt/runner.py) |
