# ADR-00001: Record Architecture Decisions, Agent Rules & Repo Foundations

- **ADR ID**: ADR-00001
- **Filename**: `ADR-00001-record-architecture-decisions-and-rules-.md`
- **Date**: 2026-12-02 00:04 UTC
- **Status**: ACCEPTED
- **Target Subsystem**: `docs` / `.agents` / `tests`
- **Linked Commits**: [`881687b`](../../docs/decisions/index.md), [`881687b`](../../tests/docs/test_adr_integrity.py), [`881687b`](../../.agents/rules/workflow.md), [`881687b`](../../NOTICE), [`881687b`](../../README.md)

---

## 1. Context & Problem Statement

`collectors` is a newly initialized, Apache-2.0 licensed, standalone public repository built to host stateless public financial data collectors across three ingestion domains:

1. **Regulatory Disclosures (SEC EDGAR)**: Structured filing and section retrieval via `edgartools` and a canonical form/section registry.
2. **Financial News**: Rate-limited live production streaming (Finnhub -> Kafka ingress) alongside reproducible historical corporate event archives (SEC Form 8-K and FNSPID parquet archives).
3. **Market Microstructure (IEX TOPS 1.6 HIST PCAP)**: Zero-raw-retention native streaming ingestion emitting a two-tier Zstd Parquet lake (`trades`, `quotes`, `status`) and compact unadjusted `1m`/`1d` bars with exchange halt counts and venue provenance.

Starting from an empty repository creates a classic bootstrap risk: if runtime Python or native code lands before architectural governance, boundary rules, license disclaimers, and automated verification tests exist, downstream assumptions, hardcoded credentials, absolute host paths, and undocumented design choices quickly leak into git history.

This founding ADR establishes the complete governance scaffold, ADR lifecycle harness, agent operational rules, third-party data disclaimer, and repository hygiene baseline **before** any runtime source package is created.

---

## 2. Decision Drivers & Architectural Boundaries

1. **Strict Public-Ingress Boundary**:
   - `collectors` serves strictly as an internet-facing public collection layer reusable across multiple independent downstream projects.
   - It MUST contain **zero** LLM prompts, model weights, ML inference frameworks, relational/graph database drivers, proprietary analytics, or private client/tenant state.
2. **Governance From Commit 1 (Resolving the Bootstrap Paradox)**:
   - Because Git does not track empty directories, `docs/decisions/`, `.agents/`, and `tests/docs/` must materialize together with `ADR-00001` so that no specification exists outside the ADR registry and no ADR exists without its integrity harness.
3. **Human-in-the-Loop Cognitive Alignment**:
   - Multi-phase engineering must execute strictly one phase at a time with explicit human review checkpoints before advancing ([`.agents/rules/workflow.md`](../../.agents/rules/workflow.md)).
4. **Zero-Secrets & Zero-Absolute-Path Hygiene**:
   - Never commit `.env` files, `.env.example` templates, hardcoded credential/endpoint fallbacks, or host-specific absolute filesystem paths ([`.agents/rules/env_policy.md`](../../.agents/rules/env_policy.md), [`.agents/rules/style.md`](../../.agents/rules/style.md)).
5. **Clear Software vs. Data Legal Boundary**:
   - Software authored in this repository is licensed under the Apache License, Version 2.0 ([`LICENSE`](../../LICENSE)), whereas third-party regulatory, news, and market datasets remain governed exclusively by their upstream providers' terms of service and fair-access rules ([`NOTICE`](../../NOTICE)).

---

## 3. Considered Alternatives & Rejection Rationale

- **Alternative A: Write code first and backfill ADRs later.** Rejected. Allows undocumented interfaces, ad-hoc environment defaults, and inconsistent directory layouts to ossify before invariants are enforced.
- **Alternative B: Bundle the Python package skeleton, runtime config module, boundary AST tests, and CI into `ADR-00001`.** Rejected. Mixes pure repository governance with runtime packaging and tooling choices; splitting pure governance (`ADR-00001`) from package/config/CI scaffolding (`ADR-00002`) keeps each human review checkpoint small and ensures `ADR-00002` is authored inside an already-accepted ADR harness.
- **Alternative C: Commit `.env.example` with placeholder credentials.** Rejected. Violates the zero-literal environment policy and risks exposing internal deployment topology or encouraging insecure defaults.

---

## 4. Decision Outcome

### 4.1 ADR Registry & 53-Character Specification

- Establish [`docs/decisions/index.md`](index.md) as the single authoritative registry of architectural decisions.
- Every ADR filename MUST match `^ADR-(\d{5})-[a-z0-9-]{40}\.md$` (exactly **53 characters**, trailing-hyphen padded when the natural slug is shorter than 40 characters).
- Every ADR follows a strict **two-commit acceptance sequence** ([`.agents/skills/adr-implementation/SKILL.md`](../../.agents/skills/adr-implementation/SKILL.md)):
  1. **Implementation Commit**: Lands deliverables, verification tests, and the ADR in `PROPOSED` status with `Pending acceptance`.
  2. **Backfill Commit**: Updates the ADR header and [`docs/decisions/index.md`](index.md) to `ACCEPTED` with hyperlinked 7-character repository-relative commit hashes (verified against `git rev-parse`), never running `git push`.

### 4.2 Repository Operational Rules & Skills (`.agents/`)

Install brand-neutral, repository-scoped governance files:

- [`.agents/rules/workflow.md`](../../.agents/rules/workflow.md): Strict single-phase human-gated execution and ADR-exclusivity protocol.
- [`.agents/rules/safety.md`](../../.agents/rules/safety.md): Absolute prohibition on `git push` and staging secrets or raw datasets.
- [`.agents/rules/style.md`](../../.agents/rules/style.md): LaTeX math conventions and zero absolute host filesystem paths across committed files.
- [`.agents/rules/env_policy.md`](../../.agents/rules/env_policy.md): Zero hardcoded environment-defining fallback literals, lazy fail-fast `require_env()`, and no tracked `.env.example`.
- [`.agents/rules/data_sources.md`](../../.agents/rules/data_sources.md): Public-ingress boundary, SEC EDGAR Fair Access compliance, Finnhub live-only scope, IEX TOPS HIST zero-raw-PCAP retention, and reproducible historical archives.
- [`.agents/skills/adr-implementation/SKILL.md`](../../.agents/skills/adr-implementation/SKILL.md): Pre-edit caller-fanout sweep, two-commit ADR backfill checklist, and unified verification gate.

### 4.3 Deterministic ADR & Hygiene Integrity Harness

Add [`tests/docs/test_adr_integrity.py`](../../tests/docs/test_adr_integrity.py) enforcing from Commit 1 with **zero legacy exemptions**:

1. Strict 53-character filename validation on all `ADR-*.md` files.
2. Repo-wide zero-absolute-path scan across tracked documentation, `.agents/`, tests, and future `src/` files.
3. Full resolution of every non-HTTP Markdown link in [`docs/decisions/index.md`](index.md) and all ADRs.
4. Bidirectional parity between `docs/decisions/ADR-*.md` files and [`docs/decisions/index.md`](index.md) rows (`Status`, `- **Linked Commits**:`, prohibition of `Pending` on `ACCEPTED` records, and `git rev-parse --verify` validation of every referenced commit hash).
5. Presence verification of required governance, license, and disclaimer files.

### 4.4 Legal Notices, Documentation & `.gitignore` Hygiene

- Preserve verbatim Apache-2.0 [`LICENSE`](../../LICENSE).
- Add [`NOTICE`](../../NOTICE) carrying the Apache-2.0 copyright notice (`Copyright 2026 CamiloEmiliano`) and an explicit **Third-Party Public Data Sources & Redistribution Disclaimer** covering SEC EDGAR, IEX HIST / TOPS 1.6, Finnhub, FNSPID, and Yahoo Finance.
- Add [`README.md`](../../README.md) documenting repository scope, explicit non-goals, ADR governance links, zero-literal env policy, and licensing boundaries.
- Clean [`.gitignore`](../../.gitignore) to exclude all `.env` / `.env.*` files, raw PCAPs (`*.pcap`, `*.pcap.gz`), Parquet/SQLite runtime artifacts, `staging_drop/`, `market_lake/`, `models_cache/`, Python caches, and compiled native build outputs (`target/`, `build/`).

### 4.5 Planned Subsequent Phases (Informational Roadmap)

Each subsequent phase will be proposed and reviewed as its own ADR after `ADR-00001` is accepted:

- `ADR-00002`: Python `src/` package layout (`pyproject.toml`, `mypy.ini`, `pytest.ini`), lazy fail-fast `config.py`, AST env-policy & Zone-boundary import invariants, tracked `.githooks/pre-commit`, and GitHub Actions CI.
- `ADR-00003`: Versioned staging & Kafka diode envelope contracts with SHA-256 manifest verification (`sec`, `news`, `market`).
- `ADR-00004`: SEC EDGAR collector & canonical form/section registry.
- `ADR-00005`: Financial news collector (Finnhub live streamer + historical 8-K/FNSPID archive readers).
- `ADR-00006`: Compiled native IEX TOPS 1.6 HIST PCAP streaming parser, two-tier Zstd Parquet lake, and SQLite watermark ledger (native toolchain choice decided explicitly in `ADR-00006`).

---

## 5. Verification Plan

1. Run `pytest tests/docs/test_adr_integrity.py -v` and confirm all 5 deterministic governance tests pass with `ADR-00001` in `PROPOSED` status.
2. Upon user approval of the two-commit acceptance cycle:
   - Commit 1: Stage and commit all Phase 1 files with `ADR-00001` as `PROPOSED`.
   - Commit 2: Backfill `ADR-00001` and [`docs/decisions/index.md`](index.md) to `ACCEPTED` with Commit 1's 7-character hash links and re-verify `pytest tests/docs/test_adr_integrity.py -v` passes with live git hash resolution.

---

## 6. Consequences & Risks

- **Small upfront ceremony**: Requiring an ADR and two-commit acceptance cycle adds a minor overhead to early repo setup, but permanently eliminates silent architectural drift, broken docs links, and undocumented configuration defaults.
- **Full-history checkout required in CI**: Because `test_adr_integrity.py` verifies linked commit hashes via `git rev-parse --verify`, the GitHub Actions workflow added in `ADR-00002` must configure `fetch-depth: 0` on checkout.
- **No runtime code in Phase 1**: Consumers cannot install or import a Python package yet until `ADR-00002` lands; this separation is intentional to keep governance review isolated from code and tooling decisions.
