# ADR-00002: Package Layout, Zero-Literal Config, Boundary Invariants & CI Gates

- **ADR ID**: ADR-00002
- **Filename**: `ADR-00002-package-layout-env-policy-and-ci-gates--.md`
- **Date**: 2026-12-02 00:16 UTC
- **Status**: ACCEPTED
- **Target Subsystem**: `packaging` / `config` / `tests` / `ci`
- **Linked Commits**: [`b7864e2`](../../pyproject.toml), [`b7864e2`](../../src/collectors/config.py), [`b7864e2`](../../tests/test_env_policy_invariants.py), [`b7864e2`](../../tests/test_boundary_invariants.py), [`b7864e2`](../../.githooks/pre-commit), [`b7864e2`](../../.github/workflows/ci.yml)

---

## 1. Context & Problem Statement

With the founding ADR governance harness and repository rules accepted under [`ADR-00001`](ADR-00001-record-architecture-decisions-and-rules-.md), `collectors` now requires its Python packaging skeleton, runtime configuration primitive, mechanical boundary/secret invariants, and automated local + CI enforcement gates **before** any stream collector (`sec`, `news`, `market`) or diode envelope schema is implemented.

Without these mechanical gates in place first, subsequent stream ports risk introducing:

1. **Silent import-time side effects**: Loading `.env` files or reading credentials at module import time breaks deterministic offline unit testing and leaks ambient host state.
2. **Literal fallback leaks**: Hardcoded defaults in `os.getenv("KEY", "literal")`, keyword `default="literal"`, or `os.getenv("KEY") or "literal"` bypass [`.agents/rules/env_policy.md`](../../.agents/rules/env_policy.md).
3. **Architectural boundary erosion**: Accidental imports or dependencies on database drivers, LLM/ML inference stacks, or downstream analytics namespaces compromise the standalone public-ingress boundary ([`.agents/rules/data_sources.md`](../../.agents/rules/data_sources.md)).
4. **Untracked local hooks & shallow CI checkouts**: Hooks living only in `.git/hooks/` do not propagate across clones, and shallow CI clones (`fetch-depth: 1`) break `git rev-parse --verify` commit-hash validation in [`tests/docs/test_adr_integrity.py`](../../tests/docs/test_adr_integrity.py).

---

## 2. Decision Drivers

1. **Clean PEP 517 `src/` Package Layout**: Prevent current-working-directory import shadowing during tests and keep Python source cleanly separated from the future compiled `native/` parser directory.
2. **Minimal Core Dependencies + Stream-Scoped Extras**: Keep base installation lightweight (`pydantic`, `python-dotenv`) while scoping heavier ingestion libraries under explicit optional extras (`sec`, `news`, `market`, `kafka`, `dev`).
3. **Strict Static Typing & Deterministic Offline Tests**: Enforce `strict = true` in [`mypy.ini`](../../mypy.ini) across both `src/collectors` and `tests`, and deselect `live_network` tests by default in [`pytest.ini`](../../pytest.ini).
4. **Fail-Fast, Zero-Side-Effect Environment Resolution**: Provide a single lazy config module ([`src/collectors/config.py`](../../src/collectors/config.py)) that never reads `.env` on import and fails fast with `MissingEnvVarError` when required keys are missing.
5. **Versioned Pre-Commit & Full-History CI**: Track hooks in [`.githooks/pre-commit`](../../.githooks/pre-commit) and run the complete verification gate in [`.github/workflows/ci.yml`](../../.github/workflows/ci.yml) with `fetch-depth: 0`.

---

## 3. Considered Alternatives & Rejection Rationale

- **Alternative A: Flat top-level `collectors/` package layout.** Rejected. Flat layouts allow tests to accidentally import from the working directory rather than the installed package metadata and clutter the root alongside future `native/` build directories.
- **Alternative B: Call `dotenv.load_dotenv()` at package import time.** Rejected. Causes ambient `.env` files on developer machines to silently alter unit tests and violates deterministic offline test isolation.
- **Alternative C: Rely solely on `.git/hooks/pre-commit` without versioning or CI.** Rejected. `.git/hooks/` is untracked and skipped on fresh clones; pairing a versioned `.githooks/pre-commit` with GitHub Actions CI enforces invariants both locally and on every PR.

---

## 4. Decision Outcome

### 4.1 Package Metadata, Static Typing & Pytest Configuration

- **[`pyproject.toml`](../../pyproject.toml)**: Declares `collectors` (`0.1.0`, `requires-python = ">=3.11"`, Apache-2.0 `LICENSE`, `src/` discovery, PEP 561 [`src/collectors/py.typed`](../../src/collectors/py.typed)), minimal core dependencies (`pydantic>=2.6.0`, `python-dotenv>=1.0.1`), and stream-scoped optional extras (`sec`, `news`, `market`, `kafka`, `dev`).
- **[`mypy.ini`](../../mypy.ini)**: Targets Python 3.12 with `mypy_path = src`, `explicit_package_bases = true`, `strict = true`, and `files = src/collectors, tests`.
- **[`pytest.ini`](../../pytest.ini)**: Configures `pythonpath = src`, `testpaths = tests`, `addopts = -m "not live_network"`, and explicit markers (`unit`, `integration`, `live_network`).

### 4.2 Lazy Fail-Fast Config Module

- **[`src/collectors/config.py`](../../src/collectors/config.py)** (re-exported via [`src/collectors/__init__.py`](../../src/collectors/__init__.py)):
  - `MissingEnvVarError(RuntimeError)`
  - `require_env(key: str) -> str`: lazily fetches and trims `os.environ.get(key)`; raises `MissingEnvVarError` when unset or blank, with zero default parameter.
  - `optional_env(key: str) -> Optional[str]`: lazily returns trimmed value or `None`, with zero literal fallback.
  - `require_env_list(key: str, *, separator: str = ",") -> Tuple[str, ...]`: parses delimited runtime lists and fails fast if empty.
  - `load_local_env(dotenv_path=None, *, override=False) -> Optional[Path]`: explicit CLI-only helper preferring `.env.ingest` over `.env` when no explicit path is passed; raises `FileNotFoundError` when an explicit path does not exist.

### 4.3 Automated AST Invariants & Unit Suites

- **[`tests/test_config.py`](../../tests/test_config.py)**: Verifies `require_env`, `optional_env`, `require_env_list`, and `load_local_env` fail-fast, trimming, precedence, and override behavior.
- **[`tests/test_env_policy_invariants.py`](../../tests/test_env_policy_invariants.py)**: AST-scans tracked Python source roots to block positional, keyword `default=`, and boolean `or "..."` non-empty literal fallbacks on env lookups; asserts absence of `.env.example` / sibling templates and zero `.env*` entries in `git ls-files`; includes a self-test proving all three bypass forms are caught.
- **[`tests/test_boundary_invariants.py`](../../tests/test_boundary_invariants.py)**: Enforces a strict import and `pyproject.toml` dependency denylist blocking database/graph drivers, LLM/ML runtimes, and downstream analytics namespaces; enforces repo-wide brand neutrality; verifies importing `collectors` succeeds in a subprocess with an empty environment.

### 4.4 Versioned Pre-Commit Hook & CI Pipeline

- **[`.githooks/pre-commit`](../../.githooks/pre-commit)** (enabled locally via `git config core.hooksPath .githooks`):
  1. Rejects any staged `.env` or `.env.*` file in the git index.
  2. Executes `pytest tests/test_env_policy_invariants.py tests/test_boundary_invariants.py tests/docs/test_adr_integrity.py -q`.
  3. Executes `mypy`.
- **[`.github/workflows/ci.yml`](../../.github/workflows/ci.yml)**: Runs on `push` and `pull_request` to `main` across Python `3.11` and `3.12` with `permissions: contents: read`, `fetch-depth: 0` checkout, `pip install -e ".[dev]"`, `mypy`, and `pytest -v`.

---

## 5. Staged Implementation Breakdown & Verification Plan

### 5.1 Logical Stages (2a–2d)

To keep diffs small, reviewable, and easy to trace or revert, this ADR decomposes into four self-contained stages:

- **Stage 2a — Python Package Layout & Typing/Test Harness**:
  - Scope: [`pyproject.toml`](../../pyproject.toml), [`mypy.ini`](../../mypy.ini), [`pytest.ini`](../../pytest.ini), [`src/collectors/__init__.py`](../../src/collectors/__init__.py), [`src/collectors/py.typed`](../../src/collectors/py.typed).
  - Gate: `mypy` and `pytest tests/docs/test_adr_integrity.py -v`.
- **Stage 2b — Lazy Fail-Fast Config & Zero-Literal Env Policy**:
  - Scope: [`src/collectors/config.py`](../../src/collectors/config.py), [`tests/test_config.py`](../../tests/test_config.py), [`tests/test_env_policy_invariants.py`](../../tests/test_env_policy_invariants.py), [`.agents/rules/env_policy.md`](../../.agents/rules/env_policy.md).
  - Gate: `mypy` and `pytest tests/test_config.py tests/test_env_policy_invariants.py -v`.
- **Stage 2c — Public-Ingress Boundary Invariants**:
  - Scope: [`tests/test_boundary_invariants.py`](../../tests/test_boundary_invariants.py) (forbidden import & `pyproject.toml` dependency denylist, repo-wide brand neutrality, and zero-env subprocess import check).
  - Gate: `mypy` and `pytest tests/test_boundary_invariants.py -v`.
- **Stage 2d — Local Pre-Commit Hook & GitHub Actions CI**:
  - Scope: [`.githooks/pre-commit`](../../.githooks/pre-commit), [`.github/workflows/ci.yml`](../../.github/workflows/ci.yml), [`.agents/skills/adr-implementation/SKILL.md`](../../.agents/skills/adr-implementation/SKILL.md).
  - Gate: `.githooks/pre-commit` dry run plus full `mypy` and `pytest -v`.

*Execution Note*: Stages 2a–2d were committed together in initial scaffolding commit `b7864e2`. Starting with `ADR-00003`, ADRs remain conceptually unconstrained during planning (`PROPOSED`), undergo an interactive refinement pass to define self-contained stages, execute one bite-sized commit per stage while `PROPOSED`, and transition to `ACCEPTED` in a final backfill commit linking every stage's commit hash.

### 5.2 Verification Gate

1. Run `mypy` across `src/collectors` and `tests` with zero errors.
2. Run `pytest -v` and confirm all ADR integrity, env-policy invariant, boundary invariant, and config unit tests pass offline.
3. Verify `.githooks/pre-commit` is executable and exits `0` when invoked against a clean staged index.
4. Follow the staged ADR acceptance cycle ([`.agents/skills/adr-implementation/SKILL.md`](../../.agents/skills/adr-implementation/SKILL.md)): keep the ADR `PROPOSED` until all implementation stages pass verification, then backfill the ADR and [`docs/decisions/index.md`](index.md) to `ACCEPTED` with verified 7-character commit links.

---

## 6. Consequences & Risks

- **Strict typing on both `src/` and `tests/`**: Enforcing `strict = true` across `tests/` prevents untyped test helpers from drifting, at the minor cost of requiring explicit type annotations in test files.
- **Opt-in local hook activation**: Git does not auto-enable `.githooks/` on clone for security reasons; contributors activate it once via `git config core.hooksPath .githooks`, while GitHub Actions CI provides the unconditional server-side enforcement backstop.
- **No external network calls in default `pytest`**: Adding `addopts = -m "not live_network"` keeps local and CI test runs deterministic and offline; future live smoke tests must explicitly pass `-m live_network`.
