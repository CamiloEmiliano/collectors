# Environment Configuration & Zero-Literals Policy

## 1. Core Principle: No Environment-Defining Literals in Tracked Code
- Environment-defining values — including API keys, tokens, and secrets (`*_KEY`, `*_TOKEN`, `*_PASSWORD`, `*_SECRET`), service endpoints and broker addresses (`*_URL`, `*_API_BASE`, `*_HOST`, `*_SERVERS`), statutory user-agent identities (`SEC_EDGAR_USER_AGENT`), and runtime topic/directory configuration — MUST NOT be hardcoded as non-empty literal fallback defaults in tracked source files or in `.env.example`.
- All such values must live exclusively in local, untracked environment files (e.g., `.env` or `.env.ingest`) or process runtime environment variables.

## 2. Lazy Fail-Fast Resolution (`require_env`)
- Library code must resolve required environment variables **lazily at runtime** (when a client, producer, or collector entrypoint is initialized) rather than at module import time or via hardcoded fallback strings.
- If a required environment variable is missing or empty, fail fast with a clear error naming the missing key (e.g., `MissingEnvVarError`).

## 3. No Tracked `.env` or `.env.example`
- Do NOT commit `.env`, `.env.*`, `.env.example`, `.env.sample`, or `.env.template` to git. Runtime configuration is provisioned out-of-band.

## 4. Automated Enforcement
- `tests/test_env_policy_invariants.py` enforces zero literal fallback defaults across all tracked Python source files (for positional, keyword `default=`, and boolean `or` fallback forms) and verifies the absence of tracked `.env*` files on every `pytest` run, via `.githooks/pre-commit`, and in `.github/workflows/ci.yml`.
