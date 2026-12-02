---
name: adr-implementation
description: Mandatory caller-fanout inspection, two-commit backfill discipline, and full-corpus verification workflow when implementing or modifying Architecture Decision Records (ADRs) and shared interfaces.
---

# ADR Implementation & Interface Fanout Discipline

Follow this procedural checklist on every ADR implementation or shared interface change to prevent silent omissions across documentation and runtime callers.

## 1. Pre-Edit Caller & Reference Fanout Sweep

Before modifying any shared function signature, envelope schema, parameter semantics, ADR filename, or module dependency:

1. Search every caller and test referencing the symbol across `src/collectors/`, `native/`, `tests/`, and `docs/decisions/`.
2. When adding required provenance, checksum, or configuration arguments, update **every** production call site and contract test in the same commit rather than relying on silent defaults.
3. When creating or renaming an ADR under `docs/decisions/`, verify the exact **53-character** filename (`ADR-XXXXX-<40-char-slug>.md`) and search existing ADRs so no peer ADR references an outdated slug.

## 2. Two-Step ADR Acceptance & Commit Backfill Sequence

`tests/docs/test_adr_integrity.py` strictly forbids `Pending` commit text on any `ACCEPTED` ADR and validates every linked git commit hash. Follow this exact two-commit sequence (only committing upon explicit user approval, and never running `git push`):

1. **Implementation Commit**:
   - Keep the new/updated ADR header `- **Status**: PROPOSED` and `docs/decisions/index.md` status `` `PROPOSED` `` with `Pending acceptance`.
   - Run all verification checks (Section 3) so all tests pass cleanly.
   - Commit implementation code, tests, and the `PROPOSED` ADR. Record the resulting 7-character commit hash (`git rev-parse --short=7 HEAD`).
2. **Backfill Commit**:
   - Update the ADR `- **Status**: ACCEPTED` and `- **Linked Commits**:` with clickable Markdown commit links (``[`<hash>`](../../<modified-file>)``).
   - Update the matching row in `docs/decisions/index.md` to `` `ACCEPTED` `` with hyperlinked commit links (``[`<hash>`](../../<modified-file>)``).
   - Re-run `pytest tests/docs/test_adr_integrity.py -v` to confirm registry parity and git hash resolution pass.
   - Commit the backfill update (never run `git push`).

## 3. Mandatory Unified Verification Gate

Before reporting completion of any phase or ADR:

1. Run `pytest tests/docs/test_adr_integrity.py -v` (and the full non-network test suite `pytest -m "not live_network" -v` once Phase 2 package/test configuration is installed).
2. Run `mypy` (full-corpus static check once `mypy.ini` and `src/` are introduced in `ADR-00002`).
3. Confirm zero absolute host filesystem paths or local file URI schemes appear in any tracked file.
4. Confirm zero `.env` / `.env.*` files or downstream branding leaks exist in tracked files.
