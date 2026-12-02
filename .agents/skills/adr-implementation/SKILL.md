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

## 2. Staged ADR Lifecycle & Acceptance Backfill Sequence

`tests/docs/test_adr_integrity.py` strictly forbids `Pending` commit text on any `ACCEPTED` ADR, verifies every linked git commit hash, and requires all Markdown links in `docs/decisions/` to resolve. Follow this 4-step sequence (committing locally only upon explicit user approval, and never running `git push`):

1. **Cohesive `PROPOSED` ADR**:
   - Author the full architectural record with `- **Status**: PROPOSED`, `Pending acceptance`, and matching `PROPOSED` row in `docs/decisions/index.md` without artificially restricting conceptual scope.
   - Reference not-yet-created files in inline code (not Markdown links) so link checks stay green before implementation stages land.
2. **Interactive Refinement → Self-Contained Stages**:
   - Refine the `PROPOSED` ADR with the user to decompose implementation into small, self-contained stages with explicit file scopes and verification gates.
3. **Stage-by-Stage Bite-Sized Commits**:
   - Implement strictly one stage at a time, run the full verification gate (Section 3), and pause for review.
   - Commit each approved stage as its own small local commit while the ADR remains `PROPOSED`, recording each stage's 7-character commit hash (`git rev-parse --short=7 HEAD`).
4. **Acceptance Backfill Commit**:
   - Once all stages are complete and verified, update the ADR `- **Status**: ACCEPTED` and `- **Linked Commits**:` with clickable Markdown commit links (``[`<hash>`](../../<modified-file>)``) covering every stage commit.
   - Update the matching row in `docs/decisions/index.md` to `` `ACCEPTED` `` with the same hyperlinked commit hashes.
   - Re-run `pytest tests/docs/test_adr_integrity.py -v` to confirm registry parity and git hash resolution pass, then commit the backfill update (never run `git push`).

## 3. Mandatory Unified Verification Gate

Before reporting completion of any phase or ADR:

1. Run `mypy` (full-corpus strict static check defined in `mypy.ini`).
2. Run `pytest -v` (runs ADR integrity, env-policy invariants, boundary invariants, and all offline unit/integration tests; `live_network` is deselected by default in `pytest.ini`).
3. Confirm zero absolute host filesystem paths or local file URI schemes appear in any tracked file.
4. Confirm zero `.env` / `.env.*` files or downstream branding leaks exist in tracked files.
