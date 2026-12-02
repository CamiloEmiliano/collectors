# Human-in-the-Loop Pacing & Phase-Gated Execution Rules

## 1. Core Principle: Human Cognitive Alignment
- The primary constraint of this collaboration is the user's cognitive bandwidth, mental model alignment, and directive control.
- Workflow pacing must preserve the user's ability to thoroughly inspect, understand, question, and steer every structural change before the codebase advances.
- The agent must never outpace the user's review cadence.

## 2. Strict Single-Phase Execution
- When executing a multi-phase or multi-stage plan, the agent MUST execute **strictly one phase at a time**.
- The agent is strictly prohibited from touching, modifying, or generating code for Phase N+1 until Phase N has been completely reviewed, discussed, and explicitly approved by the user.
- Never batch multiple phases into a single turn or monolithic implementation sweep, regardless of how straightforward subsequent steps appear.

## 3. Phase Completion Checkpoint & Pause Protocol
- Upon completing the concrete deliverables for Phase N, the agent must:
  1. Execute and report the specific unit tests or verification commands for Phase N.
  2. Provide a concise summary of the code diffs, architectural trade-offs, and design decisions made in Phase N.
  3. **Stop completely and yield control back to the user.** Do not begin Phase N+1 in the same response or proactively start next steps without explicit confirmation (e.g., "proceed to Phase N+1").

## 4. Interactive Co-Design on Ambiguity
- If an unforeseen edge case, design trade-off, or parameter ambiguity arises within a phase, the agent must present the dilemma to the user for discussion rather than making unilateral assumptions.

## 5. Architectural Governance: ADR-Exclusivity & Staged Execution Protocol
- **ADR-First Thinking (Unconstrained Conceptual Scope)**: All architectural proposals, staging envelope contracts, protocol parsers, verification plans, and data pipeline specifications must be authored exclusively as Architecture Decision Records (ADRs) under `docs/decisions/` adhering strictly to the 53-character naming convention (`ADR-[5_DIGIT_ID]-[40_CHARACTER_SLUG].md`) and registry schema in `docs/decisions/index.md`. Do **not** artificially shrink or fragment an ADR's conceptual scope during planning; group cohesive concepts together so design ideas flow naturally.
- **Refinement Into Self-Contained Stages**: After a cohesive `PROPOSED` ADR is drafted, conduct an interactive refinement discussion with the user to decompose the ADR into small, self-contained, independently verifiable implementation stages recorded inside the ADR.
- **Bite-Sized Staged Commits**: Execute strictly one stage at a time — verify (`mypy` + `pytest`), pause for user review, and land a small, focused local commit (~2–5 files) while keeping the ADR in `PROPOSED` status. Once all stages pass verification, transition the ADR and `docs/decisions/index.md` to `ACCEPTED` in a final backfill commit linking every stage's 7-character commit hash.
- **No Unmanaged Design Notes**: Do not commit ad-hoc architecture plans or design scratchpads outside `docs/decisions/` (e.g., `notes/`, `PLAN_OF_ACTION.md`).
- **Single Source of Architectural Truth**: If an architecture or design decision is not recorded in an `ACCEPTED` ADR in `docs/decisions/`, it does not exist as official project specification.
- **Zero Absolute Paths Invariant**: All file, commit, fixture, and module references in ADR documents and repository files must strictly use repository-relative paths (`../../<path>`) or peer ADR links (`ADR-XXXXX-...md`). While an ADR is `PROPOSED`, refer to not-yet-created files in inline code rather than Markdown links so `tests/docs/test_adr_integrity.py` stays green across intermediate stages.
