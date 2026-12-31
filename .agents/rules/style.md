# Formatting & Style Rules

- **LaTeX Math Syntax**: Standard LaTeX math syntax (`$...$`, `$$...$$`) is fully supported and encouraged for equations in chat responses, markdown documentation, and Architecture Decision Records (ADRs).
- **Repository-Relative Links in Documentation & Code**:
  - In all committed repository documents (including Architecture Decision Records, READMEs, scripts, and docstrings), all file, code, and commit links MUST be repository-relative (e.g., `../../<path>` from `docs/decisions/`, or `<package>/<file>` in code).
  - NEVER write absolute host filesystem paths (root-anchored home directories or Windows drive-letter paths) or local file URI schemes into repository files or commits. Absolute machine paths expose local usernames, directory trees, and host structure.
  - Sanitize all paths strictly before writing or editing committed repository files.
- **Literal, Self-Documenting Naming (Zero Cutesy/Buzzword Jargon)**:
  - All directories, modules, classes, functions, variables, CLI flags, schemas, and architectural concepts MUST use plain, literal, self-documenting names that state directly what they hold or do (e.g., `staging/`, `snapshots/`, `events/`, `runs/`).
  - NEVER introduce cutesy metaphors, vendor marketing buzzwords (e.g., `bronze`/`silver`/`gold`), or opaque clever names. Code and layouts must stay immediately readable to a solo maintainer reviewing high-volume generated Python.
