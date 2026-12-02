# Formatting & Style Rules

- **LaTeX Math Syntax**: Standard LaTeX math syntax (`$...$`, `$$...$$`) is fully supported and encouraged for equations in chat responses, markdown documentation, and Architecture Decision Records (ADRs).
- **Repository-Relative Links in Documentation & Code**:
  - In all committed repository documents (including Architecture Decision Records, READMEs, scripts, and docstrings), all file, code, and commit links MUST be repository-relative (e.g., `../../<path>` from `docs/decisions/`, or `<package>/<file>` in code).
  - NEVER write absolute host filesystem paths (root-anchored home directories or Windows drive-letter paths) or local file URI schemes into repository files or commits. Absolute machine paths expose local usernames, directory trees, and host structure.
  - Sanitize all paths strictly before writing or editing committed repository files.
