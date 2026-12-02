"""Deterministic ADR governance, link-integrity, and path-hygiene tests (ADR-00001)."""

from __future__ import annotations

from pathlib import Path
import re
import subprocess
from typing import Dict, List, Set, Tuple


REPO_ROOT = Path(__file__).resolve().parents[2]
ADR_DIR = REPO_ROOT / "docs" / "decisions"
INDEX_PATH = ADR_DIR / "index.md"

FILENAME_RE = re.compile(r"^ADR-(\d{5})-[a-z0-9-]{40}\.md$")
LINK_RE = re.compile(r"\[([^\]]+)\]\(([^)]+)\)")
FORBIDDEN_ABS_RE = re.compile(
    "(?:"
    + "|".join(
        (
            "file:" + "///",
            "/" + "home/",
            "/" + "Users/",
            r"(?<![A-Za-z0-9_])[A-Za-z]:\\(?!(?:n|r|t)(?:[\"'`]|$))",
        )
    )
    + ")"
)
CODE_FENCE_RE = re.compile(r"```.*?```", re.DOTALL)
HEADER_STATUS_RE = re.compile(r"^-\s+\*\*Status\*\*:\s*([A-Z0-9_ -]+)$", re.MULTILINE)
HEADER_COMMITS_RE = re.compile(r"^-\s+\*\*Linked Commits\*\*:\s*(.+)$", re.MULTILINE)
INDEX_ROW_RE = re.compile(
    r"^\|\s*\[(ADR-\d{5})\]\(([^)]+)\)\s*\|[^|]+\|[^|]+\|\s*`([^`]+)`\s*\|[^|]+\|\s*(.+?)\s*\|$"
)
HASH_LINK_RE = re.compile(r"\[`([0-9a-f]{7,40})`\]\(([^)]+)\)")

SCANNED_EXTENSIONS: Set[str] = {
    ".md",
    ".py",
    ".toml",
    ".ini",
    ".yml",
    ".yaml",
    ".sh",
    ".txt",
    ".rs",
    ".cpp",
    ".hpp",
    ".h",
    ".cmake",
}
SCANNED_SPECIAL_NAMES: Set[str] = {
    "NOTICE",
    "LICENSE",
    ".gitignore",
    "pre-commit",
    "CMakeLists.txt",
}
SKIPPED_DIRS: Set[str] = {
    ".git",
    ".venv",
    "venv",
    "env",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    "build",
    "dist",
    "target",
    "node_modules",
    "data",
    "staging_drop",
    "market_lake",
    "models_cache",
    "graphify-out",
}

REQUIRED_GOVERNANCE_FILES: Tuple[str, ...] = (
    ".agents/rules/workflow.md",
    ".agents/rules/safety.md",
    ".agents/rules/style.md",
    ".agents/rules/env_policy.md",
    ".agents/rules/data_sources.md",
    ".agents/skills/adr-implementation/SKILL.md",
    "docs/decisions/index.md",
    "LICENSE",
    "NOTICE",
    "README.md",
    ".gitignore",
)


def _strip_code_blocks(text: str) -> str:
    return CODE_FENCE_RE.sub("", text)


def _adr_files() -> List[Path]:
    return sorted(ADR_DIR.glob("ADR-*.md"))


def _parse_index_rows() -> Dict[str, Tuple[str, str, str]]:
    rows: Dict[str, Tuple[str, str, str]] = {}
    for line in INDEX_PATH.read_text(encoding="utf-8").splitlines():
        match = INDEX_ROW_RE.match(line.strip())
        if match:
            adr_id, target, status, commits_col = match.groups()
            rows[adr_id] = (target.strip(), status.strip(), commits_col.strip())
    return rows


def _iter_repo_text_files() -> List[Path]:
    files: List[Path] = []
    for path in sorted(REPO_ROOT.rglob("*")):
        if not path.is_file():
            continue
        rel_parts = path.relative_to(REPO_ROOT).parts
        if any(part in SKIPPED_DIRS for part in rel_parts):
            continue
        if path.suffix in SCANNED_EXTENSIONS or path.name in SCANNED_SPECIAL_NAMES:
            files.append(path)
    return files


def test_governance_files_present() -> None:
    """Verify founding governance rules, ADR skill, license, and disclaimer exist."""
    for rel_path in REQUIRED_GOVERNANCE_FILES:
        full_path = REPO_ROOT / rel_path
        assert full_path.exists(), f"Missing required governance file: {rel_path}"
        assert full_path.read_text(encoding="utf-8").strip(), f"Governance file is empty: {rel_path}"


def test_adr_filenames_strict_53_chars() -> None:
    """Enforce exact 53-character ADR-XXXXX-<40-char-slug>.md naming convention."""
    files = _adr_files()
    assert files, "Expected at least one ADR document in docs/decisions/"
    for path in files:
        assert len(path.name) == 53, f"{path.name} has length {len(path.name)} (expected 53)"
        assert FILENAME_RE.match(path.name), f"{path.name} violates ADR-XXXXX-<40-char-slug>.md"


def test_no_absolute_paths_repo_wide() -> None:
    """Forbid absolute host filesystem paths or local file URI schemes repo-wide."""
    offenders: List[str] = []
    for path in _iter_repo_text_files():
        content = path.read_text(encoding="utf-8")
        match = FORBIDDEN_ABS_RE.search(content)
        if match:
            rel = path.relative_to(REPO_ROOT)
            offenders.append(f"{rel}: matched {match.group(0)!r}")
    assert offenders == [], "Forbidden absolute paths or URIs found:\n" + "\n".join(offenders)


def test_all_local_links_in_decisions_resolve() -> None:
    """Ensure every repo-relative Markdown link in docs/decisions/ resolves to an existing path."""
    docs = [INDEX_PATH, *_adr_files()]
    for path in docs:
        body = _strip_code_blocks(path.read_text(encoding="utf-8"))
        for _, raw_target in LINK_RE.findall(body):
            target = raw_target.split("#", 1)[0].strip()
            if not target or target.startswith(("http://", "https://", "mailto:")):
                continue
            assert not FORBIDDEN_ABS_RE.search(target), f"Absolute link target in {path.name}: {raw_target}"
            resolved = (path.parent / target).resolve()
            assert resolved.exists(), f"Broken link in {path.name}: {raw_target} -> {resolved}"


def test_index_registry_status_and_commit_links_parity() -> None:
    """Enforce bidirectional parity between ADR files, docs/decisions/index.md, and git history."""
    rows = _parse_index_rows()
    has_git = (REPO_ROOT / ".git").exists()
    seen_ids: Set[str] = set()

    for path in _adr_files():
        match = FILENAME_RE.match(path.name)
        assert match is not None
        adr_id = f"ADR-{match.group(1)}"
        seen_ids.add(adr_id)

        assert adr_id in rows, f"{adr_id} missing from docs/decisions/index.md"
        idx_target, idx_status, idx_commits = rows[adr_id]
        assert idx_target == path.name, f"index.md link mismatch for {adr_id}: {idx_target} != {path.name}"

        text = path.read_text(encoding="utf-8")
        status_match = HEADER_STATUS_RE.search(text)
        assert status_match, f"Missing '- **Status**:' header in {path.name}"
        header_status = status_match.group(1).strip()
        assert header_status == idx_status, (
            f"Status mismatch for {adr_id}: header='{header_status}' vs index.md='{idx_status}'"
        )

        commits_match = HEADER_COMMITS_RE.search(text)
        assert commits_match, f"Missing '- **Linked Commits**:' header in {path.name}"
        hdr_commits = commits_match.group(1).strip()

        if idx_status == "ACCEPTED":
            assert "pending" not in idx_commits.lower(), (
                f"ACCEPTED row {adr_id} in index.md still says Pending: {idx_commits}"
            )
            assert "pending" not in hdr_commits.lower(), (
                f"ACCEPTED ADR {adr_id} header still says Pending: {hdr_commits}"
            )

            idx_hash_links = HASH_LINK_RE.findall(idx_commits)
            hdr_hash_links = HASH_LINK_RE.findall(hdr_commits)
            assert idx_hash_links, f"ACCEPTED row {adr_id} in index.md lacks hyperlinked commit hashes"
            assert hdr_hash_links, f"ACCEPTED ADR {adr_id} header lacks hyperlinked commit hashes"

            if has_git:
                for commit_hash, _ in (*idx_hash_links, *hdr_hash_links):
                    proc = subprocess.run(
                        ["git", "rev-parse", "--verify", f"{commit_hash}^{{commit}}"],
                        cwd=REPO_ROOT,
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    assert proc.returncode == 0, (
                        f"Invalid commit hash '{commit_hash}' referenced for {adr_id}"
                    )

    orphan_rows = sorted(set(rows.keys()) - seen_ids)
    assert orphan_rows == [], f"Orphan ADR rows in docs/decisions/index.md without matching files: {orphan_rows}"
