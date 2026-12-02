"""Automated enforcement of `.agents/rules/env_policy.md` (ADR-00002).

Verifies that:
1. No tracked Python source file passes a non-empty string literal fallback to
   `os.getenv(...)` / `os.environ.get(...)` (positional OR keyword `default=`),
   nor bypasses via `os.getenv(...) or "literal"` / `optional_env(...) or "literal"`.
2. No `.env.example` / `.env.sample` / `.env.template` / `.env.ingest.example` file exists.
3. No `.env` or `.env.*` file is tracked in the git index.
"""

from __future__ import annotations

import ast
from pathlib import Path
import re
import subprocess
from typing import List, Tuple


REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_ROOTS: Tuple[str, ...] = ("src", "tools", "scripts")
FORBIDDEN_ENV_TEMPLATES: Tuple[str, ...] = (
    ".env.example",
    ".env.sample",
    ".env.template",
    ".env.ingest.example",
)
TRACKED_ENV_FILE_RE = re.compile(r"(?:^|/)\.env(?:\.|$)")


def _is_env_lookup_call(node: ast.AST) -> bool:
    """Match `os.getenv(...)`, `os.environ.get(...)`, direct `getenv(...)`, and `optional_env(...)`."""
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    if isinstance(func, ast.Name) and func.id in {"getenv", "optional_env"}:
        return True
    if not isinstance(func, ast.Attribute):
        return False
    if func.attr == "getenv" and isinstance(func.value, ast.Name) and func.value.id == "os":
        return True
    if (
        func.attr == "get"
        and isinstance(func.value, ast.Attribute)
        and func.value.attr == "environ"
        and isinstance(func.value.value, ast.Name)
        and func.value.value.id == "os"
    ):
        return True
    return False


def _is_non_empty_str_constant(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and bool(node.value.strip())
    )


def _find_env_literal_violations(source_text: str, rel_label: str) -> List[str]:
    """Scan Python source text for hardcoded non-empty literal fallbacks on env lookups."""
    tree = ast.parse(source_text, filename=rel_label)
    violations: List[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _is_env_lookup_call(node):
            key_label = "<dynamic>"
            if node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
                key_label = node.args[0].value

            if len(node.args) >= 2 and _is_non_empty_str_constant(node.args[1]):
                val = node.args[1].value  # type: ignore[attr-defined]
                violations.append(
                    f"{rel_label}:{node.lineno}: {key_label} has positional literal fallback {val!r}"
                )

            for kw in node.keywords:
                if kw.arg == "default" and _is_non_empty_str_constant(kw.value):
                    val = kw.value.value  # type: ignore[attr-defined]
                    violations.append(
                        f"{rel_label}:{node.lineno}: {key_label} has keyword default literal fallback {val!r}"
                    )

        elif isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or):
            has_env_lookup = any(_is_env_lookup_call(v) for v in node.values)
            if has_env_lookup:
                for value_node in node.values:
                    if _is_non_empty_str_constant(value_node):
                        val = value_node.value  # type: ignore[attr-defined]
                        violations.append(
                            f"{rel_label}:{node.lineno}: env lookup uses 'or' literal fallback {val!r}"
                        )

    return violations


def test_no_hardcoded_env_defaults_in_python_source() -> None:
    """Block all non-empty literal fallback defaults across all tracked Python source roots."""
    violations: List[str] = []
    for root_name in SOURCE_ROOTS:
        root_dir = REPO_ROOT / root_name
        if not root_dir.exists():
            continue
        for py_path in sorted(root_dir.rglob("*.py")):
            rel = str(py_path.relative_to(REPO_ROOT))
            violations.extend(_find_env_literal_violations(py_path.read_text(encoding="utf-8"), rel))
    assert violations == [], "Env policy violations found:\n" + "\n".join(violations)


def test_no_env_template_files_present() -> None:
    """Ensure `.env.example` and sibling template files are absent under env_policy.md."""
    found: List[str] = []
    for template_name in FORBIDDEN_ENV_TEMPLATES:
        candidate = REPO_ROOT / template_name
        if candidate.exists():
            found.append(template_name)
    assert found == [], f"Forbidden environment template files present: {found}"


def test_no_dotenv_files_tracked_in_git_index() -> None:
    """Ensure zero `.env` or `.env.*` files are tracked by git."""
    if not (REPO_ROOT / ".git").exists():
        return
    proc = subprocess.run(
        ["git", "ls-files"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    tracked_env = [
        line for line in proc.stdout.splitlines() if TRACKED_ENV_FILE_RE.search(line.strip())
    ]
    assert tracked_env == [], f"Forbidden .env files tracked in git index: {tracked_env}"


def test_env_policy_ast_detector_catches_all_bypass_forms() -> None:
    """Self-test ensuring positional, keyword, and boolean-or literal fallbacks are detected."""
    sample = (
        'import os\n'
        'from os import getenv\n'
        'from collectors.config import optional_env\n'
        'a = os.getenv("FINNHUB_API_KEY", "secret-literal")\n'
        'b = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", default="localhost:9092")\n'
        'c = getenv("SEC_EDGAR_USER_AGENT") or "default-agent"\n'
        'd = optional_env("IEX_HIST_URL") or "https://example.invalid"\n'
        'ok1 = os.getenv("ALLOWED_EMPTY", "")\n'
        'ok2 = os.environ.get("ALLOWED_NONE", None)\n'
    )
    hits = _find_env_literal_violations(sample, "synthetic.py")
    assert len(hits) == 4, f"Expected 4 detected violations, got {hits}"
