"""Public-ingress architectural boundary & decoupling invariants (ADR-00002).

Enforces that `collectors` remains strictly a stateless public-ingress layer:
1. Zero imports of database/graph drivers, LLM/ML inference stacks, or downstream analytics modules.
2. Zero forbidden packages declared in `pyproject.toml` dependencies or extras.
3. Zero downstream branding leaks across tracked repository files.
4. Zero import-time environment side effects when importing `collectors`.
"""

from __future__ import annotations

import ast
from pathlib import Path
import re
import subprocess
import sys
import tomllib
from typing import Dict, List, Set, Tuple


REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src" / "collectors"
PYPROJECT_PATH = REPO_ROOT / "pyproject.toml"

FORBIDDEN_IMPORT_ROOTS: Set[str] = {
    # Relational, document, cache, and graph database drivers
    "psycopg",
    "psycopg2",
    "asyncpg",
    "sqlalchemy",
    "pymongo",
    "redis",
    "neo4j",
    "gqlalchemy",
    "mgclient",
    # LLM, ML, and serving runtimes
    "ollama",
    "torch",
    "tensorflow",
    "jax",
    "transformers",
    "sentence_transformers",
    "huggingface_hub",
    "onnxruntime",
    "vllm",
    "openai",
    "anthropic",
    "litellm",
    "langchain",
    "llama_index",
    # Downstream analytics namespaces
    "yarn" + "ball",
    "graphrag" + "_finance",
    "contagion",
    "ontology",
    "knowledge_graph",
    "sft_pipeline",
    "retrieval",
    "synthesis",
    "explorer",
}

FORBIDDEN_BRAND_RE = re.compile(
    "(?:" + "|".join(("yarn" + "ball", "graphrag" + "_finance")) + ")",
    re.IGNORECASE,
)

SCANNED_EXTENSIONS: Set[str] = {
    ".md",
    ".py",
    ".toml",
    ".ini",
    ".yml",
    ".yaml",
    ".sh",
    ".txt",
}
SCANNED_SPECIAL_NAMES: Set[str] = {"NOTICE", "LICENSE", ".gitignore", "pre-commit"}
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
    "data",
    "staging_drop",
    "market_lake",
    "models_cache",
    "graphify-out",
}


def _find_forbidden_imports(source_text: str, rel_label: str) -> List[str]:
    tree = ast.parse(source_text, filename=rel_label)
    offenders: List[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root_pkg = alias.name.split(".", 1)[0]
                if root_pkg in FORBIDDEN_IMPORT_ROOTS:
                    offenders.append(f"{rel_label}:{node.lineno}: forbidden import '{alias.name}'")
        elif isinstance(node, ast.ImportFrom) and node.module:
            root_pkg = node.module.split(".", 1)[0]
            if root_pkg in FORBIDDEN_IMPORT_ROOTS:
                offenders.append(f"{rel_label}:{node.lineno}: forbidden import from '{node.module}'")
    return offenders


def _normalize_dep_name(requirement_spec: str) -> str:
    base = re.split(r"[<>=!~;\[\s]", requirement_spec.strip(), maxsplit=1)[0]
    return base.lower().replace("-", "_")


def test_no_forbidden_imports_in_collectors_package() -> None:
    """Enforce zero DB, LLM/ML, or downstream analytics imports under src/collectors/."""
    py_files = sorted(SRC_ROOT.rglob("*.py"))
    assert py_files, "Expected Python source files under src/collectors/"
    offenders: List[str] = []
    for py_path in py_files:
        rel = str(py_path.relative_to(REPO_ROOT))
        offenders.extend(_find_forbidden_imports(py_path.read_text(encoding="utf-8"), rel))
    assert offenders == [], "Boundary import violations found:\n" + "\n".join(offenders)


def test_no_forbidden_dependencies_in_pyproject() -> None:
    """Verify pyproject.toml declares zero DB, LLM/ML, or downstream packages."""
    data: Dict[str, object] = tomllib.loads(PYPROJECT_PATH.read_text(encoding="utf-8"))
    project = data.get("project")
    assert isinstance(project, dict), "Missing [project] table in pyproject.toml"

    all_specs: List[Tuple[str, str]] = []
    base_deps = project.get("dependencies", [])
    if isinstance(base_deps, list):
        for spec in base_deps:
            if isinstance(spec, str):
                all_specs.append(("dependencies", spec))

    optional_deps = project.get("optional-dependencies", {})
    if isinstance(optional_deps, dict):
        for extra_name, extra_specs in optional_deps.items():
            if isinstance(extra_specs, list):
                for spec in extra_specs:
                    if isinstance(spec, str):
                        all_specs.append((f"optional-dependencies.{extra_name}", spec))

    offenders: List[str] = []
    for section, spec in all_specs:
        normalized = _normalize_dep_name(spec)
        if normalized in FORBIDDEN_IMPORT_ROOTS:
            offenders.append(f"{section}: forbidden dependency '{spec}'")
    assert offenders == [], "Forbidden pyproject.toml dependencies:\n" + "\n".join(offenders)


def test_brand_neutrality_repo_wide() -> None:
    """Verify zero downstream project branding leaks into tracked collectors files."""
    offenders: List[str] = []
    for path in sorted(REPO_ROOT.rglob("*")):
        if not path.is_file():
            continue
        rel_parts = path.relative_to(REPO_ROOT).parts
        if any(part in SKIPPED_DIRS for part in rel_parts):
            continue
        if path.suffix not in SCANNED_EXTENSIONS and path.name not in SCANNED_SPECIAL_NAMES:
            continue
        text = path.read_text(encoding="utf-8")
        match = FORBIDDEN_BRAND_RE.search(text)
        if match:
            offenders.append(f"{path.relative_to(REPO_ROOT)}: matched {match.group(0)!r}")
    assert offenders == [], "Downstream branding leak detected:\n" + "\n".join(offenders)


def test_import_collectors_requires_zero_env_vars() -> None:
    """Importing collectors and collectors.config must succeed with an empty environment."""
    proc = subprocess.run(
        [sys.executable, "-c", "import collectors, collectors.config; print(collectors.__version__)"],
        cwd=REPO_ROOT,
        env={"PYTHONPATH": str(REPO_ROOT / "src")},
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Empty-env import failed: {proc.stderr}"
    assert proc.stdout.strip() == "0.1.0"


def test_forbidden_import_detector_self_test() -> None:
    """Self-test ensuring direct and from-imports of forbidden modules are detected."""
    sample = (
        "import psycopg\n"
        "from neo4j import GraphDatabase\n"
        "from sentence_transformers import CrossEncoder\n"
        "import json\n"
    )
    hits = _find_forbidden_imports(sample, "synthetic.py")
    assert len(hits) == 3, f"Expected 3 forbidden imports, got {hits}"
