"""Lazy, fail-fast environment configuration primitives (ADR-00002).

Enforces `.agents/rules/env_policy.md`:
- Zero environment reads or `.env` file loading at module import time.
- Zero hardcoded non-empty literal fallbacks for environment-defining keys.
- Explicit CLI-only opt-in helper (`load_local_env`) for local `.env.ingest` / `.env` loading.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Optional, Tuple


class MissingEnvVarError(RuntimeError):
    """Raised when a required runtime environment variable is unset or empty."""


def _validate_key(key: str) -> str:
    cleaned = key.strip()
    if not cleaned:
        raise ValueError("Environment variable key must be a non-empty string")
    return cleaned


def require_env(key: str) -> str:
    """Resolve a required environment variable lazily at runtime or fail fast.

    Raises:
        ValueError: If `key` is blank.
        MissingEnvVarError: If the variable is unset or contains only whitespace.
    """
    env_key = _validate_key(key)
    raw = os.environ.get(env_key)
    if raw is None or not raw.strip():
        raise MissingEnvVarError(
            f"Required environment variable '{env_key}' is not set or is empty. "
            "Configure it in your local untracked environment file or process environment."
        )
    return raw.strip()


def optional_env(key: str) -> Optional[str]:
    """Resolve an optional environment variable lazily without a literal fallback.

    Returns the stripped value when set and non-empty, otherwise `None`.
    """
    env_key = _validate_key(key)
    raw = os.environ.get(env_key)
    if raw is None:
        return None
    cleaned = raw.strip()
    return cleaned if cleaned else None


def require_env_list(key: str, *, separator: str = ",") -> Tuple[str, ...]:
    """Resolve a required delimited environment variable into a non-empty tuple of values."""
    if not separator:
        raise ValueError("separator must be a non-empty string")
    raw = require_env(key)
    items = tuple(part.strip() for part in raw.split(separator) if part.strip())
    if not items:
        raise MissingEnvVarError(
            f"Required environment variable '{key.strip()}' contains no non-empty values."
        )
    return items


def load_local_env(
    dotenv_path: Optional[Path | str] = None,
    *,
    override: bool = False,
) -> Optional[Path]:
    """Explicit opt-in loader for local untracked `.env.ingest` / `.env` files.

    Intended strictly for CLI entrypoints; library modules MUST NOT invoke this on import.

    Args:
        dotenv_path: Explicit path to a local dotenv file. If provided and missing,
            raises `FileNotFoundError`. If omitted, checks `.env.ingest` then `.env`
            in the current working directory.
        override: Whether loaded keys overwrite already-set process environment variables.

    Returns:
        The resolved `Path` that was loaded, or `None` when `dotenv_path` is omitted
        and neither `.env.ingest` nor `.env` exists in the current working directory.
    """
    target: Optional[Path] = None
    if dotenv_path is not None:
        candidate = Path(dotenv_path)
        if not candidate.is_file():
            raise FileNotFoundError(f"Dotenv file does not exist: {candidate}")
        target = candidate
    else:
        for default_name in (".env.ingest", ".env"):
            candidate = Path.cwd() / default_name
            if candidate.is_file():
                target = candidate
                break

    if target is None:
        return None

    try:
        from dotenv import load_dotenv
    except ImportError as exc:
        raise RuntimeError(
            "python-dotenv is required to load local environment files via load_local_env()"
        ) from exc

    load_dotenv(dotenv_path=target, override=override)
    return target.resolve()
