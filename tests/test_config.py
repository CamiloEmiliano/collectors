"""Unit tests for lazy fail-fast environment configuration helpers (ADR-00002)."""

from __future__ import annotations

from pathlib import Path
import pytest

from collectors.config import (
    MissingEnvVarError,
    load_local_env,
    optional_env,
    require_env,
    require_env_list,
)


def test_require_env_returns_trimmed_value(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COLLECTORS_TEST_KEY", "  alpha-value  ")
    assert require_env("COLLECTORS_TEST_KEY") == "alpha-value"


def test_require_env_fails_fast_when_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("COLLECTORS_MISSING_KEY", raising=False)
    with pytest.raises(MissingEnvVarError, match="COLLECTORS_MISSING_KEY"):
        require_env("COLLECTORS_MISSING_KEY")


def test_require_env_fails_fast_when_whitespace_only(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COLLECTORS_BLANK_KEY", "   \t\n  ")
    with pytest.raises(MissingEnvVarError, match="COLLECTORS_BLANK_KEY"):
        require_env("COLLECTORS_BLANK_KEY")


def test_require_env_rejects_empty_key_name() -> None:
    with pytest.raises(ValueError, match="non-empty"):
        require_env("   ")


def test_optional_env_behavior(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("COLLECTORS_OPT_KEY", raising=False)
    assert optional_env("COLLECTORS_OPT_KEY") is None

    monkeypatch.setenv("COLLECTORS_OPT_KEY", "   ")
    assert optional_env("COLLECTORS_OPT_KEY") is None

    monkeypatch.setenv("COLLECTORS_OPT_KEY", "  beta  ")
    assert optional_env("COLLECTORS_OPT_KEY") == "beta"


def test_optional_env_rejects_empty_key_name() -> None:
    with pytest.raises(ValueError, match="non-empty"):
        optional_env("")


def test_require_env_list_parses_and_trims(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COLLECTORS_TICKERS", " AAPL , MSFT ,, NVDA ")
    assert require_env_list("COLLECTORS_TICKERS") == ("AAPL", "MSFT", "NVDA")


def test_require_env_list_fails_when_only_delimiters(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COLLECTORS_EMPTY_LIST", " , , ")
    with pytest.raises(MissingEnvVarError, match="COLLECTORS_EMPTY_LIST"):
        require_env_list("COLLECTORS_EMPTY_LIST")


def test_require_env_list_rejects_empty_separator() -> None:
    with pytest.raises(ValueError, match="separator"):
        require_env_list("COLLECTORS_TICKERS", separator="")


def test_load_local_env_explicit_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dotenv_file = tmp_path / "custom.env"
    dotenv_file.write_text("COLLECTORS_LOADED_A=hello\nCOLLECTORS_EXISTING=from_file\n", encoding="utf-8")
    monkeypatch.delenv("COLLECTORS_LOADED_A", raising=False)
    monkeypatch.setenv("COLLECTORS_EXISTING", "from_process")

    loaded = load_local_env(dotenv_file, override=False)
    assert loaded == dotenv_file.resolve()
    assert require_env("COLLECTORS_LOADED_A") == "hello"
    assert require_env("COLLECTORS_EXISTING") == "from_process"

    loaded_override = load_local_env(dotenv_file, override=True)
    assert loaded_override == dotenv_file.resolve()
    assert require_env("COLLECTORS_EXISTING") == "from_file"


def test_load_local_env_explicit_missing_raises(tmp_path: Path) -> None:
    missing = tmp_path / "does_not_exist.env"
    with pytest.raises(FileNotFoundError):
        load_local_env(missing)


def test_load_local_env_prefers_env_ingest_over_env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / ".env").write_text("COLLECTORS_SOURCE=dot_env\n", encoding="utf-8")
    (tmp_path / ".env.ingest").write_text("COLLECTORS_SOURCE=dot_env_ingest\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("COLLECTORS_SOURCE", raising=False)

    loaded = load_local_env()
    assert loaded == (tmp_path / ".env.ingest").resolve()
    assert require_env("COLLECTORS_SOURCE") == "dot_env_ingest"


def test_load_local_env_returns_none_when_absent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    assert load_local_env() is None
