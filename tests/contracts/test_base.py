"""Unit tests for Stage 3a base diode primitives, UTC discipline, and SHA-256 helpers (ADR-00003)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import hashlib
from pathlib import Path
from typing import Any

from pydantic import ValidationError
import pytest

from collectors.contracts import (
    DiodeModel,
    FiniteFloat,
    NonEmptyStr,
    PositiveFiniteFloat,
    SHA256Hex,
    UtcDatetime,
    canonical_json_bytes,
    canonical_json_str,
    ensure_utc_datetime,
    sha256_bytes,
    sha256_canonical,
    sha256_file,
)


class _SampleEnvelope(DiodeModel):
    label: NonEmptyStr
    ts_utc: UtcDatetime
    trade_date: date
    price: PositiveFiniteFloat
    spread_bps: FiniteFloat
    digest: SHA256Hex


def _valid_kwargs() -> dict[str, Any]:
    return {
        "label": "  AAPL  ",
        "ts_utc": datetime(2026, 1, 15, 9, 30, 0, tzinfo=timezone(timedelta(hours=-5))),
        "trade_date": date(2026, 1, 15),
        "price": 185.25,
        "spread_bps": -0.5,
        "digest": "a" * 64,
    }


def test_diode_model_normalizes_utc_and_trims_strings() -> None:
    env = _SampleEnvelope(**_valid_kwargs())
    assert env.label == "AAPL"
    assert env.ts_utc == datetime(2026, 1, 15, 14, 30, 0, tzinfo=timezone.utc)
    assert env.ts_utc.tzinfo == timezone.utc
    assert env.spread_bps == -0.5


def test_diode_model_is_frozen_and_forbids_extra_fields() -> None:
    env = _SampleEnvelope(**_valid_kwargs())
    with pytest.raises(ValidationError):
        setattr(env, "label", "MSFT")

    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        _SampleEnvelope.model_validate({**_valid_kwargs(), "unexpected_field": "boom"})


def test_naive_datetime_and_naive_iso_string_rejected() -> None:
    with pytest.raises(ValueError, match="naive datetimes are forbidden"):
        ensure_utc_datetime(datetime(2026, 1, 15, 14, 30, 0))

    bad_dt = _valid_kwargs()
    bad_dt["ts_utc"] = datetime(2026, 1, 15, 14, 30, 0)
    with pytest.raises(ValidationError, match="naive datetimes are forbidden"):
        _SampleEnvelope(**bad_dt)

    bad_iso = _valid_kwargs()
    bad_iso["ts_utc"] = "2026-01-15T14:30:00"
    with pytest.raises(ValidationError, match="naive datetimes are forbidden"):
        _SampleEnvelope(**bad_iso)


def test_aware_iso_string_normalizes_to_utc() -> None:
    kwargs = _valid_kwargs()
    kwargs["ts_utc"] = "2026-01-15T16:30:00+02:00"
    env = _SampleEnvelope(**kwargs)
    assert env.ts_utc == datetime(2026, 1, 15, 14, 30, 0, tzinfo=timezone.utc)


def test_canonical_json_and_sha256_are_deterministic_across_tz_and_key_order() -> None:
    est_kwargs = _valid_kwargs()
    utc_kwargs = dict(est_kwargs)
    utc_kwargs["ts_utc"] = datetime(2026, 1, 15, 14, 30, 0, tzinfo=timezone.utc)

    env_est = _SampleEnvelope(**est_kwargs)
    env_utc = _SampleEnvelope(**utc_kwargs)

    expected_json = (
        '{"digest":"' + ("a" * 64) + '","label":"AAPL","price":185.25,'
        '"spread_bps":-0.5,"trade_date":"2026-01-15","ts_utc":"2026-01-15T14:30:00Z"}'
    )
    assert env_est.to_canonical_json() == expected_json
    assert env_utc.to_canonical_json() == expected_json
    assert env_est.to_canonical_bytes() == expected_json.encode("utf-8")
    assert env_est.canonical_sha256() == env_utc.canonical_sha256()

    assert sha256_canonical({"b": 1, "a": 2}) == sha256_canonical({"a": 2, "b": 1})


def test_non_finite_and_non_positive_floats_rejected() -> None:
    for bad_price in (0.0, -1.0, float("nan"), float("inf"), float("-inf")):
        kwargs = _valid_kwargs()
        kwargs["price"] = bad_price
        with pytest.raises(ValidationError):
            _SampleEnvelope(**kwargs)

    for bad_spread in (float("nan"), float("inf"), float("-inf")):
        kwargs = _valid_kwargs()
        kwargs["spread_bps"] = bad_spread
        with pytest.raises(ValidationError):
            _SampleEnvelope(**kwargs)

    with pytest.raises(ValueError):
        canonical_json_str({"x": float("nan")})


def test_sha256_hex_and_non_empty_str_validators() -> None:
    for bad_digest in ("", "A" * 64, "a" * 63, "a" * 65, "g" * 64):
        kwargs = _valid_kwargs()
        kwargs["digest"] = bad_digest
        with pytest.raises(ValidationError, match="64-character hexadecimal"):
            _SampleEnvelope(**kwargs)

    kwargs = _valid_kwargs()
    kwargs["label"] = "   \t  "
    with pytest.raises(ValidationError, match="non-empty"):
        _SampleEnvelope(**kwargs)


def test_canonical_json_handles_path_and_rejects_unknown_objects() -> None:
    serialized = canonical_json_bytes({"rel": Path("sec/2026/manifest.json")})
    assert serialized == b'{"rel":"sec/2026/manifest.json"}'

    with pytest.raises(TypeError, match="not canonically JSON serializable"):
        canonical_json_str({"bad": object()})


def test_sha256_bytes_and_streaming_file_digest(tmp_path: Path) -> None:
    payload = b"public-ingress-diode-payload-" * 50
    target = tmp_path / "artifact.bin"
    target.write_bytes(payload)

    expected = hashlib.sha256(payload).hexdigest()
    assert sha256_bytes(payload) == expected
    assert sha256_file(target, chunk_size=17) == expected

    with pytest.raises(ValueError, match="positive integer"):
        sha256_file(target, chunk_size=0)
