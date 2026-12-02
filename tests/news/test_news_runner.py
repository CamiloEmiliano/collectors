"""Offline unit tests for stateless financial news polling runner & CLI (ADR-00005 Stage 5d)."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from threading import Event
from typing import Any, List, Mapping

import pytest

from collectors.config import MissingEnvVarError
from collectors.contracts.kafka import InMemoryPublisher
from collectors.contracts.staging import verify_staging_manifest
from collectors.news import (
    FinnhubAPIError,
    FinnhubNewsClient,
    poll_finnhub_once,
    resolve_finnhub_tickers,
    run_finnhub_polling_loop,
    stage_news_archive,
)
from collectors.news.runner import main


def test_resolve_finnhub_tickers_explicit_and_lazy_env(monkeypatch: pytest.MonkeyPatch) -> None:
    assert resolve_finnhub_tickers(["aapl, msft", "NVDA", "aapl"]) == ("AAPL", "MSFT", "NVDA")

    monkeypatch.delenv("FINNHUB_TICKERS", raising=False)
    with pytest.raises(MissingEnvVarError, match="FINNHUB_TICKERS"):
        resolve_finnhub_tickers()

    monkeypatch.setenv("FINNHUB_TICKERS", "tsm, asml , tsm")
    assert resolve_finnhub_tickers() == ("TSM", "ASML")

    with pytest.raises(ValueError, match="at least one"):
        resolve_finnhub_tickers(["   "])


def test_poll_finnhub_once_and_loop_dedupe_across_cycles_and_isolate_ticker_errors() -> None:
    cycle = 0

    def _fake_get(_url: str, params: Mapping[str, str], _timeout: float) -> Any:
        sym = params["symbol"]
        if sym == "FAIL":
            raise FinnhubAPIError("temporary 503", status_code=503)
        if sym == "AAPL":
            items = [
                {
                    "id": 100,
                    "headline": "Apple secures packaging supply",
                    "summary": "Multi-year deal signed.",
                    "url": "https://example.com/100",
                    "datetime": 1773151200,
                    "related": "AAPL",
                }
            ]
            if cycle >= 2:
                items.append(
                    {
                        "id": 101,
                        "headline": "Apple expands India assembly",
                        "summary": "New lines active in Q2.",
                        "url": "https://example.com/101",
                        "datetime": 1773154800,
                        "related": "AAPL",
                    }
                )
            return items
        return []

    sleeps: List[float] = []

    def _sleep(sec: float) -> None:
        nonlocal cycle
        sleeps.append(sec)
        cycle += 1

    cycle = 1
    client = FinnhubNewsClient(api_key="key", http_get=_fake_get, max_retries=0, sleeper=lambda _s: None)
    pub = InMemoryPublisher()

    history = run_finnhub_polling_loop(
        client,
        pub,
        ["AAPL", "FAIL"],
        interval_seconds=60.0,
        max_cycles=2,
        sleeper=_sleep,
    )

    assert len(history) == 2
    assert sleeps == [60.0]  # Sleeps between cycle 1 and 2, never after final cycle
    assert history[0].fetched_count == 1
    assert history[0].published_count == 1
    assert history[0].skipped_duplicates == 0
    assert history[0].failed_tickers == ("FAIL",)

    # Cycle 2 sees item 100 again (deduped!) and publishes only novel item 101
    assert history[1].fetched_count == 2
    assert history[1].published_count == 1
    assert history[1].skipped_duplicates == 1
    assert len(pub.messages) == 2

    # Stop event halts loop immediately before executing any cycles
    stop = Event()
    stop.set()
    assert run_finnhub_polling_loop(client, pub, ["AAPL"], stop_event=stop) == ()

    # continue_on_error=False propagates FinnhubAPIError immediately
    with pytest.raises(FinnhubAPIError, match="temporary 503"):
        poll_finnhub_once(client, pub, ["FAIL"], continue_on_error=False)


def test_stage_news_archive_and_cli_stage_archive_subcommand(tmp_path: Path) -> None:
    src_jsonl = tmp_path / "historical_fnspid.jsonl"
    src_jsonl.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "Date": "2023-08-01 12:00:00 UTC",
                        "Article_title": "Refinery turnaround scheduled",
                        "Article": "Planned 14-day outage at Texas facility.",
                        "Stock_symbol": "XOM",
                        "Publisher": "EnergyWire",
                    }
                ),
                json.dumps(
                    {
                        "Date": "2023-08-02 15:00:00 UTC",
                        "Article_title": "Semiconductor lead times tighten",
                        "Article": "Foundry utilization climbs to 95%.",
                        "Stock_symbol": "NVDA",
                        "Publisher": "TechWire",
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    staging_root = tmp_path / "diode" / "news"
    manifest_path, total = stage_news_archive(
        src_jsonl,
        staging_root,
        batch_id="cli-test-batch",
        max_records_per_shard=1,
        created_at_utc=datetime(2026, 3, 10, 18, 0, 0, tzinfo=timezone.utc),
    )
    assert total == 2
    manifest = verify_staging_manifest(manifest_path)
    assert manifest.stream == "news"
    assert len(manifest.artifacts) == 2

    # Verify CLI `stage-archive` subcommand end-to-end
    cli_staging = tmp_path / "cli_drop"
    rc = main(
        [
            "stage-archive",
            "--input",
            str(src_jsonl),
            "--staging-root",
            str(cli_staging),
            "--batch-id",
            "cli-run-01",
            "--shard-size",
            "10",
        ]
    )
    assert rc == 0
    cli_manifest = verify_staging_manifest(cli_staging / "manifest.json")
    assert cli_manifest.batch_id == "cli-run-01"
    assert cli_manifest.artifacts[0].record_count == 2
