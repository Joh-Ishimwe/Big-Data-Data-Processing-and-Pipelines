"""Tests for the command-line entry point."""
from __future__ import annotations

import sys

from scripts import run_pipeline as cli


def test_main_forwards_daily_mode_and_skip_ingest(monkeypatch):
    calls = {"daily": 0, "incremental": 0}

    monkeypatch.setattr(sys, "argv", ["run_pipeline.py", "--mode", "daily", "--skip-ingest"])
    monkeypatch.setattr(cli, "load_config", lambda _env: {"logging": {"level": "INFO", "file": None, "json": False}})
    monkeypatch.setattr(cli, "setup_logging", lambda **_kwargs: None)
    monkeypatch.setattr(cli.daily_pipeline, "run",
                        lambda cfg, skip_ingest=False: calls.__setitem__("daily", skip_ingest) or {"status": "ok"})
    monkeypatch.setattr(cli.incremental_pipeline, "run",
                        lambda cfg: calls.__setitem__("incremental", 1) or {"status": "ok"})

    assert cli.main() == 0
    assert calls == {"daily": True, "incremental": 0}


def test_main_forwards_incremental_mode(monkeypatch):
    calls = {"daily": 0, "incremental": 0}

    monkeypatch.setattr(sys, "argv", ["run_pipeline.py", "--mode", "incremental"])
    monkeypatch.setattr(cli, "load_config", lambda _env: {"logging": {"level": "INFO", "file": None, "json": False}})
    monkeypatch.setattr(cli, "setup_logging", lambda **_kwargs: None)
    monkeypatch.setattr(cli.daily_pipeline, "run",
                        lambda cfg, skip_ingest=False: calls.__setitem__("daily", 1) or {"status": "ok"})
    monkeypatch.setattr(cli.incremental_pipeline, "run",
                        lambda cfg: calls.__setitem__("incremental", 1) or {"status": "ok"})

    assert cli.main() == 0
    assert calls == {"daily": 0, "incremental": 1}