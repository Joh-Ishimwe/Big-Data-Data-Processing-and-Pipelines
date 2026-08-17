"""Tests for the data generator CLI wrapper."""
from __future__ import annotations

import sys

import scripts.data_generator as cli


class FakeLogger:
    def __init__(self):
        self.info_calls = []
        self.error_calls = []

    def info(self, message, extra=None):
        self.info_calls.append((message, extra))

    def error(self, message, extra=None, exc_info=None):
        self.error_calls.append((message, extra, exc_info))


class FakeGenerator:
    def __init__(self, cfg, seed=None):
        self.cfg = cfg
        self.seed = seed
        self.output_dir = "fake-output"
        self.events_per_file = cfg["generator"]["events_per_file"]
        self.interval_seconds = cfg["generator"]["interval_seconds"]
        self.dirty_rate = cfg["generator"]["dirty_rate"]
        self.received_num_files = None

    def run(self, num_files=None):
        self.received_num_files = num_files
        return 0


def test_main_preserves_explicit_zero_files(monkeypatch):
    fake_log = FakeLogger()

    monkeypatch.setattr(sys, "argv", ["data_generator.py", "--files", "0"])
    monkeypatch.setattr(cli, "load_config", lambda _env: {
        "logging": {"level": "INFO", "file": None, "json": False},
        "generator": {"events_per_file": 10, "interval_seconds": 1,
                       "dirty_rate": 0.0},
    })
    monkeypatch.setattr(cli, "setup_logging", lambda *args, **kwargs: None)
    monkeypatch.setattr(cli, "get_logger", lambda _name: fake_log)
    monkeypatch.setattr(cli, "EventGenerator", FakeGenerator)

    assert cli.main() == 0
    assert fake_log.info_calls[0][1]["context"]["files"] == 0