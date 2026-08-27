"""Tests for scripts/data_generator.py -- the event generator and its CLI."""
from __future__ import annotations

import csv
import sys

import scripts.data_generator as gen
from scripts.data_generator import CSV_COLUMNS, EVENT_TYPES, EventGenerator

# --------------------------------------------------------------------------- #
# EventGenerator
# --------------------------------------------------------------------------- #
def test_event_has_every_required_column(cfg):
    event = EventGenerator(cfg, seed=1).make_event()
    assert set(CSV_COLUMNS).issubset(event.keys())


def test_event_type_is_valid(cfg):
    generator = EventGenerator(cfg, seed=1)
    assert all(generator.make_event()["event_type"] in EVENT_TYPES
               for _ in range(100))


def test_seed_makes_output_reproducible(cfg):
    a = EventGenerator(cfg, seed=42).make_batch(20)
    b = EventGenerator(cfg, seed=42).make_batch(20)
    assert [e["user_id"] for e in a] == [e["user_id"] for e in b]


def test_written_csv_has_header_and_rows(cfg):
    generator = EventGenerator(cfg, seed=7)
    path = generator.write_batch(generator.make_batch(30))
    with path.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 30
    assert list(rows[0].keys()) == CSV_COLUMNS


def test_no_leftover_files_in_staging(cfg):
    """write_batch() must fully move the file out of staging once done."""
    generator = EventGenerator(cfg, seed=7)
    generator.write_batch(generator.make_batch(10))
    assert list(generator.staging_dir.iterdir()) == []


def test_dirty_rate_produces_corrupt_rows(cfg):
    cfg["generator"]["dirty_rate"] = 1.0
    batch = EventGenerator(cfg, seed=3).make_batch(20)
    assert all("_corruption" in event for event in batch)


def test_clean_rate_produces_no_corrupt_rows(cfg):
    cfg["generator"]["dirty_rate"] = 0.0
    batch = EventGenerator(cfg, seed=3).make_batch(20)
    assert not any("_corruption" in event for event in batch)


# --------------------------------------------------------------------------- #
# CLI (main())
# --------------------------------------------------------------------------- #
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
        self.staging_dir = "fake-staging"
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
    monkeypatch.setattr(gen, "load_config", lambda _env: {
        "logging": {"level": "INFO", "file": None, "json": False},
        "generator": {"events_per_file": 10, "interval_seconds": 1,
                       "dirty_rate": 0.0},
    })
    monkeypatch.setattr(gen, "setup_logging", lambda *args, **kwargs: None)
    monkeypatch.setattr(gen, "log", fake_log)
    monkeypatch.setattr(gen, "EventGenerator", FakeGenerator)

    assert gen.main() == 0
    assert fake_log.info_calls[0][1]["context"]["files"] == 0
