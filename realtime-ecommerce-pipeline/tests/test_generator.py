"""Tests for the fake event generator."""
from __future__ import annotations

import csv

from src._02_ingestion.generator import EventGenerator
from src._01_utils.constants import CSV_COLUMNS, EVENT_TYPES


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


def test_no_temp_files_left_behind(cfg):
    """The atomic-write trick must not leave .tmp_ files in the watched folder."""
    generator = EventGenerator(cfg, seed=7)
    generator.write_batch(generator.make_batch(10))
    leftovers = list(generator.output_dir.glob(".tmp_*"))
    assert leftovers == []


def test_dirty_rate_produces_corrupt_rows(cfg):
    cfg["generator"]["dirty_rate"] = 1.0
    batch = EventGenerator(cfg, seed=3).make_batch(20)
    assert all("_corruption" in event for event in batch)


def test_clean_rate_produces_no_corrupt_rows(cfg):
    cfg["generator"]["dirty_rate"] = 0.0
    batch = EventGenerator(cfg, seed=3).make_batch(20)
    assert not any("_corruption" in event for event in batch)
