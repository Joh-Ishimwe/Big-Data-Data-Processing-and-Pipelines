"""Tests for the windowed aggregations."""
from __future__ import annotations

from datetime import datetime

from pyspark.sql import functions as F

from src._03_transformations.business_rules import counts_by_window


def _events(spark):
    rows = [
        (1, "view",     None,  datetime(2026, 8, 10, 10, 0, 5)),
        (2, "view",     None,  datetime(2026, 8, 10, 10, 0, 30)),
        (3, "purchase", 50.0,  datetime(2026, 8, 10, 10, 0, 45)),
        (4, "purchase", 25.0,  datetime(2026, 8, 10, 10, 1, 10)),
    ]
    return spark.createDataFrame(
        rows, ["user_id", "event_type", "revenue", "event_timestamp"])


def test_events_are_bucketed_by_minute(spark):
    result = counts_by_window(_events(spark), "1 minute", "2 minutes")
    windows = {(r["window_start"].minute, r["event_type"]): r["event_count"]
               for r in result.collect()}
    assert windows[(0, "view")] == 2
    assert windows[(0, "purchase")] == 1
    assert windows[(1, "purchase")] == 1


def test_revenue_is_summed_per_window(spark):
    result = counts_by_window(_events(spark), "1 minute", "2 minutes")
    row = [r for r in result.collect()
           if r["event_type"] == "purchase" and r["window_start"].minute == 0][0]
    assert row["total_revenue"] == 50.0


def test_null_revenue_does_not_break_the_sum(spark):
    """coalesce(revenue, 0) is what stops views turning the sum into null."""
    result = counts_by_window(_events(spark), "1 minute", "2 minutes")
    views = [r for r in result.collect() if r["event_type"] == "view"][0]
    assert views["total_revenue"] == 0.0


def test_window_boundaries_are_exclusive_at_the_end(spark):
    result = counts_by_window(_events(spark), "1 minute", "2 minutes").collect()
    for row in result:
        assert (row["window_end"] - row["window_start"]).total_seconds() == 60
