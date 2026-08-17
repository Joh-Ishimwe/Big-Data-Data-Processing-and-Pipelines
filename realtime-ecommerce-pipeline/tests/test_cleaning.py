"""Tests for casting, validation and enrichment."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from src._03_transformations.cleaning import (
    add_validation_flag, cast_columns, clean_events, enrich, split_valid_invalid,
)
from src._01_utils.constants import CSV_COLUMNS


def _recent_ts(seconds_ago: int = 30) -> str:
    """A timestamp a few seconds in the past.

    Hardcoding a date here is a trap: the 'timestamp_in_future' rule would
    reject it once the clock passed that date, and the test would start failing
    for reasons that have nothing to do with the code.
    """
    ts = datetime.now(timezone.utc) - timedelta(seconds=seconds_ago)
    return ts.strftime("%Y-%m-%d %H:%M:%S")


def _raw(spark, overrides=None):
    """Build a one-row raw DataFrame (all strings, like a real CSV read)."""
    base = {
        "event_id": "11111111-1111-1111-1111-111111111111",
        "user_id": "42", "session_id": "sess_1", "event_type": "purchase",
        "product_id": "P00001", "category": "books", "price": "10.00",
        "quantity": "3", "country": "RW", "device": "mobile",
        "event_timestamp": _recent_ts(),
    }
    base.update(overrides or {})
    return spark.createDataFrame([tuple(base[c] for c in CSV_COLUMNS)], CSV_COLUMNS)


@pytest.mark.parametrize("field,value,expected_reason", [
    ("price", "not_a_number", "invalid_price"),
    ("price", "-5.00", "price_out_of_range"),
    ("quantity", "999999", "quantity_out_of_range"),
    ("event_id", "", "missing_event_id"),
    ("product_id", "", "missing_product_id"),
    ("event_timestamp", "31/02/2026 99:99", "invalid_timestamp"),
    ("event_type", "teleport", "unknown_event_type"),
    ("user_id", "abc", "invalid_user_id"),
])
def test_each_corruption_is_caught(spark, field, value, expected_reason):
    df = add_validation_flag(cast_columns(_raw(spark, {field: value})))
    assert df.collect()[0]["reject_reason"] == expected_reason


def test_good_row_has_no_reject_reason(spark):
    df = add_validation_flag(cast_columns(_raw(spark)))
    assert df.collect()[0]["reject_reason"] is None


def test_types_are_converted(spark):
    row = cast_columns(_raw(spark)).collect()[0]
    assert isinstance(row["user_id"], int)
    assert isinstance(row["price"], float)
    assert row["event_timestamp"] is not None


def test_revenue_computed_for_purchase(spark):
    df = enrich(cast_columns(_raw(spark, {"event_type": "purchase",
                                          "price": "10.00", "quantity": "3"})))
    assert df.collect()[0]["revenue"] == 30.0


def test_revenue_is_null_for_view(spark):
    """A view with revenue 0 would silently drag down every revenue average."""
    df = enrich(cast_columns(_raw(spark, {"event_type": "view"})))
    assert df.collect()[0]["revenue"] is None


def test_event_type_is_normalised(spark):
    df = cast_columns(_raw(spark, {"event_type": "  PURCHASE  "}))
    assert df.collect()[0]["event_type"] == "purchase"


def test_split_separates_good_from_bad(spark):
    rows = [
        ("a1", "1", "s", "view", "P1", "books", "5.0", "1",
         "RW", "mobile", _recent_ts()),
        ("a2", "2", "s", "teleport", "P2", "books", "5.0", "1",
         "RW", "mobile", _recent_ts()),
    ]
    df = spark.createDataFrame(rows, CSV_COLUMNS)
    valid, invalid = split_valid_invalid(clean_events(df, batch_id=1))
    assert valid.count() == 1
    assert invalid.count() == 1
    assert invalid.collect()[0]["reject_reason"] == "unknown_event_type"


def test_batch_id_is_recorded(spark):
    df = clean_events(_raw(spark), batch_id=99)
    assert df.collect()[0]["batch_id"] == 99
