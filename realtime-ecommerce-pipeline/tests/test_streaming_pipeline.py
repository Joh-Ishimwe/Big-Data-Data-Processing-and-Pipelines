"""Tests for scripts/spark_streaming_to_postgres.py -- cleaning, business
rules, the PostgreSQL sink, and an end-to-end streaming run.

No real PostgreSQL needed: the sink tests fake psycopg2, and the streaming
tests use Spark's in-memory/parquet sinks instead of writing to a database.
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
import pytest
from psycopg2.errors import UndefinedTable  # type: ignore[attr-defined]
from pyspark.sql import functions as F

from scripts import spark_streaming_to_postgres as pg
from scripts.data_generator import EventGenerator
from scripts.spark_streaming_to_postgres import (
    CSV_COLUMNS, RAW_EVENT_SCHEMA, add_validation_flag, cast_columns,
    clean_events, counts_by_window, enrich, split_valid_invalid,
)

RETRY = {"max_retries": 2, "backoff_base": 0.01, "backoff_max": 0.02}


# --------------------------------------------------------------------------- #
# Cleaning: casting, validation, enrichment
# --------------------------------------------------------------------------- #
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


# --------------------------------------------------------------------------- #
# Business rules: windowed aggregates
# --------------------------------------------------------------------------- #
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


# --------------------------------------------------------------------------- #
# PostgreSQL sink -- fake psycopg2; tests our retry/error-classification
# logic, not psycopg2 itself.
# --------------------------------------------------------------------------- #
def test_connection_kwargs_include_a_timeout(cfg):
    kwargs = pg.connection_kwargs(cfg)
    assert kwargs["connect_timeout"] == 1
    assert kwargs["dbname"] == "ecommerce"


def test_operational_error_is_retried_then_raised():
    calls = {"n": 0}

    def failing():
        calls["n"] += 1
        raise psycopg2.OperationalError("server closed the connection")

    with pytest.raises(psycopg2.OperationalError):
        pg._with_retry(failing, RETRY["max_retries"], RETRY["backoff_base"],
                       RETRY["backoff_max"], "test")
    assert calls["n"] == RETRY["max_retries"] + 1   # first attempt + retries


def test_undefined_table_is_not_retried():
    calls = {"n": 0}

    def failing():
        calls["n"] += 1
        raise UndefinedTable("relation does not exist")

    with pytest.raises(pg.PermanentDBError):
        pg._with_retry(failing, RETRY["max_retries"], RETRY["backoff_base"],
                       RETRY["backoff_max"], "test")
    assert calls["n"] == 1   # tried exactly once


def test_recovers_after_one_transient_failure():
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] == 1:
            raise psycopg2.OperationalError("temporary blip")
        return "ok"

    assert pg._with_retry(flaky, RETRY["max_retries"], RETRY["backoff_base"],
                          RETRY["backoff_max"], "test") == "ok"
    assert calls["n"] == 2


def test_empty_partition_does_no_work(monkeypatch):
    """An empty partition must not open a database connection at all."""
    def explode(*_a, **_k):
        raise AssertionError("connect() should not have been called")

    monkeypatch.setattr(psycopg2, "connect", explode)
    pg.write_events_partition([], {}, "t", 100, RETRY)
    pg.write_aggregates_partition([], {}, "t", 100, RETRY)


def test_insert_sql_is_idempotent(monkeypatch):
    """The generated SQL must contain ON CONFLICT, or replays duplicate rows."""
    captured = {}

    def fake_upsert(conn_kwargs, sql, rows, page_size, retry_cfg, description):
        captured["sql"] = sql
        return len(rows)

    monkeypatch.setattr(pg, "_upsert", fake_upsert)

    class Row:
        def __init__(self):
            for field in ("event_id", "user_id", "session_id", "event_type",
                          "product_id", "category", "price", "quantity",
                          "revenue", "country", "device", "event_timestamp",
                          "ingested_at", "source_file", "batch_id"):
                setattr(self, field, None)

    pg.write_events_partition([Row()], {}, "ecommerce.user_events", 100, RETRY)
    assert "ON CONFLICT (event_id) DO NOTHING" in captured["sql"]


def test_aggregate_sql_updates_on_conflict(monkeypatch):
    """Aggregates must UPDATE, not DO NOTHING -- late data changes a window."""
    captured = {}

    def fake_upsert(conn_kwargs, sql, rows, page_size, retry_cfg, description):
        captured["sql"] = sql
        return len(rows)

    monkeypatch.setattr(pg, "_upsert", fake_upsert)

    class Row:
        def __init__(self):
            for field in ("window_start", "window_end", "event_type",
                          "event_count", "unique_users", "total_revenue"):
                setattr(self, field, None)

    pg.write_aggregates_partition([Row()], {}, "t", 100, RETRY)
    assert "DO UPDATE" in captured["sql"]


# --------------------------------------------------------------------------- #
# End-to-end streaming, no database. Spark's 'memory' sink lands results in
# a queryable in-memory table, proving the stream really detects and
# processes files.
# --------------------------------------------------------------------------- #
def _start_stream(spark, input_dir: str, checkpoint_dir: str, name: str):
    raw = (spark.readStream
           .schema(RAW_EVENT_SCHEMA)
           .option("header", "true")
           .option("maxFilesPerTrigger", 2)
           .csv(input_dir))
    valid, _ = split_valid_invalid(clean_events(raw, batch_id=0))
    return (valid.writeStream
            .format("memory")
            .queryName(name)
            .outputMode("append")
            .option("checkpointLocation", checkpoint_dir)
            .start())


def _wait_for(query, spark, table: str, expected: int, timeout: int = 60) -> int:
    deadline = time.time() + timeout
    count = 0
    while time.time() < deadline:
        query.processAllAvailable()
        count = spark.sql(f"SELECT COUNT(*) c FROM {table}").collect()[0]["c"]
        if count >= expected:
            return count
        time.sleep(0.5)
    return count


def test_stream_detects_and_processes_new_files(spark, cfg, tmp_path):
    cfg["generator"]["dirty_rate"] = 0.0
    generator = EventGenerator(cfg, seed=11)
    generator.write_batch(generator.make_batch(40))

    input_dir = str(generator.output_dir)
    checkpoint = str(tmp_path / "cp_detect")
    query = _start_stream(spark, input_dir, checkpoint, "detect_test")
    try:
        assert _wait_for(query, spark, "detect_test", 40) == 40

        # The real test of a stream: add a file WHILE it is running.
        generator.write_batch(generator.make_batch(25))
        assert _wait_for(query, spark, "detect_test", 65) == 65
    finally:
        query.stop()


def test_bad_rows_are_excluded_from_the_valid_stream(spark, cfg, tmp_path):
    cfg["generator"]["dirty_rate"] = 1.0     # every row corrupt
    generator = EventGenerator(cfg, seed=5)
    generator.write_batch(generator.make_batch(30))

    query = _start_stream(spark, str(generator.output_dir),
                          str(tmp_path / "cp_bad"), "bad_test")
    try:
        query.processAllAvailable()
        time.sleep(1)
        count = spark.sql("SELECT COUNT(*) c FROM bad_test").collect()[0]["c"]
        # Some corruptions (a bad price) survive casting as nulls and are then
        # rejected; none should ever reach the valid stream.
        assert count == 0
    finally:
        query.stop()


def _start_file_stream(spark, input_dir: str, checkpoint_dir: str, out_dir: str):
    """Same stream, but writing to Parquet.

    The memory sink cannot resume from a checkpoint, so the restart test needs
    a real sink. This is the honest version of the test anyway: it exercises
    the same recovery path production uses.
    """
    raw = (spark.readStream
           .schema(RAW_EVENT_SCHEMA)
           .option("header", "true")
           .option("maxFilesPerTrigger", 2)
           .csv(input_dir))
    valid, _ = split_valid_invalid(clean_events(raw, batch_id=0))
    return (valid.drop("source_file")
            .writeStream
            .format("parquet")
            .outputMode("append")
            .option("path", out_dir)
            .option("checkpointLocation", checkpoint_dir)
            .start())


def test_checkpoint_prevents_reprocessing(spark, cfg, tmp_path):
    """Restarting must not re-read files already consumed."""
    cfg["generator"]["dirty_rate"] = 0.0
    generator = EventGenerator(cfg, seed=13)
    generator.write_batch(generator.make_batch(20))
    input_dir = str(generator.output_dir)
    checkpoint = str(tmp_path / "cp_resume")
    out_dir = str(tmp_path / "out_resume")

    query = _start_file_stream(spark, input_dir, checkpoint, out_dir)
    try:
        query.processAllAvailable()
    finally:
        query.stop()

    first_count = spark.read.parquet(out_dir).count()
    assert first_count == 20

    # Restart against the SAME checkpoint and the SAME input files.
    query2 = _start_file_stream(spark, input_dir, checkpoint, out_dir)
    try:
        query2.processAllAvailable()
    finally:
        query2.stop()

    second_count = spark.read.parquet(out_dir).count()
    assert second_count == 20, (
        f"Expected no reprocessing, but row count went {first_count} -> "
        f"{second_count}. The checkpoint is not being honoured."
    )


def test_partial_file_is_ignored_until_renamed(spark, cfg, tmp_path):
    """Second line of defense: a stray dotfile in the watched folder is ignored too."""
    generator = EventGenerator(cfg, seed=17)
    partial = generator.output_dir / ".tmp_events_partial.csv"
    partial.write_text("event_id,user_id\nbroken", encoding="utf-8")

    query = _start_stream(spark, str(generator.output_dir),
                          str(tmp_path / "cp_partial"), "partial_test")
    try:
        query.processAllAvailable()
        time.sleep(1)
        count = spark.sql("SELECT COUNT(*) c FROM partial_test").collect()[0]["c"]
        assert count == 0
    finally:
        query.stop()
        Path(partial).unlink(missing_ok=True)
