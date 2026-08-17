"""End-to-end streaming test with no database.

Uses Spark's 'memory' sink: results land in an in-memory table you can query
with SQL. This proves the stream really detects files, processes them and
produces the expected rows -- the part of the project most likely to be
'working' only in theory.
"""
from __future__ import annotations

import time
from pathlib import Path

from src._02_ingestion.generator import EventGenerator
from src._03_transformations.cleaning import clean_events, split_valid_invalid
from src._01_utils.schemas import RAW_EVENT_SCHEMA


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
    """A .tmp_ file must be invisible to the stream -- this is why writes are atomic."""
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
