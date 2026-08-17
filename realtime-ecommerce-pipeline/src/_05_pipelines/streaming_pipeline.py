"""The streaming job: watch a folder, clean, write to PostgreSQL.

FLOW
    data/raw/incoming/*.csv
        -> readStream (schema declared up front)
        -> cast + validate + enrich
        -> split: valid rows / quarantined rows
        -> foreachBatch: idempotent INSERT into Postgres
        -> checkpoint records progress

WHY foreachBatch
----------------
Spark has no built-in JDBC *streaming* sink, and even if it did, it could not
express ON CONFLICT. foreachBatch hands you each micro-batch as an ordinary
static DataFrame and lets you write it however you like. It is the standard
escape hatch for "my destination is not one of Spark's sinks".

WHY THE CHECKPOINT MATTERS
--------------------------
The checkpoint directory records which files have already been processed. Kill
the job and restart it: it resumes where it stopped instead of reprocessing
everything. Delete the checkpoint and the stream reprocesses from scratch --
which is survivable here only because the database write is idempotent.
"""
from __future__ import annotations

import shutil
import time
from pathlib import Path
from typing import Any, Dict, Optional

from pyspark.sql import DataFrame, SparkSession, functions as F

from src._06_monitoring.logging import get_logger
from src._06_monitoring.metrics import RunMetrics, make_listener
from src._04_storage import postgres as pg
from src._03_transformations.business_rules import counts_by_window
from src._03_transformations.cleaning import clean_events, split_valid_invalid
from src._01_utils.config import resolve_path
from src._01_utils.helpers import build_spark, new_run_id
from src._01_utils.schemas import RAW_EVENT_SCHEMA

log = get_logger(__name__)


# --------------------------------------------------------------------- #
# Source
# --------------------------------------------------------------------- #
def read_event_stream(spark: SparkSession, cfg: Dict[str, Any]) -> DataFrame:
    """Watch the incoming folder for new CSV files.

    maxFilesPerTrigger is a safety valve. Without it, starting the job against
    a folder holding 10,000 backlogged files produces ONE gigantic micro-batch
    that will run out of memory. With it, the backlog is drained steadily.
    """
    stream_cfg = cfg["stream"]
    input_dir = resolve_path(cfg, "stream", "input_dir")
    Path(input_dir).mkdir(parents=True, exist_ok=True)

    return (
        spark.readStream
        .schema(RAW_EVENT_SCHEMA)            # mandatory for a streaming source
        .option("header", "true")
        .option("maxFilesPerTrigger", stream_cfg["max_files_per_trigger"])
        # A file whose name starts with . or _ is ignored: this is what makes
        # the generator's ".tmp_" write-then-rename trick safe.
        .option("pathGlobFilter", "*.csv")
        .csv(input_dir)
    )


# --------------------------------------------------------------------- #
# Sink
# --------------------------------------------------------------------- #
def make_event_batch_writer(cfg: Dict[str, Any], metrics: RunMetrics, run_id: str):
    """Build the foreachBatch function for the raw-event stream."""
    pg_cfg = cfg["postgres"]
    events_table = f"{pg_cfg['schema']}.{pg_cfg['events_table']}"
    conn_kwargs = pg.connection_kwargs(cfg)
    page_size = pg_cfg["batch_size"]
    retry_cfg = {k: pg_cfg[k] for k in ("max_retries", "backoff_base", "backoff_max")}
    quarantine_dir = resolve_path(cfg, "stream", "quarantine_dir")

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        started = time.time()
        # The batch is used three times (count, valid, invalid). Without cache
        # Spark would recompute the whole chain three times over.
        batch_df = batch_df.cache()
        try:
            rows_in = batch_df.count()
            if rows_in == 0:
                return

            cleaned = clean_events(batch_df, batch_id).cache()
            valid, invalid = split_valid_invalid(cleaned)
            rows_bad = invalid.count()
            rows_good = valid.count()

            if rows_bad:
                # Quarantine is written as files, not to Postgres: bad rows do
                # not fit the table's constraints, which is precisely why they
                # were rejected.
                (invalid.coalesce(1).write.mode("append")
                        .option("header", True)
                        .csv(f"{quarantine_dir}/batch_id={batch_id}"))
                log.warning("Rows quarantined",
                            extra={"context": {"batch_id": batch_id, "rows": rows_bad}})

            if rows_good:
                # One partition = one Postgres connection. Without coalescing,
                # partition count follows file count (up to max_files_per_trigger),
                # so a batch of a few hundred rows can open 5 connections for no
                # benefit. 2 keeps some parallelism without the extra connections.
                (valid.coalesce(2).foreachPartition(
                    lambda rows: pg.write_events_partition(
                        rows, conn_kwargs, events_table, page_size, retry_cfg)))

            duration_ms = int((time.time() - started) * 1000)
            metrics.incr("rows_written", rows_good)
            metrics.incr("rows_quarantined", rows_bad)
            log.info("Batch written to PostgreSQL",
                     extra={"context": {"batch_id": batch_id, "rows_in": rows_in,
                                        "rows_written": rows_good,
                                        "rows_quarantined": rows_bad,
                                        "duration_ms": duration_ms}})
            pg.record_batch_metrics(cfg, run_id, batch_id, rows_in, rows_good,
                                    rows_bad, duration_ms)
            cleaned.unpersist()
        except pg.PermanentDBError:
            # Schema is wrong or a constraint is violated. Retrying forever
            # would spin the job; stop and let a human look.
            log.error("Permanent database failure; stopping stream", exc_info=True,
                      extra={"context": {"batch_id": batch_id}})
            raise
        finally:
            batch_df.unpersist()

    return write_batch


def make_aggregate_batch_writer(cfg: Dict[str, Any]):
    """foreachBatch function for the windowed aggregate stream."""
    pg_cfg = cfg["postgres"]
    agg_table = f"{pg_cfg['schema']}.{pg_cfg['agg_table']}"
    conn_kwargs = pg.connection_kwargs(cfg)
    page_size = pg_cfg["batch_size"]
    retry_cfg = {k: pg_cfg[k] for k in ("max_retries", "backoff_base", "backoff_max")}

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        batch_df.foreachPartition(
            lambda rows: pg.write_aggregates_partition(
                rows, conn_kwargs, agg_table, page_size, retry_cfg))
        log.info("Aggregate batch upserted",
                 extra={"context": {"batch_id": batch_id}})

    return write_batch


# --------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------- #
def run(cfg: Dict[str, Any], duration_seconds: Optional[int] = None,
        with_aggregates: bool = True, console_only: bool = False) -> Dict[str, Any]:
    """Start the stream and block until stopped.

    duration_seconds: stop automatically after N seconds (used by tests and
    demos). None means run forever, which is the normal production mode.
    """
    metrics = RunMetrics(run_id=new_run_id())
    spark = build_spark(cfg, with_jdbc=not console_only)
    spark.streams.addListener(make_listener(metrics))

    checkpoint_dir = resolve_path(cfg, "stream", "checkpoint_dir")
    trigger_interval = cfg["stream"]["trigger_interval"]

    if not console_only and not pg.check_connection(cfg):
        raise RuntimeError(
            "PostgreSQL is unreachable. Fix the connection before starting the "
            "stream -- starting anyway would report false health."
        )

    queries = []
    try:
        raw_stream = read_event_stream(spark, cfg)

        if console_only:
            # Debug mode: print to the terminal, touch no database.
            cleaned = clean_events(raw_stream, -1)
            valid, _ = split_valid_invalid(cleaned)
            queries.append(
                valid.writeStream
                     .format("console")
                     .outputMode("append")
                     .option("truncate", False)
                     .option("numRows", 5)
                     .trigger(processingTime=trigger_interval)
                     .option("checkpointLocation", f"{checkpoint_dir}/console")
                     .start()
            )
        else:
            queries.append(
                raw_stream.writeStream
                .foreachBatch(make_event_batch_writer(cfg, metrics, metrics.run_id))
                .outputMode("append")
                .option("checkpointLocation", f"{checkpoint_dir}/events")
                .trigger(processingTime=trigger_interval)
                .queryName("events_to_postgres")
                .start()
            )

            if with_aggregates:
                # A second query over the same source. It needs its OWN
                # checkpoint directory -- sharing one would corrupt both.
                agg_source = clean_events(read_event_stream(spark, cfg), -1)
                agg_valid, _ = split_valid_invalid(agg_source)
                agg_stream = counts_by_window(
                    agg_valid,
                    cfg["stream"]["window_duration"],
                    cfg["stream"]["watermark_delay"],
                )
                queries.append(
                    agg_stream.writeStream
                    .foreachBatch(make_aggregate_batch_writer(cfg))
                    # 'update' emits only windows that changed since last time,
                    # which is exactly what an UPSERT wants.
                    .outputMode("update")
                    .option("checkpointLocation", f"{checkpoint_dir}/aggregates")
                    .trigger(processingTime=trigger_interval)
                    .queryName("aggregates_to_postgres")
                    .start()
                )

        log.info("Streaming started",
                 extra={"context": {"run_id": metrics.run_id,
                                    "queries": [q.name for q in queries],
                                    "duration_seconds": duration_seconds}})

        if duration_seconds:
            deadline = time.time() + duration_seconds
            while time.time() < deadline and all(q.isActive for q in queries):
                time.sleep(1)
            for query in queries:
                query.stop()
        else:
            for query in queries:
                query.awaitTermination()

        metrics.set("status", "stopped")
        return metrics.as_dict()

    except KeyboardInterrupt:
        log.info("Shutdown requested; stopping queries gracefully")
        metrics.set("status", "interrupted")
        for query in queries:
            query.stop()
        return metrics.as_dict()
    except Exception as exc:  # noqa: BLE001
        metrics.set("status", "failed")
        metrics.set("error", str(exc))
        log.error("Streaming pipeline failed", exc_info=True)
        raise
    finally:
        metrics.flush()
        spark.stop()


def reset_checkpoints(cfg: Dict[str, Any]) -> None:
    """Delete streaming state so the next run reprocesses everything.

    Only safe because the database write is idempotent. On a non-idempotent
    sink this would duplicate every row you have ever ingested.
    """
    checkpoint_dir = Path(resolve_path(cfg, "stream", "checkpoint_dir"))
    if checkpoint_dir.exists():
        shutil.rmtree(checkpoint_dir)
        log.warning("Checkpoints deleted; the stream will reprocess all files",
                    extra={"context": {"path": str(checkpoint_dir)}})
