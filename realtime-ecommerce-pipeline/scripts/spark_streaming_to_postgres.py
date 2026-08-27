#!/usr/bin/env python
"""spark_streaming_to_postgres.py.

Watches data/raw/incoming/ with Spark Structured Streaming, cleans and
validates every new CSV row, and writes the result into PostgreSQL
continuously.

FLOW
    data/raw/incoming/*.csv
        -> readStream (schema declared up front)
        -> cast + validate + enrich
        -> split: valid rows / quarantined rows
        -> foreachBatch: idempotent INSERT into Postgres
        -> checkpoint records progress

Self-contained on purpose, like scripts/data_generator.py: config, logging,
Spark setup, cleaning, aggregates, the Postgres sink, metrics, and
orchestration all live here, top to bottom in data-flow order. Costs a
handful of constants and ~40 lines of config/logging duplicated with
data_generator.py.

WHY foreachBatch: Spark has no streaming JDBC sink, and couldn't express
ON CONFLICT even if it did. foreachBatch hands each micro-batch over as an
ordinary DataFrame to write however you like.

WHY THE CHECKPOINT MATTERS: it records which files are already processed,
so a restart resumes instead of reprocessing. Deleting it forces a full
reprocess -- safe here only because the database write is idempotent.

THE CENTRAL PROBLEM: foreachBatch is only **at-least-once** -- a crash after
writing but before checkpointing replays that batch. The fix:
`event_id UUID PRIMARY KEY` + `INSERT ... ON CONFLICT DO NOTHING`, so a
replay is a no-op. See docs/project_overview.md for the full explanation.

Usage:
    python scripts/spark_streaming_to_postgres.py                    # run until Ctrl+C
    python scripts/spark_streaming_to_postgres.py --duration 60      # stop after 60s
    python scripts/spark_streaming_to_postgres.py --console          # print, no database
    python scripts/spark_streaming_to_postgres.py --no-aggregates    # raw events only
    python scripts/spark_streaming_to_postgres.py --reset-checkpoints

Exit code 0 = clean stop, 1 = failure. Schedulers and supervisors read this.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import random
import shutil
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

import psycopg2
import yaml
from dotenv import load_dotenv
from psycopg2 import OperationalError, extras
from psycopg2.errors import (  # type: ignore[attr-defined]
    CheckViolation, InvalidTextRepresentation, NotNullViolation, UndefinedTable,
)
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

# --------------------------------------------------------------------------- #
# Constants (CSV_COLUMNS/EVENT_TYPES/REVENUE_EVENT_TYPES kept in sync by hand
# with scripts/data_generator.py -- see that file's module docstring)
# --------------------------------------------------------------------------- #
CSV_COLUMNS = [
    "event_id", "user_id", "session_id", "event_type", "product_id",
    "category", "price", "quantity", "country", "device", "event_timestamp",
]
EVENT_TYPES = ["view", "add_to_cart", "purchase", "remove_from_cart", "search"]
REVENUE_EVENT_TYPES = ["purchase"]

# Validation bounds. Anything outside these is quarantined, not silently kept.
MIN_PRICE, MAX_PRICE = 0.01, 100_000.0
MIN_QUANTITY, MAX_QUANTITY = 1, 100

TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"

# Streaming file sources need an explicit schema. Read as StringType and
# cast by hand below, so a bad value is caught, not silently nulled.
RAW_EVENT_SCHEMA = StructType(
    [StructField(name, StringType(), True) for name in CSV_COLUMNS]
)

# Column list of the cleaned table, in the order it is written to Postgres.
CLEAN_EVENT_COLUMNS = [
    "event_id", "user_id", "session_id", "event_type", "product_id",
    "category", "price", "quantity", "revenue", "country", "device",
    "event_timestamp", "ingested_at", "source_file", "batch_id",
]

# Quarantine's metadata layer: Hadoop catalog, no metastore, rooted at
# stream.quarantine_dir (see build_spark()).
ICEBERG_CATALOG = "iceberg"
ICEBERG_NAMESPACE = "quarantine"
ICEBERG_TABLE = "events"


# --------------------------------------------------------------------------- #
# Config + logging (duplicated in data_generator.py on purpose, see docstring)
# --------------------------------------------------------------------------- #
PROJECT_ROOT = Path(__file__).resolve().parents[1]


class ConfigError(RuntimeError):
    """Config is missing or unusable. Fail loudly, fail early."""


def load_config(env: str | None = None) -> Dict[str, Any]:
    load_dotenv(PROJECT_ROOT / ".env")
    env = env or os.getenv("APP_ENV", "dev")
    path = PROJECT_ROOT / "config" / f"{env}.yaml"
    if not path.exists():
        raise ConfigError(f"No config file for env '{env}' at {path}")

    with path.open("r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh) or {}

    cfg["project_root"] = str(PROJECT_ROOT)
    cfg["postgres"].update({
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "database": os.getenv("POSTGRES_DB", "ecommerce"),
        "user": os.getenv("POSTGRES_USER", "pipeline_user"),
        "password": os.getenv("POSTGRES_PASSWORD"),
    })
    if not cfg["postgres"]["password"]:
        raise ConfigError(
            "POSTGRES_PASSWORD is not set. Copy .env.example to .env and fill it in."
        )
    return cfg


def resolve_path(cfg: Dict[str, Any], section: str, key: str) -> str:
    """Absolute path for a configured directory (URIs like s3a:// pass through)."""
    raw = cfg[section][key]
    if "://" in raw:
        return raw
    return str(Path(cfg["project_root"]) / raw)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if hasattr(record, "context"):
            payload["context"] = record.context
        if record.exc_info:
            payload["error"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def setup_logging(level: str = "INFO", log_file: str | None = None,
                  as_json: bool = True) -> None:
    root = logging.getLogger()
    root.setLevel(level.upper())
    root.handlers.clear()

    formatter: logging.Formatter = (
        JsonFormatter() if as_json
        else logging.Formatter("%(asctime)s %(levelname)-8s %(name)s | %(message)s")
    )
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    root.addHandler(console)

    if log_file:
        Path(log_file).parent.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(log_file, encoding="utf-8")
        handler.setFormatter(formatter)
        root.addHandler(handler)

    for noisy in ("py4j", "urllib3", "matplotlib"):
        logging.getLogger(noisy).setLevel("WARNING")


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


log = get_logger(__name__)


# --------------------------------------------------------------------------- #
# Spark session
# --------------------------------------------------------------------------- #
def build_spark(cfg: Dict[str, Any], with_jdbc: bool = True) -> SparkSession:
    """Create the SparkSession.

    Downloads the Postgres JDBC driver and Iceberg (quarantine's metadata
    layer) on first launch. with_jdbc gates both -- console mode writes
    nowhere, so neither is needed. Iceberg catalog: Hadoop type, no
    metastore, rooted at quarantine_dir.
    """
    builder = (
        SparkSession.builder
        .appName(cfg["spark"]["app_name"])
        .master(cfg["spark"]["master"])
        .config("spark.sql.shuffle.partitions", cfg["spark"]["shuffle_partitions"])
        .config("spark.sql.session.timeZone", "UTC")
        # Without this, a killed streaming job can leave the checkpoint
        # unable to restart.
        .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
    )
    if with_jdbc:
        catalog = f"spark.sql.catalog.{ICEBERG_CATALOG}"
        builder = (
            builder
            .config("spark.jars.packages",
                    f"{cfg['spark']['jdbc_package']},{cfg['spark']['iceberg_package']}")
            .config("spark.sql.extensions",
                    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config(catalog, "org.apache.iceberg.spark.SparkCatalog")
            .config(f"{catalog}.type", "hadoop")
            .config(f"{catalog}.warehouse", resolve_path(cfg, "stream", "quarantine_dir"))
        )

    session = builder.getOrCreate()
    session.sparkContext.setLogLevel(cfg["spark"].get("log_level", "WARN"))
    return session


def new_run_id() -> str:
    return f"{datetime.utcnow():%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"


# --------------------------------------------------------------------------- #
# Cleaning: cast, validate, enrich. A bad row is routed, not deleted or
# fatal -- deleting loses the evidence, crashing loses the other 199 good
# rows in the file.
# --------------------------------------------------------------------------- #
def cast_columns(df: DataFrame) -> DataFrame:
    """String -> real types. cast() returns null on bad data, never throws,
    so validation below catches it instead of aborting the micro-batch."""
    return (
        df
        .withColumn("user_id", F.col("user_id").cast("int"))
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("event_timestamp",
                    F.to_timestamp(F.col("event_timestamp"), TIMESTAMP_FORMAT))
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .withColumn("category", F.lower(F.trim(F.col("category"))))
        .withColumn("country", F.upper(F.trim(F.col("country"))))
        .withColumn("device", F.lower(F.trim(F.col("device"))))
    )


def add_validation_flag(df: DataFrame) -> DataFrame:
    """`reject_reason`: null = good row, else the first rule it failed."""
    return df.withColumn(
        "reject_reason",
        F.when(F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""),
               F.lit("missing_event_id"))
         .when(F.col("user_id").isNull(), F.lit("invalid_user_id"))
         .when(F.col("product_id").isNull() | (F.trim(F.col("product_id")) == ""),
               F.lit("missing_product_id"))
         .when(F.col("event_timestamp").isNull(), F.lit("invalid_timestamp"))
         .when(~F.col("event_type").isin(EVENT_TYPES), F.lit("unknown_event_type"))
         .when(F.col("price").isNull(), F.lit("invalid_price"))
         .when(~F.col("price").between(MIN_PRICE, MAX_PRICE),
               F.lit("price_out_of_range"))
         .when(F.col("quantity").isNull(), F.lit("invalid_quantity"))
         .when(~F.col("quantity").between(MIN_QUANTITY, MAX_QUANTITY),
               F.lit("quantity_out_of_range"))
         .when(F.col("event_timestamp") > F.current_timestamp() + F.expr("INTERVAL 1 HOUR"),
               F.lit("timestamp_in_future"))
         .otherwise(F.lit(None).cast("string")),
    )


def enrich(df: DataFrame, batch_id: int = -1) -> DataFrame:
    """Add derived + lineage columns. revenue is null for non-purchases, so
    it never drags down a revenue average. source_file records which CSV a
    row came from."""
    return (
        df
        .withColumn(
            "revenue",
            F.when(F.col("event_type").isin(REVENUE_EVENT_TYPES),
                   F.round(F.col("price") * F.col("quantity"), 2))
             .otherwise(F.lit(None).cast("double")),
        )
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
        .withColumn("batch_id", F.lit(batch_id).cast("long"))
    )


def clean_events(df: DataFrame, batch_id: int = -1) -> DataFrame:
    """Full cleaning chain, still carrying both good and bad rows."""
    return df.transform(cast_columns).transform(add_validation_flag) \
             .transform(lambda d: enrich(d, batch_id))


def split_valid_invalid(df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Fork the stream: (good rows, quarantined rows).

    Note both DataFrames come from the same parent. In a streaming batch you
    should cache() that parent before splitting, or Spark recomputes the
    whole chain twice -- done in make_event_batch_writer() below.
    """
    valid = df.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    invalid = df.filter(F.col("reject_reason").isNotNull())
    return valid, invalid


# --------------------------------------------------------------------------- #
# Business rules: windowed aggregates.
#
# event time (when it happened) vs processing time (when Spark saw it): a
# late event grouped by processing time lands in the wrong minute. Grouping
# by event time fixes that, but Spark must hold windows open for stragglers.
# The watermark caps how long: late events past it are dropped, window closes.
# --------------------------------------------------------------------------- #
def counts_by_window(df: DataFrame, window_duration: str = "1 minute",
                     watermark_delay: str = "2 minutes") -> DataFrame:
    """Events, unique users and revenue per (time window, event type)."""
    return (
        df.withWatermark("event_timestamp", watermark_delay)
          .groupBy(
              F.window(F.col("event_timestamp"), window_duration),
              F.col("event_type"),
          )
          .agg(
              F.count("*").alias("event_count"),
              F.approx_count_distinct("user_id").alias("unique_users"),
              F.round(F.sum(F.coalesce(F.col("revenue"), F.lit(0.0))), 2)
               .alias("total_revenue"),
          )
          .select(
              F.col("window.start").alias("window_start"),
              F.col("window.end").alias("window_end"),
              F.col("event_type"),
              F.col("event_count"),
              F.col("unique_users"),
              F.col("total_revenue"),
          )
    )


def batch_latency_stats(df: DataFrame) -> DataFrame:
    """Per-batch latency: event creation -> Spark processing it."""
    latency = F.col("ingested_at").cast("double") - F.col("event_timestamp").cast("double")
    return df.select(
        F.count("*").alias("rows"),
        F.round(F.avg(latency), 3).alias("avg_latency_seconds"),
        F.round(F.max(latency), 3).alias("max_latency_seconds"),
        F.round(F.expr("percentile_approx(" +
                       "CAST(ingested_at AS double) - CAST(event_timestamp AS double), 0.95)"),
                3).alias("p95_latency_seconds"),
    )


# --------------------------------------------------------------------------- #
# Run metrics. StreamingQueryListener is Spark's own callback, called after
# every micro-batch with Spark's own stats -- more reliable than measuring
# from outside. If inputRowsPerSecond sustains above processedRowsPerSecond,
# the backlog is growing; that's the alert built here.
# --------------------------------------------------------------------------- #
@dataclass
class RunMetrics:
    run_id: str
    started_at: float = field(default_factory=time.time)
    counters: Dict[str, int] = field(default_factory=dict)
    values: Dict[str, Any] = field(default_factory=dict)
    batches: List[Dict[str, Any]] = field(default_factory=list)

    def incr(self, name: str, by: int = 1) -> None:
        self.counters[name] = self.counters.get(name, 0) + by

    def set(self, name: str, value: Any) -> None:
        self.values[name] = value

    def record_batch(self, batch: Dict[str, Any]) -> None:
        self.batches.append(batch)

    def as_dict(self) -> Dict[str, Any]:
        durations = [b["duration_ms"] for b in self.batches if b.get("duration_ms")]
        summary = {
            "run_id": self.run_id,
            "uptime_seconds": round(time.time() - self.started_at, 2),
            "counters": self.counters,
            "values": self.values,
            "batches_processed": len(self.batches),
        }
        if durations:
            ordered = sorted(durations)
            summary["batch_duration_ms"] = {
                "min": ordered[0],
                "avg": round(sum(ordered) / len(ordered), 1),
                "p95": ordered[int(len(ordered) * 0.95) - 1] if len(ordered) > 1 else ordered[0],
                "max": ordered[-1],
            }
        return summary

    def flush(self, directory: str = "logs") -> str:
        Path(directory).mkdir(parents=True, exist_ok=True)
        path = Path(directory) / f"metrics_{self.run_id}.json"
        payload = {**self.as_dict(), "batches": self.batches}
        path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
        log.info("Run metrics written",
                 extra={"context": {"path": str(path), **self.as_dict()}})
        return str(path)


def make_listener(metrics: RunMetrics):
    """Build a StreamingQueryListener bound to this run's metrics object.

    Imported lazily so that code which only needs RunMetrics does not
    require a running JVM.
    """
    from pyspark.sql.streaming import StreamingQueryListener

    class PipelineListener(StreamingQueryListener):
        def onQueryStarted(self, event) -> None:  # noqa: N802 (Spark's naming)
            log.info("Streaming query started",
                     extra={"context": {"name": event.name, "id": str(event.id)}})

        def onQueryProgress(self, event) -> None:  # noqa: N802
            progress = event.progress
            payload = {
                "batch_id": progress.batchId,
                "num_input_rows": progress.numInputRows,
                "input_rows_per_second": progress.inputRowsPerSecond,
                "processed_rows_per_second": progress.processedRowsPerSecond,
                "duration_ms": progress.batchDuration,
            }
            metrics.record_batch(payload)
            metrics.incr("rows_seen", int(progress.numInputRows or 0))

            # The backlog alarm.
            input_rate = progress.inputRowsPerSecond or 0
            processed_rate = progress.processedRowsPerSecond or 0
            if input_rate > 0 and processed_rate > 0 and input_rate > processed_rate * 1.2:
                log.warning("Stream is falling behind",
                            extra={"context": payload})
            else:
                log.info("Batch complete", extra={"context": payload})

        def onQueryTerminated(self, event) -> None:  # noqa: N802
            log.info("Streaming query terminated",
                     extra={"context": {"id": str(event.id),
                                        "exception": event.exception}})

    return PipelineListener()


# --------------------------------------------------------------------------- #
# PostgreSQL sink: idempotent writes with retry. See module docstring for the
# at-least-once + ON CONFLICT DO NOTHING fix. Spark's JDBC writer can't do
# ON CONFLICT, so each partition opens its own psycopg2 connection and uses
# execute_values instead. Aggregates use DO UPDATE, not DO NOTHING: a late
# event legitimately changes an already-written window.
# --------------------------------------------------------------------------- #
# Transient: the database is momentarily unreachable or busy. Retry.
TRANSIENT_DB_ERRORS = (OperationalError, psycopg2.InterfaceError)
# Permanent: the statement itself is wrong. Retrying changes nothing.
PERMANENT_DB_ERRORS = (UndefinedTable, NotNullViolation, CheckViolation,
                       InvalidTextRepresentation, psycopg2.ProgrammingError)


class PermanentDBError(Exception):
    """A write that will never succeed as written."""


def connection_kwargs(cfg: Dict[str, Any]) -> Dict[str, Any]:
    pg = cfg["postgres"]
    return {
        "host": pg["host"], "port": pg["port"], "dbname": pg["database"],
        "user": pg["user"], "password": pg["password"],
        # Without connect_timeout a dead host hangs the executor indefinitely.
        "connect_timeout": pg.get("connect_timeout", 10),
    }


def _with_retry(operation, max_retries: int, backoff_base: float,
                backoff_max: float, description: str):
    """Run `operation`, retrying only on transient database errors."""
    attempt = 0
    while True:
        try:
            return operation()
        except PERMANENT_DB_ERRORS as exc:
            log.error("Permanent database error; not retrying",
                      extra={"context": {"op": description, "error": str(exc)}})
            raise PermanentDBError(str(exc)) from exc
        except TRANSIENT_DB_ERRORS as exc:
            attempt += 1
            if attempt > max_retries:
                log.error("Database retries exhausted",
                          extra={"context": {"op": description, "attempts": attempt,
                                             "error": str(exc)}})
                raise
            wait = min(backoff_base * (2 ** (attempt - 1)), backoff_max)
            wait += random.uniform(0, wait * 0.1)   # jitter
            log.warning("Transient database error; retrying",
                        extra={"context": {"op": description, "attempt": attempt,
                                           "sleep_seconds": round(wait, 2),
                                           "error": str(exc)}})
            time.sleep(wait)


def _upsert(conn_kwargs: Dict[str, Any], sql: str, rows: Sequence[tuple],
            page_size: int, retry_cfg: Dict[str, Any], description: str) -> int:
    def operation() -> int:
        with psycopg2.connect(**conn_kwargs) as conn:
            with conn.cursor() as cur:
                extras.execute_values(cur, sql, rows, page_size=page_size)
            conn.commit()
        return len(rows)

    return _with_retry(operation, retry_cfg["max_retries"],
                       retry_cfg["backoff_base"], retry_cfg["backoff_max"],
                       description)


# Row writers, called from inside foreachPartition on the executors.
def write_events_partition(rows: Iterable[Any], conn_kwargs: Dict[str, Any],
                           table: str, page_size: int,
                           retry_cfg: Dict[str, Any]) -> None:
    """Insert one partition of clean events. Duplicates are ignored."""
    values: List[tuple] = [
        (r.event_id, r.user_id, r.session_id, r.event_type, r.product_id,
         r.category, r.price, r.quantity, r.revenue, r.country, r.device,
         r.event_timestamp, r.ingested_at, r.source_file, r.batch_id)
        for r in rows
    ]
    if not values:
        return

    sql = f"""
        INSERT INTO {table} (
            event_id, user_id, session_id, event_type, product_id, category,
            price, quantity, revenue, country, device, event_timestamp,
            ingested_at, source_file, batch_id
        ) VALUES %s
        ON CONFLICT (event_id) DO NOTHING
    """
    _upsert(conn_kwargs, sql, values, page_size, retry_cfg, f"insert into {table}")


def write_aggregates_partition(rows: Iterable[Any], conn_kwargs: Dict[str, Any],
                               table: str, page_size: int,
                               retry_cfg: Dict[str, Any]) -> None:
    """Upsert windowed aggregates -- DO UPDATE since a late event changes
    an already-written window."""
    values = [
        (r.window_start, r.window_end, r.event_type, r.event_count,
         r.unique_users, r.total_revenue)
        for r in rows
    ]
    if not values:
        return

    sql = f"""
        INSERT INTO {table} (
            window_start, window_end, event_type, event_count,
            unique_users, total_revenue
        ) VALUES %s
        ON CONFLICT (window_start, event_type) DO UPDATE SET
            window_end    = EXCLUDED.window_end,
            event_count   = EXCLUDED.event_count,
            unique_users  = EXCLUDED.unique_users,
            total_revenue = EXCLUDED.total_revenue,
            updated_at    = NOW()
    """
    _upsert(conn_kwargs, sql, values, page_size, retry_cfg, f"upsert into {table}")


# Driver-side helpers.
def record_batch_metrics(cfg: Dict[str, Any], run_id: str, batch_id: int,
                         rows_in: int, rows_written: int, rows_quarantined: int,
                         duration_ms: int) -> None:
    """One row per micro-batch, health queryable in SQL. Best-effort: log
    and carry on if this fails, never break the pipeline over a metric."""
    pg = cfg["postgres"]
    table = f"{pg['schema']}.{pg['runs_table']}"
    sql = f"""
        INSERT INTO {table} (run_id, batch_id, rows_in, rows_written,
                             rows_quarantined, batch_duration_ms)
        VALUES %s
        ON CONFLICT (run_id, batch_id) DO UPDATE SET
            rows_in = EXCLUDED.rows_in,
            rows_written = EXCLUDED.rows_written,
            rows_quarantined = EXCLUDED.rows_quarantined,
            batch_duration_ms = EXCLUDED.batch_duration_ms
    """
    try:
        _upsert(connection_kwargs(cfg), sql,
                [(run_id, batch_id, rows_in, rows_written, rows_quarantined,
                  duration_ms)],
                page_size=1,
                retry_cfg={"max_retries": 1, "backoff_base": 0.5, "backoff_max": 2},
                description="record batch metrics")
    except Exception as exc:  # noqa: BLE001 - monitoring is best-effort
        log.warning("Could not record batch metrics",
                    extra={"context": {"error": str(exc)}})


def check_connection(cfg: Dict[str, Any]) -> bool:
    """Fail fast at startup instead of discovering it at batch 1."""
    try:
        with psycopg2.connect(**connection_kwargs(cfg)) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        log.info("PostgreSQL connection OK",
                 extra={"context": {"host": cfg["postgres"]["host"],
                                    "database": cfg["postgres"]["database"]}})
        return True
    except Exception as exc:  # noqa: BLE001
        log.error("Cannot connect to PostgreSQL", exc_info=True,
                  extra={"context": {"error": str(exc)}})
        return False


def table_count(cfg: Dict[str, Any], table: str) -> int:
    with psycopg2.connect(**connection_kwargs(cfg)) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            return cur.fetchone()[0]


# --------------------------------------------------------------------------- #
# Streaming orchestration
# --------------------------------------------------------------------------- #
def read_event_stream(spark: SparkSession, cfg: Dict[str, Any]) -> DataFrame:
    """Watch the incoming folder for new CSV files. maxFilesPerTrigger caps
    batch size so a large backlog drains steadily instead of one OOM batch."""
    stream_cfg = cfg["stream"]
    input_dir = resolve_path(cfg, "stream", "input_dir")
    Path(input_dir).mkdir(parents=True, exist_ok=True)

    return (
        spark.readStream
        .schema(RAW_EVENT_SCHEMA)            # mandatory for a streaming source
        .option("header", "true")
        .option("maxFilesPerTrigger", stream_cfg["max_files_per_trigger"])
        # Generator writes elsewhere (staging_dir) and moves finished files
        # here, so this stream never sees a partial file. This filter is just
        # a second line of defense against anything else landing in the folder.
        .option("pathGlobFilter", "*.csv")
        .csv(input_dir)
    )


def make_event_batch_writer(cfg: Dict[str, Any], metrics: RunMetrics, run_id: str):
    """Build the foreachBatch function for the raw-event stream."""
    pg_cfg = cfg["postgres"]
    events_table = f"{pg_cfg['schema']}.{pg_cfg['events_table']}"
    conn_kwargs = connection_kwargs(cfg)
    page_size = pg_cfg["batch_size"]
    retry_cfg = {k: pg_cfg[k] for k in ("max_retries", "backoff_base", "backoff_max")}
    quarantine_table = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.{ICEBERG_TABLE}"

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        started = time.time()
        # Batch is used 3x (count, valid, invalid); cache avoids recomputing it.
        batch_df = batch_df.cache()
        spark = batch_df.sparkSession
        try:
            rows_in = batch_df.count()
            if rows_in == 0:
                return

            cleaned = clean_events(batch_df, batch_id).cache()
            valid, invalid = split_valid_invalid(cleaned)
            rows_bad = invalid.count()
            rows_good = valid.count()

            if rows_bad:
                # Iceberg table, not Postgres -- bad rows fail its
                # constraints. No auto-create on write, so check once.
                quarantined = invalid.coalesce(1)
                if not spark.catalog.tableExists(quarantine_table):
                    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS "
                              f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}")
                    (quarantined.writeTo(quarantine_table)
                                .using("iceberg")
                                .partitionedBy("reject_reason")
                                .create())
                else:
                    quarantined.writeTo(quarantine_table).append()
                log.warning("Rows quarantined",
                            extra={"context": {"batch_id": batch_id, "rows": rows_bad}})

            if rows_good:
                # One partition = one Postgres connection; coalesce(2) caps
                # connections without losing all parallelism.
                (valid.coalesce(2).foreachPartition(
                    lambda rows: write_events_partition(
                        rows, conn_kwargs, events_table, page_size, retry_cfg)))

            duration_ms = int((time.time() - started) * 1000)
            metrics.incr("rows_written", rows_good)
            metrics.incr("rows_quarantined", rows_bad)
            log.info("Batch written to PostgreSQL",
                     extra={"context": {"batch_id": batch_id, "rows_in": rows_in,
                                        "rows_written": rows_good,
                                        "rows_quarantined": rows_bad,
                                        "duration_ms": duration_ms}})
            record_batch_metrics(cfg, run_id, batch_id, rows_in, rows_good,
                                 rows_bad, duration_ms)
            cleaned.unpersist()
        except PermanentDBError:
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
    conn_kwargs = connection_kwargs(cfg)
    page_size = pg_cfg["batch_size"]
    retry_cfg = {k: pg_cfg[k] for k in ("max_retries", "backoff_base", "backoff_max")}

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        batch_df.foreachPartition(
            lambda rows: write_aggregates_partition(
                rows, conn_kwargs, agg_table, page_size, retry_cfg))
        log.info("Aggregate batch upserted",
                 extra={"context": {"batch_id": batch_id}})

    return write_batch


def run(cfg: Dict[str, Any], duration_seconds: Optional[int] = None,
        with_aggregates: bool = True, console_only: bool = False,
        on_interrupt: Optional[Callable[[], None]] = None) -> Dict[str, Any]:
    """Start the stream and block until stopped. duration_seconds=None runs
    forever (production); a number stops automatically (tests, demos).
    on_interrupt runs once, on Ctrl+C, before draining -- run_pipeline.py
    uses it to stop the generator so no new files show up mid-drain."""
    metrics = RunMetrics(run_id=new_run_id())
    spark = build_spark(cfg, with_jdbc=not console_only)
    spark.streams.addListener(make_listener(metrics))

    checkpoint_dir = resolve_path(cfg, "stream", "checkpoint_dir")
    trigger_interval = cfg["stream"]["trigger_interval"]

    if not console_only and not check_connection(cfg):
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

        # Polling with time.sleep(), not query.awaitTermination(): PySpark
        # installs its own SIGINT handler that cancels jobs over the same
        # Py4J connection awaitTermination() blocks on, which is not
        # reentrant -- Ctrl+C during awaitTermination() crashes with a
        # Py4JError instead of raising a clean KeyboardInterrupt. A plain
        # time.sleep() has no such conflict.
        deadline = time.time() + duration_seconds if duration_seconds else None
        while all(q.isActive for q in queries) and (deadline is None or time.time() < deadline):
            time.sleep(1)
        for query in queries:
            if query.isActive:
                query.stop()

        metrics.set("status", "stopped")
        return metrics.as_dict()

    except KeyboardInterrupt:
        log.info("Shutdown requested")
        if on_interrupt is not None:
            on_interrupt()  # e.g. stop the generator so no new files appear
        log.info("Draining files already on disk, then stopping")
        metrics.set("status", "interrupted")
        for query in queries:
            if query.isActive:
                # processAllAvailable() only means "everything on disk right
                # now" if nothing new is being written -- true here because
                # on_interrupt already stopped the generator above.
                query.processAllAvailable()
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
    Safe only because the write is idempotent."""
    checkpoint_dir = Path(resolve_path(cfg, "stream", "checkpoint_dir"))
    if checkpoint_dir.exists():
        shutil.rmtree(checkpoint_dir)
        log.warning("Checkpoints deleted; the stream will reprocess all files",
                    extra={"context": {"path": str(checkpoint_dir)}})


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def main() -> int:
    parser = argparse.ArgumentParser(
        description="Stream CSV events into PostgreSQL with Spark")
    parser.add_argument("--env", default=None, help="dev | test | prod")
    parser.add_argument("--duration", type=int, default=None,
                        help="Stop automatically after N seconds")
    parser.add_argument("--console", action="store_true",
                        help="Print to the terminal instead of writing to Postgres")
    parser.add_argument("--no-aggregates", action="store_true",
                        help="Skip the windowed aggregate query")
    parser.add_argument("--reset-checkpoints", action="store_true",
                        help="Delete streaming state and reprocess every file")
    args = parser.parse_args()

    cfg = load_config(args.env)
    setup_logging(cfg["logging"]["level"], cfg["logging"]["file"],
                  cfg["logging"]["json"])

    try:
        if args.reset_checkpoints:
            reset_checkpoints(cfg)
        result = run(
            cfg,
            duration_seconds=args.duration,
            with_aggregates=not args.no_aggregates,
            console_only=args.console,
        )
        log.info("Run summary", extra={"context": result})
        return 0
    except Exception:  # noqa: BLE001
        log.error("Streaming job aborted", exc_info=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
