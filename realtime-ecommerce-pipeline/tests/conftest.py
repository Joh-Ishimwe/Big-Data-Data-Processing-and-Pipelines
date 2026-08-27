"""Shared fixtures. One Spark session for the whole test run."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = (
        SparkSession.builder
        .appName("ecommerce-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture()
def cfg(tmp_path) -> dict:
    """A complete config that writes everything into a temp directory."""
    return {
        "project_root": str(tmp_path),
        "generator": {"output_dir": "incoming", "staging_dir": "staging",
                      "events_per_file": 50, "interval_seconds": 0,
                      "num_users": 100, "num_products": 20, "dirty_rate": 0.0},
        "spark": {"app_name": "test", "master": "local[2]",
                  "shuffle_partitions": 2, "log_level": "ERROR",
                  "jdbc_package": "org.postgresql:postgresql:42.7.3",
                  "iceberg_package": "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"},
        "stream": {"input_dir": "incoming", "archive_dir": "archive",
                   "quarantine_dir": "quarantine", "checkpoint_dir": "checkpoints",
                   "max_files_per_trigger": 2, "trigger_interval": "1 second",
                   "watermark_delay": "2 minutes", "window_duration": "1 minute"},
        "postgres": {"schema": "ecommerce", "events_table": "user_events",
                     "agg_table": "event_counts_by_minute",
                     "runs_table": "pipeline_runs", "batch_size": 100,
                     "max_retries": 2, "backoff_base": 0.01, "backoff_max": 0.02,
                     "connect_timeout": 1, "host": "localhost", "port": 5432,
                     "database": "ecommerce", "user": "test",
                     "password": "test"},
        "logging": {"level": "ERROR", "file": None, "json": False},
    }
