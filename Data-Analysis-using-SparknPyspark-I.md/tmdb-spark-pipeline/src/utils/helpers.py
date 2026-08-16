"""Small shared helpers: Spark session creation and run ids."""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Dict

from pyspark.sql import SparkSession


def build_spark(cfg: Dict[str, Any]) -> SparkSession:
    """Create (or reuse) the SparkSession — the entry point to everything Spark.

    shuffle_partitions controls how many pieces Spark splits data into when it
    has to move rows between machines (a 'shuffle', e.g. during groupBy). The
    default of 200 is absurd for a 19-row dataset: 200 mostly-empty tasks.
    """
    spark_cfg = cfg["spark"]
    session = (
        SparkSession.builder
        .appName(spark_cfg["app_name"])
        .master(spark_cfg["master"])
        .config("spark.sql.shuffle.partitions", spark_cfg["shuffle_partitions"])
        .config("spark.sql.session.timeZone", "UTC")
        # Explicit, not just relying on whatever the installed Spark version
        # defaults to: cleaning.py depends on cast() returning null for an
        # unconvertible value ("set invalid values to NaN"). Spark 4.0 flipped
        # ANSI mode on by default, where a bad cast raises instead of nulling —
        # pin it off so this pipeline behaves the same on 3.x and 4.x.
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel(spark_cfg.get("log_level", "WARN"))
    return session


def new_run_id() -> str:
    """A unique, sortable id for one pipeline execution."""
    return f"{datetime.utcnow():%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"
