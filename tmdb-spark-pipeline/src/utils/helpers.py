"""Small shared helpers: Spark session creation and run ids."""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Dict

from pyspark.sql import SparkSession


# Known-benign Spark logs, silenced by name instead of lowering the level for
# everything (so a real error would still show up). NativeCodeLoader's WARN
# ("no native Hadoop lib, using pure-Java fallback" -- harmless) isn't here:
# it doesn't go through Log4j2 the way Spark's own classes do, so Configurator
# can't reach it. Tried it, verified it doesn't work, left it out.
_QUIET_LOGGERS = [
    "org.apache.spark.util.ShutdownHookManager",
]


def _quiet_benign_logs(jvm: Any) -> None:
    try:
        configurator = jvm.org.apache.logging.log4j.core.config.Configurator
        level = jvm.org.apache.logging.log4j.Level
        for name in _QUIET_LOGGERS:
            configurator.setLevel(name, level.OFF)
    except Exception:  # noqa: BLE001 - cosmetic only, never worth failing the run over
        pass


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
    _quiet_benign_logs(session._jvm)
    return session


def new_run_id() -> str:
    """A unique, sortable id for one pipeline execution."""
    return f"{datetime.utcnow():%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"
