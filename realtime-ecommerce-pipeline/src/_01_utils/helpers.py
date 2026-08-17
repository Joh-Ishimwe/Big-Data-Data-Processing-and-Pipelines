"""Spark session construction and small shared utilities."""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Dict

from pyspark.sql import SparkSession


def build_spark(cfg: Dict[str, Any], with_jdbc: bool = True) -> SparkSession:
    """Create the SparkSession.

    spark.jars.packages tells Spark to download the PostgreSQL JDBC driver from
    Maven on first launch. JDBC = Java Database Connectivity, the standard way
    a JVM program talks to a relational database. Spark runs on the JVM, so it
    needs this driver jar; Python's psycopg2 is not enough on its own.
    """
    builder = (
        SparkSession.builder
        .appName(cfg["spark"]["app_name"])
        .master(cfg["spark"]["master"])
        .config("spark.sql.shuffle.partitions", cfg["spark"]["shuffle_partitions"])
        .config("spark.sql.session.timeZone", "UTC")
        # Without this, a streaming job that is killed can leave the checkpoint
        # in a state that blocks restart.
        .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
    )
    if with_jdbc:
        builder = builder.config("spark.jars.packages", cfg["spark"]["jdbc_package"])

    session = builder.getOrCreate()
    session.sparkContext.setLogLevel(cfg["spark"].get("log_level", "WARN"))
    return session


def new_run_id() -> str:
    return f"{datetime.utcnow():%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"
