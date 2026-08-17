"""Shared pytest fixtures.

A single local SparkSession is created once for the whole test session —
starting Spark takes seconds, so doing it per test would be painfully slow.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession  # noqa: E402


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = (
        SparkSession.builder
        .appName("tmdb-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.ui.enabled", "false")
        # Match build_spark()'s override — see src/utils/helpers.py for why.
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def sample_path() -> str:
    return str(Path(__file__).resolve().parents[1] /
               "data" / "samples" / "movies_sample.json")


@pytest.fixture()
def raw_df(spark, sample_path):
    from src.storage.parquet import read_raw_json
    return read_raw_json(spark, sample_path)
