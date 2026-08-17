"""Tests that the data quality gate actually blocks bad data."""
from __future__ import annotations

import pytest

from src.transformations.validation import (
    DataQualityError, check_unique_ids, validate_clean_movies,
)


SCHEMA = ("id long, title string, release_date string, genres string, "
          "vote_average double, runtime double")


def _df(spark, rows):
    """Always pass an explicit schema: Spark cannot infer one from zero rows."""
    return spark.createDataFrame(rows, schema=SCHEMA)


def test_valid_data_passes(spark):
    df = _df(spark, [(1, "A", "2020-01-01", "Action", 7.5, 120.0)])
    assert all(r.passed or r.severity == "warning" for r in validate_clean_movies(df))


def test_duplicate_ids_are_detected(spark):
    df = _df(spark, [(1, "A", "2020-01-01", "Action", 7.5, 120.0),
                     (1, "B", "2020-01-01", "Drama", 6.0, 100.0)])
    assert check_unique_ids(df).passed is False


def test_empty_dataframe_blocks_the_run(spark):
    df = _df(spark, [])
    with pytest.raises(DataQualityError):
        validate_clean_movies(df)
