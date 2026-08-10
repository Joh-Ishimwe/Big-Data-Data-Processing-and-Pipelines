"""Tests for the cleaning stage, run against the committed sample file."""
from __future__ import annotations

from pyspark.sql import functions as F

from src.transformations.cleaning import (
    cast_types, clean_movies, fix_impossible_values, flatten_nested_columns,
    to_million_usd,
)
from src.utils.constants import DROP_COLUMNS, FINAL_COLUMN_ORDER


def test_flatten_produces_pipe_separated_genres(raw_df):
    out = flatten_nested_columns(raw_df)
    genres = [row["genres"] for row in out.select("genres").collect()]
    assert any("|" in value for value in genres if value)


def test_director_is_extracted(raw_df):
    out = flatten_nested_columns(raw_df)
    directors = [row["director"] for row in out.select("director").collect()]
    assert any(name for name in directors)


def test_zero_budget_becomes_null(raw_df):
    out = fix_impossible_values(cast_types(flatten_nested_columns(raw_df)))
    zero_budgets = out.filter(F.col("budget") == 0).count()
    assert zero_budgets == 0


def test_money_converted_to_millions(raw_df):
    out = to_million_usd(fix_impossible_values(cast_types(flatten_nested_columns(raw_df))))
    assert "budget_musd" in out.columns
    assert "budget" not in out.columns
    max_budget = out.agg(F.max("budget_musd")).collect()[0][0]
    assert max_budget is None or max_budget < 10_000  # millions, not raw dollars


def test_clean_movies_drops_forbidden_columns(raw_df):
    out = clean_movies(raw_df)
    assert not set(DROP_COLUMNS) & set(out.columns)


def test_clean_movies_column_order(raw_df):
    out = clean_movies(raw_df)
    expected = [c for c in FINAL_COLUMN_ORDER if c in out.columns]
    assert out.columns[:len(expected)] == expected


def test_ids_are_unique(raw_df):
    out = clean_movies(raw_df)
    assert out.count() == out.select("id").distinct().count()
