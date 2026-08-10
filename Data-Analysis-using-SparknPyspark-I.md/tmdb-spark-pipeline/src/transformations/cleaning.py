"""Turn the raw nested TMDB JSON into one flat, analysis-ready table.

Every function here takes a DataFrame and returns a new DataFrame. Spark
DataFrames are immutable — you never modify one, you describe a new one. That
is what makes the pipeline replayable and testable.
"""
from __future__ import annotations

from typing import List

from pyspark.sql import DataFrame, functions as F

from src.monitoring.logging import get_logger
from src.utils.constants import (
    DROP_COLUMNS, FINAL_COLUMN_ORDER, MIN_NON_NULL_COLUMNS,
    MULTI_VALUE_SEP, PLACEHOLDER_TEXTS,
)

log = get_logger(__name__)


# --------------------------------------------------------------------- #
# 1. Flatten the nested / JSON-like columns
# --------------------------------------------------------------------- #
def _join_names(array_col: str, field: str = "name") -> "F.Column":
    """Turn an array of structs into 'A|B|C'.

    transform() applies an expression to every element of an array.
    concat_ws() joins them with a separator, skipping nulls.
    """
    return F.concat_ws(
        MULTI_VALUE_SEP,
        F.transform(F.col(array_col), lambda item: item.getField(field)),
    )


def flatten_nested_columns(df: DataFrame) -> DataFrame:
    """Extract the useful scalar values out of the nested structures."""
    return (
        df
        .withColumn("belongs_to_collection", F.col("belongs_to_collection.name"))
        .withColumn("genres", _join_names("genres"))
        .withColumn("production_companies", _join_names("production_companies"))
        .withColumn("production_countries", _join_names("production_countries"))
        .withColumn("spoken_languages", _join_names("spoken_languages", "english_name"))
        # Cast: take the billed order, keep the names, join them.
        .withColumn(
            "cast",
            F.concat_ws(
                MULTI_VALUE_SEP,
                F.transform(
                    F.array_sort(
                        F.col("credits.cast"),
                        lambda a, b: F.when(a["order"] < b["order"], -1)
                                      .when(a["order"] > b["order"], 1)
                                      .otherwise(0),
                    ),
                    lambda person: person.getField("name"),
                ),
            ),
        )
        .withColumn("cast_size", F.size(F.col("credits.cast")))
        .withColumn("crew_size", F.size(F.col("credits.crew")))
        .withColumn(
            "director",
            F.concat_ws(
                MULTI_VALUE_SEP,
                F.transform(
                    F.filter(F.col("credits.crew"),
                             lambda person: person.getField("job") == F.lit("Director")),
                    lambda person: person.getField("name"),
                ),
            ),
        )
        .drop("credits")
    )


# --------------------------------------------------------------------- #
# 2. Types, placeholders, impossible values
# --------------------------------------------------------------------- #
def _blank_to_null(column: str) -> "F.Column":
    """Empty strings and 'No Data'-style placeholders become real nulls."""
    trimmed = F.trim(F.col(column))
    return F.when(F.lower(trimmed).isin([p.lower() for p in PLACEHOLDER_TEXTS]),
                  F.lit(None)).otherwise(trimmed)


def cast_types(df: DataFrame) -> DataFrame:
    """Force each column into the type analysis needs.

    cast() returns null when a value cannot be converted — that is exactly the
    'set invalid values to NaN' behaviour the brief asks for.
    """
    return (
        df
        .withColumn("id", F.col("id").cast("long"))
        .withColumn("budget", F.col("budget").cast("double"))
        .withColumn("revenue", F.col("revenue").cast("double"))
        .withColumn("runtime", F.col("runtime").cast("double"))
        .withColumn("popularity", F.col("popularity").cast("double"))
        .withColumn("vote_count", F.col("vote_count").cast("long"))
        .withColumn("vote_average", F.col("vote_average").cast("double"))
        .withColumn("release_date", F.to_date(F.col("release_date"), "yyyy-MM-dd"))
    )


def fix_impossible_values(df: DataFrame) -> DataFrame:
    """A budget of 0 is not a budget of zero dollars — it is unknown data."""
    zero_to_null = ["budget", "revenue", "runtime"]
    out = df
    for column in zero_to_null:
        out = out.withColumn(
            column, F.when(F.col(column) <= 0, F.lit(None)).otherwise(F.col(column))
        )
    # A rating with no votes behind it is meaningless.
    out = out.withColumn(
        "vote_average",
        F.when(F.coalesce(F.col("vote_count"), F.lit(0)) == 0, F.lit(None))
         .otherwise(F.col("vote_average")),
    )
    for column in ["overview", "tagline", "title"]:
        out = out.withColumn(column, _blank_to_null(column))
    return out


def to_million_usd(df: DataFrame) -> DataFrame:
    """Money in millions is far easier to read than 356000000.0."""
    return (
        df
        .withColumn("budget_musd", F.round(F.col("budget") / F.lit(1_000_000), 3))
        .withColumn("revenue_musd", F.round(F.col("revenue") / F.lit(1_000_000), 3))
        .drop("budget", "revenue")
    )


# --------------------------------------------------------------------- #
# 3. Row-level filtering
# --------------------------------------------------------------------- #
def _non_null_count(columns: List[str]) -> "F.Column":
    """Count how many of the given columns are non-null in each row."""
    expr = F.lit(0)
    for column in columns:
        expr = expr + F.when(F.col(column).isNotNull() &
                             (F.col(column).cast("string") != F.lit("")), 1).otherwise(0)
    return expr


def filter_rows(df: DataFrame, min_non_null: int = MIN_NON_NULL_COLUMNS) -> DataFrame:
    """Drop unusable rows, in a deliberate order, logging what we lose."""
    before = df.count()

    out = df.filter(F.col("id").isNotNull() & F.col("title").isNotNull())
    out = out.dropDuplicates(["id"])
    out = out.withColumn("_non_null", _non_null_count(out.columns)) \
             .filter(F.col("_non_null") >= min_non_null) \
             .drop("_non_null")
    out = out.filter(F.col("status") == F.lit("Released")).drop("status")

    after = out.count()
    log.info("Row filtering complete",
             extra={"context": {"rows_in": before, "rows_out": after,
                                "rows_dropped": before - after}})
    return out


def finalize(df: DataFrame) -> DataFrame:
    """Drop the columns we were told to drop and enforce the final order."""
    out = df.drop(*[c for c in DROP_COLUMNS if c in df.columns])
    present = [c for c in FINAL_COLUMN_ORDER if c in out.columns]
    missing = [c for c in FINAL_COLUMN_ORDER if c not in out.columns]
    if missing:
        log.warning("Expected columns missing",
                    extra={"context": {"missing": missing}})
    extra = [c for c in out.columns if c not in FINAL_COLUMN_ORDER]
    return out.select(*present, *extra)


def clean_movies(df: DataFrame) -> DataFrame:
    """The whole cleaning stage, in order. This is the function pipelines call."""
    return (
        df
        .transform(flatten_nested_columns)
        .transform(cast_types)
        .transform(fix_impossible_values)
        .transform(to_million_usd)
        .transform(filter_rows)
        .transform(finalize)
    )
