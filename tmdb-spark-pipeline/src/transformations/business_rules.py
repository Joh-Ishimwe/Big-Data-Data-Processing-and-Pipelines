"""The KPIs. This is where the business questions get answered.

Kept separate from cleaning on purpose: cleaning answers 'is the data
trustworthy?', business rules answer 'what does the data say?'. Different
reasons to change, so different files.
"""
from __future__ import annotations

from typing import Dict, List

from pyspark.sql import DataFrame, functions as F

from src.monitoring.logging import get_logger
from src.utils.constants import (
    MIN_BUDGET_FOR_ROI_MUSD, MIN_VOTES_FOR_RATING, MULTI_VALUE_SEP,
)

log = get_logger(__name__)

# Column shown alongside every ranking so the output is readable.
_BASE_COLS = ["id", "title", "release_date", "genres", "director"]


# --------------------------------------------------------------------- #
# Derived metrics
# --------------------------------------------------------------------- #
def add_derived_metrics(df: DataFrame) -> DataFrame:
    """Add profit, ROI and release_year — the columns the KPIs rank on.

    ROI = revenue / budget. Guarded against divide-by-zero: if budget is null
    or 0, ROI is null, not infinity.
    """
    return (
        df
        .withColumn("profit_musd",
                    F.round(F.col("revenue_musd") - F.col("budget_musd"), 3))
        .withColumn(
            "roi",
            F.when(F.col("budget_musd") > 0,
                   F.round(F.col("revenue_musd") / F.col("budget_musd"), 3))
             .otherwise(F.lit(None).cast("double")),
        )
        .withColumn("release_year", F.year(F.col("release_date")))
        .withColumn("is_franchise",
                    F.col("belongs_to_collection").isNotNull() &
                    (F.col("belongs_to_collection") != F.lit("")))
    )


# --------------------------------------------------------------------- #
# Generic ranking helper (the 'UDF' the brief asks for)
# --------------------------------------------------------------------- #
def rank_movies(df: DataFrame, metric: str, n: int = 10, ascending: bool = False,
                min_budget_musd: float | None = None,
                min_votes: int | None = None) -> DataFrame:
    """One reusable function behind all ten 'best/worst' rankings.

    Args:
        metric: the column to sort by, e.g. 'revenue_musd', 'roi'.
        n: how many rows to return.
        ascending: True for 'worst', False for 'best'.
        min_budget_musd: ignore cheap films (ROI on a $10k film is noise).
        min_votes: ignore films with too few votes to trust the rating.

    Nulls are dropped first: a missing revenue must not win 'lowest revenue'.
    """
    if metric not in df.columns:
        raise ValueError(f"Unknown metric '{metric}'. Available: {df.columns}")

    out = df.filter(F.col(metric).isNotNull())
    if min_budget_musd is not None:
        out = out.filter(F.col("budget_musd") >= F.lit(min_budget_musd))
    if min_votes is not None:
        out = out.filter(F.col("vote_count") >= F.lit(min_votes))

    order = F.col(metric).asc() if ascending else F.col(metric).desc()
    select_cols = [c for c in _BASE_COLS if c in out.columns]
    if metric not in select_cols:
        select_cols.append(metric)
    return out.orderBy(order, F.col("id").asc()).select(*select_cols).limit(n)


def all_rankings(df: DataFrame, n: int = 10) -> Dict[str, DataFrame]:
    """The full set of best/worst tables required by the brief."""
    return {
        "highest_revenue":   rank_movies(df, "revenue_musd", n),
        "highest_budget":    rank_movies(df, "budget_musd", n),
        "highest_profit":    rank_movies(df, "profit_musd", n),
        "lowest_profit":     rank_movies(df, "profit_musd", n, ascending=True),
        "highest_roi":       rank_movies(df, "roi", n,
                                         min_budget_musd=MIN_BUDGET_FOR_ROI_MUSD),
        "lowest_roi":        rank_movies(df, "roi", n, ascending=True,
                                         min_budget_musd=MIN_BUDGET_FOR_ROI_MUSD),
        "most_voted":        rank_movies(df, "vote_count", n),
        "highest_rated":     rank_movies(df, "vote_average", n,
                                         min_votes=MIN_VOTES_FOR_RATING),
        "lowest_rated":      rank_movies(df, "vote_average", n, ascending=True,
                                         min_votes=MIN_VOTES_FOR_RATING),
        "most_popular":      rank_movies(df, "popularity", n),
    }


# --------------------------------------------------------------------- #
# Search queries
# --------------------------------------------------------------------- #
def _contains_value(column: str, value: str) -> "F.Column":
    """Match one item inside a 'A|B|C' string, without partial-word accidents.

    Wrapping both sides in separators means searching for 'Action' cannot
    accidentally match 'Live Action'.
    """
    padded = F.concat(F.lit(MULTI_VALUE_SEP), F.coalesce(F.col(column), F.lit("")),
                      F.lit(MULTI_VALUE_SEP))
    return padded.contains(f"{MULTI_VALUE_SEP}{value}{MULTI_VALUE_SEP}")


def search_by_cast_and_genres(df: DataFrame, actor: str, genres: List[str],
                              sort_by: str = "vote_average",
                              ascending: bool = False) -> DataFrame:
    """Search 1 pattern: an actor plus a set of genres that must ALL be present."""
    out = df.filter(_contains_value("cast", actor))
    for genre in genres:
        out = out.filter(_contains_value("genres", genre))
    order = F.col(sort_by).asc() if ascending else F.col(sort_by).desc()
    return out.orderBy(order)


def search_by_cast_and_director(df: DataFrame, actor: str, director: str,
                                sort_by: str = "runtime",
                                ascending: bool = True) -> DataFrame:
    """Search 2 pattern: an actor working under a specific director."""
    out = df.filter(_contains_value("cast", actor) &
                    _contains_value("director", director))
    order = F.col(sort_by).asc() if ascending else F.col(sort_by).desc()
    return out.orderBy(order)


def required_searches(df: DataFrame) -> Dict[str, DataFrame]:
    """The two named search queries the brief asks for, by name.

    Kept separate from the generic search_by_* functions above so the
    business question ("who, exactly?") lives in one obvious place instead
    of being buried in whatever script happens to call the generic helper.
    """
    return {
        "bruce_willis_scifi_action": search_by_cast_and_genres(
            df, "Bruce Willis", ["Science Fiction", "Action"],
            sort_by="vote_average", ascending=False,
        ),
        "uma_thurman_tarantino": search_by_cast_and_director(
            df, "Uma Thurman", "Quentin Tarantino",
            sort_by="runtime", ascending=True,
        ),
    }


# --------------------------------------------------------------------- #
# Franchise vs standalone, franchises, directors
# --------------------------------------------------------------------- #
def franchise_vs_standalone(df: DataFrame) -> DataFrame:
    """Do sequels-in-a-series out-earn one-off films?

    Median needs percentile_approx: an exact median would require sorting all
    the data on one machine, which does not scale. approx is the Spark way.
    """
    return (
        df.groupBy("is_franchise")
          .agg(
              F.count("*").alias("movie_count"),
              F.round(F.mean("revenue_musd"), 3).alias("mean_revenue_musd"),
              F.round(F.expr("percentile_approx(roi, 0.5)"), 3).alias("median_roi"),
              F.round(F.mean("budget_musd"), 3).alias("mean_budget_musd"),
              F.round(F.mean("popularity"), 3).alias("mean_popularity"),
              F.round(F.mean("vote_average"), 3).alias("mean_rating"),
          )
          .orderBy(F.col("is_franchise").desc())
    )


def top_franchises(df: DataFrame, n: int = 10) -> DataFrame:
    """Rank the collections by total box office."""
    return (
        df.filter(F.col("is_franchise"))
          .groupBy("belongs_to_collection")
          .agg(
              F.count("*").alias("movie_count"),
              F.round(F.sum("budget_musd"), 3).alias("total_budget_musd"),
              F.round(F.mean("budget_musd"), 3).alias("mean_budget_musd"),
              F.round(F.sum("revenue_musd"), 3).alias("total_revenue_musd"),
              F.round(F.mean("revenue_musd"), 3).alias("mean_revenue_musd"),
              F.round(F.mean("vote_average"), 3).alias("mean_rating"),
          )
          .orderBy(F.col("total_revenue_musd").desc_nulls_last())
          .limit(n)
    )


def top_directors(df: DataFrame, n: int = 10) -> DataFrame:
    """Rank directors. A film can have co-directors, so explode the list first.

    explode() turns one row with 'A|B' into two rows, one per director — the
    standard way to go from a packed string to something you can group by.
    """
    exploded = (
        df.withColumn("director_name",
                      F.explode(F.split(F.col("director"), f"\\{MULTI_VALUE_SEP}")))
          .filter(F.trim(F.col("director_name")) != F.lit(""))
    )
    return (
        exploded.groupBy("director_name")
        .agg(
            F.count("*").alias("movie_count"),
            F.round(F.sum("revenue_musd"), 3).alias("total_revenue_musd"),
            F.round(F.mean("vote_average"), 3).alias("mean_rating"),
        )
        .orderBy(F.col("total_revenue_musd").desc_nulls_last())
        .limit(n)
    )


def roi_by_genre(df: DataFrame) -> DataFrame:
    """Average ROI per genre. Films with several genres count in each."""
    exploded = (
        df.withColumn("genre",
                      F.explode(F.split(F.col("genres"), f"\\{MULTI_VALUE_SEP}")))
          .filter(F.trim(F.col("genre")) != F.lit(""))
    )
    return (
        exploded.filter(F.col("roi").isNotNull())
        .groupBy("genre")
        .agg(
            F.count("*").alias("movie_count"),
            F.round(F.mean("roi"), 3).alias("mean_roi"),
            F.round(F.expr("percentile_approx(roi, 0.5)"), 3).alias("median_roi"),
        )
        .orderBy(F.col("mean_roi").desc_nulls_last())
    )


def yearly_box_office(df: DataFrame) -> DataFrame:
    """Total spend vs total take, year by year."""
    return (
        df.filter(F.col("release_year").isNotNull())
          .groupBy("release_year")
          .agg(
              F.count("*").alias("movie_count"),
              F.round(F.sum("budget_musd"), 3).alias("total_budget_musd"),
              F.round(F.sum("revenue_musd"), 3).alias("total_revenue_musd"),
              F.round(F.mean("vote_average"), 3).alias("mean_rating"),
          )
          .orderBy("release_year")
    )
