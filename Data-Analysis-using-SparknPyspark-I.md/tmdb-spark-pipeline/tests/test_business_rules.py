"""Tests for the KPI layer, using a hand-built DataFrame.

Building the rows by hand (instead of using real data) means the expected
answer is obvious, so a failing test points at a real bug.
"""
from __future__ import annotations

import pytest

from src.transformations import business_rules as br


@pytest.fixture()
def movies(spark):
    rows = [
        # id, title, budget_musd, revenue_musd, vote_count, vote_average,
        # popularity, runtime, genres, cast, director, collection, release_date
        (1, "Big Hit", 200.0, 1000.0, 5000, 8.0, 90.0, 150.0, "Action|Sci-Fi",
         "Bruce Willis|Other", "John Doe", "Big Series", "2019-01-01"),
        (2, "Cheap Win", 5.0, 100.0, 3, 9.5, 10.0, 95.0, "Drama",
         "Uma Thurman", "Quentin Tarantino", None, "2001-05-05"),
        (3, "Big Flop", 150.0, 30.0, 800, 4.0, 20.0, 110.0, "Action",
         "Bruce Willis", "John Doe", "Big Series", "2020-07-07"),
    ]
    cols = ["id", "title", "budget_musd", "revenue_musd", "vote_count",
            "vote_average", "popularity", "runtime", "genres", "cast", "director",
            "belongs_to_collection", "release_date"]
    df = spark.createDataFrame(rows, cols)
    return br.add_derived_metrics(df.withColumn(
        "release_date", df["release_date"].cast("date")))


def test_profit_and_roi(movies):
    row = movies.filter(movies.id == 1).collect()[0]
    assert row["profit_musd"] == 800.0
    assert row["roi"] == 5.0


def test_highest_revenue_ranking(movies):
    top = br.rank_movies(movies, "revenue_musd", n=1).collect()[0]
    assert top["title"] == "Big Hit"


def test_lowest_profit_ranking(movies):
    worst = br.rank_movies(movies, "profit_musd", n=1, ascending=True).collect()[0]
    assert worst["title"] == "Big Flop"


def test_roi_ranking_respects_budget_floor(movies):
    """'Cheap Win' has the best ROI but a 5M budget, so it must be excluded."""
    titles = [r["title"] for r in
              br.rank_movies(movies, "roi", n=5, min_budget_musd=10.0).collect()]
    assert "Cheap Win" not in titles


def test_rating_ranking_respects_vote_floor(movies):
    titles = [r["title"] for r in
              br.rank_movies(movies, "vote_average", n=5, min_votes=10).collect()]
    assert "Cheap Win" not in titles


def test_search_by_cast_and_genres(movies):
    result = br.search_by_cast_and_genres(movies, "Bruce Willis", ["Action", "Sci-Fi"])
    assert [r["title"] for r in result.collect()] == ["Big Hit"]


def test_search_by_cast_and_director(movies):
    result = br.search_by_cast_and_director(movies, "Uma Thurman", "Quentin Tarantino")
    assert [r["title"] for r in result.collect()] == ["Cheap Win"]


def test_required_searches_bruce_willis_scifi_action(spark):
    rows = [
        (1, "Sci-Fi Actioner", "Bruce Willis|Other", "Action|Science Fiction",
         "John Doe", 7.5, 100.0),
        (2, "Wrong Genre", "Bruce Willis", "Drama", "John Doe", 9.0, 90.0),
        (3, "Wrong Actor", "Someone Else", "Action|Science Fiction", "John Doe",
         8.0, 95.0),
    ]
    cols = ["id", "title", "cast", "genres", "director", "vote_average", "runtime"]
    df = spark.createDataFrame(rows, cols)
    result = br.required_searches(df)["bruce_willis_scifi_action"]
    assert [r["title"] for r in result.collect()] == ["Sci-Fi Actioner"]


def test_required_searches_uma_thurman_tarantino(spark):
    rows = [
        (1, "Kill Bill Vol. 2", "Uma Thurman", "Action", "Quentin Tarantino",
         8.2, 137.0),
        (2, "Kill Bill Vol. 1", "Uma Thurman|Other", "Action", "Quentin Tarantino",
         8.5, 111.0),
        (3, "Wrong Director", "Uma Thurman", "Action", "Someone Else", 7.0, 90.0),
    ]
    cols = ["id", "title", "cast", "genres", "director", "vote_average", "runtime"]
    df = spark.createDataFrame(rows, cols)
    result = br.required_searches(df)["uma_thurman_tarantino"]
    # sorted by runtime ascending, so Vol. 1 (111 min) comes before Vol. 2 (137 min)
    assert [r["title"] for r in result.collect()] == \
        ["Kill Bill Vol. 1", "Kill Bill Vol. 2"]


def test_franchise_flag_and_grouping(movies):
    rows = {r["is_franchise"]: r for r in br.franchise_vs_standalone(movies).collect()}
    assert rows[True]["movie_count"] == 2
    assert rows[False]["movie_count"] == 1


def test_top_directors(movies):
    top = br.top_directors(movies, n=1).collect()[0]
    assert top["director_name"] == "John Doe"
    assert top["movie_count"] == 2


def test_unknown_metric_raises(movies):
    with pytest.raises(ValueError):
        br.rank_movies(movies, "not_a_column")
