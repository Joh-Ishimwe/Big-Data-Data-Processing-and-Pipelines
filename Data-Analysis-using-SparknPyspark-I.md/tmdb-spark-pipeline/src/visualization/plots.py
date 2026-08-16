"""Matplotlib charts for the final report.

Important habit: Spark holds distributed data. Matplotlib runs on one machine.
So we .toPandas() only AFTER aggregating down to a handful of rows. Calling
toPandas() on a full dataset would try to pull every row into the driver's
memory and can kill the process.
"""
from __future__ import annotations

from pathlib import Path
from typing import List

import matplotlib
matplotlib.use("Agg")  # render to files, no GUI needed (works on a server)
import matplotlib.pyplot as plt  # noqa: E402

from pyspark.sql import DataFrame  # noqa: E402

from src.monitoring.logging import get_logger  # noqa: E402

log = get_logger(__name__)


def _save(fig, out_dir: str, name: str) -> str:
    Path(out_dir).mkdir(parents=True, exist_ok=True)
    path = str(Path(out_dir) / f"{name}.png")
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    # DEBUG, not INFO: build_all() logs one summary line for all 5 charts.
    log.debug("Saved figure", extra={"context": {"path": path}})
    return path


def revenue_vs_budget(df: DataFrame, out_dir: str) -> str:
    pdf = df.select("title", "budget_musd", "revenue_musd").dropna().toPandas()
    fig, ax = plt.subplots(figsize=(8, 6))
    ax.scatter(pdf["budget_musd"], pdf["revenue_musd"], alpha=0.8)
    limit = max(pdf["budget_musd"].max(), pdf["revenue_musd"].max())
    ax.plot([0, limit], [0, limit], linestyle="--", linewidth=1,
            label="break-even (revenue = budget)")
    ax.set_xlabel("Budget (million USD)")
    ax.set_ylabel("Revenue (million USD)")
    ax.set_title("Revenue vs Budget")
    ax.legend()
    return _save(fig, out_dir, "revenue_vs_budget")


def roi_by_genre(genre_df: DataFrame, out_dir: str) -> str:
    pdf = genre_df.toPandas().sort_values("mean_roi")
    fig, ax = plt.subplots(figsize=(8, 6))
    ax.barh(pdf["genre"], pdf["mean_roi"])
    ax.set_xlabel("Mean ROI (revenue / budget)")
    ax.set_title("ROI distribution by genre")
    return _save(fig, out_dir, "roi_by_genre")


def popularity_vs_rating(df: DataFrame, out_dir: str) -> str:
    pdf = df.select("title", "popularity", "vote_average", "vote_count") \
            .dropna().toPandas()
    fig, ax = plt.subplots(figsize=(8, 6))
    sizes = (pdf["vote_count"] / pdf["vote_count"].max()) * 300 + 20
    ax.scatter(pdf["vote_average"], pdf["popularity"], s=sizes, alpha=0.7)
    ax.set_xlabel("Average rating")
    ax.set_ylabel("Popularity")
    ax.set_title("Popularity vs Rating (bubble size = vote count)")
    return _save(fig, out_dir, "popularity_vs_rating")


def yearly_trends(yearly_df: DataFrame, out_dir: str) -> str:
    pdf = yearly_df.toPandas()
    fig, ax = plt.subplots(figsize=(9, 5))
    ax.plot(pdf["release_year"], pdf["total_revenue_musd"], marker="o",
            label="Revenue")
    ax.plot(pdf["release_year"], pdf["total_budget_musd"], marker="s",
            label="Budget")
    ax.set_xlabel("Release year")
    ax.set_ylabel("Million USD")
    ax.set_title("Yearly box office performance")
    ax.legend()
    return _save(fig, out_dir, "yearly_trends")


def franchise_vs_standalone(compare_df: DataFrame, out_dir: str) -> str:
    pdf = compare_df.toPandas()
    pdf["group"] = pdf["is_franchise"].map({True: "Franchise", False: "Standalone"})
    metrics = ["mean_revenue_musd", "mean_budget_musd", "mean_popularity"]
    fig, axes = plt.subplots(1, len(metrics), figsize=(13, 4))
    for ax, metric in zip(axes, metrics):
        ax.bar(pdf["group"], pdf[metric])
        ax.set_title(metric.replace("_", " "))
    fig.suptitle("Franchise vs Standalone")
    return _save(fig, out_dir, "franchise_vs_standalone")


def build_all(clean_df: DataFrame, genre_df: DataFrame, yearly_df: DataFrame,
              compare_df: DataFrame, out_dir: str) -> List[str]:
    """Generate every chart. One failing chart must not kill the run."""
    jobs = [
        ("revenue_vs_budget", lambda: revenue_vs_budget(clean_df, out_dir)),
        ("roi_by_genre", lambda: roi_by_genre(genre_df, out_dir)),
        ("popularity_vs_rating", lambda: popularity_vs_rating(clean_df, out_dir)),
        ("yearly_trends", lambda: yearly_trends(yearly_df, out_dir)),
        ("franchise_vs_standalone",
         lambda: franchise_vs_standalone(compare_df, out_dir)),
    ]
    paths = []
    for name, job in jobs:
        try:
            paths.append(job())
        except Exception as exc:  # noqa: BLE001 - charts are non-critical
            # Chart name in the message itself: a traceback suppresses context
            # on the console (see ConsoleFormatter), so it can't rely on that.
            log.error(f"Chart '{name}' failed", exc_info=True,
                      extra={"context": {"error": str(exc)}})
    log.info(f"Saved {len(paths)}/{len(jobs)} charts")
    return paths
