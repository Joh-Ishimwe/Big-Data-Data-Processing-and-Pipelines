"""Matplotlib charts for the final report.

Styled to match the sibling pandas project's charts (same accent colors,
same chart types, same labels) so the two write-ups read as one system —
pandas vs. PySpark is an implementation detail, not a different-looking
report.

Important habit: Spark holds distributed data. Matplotlib runs on one machine.
So we .toPandas() only AFTER aggregating/reducing down to a handful of rows.
Calling toPandas() on a full dataset would try to pull every row into the
driver's memory and can kill the process. The one exception here is the
per-movie-per-genre explode for the ROI box plot: even exploded, that's at
most a few dozen rows for this dataset, not the full table.
"""
from __future__ import annotations

from pathlib import Path
from typing import List

import matplotlib
matplotlib.use("Agg")  # render to files, no GUI needed (works on a server)
import matplotlib.pyplot as plt  # noqa: E402

from pyspark.sql import DataFrame, functions as F  # noqa: E402

from src.monitoring.logging import get_logger  # noqa: E402
from src.utils.constants import MULTI_VALUE_SEP  # noqa: E402

log = get_logger(__name__)

ACCENT = "#2f6f9f"    # single-series charts
ACCENT_B = "#c76a3f"  # second entity in Franchise-vs-Standalone charts


def _apply_chart_style() -> None:
    """One fixed look for every chart -- light grid, consistent accent color."""
    plt.rcParams.update({
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "axes.edgecolor": "#444444",
        "axes.grid": True,
        "axes.axisbelow": True,
        "grid.color": "#e3e3e3",
        "grid.linewidth": 0.7,
        "font.size": 11,
    })


def _save(fig, out_dir: str, name: str) -> str:
    Path(out_dir).mkdir(parents=True, exist_ok=True)
    path = str(Path(out_dir) / f"{name}.png")
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    # DEBUG, not INFO: build_all() logs one summary line for all 5 charts.
    log.debug("Saved figure", extra={"context": {"path": path}})
    return path


def revenue_vs_budget(df: DataFrame, out_dir: str) -> str:
    # Only the top 5 by revenue are labeled -- labeling all 18 would clutter it.
    pdf = df.select("title", "budget_musd", "revenue_musd").dropna().toPandas()
    fig, ax = plt.subplots(figsize=(8, 6))
    ax.scatter(pdf["budget_musd"], pdf["revenue_musd"], s=80, color=ACCENT,
               alpha=0.85, edgecolor="white", linewidth=0.8, zorder=3)

    top5 = pdf.nlargest(5, "revenue_musd")
    for _, row in top5.iterrows():
        ax.annotate(row["title"], (row["budget_musd"], row["revenue_musd"]),
                    fontsize=8, xytext=(6, 6), textcoords="offset points",
                    color="#333333")

    ax.set_xlabel("Budget (million USD)")
    ax.set_ylabel("Revenue (million USD)")
    ax.set_title("Revenue vs. Budget")
    return _save(fig, out_dir, "revenue_vs_budget")


def roi_by_genre(clean_df: DataFrame, out_dir: str) -> str:
    """Distribution of ROI per genre as a box plot -- shows spread (and
    outliers), not just a single mean/median number. A multi-genre film's
    ROI counts toward each of its genres (explode).
    """
    exploded = (
        clean_df.filter(F.col("roi").isNotNull())
        .withColumn("genre", F.explode(F.split(F.col("genres"), f"\\{MULTI_VALUE_SEP}")))
        .filter(F.trim(F.col("genre")) != F.lit(""))
        .select("genre", "roi")
    )
    pdf = exploded.toPandas()  # small: at most a few dozen rows, never the full table

    genre_order = pdf.groupby("genre")["roi"].median().sort_values(ascending=False).index
    data_by_genre = [pdf.loc[pdf["genre"] == g, "roi"].values for g in genre_order]

    fig, ax = plt.subplots(figsize=(9, 5))
    bp = ax.boxplot(data_by_genre, tick_labels=list(genre_order), patch_artist=True,
                     widths=0.5)
    for box in bp["boxes"]:
        box.set(facecolor=ACCENT, alpha=0.5, edgecolor=ACCENT)
    for median in bp["medians"]:
        median.set(color="#1a1a1a", linewidth=1.5)

    ax.set_ylabel("ROI (Revenue / Budget)")
    ax.set_title("ROI Distribution by Genre")
    plt.setp(ax.get_xticklabels(), rotation=35, ha="right")
    return _save(fig, out_dir, "roi_by_genre")


def popularity_vs_rating(df: DataFrame, out_dir: str) -> str:
    pdf = df.select("title", "popularity", "vote_average").dropna().toPandas()
    fig, ax = plt.subplots(figsize=(8, 6))
    ax.scatter(pdf["vote_average"], pdf["popularity"], s=80, color=ACCENT,
               alpha=0.85, edgecolor="white", linewidth=0.8, zorder=3)
    ax.set_xlabel("Average Rating (out of 10)")
    ax.set_ylabel("Popularity (TMDB popularity score)")
    ax.set_title("Popularity vs. Rating")
    return _save(fig, out_dir, "popularity_vs_rating")


def yearly_trends(yearly_df: DataFrame, out_dir: str) -> str:
    # This dataset's revenue by year, not an industry-wide trend.
    pdf = yearly_df.select("release_year", "total_revenue_musd").toPandas()
    fig, ax = plt.subplots(figsize=(9, 5))
    bars = ax.bar(pdf["release_year"].astype(str), pdf["total_revenue_musd"], color=ACCENT)

    for bar, v in zip(bars, pdf["total_revenue_musd"]):
        ax.annotate(f"{v:,.0f}", (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                    ha="center", va="bottom", fontsize=8, color="#333333")

    ax.set_xlabel("Release Year")
    ax.set_ylabel("Total Revenue (million USD)")
    ax.set_title("Total Box-Office Revenue by Release Year (this dataset)")
    plt.xticks(rotation=45)
    return _save(fig, out_dir, "yearly_trends")


def franchise_vs_standalone(compare_df: DataFrame, out_dir: str) -> str:
    # Small multiples (one subplot per metric) since revenue/ROI/rating
    # live on very different scales -- one bar chart wouldn't work.
    pdf = compare_df.toPandas()
    pdf["group"] = pdf["is_franchise"].map({True: "Franchise", False: "Standalone"})

    metrics = [
        ("mean_revenue_musd", "Mean Revenue\n(million USD)"),
        ("median_roi", "Median ROI"),
        ("mean_budget_musd", "Mean Budget\n(million USD)"),
        ("mean_popularity", "Mean Popularity\n(TMDB score)"),
        ("mean_rating", "Mean Rating\n(out of 10)"),
    ]
    colors = {"Franchise": ACCENT, "Standalone": ACCENT_B}

    fig, axes = plt.subplots(1, len(metrics), figsize=(18, 4.5))
    for ax, (col, label) in zip(axes, metrics):
        bars = ax.bar(pdf["group"], pdf[col], color=[colors[g] for g in pdf["group"]])
        ax.set_title(label, fontsize=10)
        for bar, v in zip(bars, pdf[col]):
            ax.annotate(f"{v:,.1f}", (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                        ha="center", va="bottom", fontsize=8)

    fig.suptitle("Franchise vs. Standalone Performance", y=1.03)
    return _save(fig, out_dir, "franchise_vs_standalone")


def build_all(clean_df: DataFrame, yearly_df: DataFrame,
              compare_df: DataFrame, out_dir: str) -> List[str]:
    """Generate every chart. One failing chart must not kill the run."""
    _apply_chart_style()
    jobs = [
        ("revenue_vs_budget", lambda: revenue_vs_budget(clean_df, out_dir)),
        ("roi_by_genre", lambda: roi_by_genre(clean_df, out_dir)),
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
