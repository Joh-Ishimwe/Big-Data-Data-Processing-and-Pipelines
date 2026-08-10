"""Streaming aggregations: the numbers the business actually looks at.

The central concept here is **event time vs processing time**.

Processing time = when Spark happened to see the row.
Event time      = when the thing actually happened, per the payload.

A phone that was offline for 40 seconds sends its events late. If you group by
processing time, that purchase lands in the wrong minute and every dashboard
is subtly wrong. If you group by event time, it lands correctly -- but Spark
must then keep old windows open, waiting for stragglers. A **watermark** is
your answer to "how long do I wait?". Events later than the watermark are
dropped, and the window can finally be closed and written out.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, functions as F


def counts_by_window(df: DataFrame, window_duration: str = "1 minute",
                     watermark_delay: str = "2 minutes") -> DataFrame:
    """Events, unique users and revenue per (time window, event type)."""
    return (
        df.withWatermark("event_timestamp", watermark_delay)
          .groupBy(
              F.window(F.col("event_timestamp"), window_duration),
              F.col("event_type"),
          )
          .agg(
              F.count("*").alias("event_count"),
              F.approx_count_distinct("user_id").alias("unique_users"),
              F.round(F.sum(F.coalesce(F.col("revenue"), F.lit(0.0))), 2)
               .alias("total_revenue"),
          )
          .select(
              F.col("window.start").alias("window_start"),
              F.col("window.end").alias("window_end"),
              F.col("event_type"),
              F.col("event_count"),
              F.col("unique_users"),
              F.col("total_revenue"),
          )
    )


def revenue_by_category(df: DataFrame, window_duration: str = "1 minute",
                        watermark_delay: str = "2 minutes") -> DataFrame:
    """Revenue per category per window. Purchases only."""
    return (
        df.filter(F.col("revenue").isNotNull())
          .withWatermark("event_timestamp", watermark_delay)
          .groupBy(F.window(F.col("event_timestamp"), window_duration),
                   F.col("category"))
          .agg(F.round(F.sum("revenue"), 2).alias("total_revenue"),
               F.count("*").alias("purchase_count"))
          .select(F.col("window.start").alias("window_start"),
                  F.col("window.end").alias("window_end"),
                  "category", "total_revenue", "purchase_count")
    )


def batch_latency_stats(df: DataFrame) -> DataFrame:
    """Per-batch latency: event creation -> the moment Spark processed it.

    This is measured inside the pipeline rather than guessed afterwards. It is
    the single most useful number for answering "is the stream keeping up?".
    """
    latency = F.col("ingested_at").cast("double") - F.col("event_timestamp").cast("double")
    return df.select(
        F.count("*").alias("rows"),
        F.round(F.avg(latency), 3).alias("avg_latency_seconds"),
        F.round(F.max(latency), 3).alias("max_latency_seconds"),
        F.round(F.expr("percentile_approx(" +
                       "CAST(ingested_at AS double) - CAST(event_timestamp AS double), 0.95)"),
                3).alias("p95_latency_seconds"),
    )
