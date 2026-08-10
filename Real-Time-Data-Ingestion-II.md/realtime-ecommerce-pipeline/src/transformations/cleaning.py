"""Cast, validate and enrich the raw string events.

Everything arrives as a string. Here we turn it into typed data and split the
stream into two: rows that are trustworthy, and rows that are not.

The key idea is that a bad row is not deleted, it is *routed*. Deleting it
loses the evidence; crashing on it loses the other 199 good rows in the file.
Routing it to a quarantine table gives you both the good data and a record of
what went wrong.
"""
from __future__ import annotations

from typing import Tuple

from pyspark.sql import DataFrame, functions as F

from src.utils.constants import (
    EVENT_TYPES, MAX_PRICE, MAX_QUANTITY, MIN_PRICE, MIN_QUANTITY,
    REVENUE_EVENT_TYPES,
)

TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"


def cast_columns(df: DataFrame) -> DataFrame:
    """String -> real types. Unconvertible values become null, not exceptions.

    Spark's cast() never throws on bad data; it returns null. That is what we
    want here, because the null is then caught by the validation step below and
    reported, rather than aborting the micro-batch.
    """
    return (
        df
        .withColumn("user_id", F.col("user_id").cast("int"))
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("event_timestamp",
                    F.to_timestamp(F.col("event_timestamp"), TIMESTAMP_FORMAT))
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .withColumn("category", F.lower(F.trim(F.col("category"))))
        .withColumn("country", F.upper(F.trim(F.col("country"))))
        .withColumn("device", F.lower(F.trim(F.col("device"))))
    )


def add_validation_flag(df: DataFrame) -> DataFrame:
    """Attach a human-readable reason to every row that fails a rule.

    One column, `reject_reason`: null means the row is good. Building it as a
    chain of when() clauses means the first failing rule is the one reported,
    which keeps the quarantine table readable.
    """
    return df.withColumn(
        "reject_reason",
        F.when(F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""),
               F.lit("missing_event_id"))
         .when(F.col("user_id").isNull(), F.lit("invalid_user_id"))
         .when(F.col("product_id").isNull() | (F.trim(F.col("product_id")) == ""),
               F.lit("missing_product_id"))
         .when(F.col("event_timestamp").isNull(), F.lit("invalid_timestamp"))
         .when(~F.col("event_type").isin(EVENT_TYPES), F.lit("unknown_event_type"))
         .when(F.col("price").isNull(), F.lit("invalid_price"))
         .when(~F.col("price").between(MIN_PRICE, MAX_PRICE),
               F.lit("price_out_of_range"))
         .when(F.col("quantity").isNull(), F.lit("invalid_quantity"))
         .when(~F.col("quantity").between(MIN_QUANTITY, MAX_QUANTITY),
               F.lit("quantity_out_of_range"))
         .when(F.col("event_timestamp") > F.current_timestamp() + F.expr("INTERVAL 1 HOUR"),
               F.lit("timestamp_in_future"))
         .otherwise(F.lit(None).cast("string")),
    )


def enrich(df: DataFrame, batch_id: int = -1) -> DataFrame:
    """Add the derived and lineage columns.

    revenue is only meaningful for a purchase; a 'view' with revenue 0 would
    quietly drag down every average revenue calculation downstream, so it is
    null instead.

    input_file_name() records which CSV a row came from -- the cheapest
    debugging tool in the whole pipeline.
    """
    return (
        df
        .withColumn(
            "revenue",
            F.when(F.col("event_type").isin(REVENUE_EVENT_TYPES),
                   F.round(F.col("price") * F.col("quantity"), 2))
             .otherwise(F.lit(None).cast("double")),
        )
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
        .withColumn("batch_id", F.lit(batch_id).cast("long"))
    )


def clean_events(df: DataFrame, batch_id: int = -1) -> DataFrame:
    """Full cleaning chain, still carrying both good and bad rows."""
    return df.transform(cast_columns).transform(add_validation_flag) \
             .transform(lambda d: enrich(d, batch_id))


def split_valid_invalid(df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Fork the stream: (good rows, quarantined rows).

    Note both DataFrames come from the same parent. In a streaming batch you
    should cache() that parent before splitting, or Spark recomputes the whole
    chain twice. That is done in the pipeline layer.
    """
    valid = df.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    invalid = df.filter(F.col("reject_reason").isNotNull())
    return valid, invalid


def deduplicate(df: DataFrame, watermark_delay: str = "2 minutes") -> DataFrame:
    """Drop repeat event_ids seen within the watermark window.

    dropDuplicates on a stream keeps every seen key in state forever unless you
    give it a watermark -- memory grows without bound and the job eventually
    dies. The watermark tells Spark: after this much time, forget old keys.

    This handles duplicates WITHIN the stream. Duplicates caused by a batch
    being retried after failure are handled separately, by the ON CONFLICT
    clause on the database side.
    """
    return (df.withWatermark("event_timestamp", watermark_delay)
              .dropDuplicates(["event_id", "event_timestamp"]))
