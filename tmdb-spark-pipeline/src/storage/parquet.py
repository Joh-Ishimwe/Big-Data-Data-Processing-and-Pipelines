"""Reading and writing Parquet — the default storage format for this project.

Why Parquet and not CSV?
  - Columnar: reading 2 of 22 columns reads only those 2 columns off disk.
  - Typed: a date stays a date; CSV would hand you back a string.
  - Compressed: usually 5-10x smaller than the equivalent CSV.
"""
from __future__ import annotations

from typing import Any, Dict, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from src.monitoring.logging import get_logger
from src.utils.schemas import MOVIE_SCHEMA

log = get_logger(__name__)


def read_raw_json(spark: SparkSession, path: str) -> DataFrame:
    """Read the newline-delimited raw file with an explicit schema.

    mode=PERMISSIVE + a _corrupt_record column means a single malformed line
    is captured instead of blowing up the read.
    """
    # Build a NEW schema object. StructType.add() mutates in place, so calling
    # MOVIE_SCHEMA.add(...) twice in one session would append the column twice.
    schema = StructType(
        list(MOVIE_SCHEMA.fields) + [StructField("_corrupt_record", StringType(), True)]
    )
    df = (
        spark.read
        .schema(schema)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(path)
    )
    # Spark refuses to evaluate a query that only touches _corrupt_record
    # directly on a JSON source, so we materialise the read first.
    df = df.cache()
    corrupt = df.filter(df["_corrupt_record"].isNotNull()).count()
    if corrupt:
        log.warning("Corrupt raw records skipped",
                    extra={"context": {"count": corrupt, "path": path}})
    return df.filter(df["_corrupt_record"].isNull()).drop("_corrupt_record")


def write_parquet(df: DataFrame, path: str, mode: str = "overwrite",
                  partition_by: Optional[str] = None) -> str:
    """Write a DataFrame to Parquet.

    coalesce(1) is used deliberately: this dataset is tiny, and hundreds of
    small files ('the small files problem') hurt any downstream reader.
    Remove it the moment the data grows.
    """
    writer = df.coalesce(1).write.mode(mode)
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.parquet(path)
    # DEBUG, not INFO: the caller (daily_pipeline.transform) logs one summary
    # line for the whole stage -- this per-call detail belongs in the file.
    log.debug("Wrote parquet", extra={"context": {"path": path, "mode": mode}})
    return path


def read_parquet(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.parquet(path)


def write_report_csv(df: DataFrame, path: str) -> str:
    """Small human-readable outputs (KPI tables) go out as a single CSV."""
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)
    # DEBUG, not INFO: called once per report (17+ times a run) -- the caller
    # (daily_pipeline.analyse) logs one roll-up summary line instead.
    log.debug("Wrote csv report", extra={"context": {"path": path}})
    return path


def describe_dataset(df: DataFrame) -> Dict[str, Any]:
    """Cheap profile of a table, useful in logs and in the run report."""
    return {"row_count": df.count(), "column_count": len(df.columns),
            "columns": df.columns}
