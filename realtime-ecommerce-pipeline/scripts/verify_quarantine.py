#!/usr/bin/env python
"""Inspect the quarantine Iceberg table -- proof the metadata layer works.

Plain CSV files have no metadata layer: counting rows means opening every
file, a crash mid-write leaves a half-written table visible to readers, two
writers at once corrupt each other, a new column means rewriting everything,
and "what did this look like earlier" is unanswerable.

Iceberg fixes all five with a metadata layer (manifests + snapshots) next to
the data files. This script exercises it directly: fast count, a commit
history (one snapshot per micro-batch that quarantined a row), and a live
time-travel query.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.spark_streaming_to_postgres import (  # noqa: E402
    ICEBERG_CATALOG, ICEBERG_NAMESPACE, ICEBERG_TABLE,
    build_spark, load_config, setup_logging,
)


def main() -> int:
    setup_logging("WARN", None, as_json=False)
    cfg = load_config()
    table = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.{ICEBERG_TABLE}"

    spark = build_spark(cfg, with_jdbc=True)
    try:
        print(f"\nQuarantine table: {table}\n")

        if not spark.catalog.tableExists(table):
            print(f"No quarantine data yet ({table} does not exist).\n"
                  "Run the pipeline with generator.dirty_rate > 0 first.")
            return 1

        total = spark.sql(f"SELECT COUNT(*) c FROM {table}").collect()[0]["c"]
        print(f"Total quarantined rows: {total}")

        print("\nBy reason:")
        spark.sql(f"""
            SELECT reject_reason, COUNT(*) AS rows
            FROM   {table}
            GROUP  BY reject_reason
            ORDER  BY rows DESC
        """).show(truncate=False)

        print("Snapshot history (one row per micro-batch that quarantined data):")
        snapshots = spark.sql(f"""
            SELECT snapshot_id, committed_at, operation,
                   summary['added-records'] AS rows_added
            FROM   {table}.snapshots
        """).cache()
        snapshots.orderBy("committed_at", ascending=False).show(20, truncate=False)

        ids_by_time = [r["snapshot_id"] for r in
                       snapshots.orderBy("committed_at").select("snapshot_id").collect()]
        if len(ids_by_time) > 1:
            earliest = ids_by_time[0]
            then_count = spark.sql(
                f"SELECT COUNT(*) c FROM {table} VERSION AS OF {earliest}"
            ).collect()[0]["c"]
            print(f"\nTime travel: snapshot {earliest} had {then_count} rows "
                  f"(now: {total}).")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
