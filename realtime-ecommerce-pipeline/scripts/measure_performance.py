#!/usr/bin/env python
"""Measure throughput and latency, and write the numbers to a JSON file.

The point of this script is that performance claims in the report are
reproducible: anyone can re-run it and get their own numbers rather than
trusting yours.
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import psycopg2  # noqa: E402

from scripts.spark_streaming_to_postgres import (  # noqa: E402
    connection_kwargs, load_config, setup_logging,
)


def sample(cfg, seconds: int = 60) -> dict:
    """Count rows now, wait, count again. The difference is throughput."""
    with psycopg2.connect(**connection_kwargs(cfg)) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM ecommerce.user_events")
            start_count = cur.fetchone()[0]
            start_time = time.time()

            print(f"Sampling for {seconds}s (starting at {start_count} rows)...")
            time.sleep(seconds)

            cur.execute("SELECT COUNT(*) FROM ecommerce.user_events")
            end_count = cur.fetchone()[0]
            elapsed = time.time() - start_time

            # p50 is the fair "is the pipeline fast" number: the generator
            # backdates ~half of events on purpose (late mobile data), which
            # skews mean/p95 toward "how late is this data", not speed --
            # more than half of events have zero backdating, so the median
            # still lands on real processing time.
            cur.execute("""
                SELECT ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (
                           ORDER BY EXTRACT(EPOCH FROM (ingested_at - event_timestamp)))::numeric, 3),
                       ROUND(AVG(EXTRACT(EPOCH FROM (ingested_at - event_timestamp)))::numeric, 3),
                       ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (
                           ORDER BY EXTRACT(EPOCH FROM (ingested_at - event_timestamp)))::numeric, 3),
                       COUNT(*)
                FROM   ecommerce.user_events
                WHERE  ingested_at > NOW() - INTERVAL '5 minutes'
            """)
            p50_latency, avg_latency, p95_latency, sample_rows = cur.fetchone()

            cur.execute("""
                SELECT ROUND(AVG(batch_duration_ms)::numeric, 1),
                       MAX(batch_duration_ms),
                       ROUND(AVG(rows_written)::numeric, 1)
                FROM   ecommerce.pipeline_runs
                WHERE  recorded_at > NOW() - INTERVAL '10 minutes'
            """)
            avg_batch_ms, max_batch_ms, avg_rows_per_batch = cur.fetchone()

    rows_added = end_count - start_count
    return {
        "sample_seconds": round(elapsed, 1),
        "rows_at_start": start_count,
        "rows_at_end": end_count,
        "rows_added": rows_added,
        "throughput_rows_per_second": round(rows_added / elapsed, 2) if elapsed else 0,
        "p50_latency_seconds": float(p50_latency or 0),   # fair speed number, see above
        "mean_latency_seconds": float(avg_latency or 0),  # context only, inflated by backdating
        "p95_latency_seconds": float(p95_latency or 0),
        "latency_sample_rows": sample_rows,
        "avg_batch_duration_ms": float(avg_batch_ms or 0),
        "max_batch_duration_ms": int(max_batch_ms or 0),
        "avg_rows_per_batch": float(avg_rows_per_batch or 0),
    }


def main() -> int:
    setup_logging("INFO", None, as_json=False)
    cfg = load_config()
    seconds = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    try:
        result = sample(cfg, seconds)
    except Exception as exc:  # noqa: BLE001
        print(f"Measurement failed: {exc}", file=sys.stderr)
        return 1

    out = Path("logs") / "performance_sample.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    print(f"\nSaved to {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
