#!/usr/bin/env python
"""Run the verification queries and print a health report.

Use this to answer "is the pipeline actually working?" without opening psql.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import psycopg2  # noqa: E402

from src._06_monitoring.logging import setup_logging  # noqa: E402
from src._04_storage.postgres import connection_kwargs  # noqa: E402
from src._01_utils.config import load_config  # noqa: E402

CHECKS = [
    ("Total events stored",
     "SELECT COUNT(*) FROM ecommerce.user_events"),
    ("Events in the last 60 seconds",
     "SELECT COUNT(*) FROM ecommerce.user_events "
     "WHERE ingested_at > NOW() - INTERVAL '60 seconds'"),
    ("Duplicate event_ids (must be 0)",
     "SELECT COUNT(*) FROM (SELECT event_id FROM ecommerce.user_events "
     "GROUP BY event_id HAVING COUNT(*) > 1) d"),
    ("Avg end-to-end latency, seconds",
     "SELECT ROUND(AVG(EXTRACT(EPOCH FROM (ingested_at - event_timestamp)))::numeric, 2) "
     "FROM ecommerce.user_events WHERE ingested_at > NOW() - INTERVAL '5 minutes'"),
    ("Purchases with wrong revenue (must be 0)",
     "SELECT COUNT(*) FROM ecommerce.user_events WHERE event_type = 'purchase' "
     "AND revenue IS DISTINCT FROM ROUND(price * quantity, 2)"),
    ("Non-purchases with revenue set (must be 0)",
     "SELECT COUNT(*) FROM ecommerce.user_events "
     "WHERE event_type <> 'purchase' AND revenue IS NOT NULL"),
    ("Aggregate windows stored",
     "SELECT COUNT(*) FROM ecommerce.event_counts_by_minute"),
    ("Micro-batches recorded",
     "SELECT COUNT(*) FROM ecommerce.pipeline_runs"),
    ("Avg batch duration, ms",
     "SELECT ROUND(AVG(batch_duration_ms)::numeric, 1) FROM ecommerce.pipeline_runs"),
]


def main() -> int:
    setup_logging("INFO", None, as_json=False)
    cfg = load_config()
    try:
        with psycopg2.connect(**connection_kwargs(cfg)) as conn:
            with conn.cursor() as cur:
                print(f"\n{'Check':<45} {'Result':>12}")
                print("-" * 58)
                for label, sql in CHECKS:
                    cur.execute(sql)
                    value = cur.fetchone()[0]
                    print(f"{label:<45} {str(value):>12}")
                print()
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"Could not run verification: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
