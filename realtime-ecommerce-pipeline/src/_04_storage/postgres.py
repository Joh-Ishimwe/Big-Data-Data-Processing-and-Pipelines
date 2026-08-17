"""Writing to PostgreSQL, idempotently and with retries.

THE CENTRAL PROBLEM
-------------------
Structured Streaming gives a foreachBatch sink **at-least-once** delivery. If
the job crashes after writing batch 7 to Postgres but before recording that
batch 7 succeeded, it will replay batch 7 on restart. A plain INSERT would
duplicate every row.

THE FIX
-------
Give the table a primary key (event_id) and write with
`INSERT ... ON CONFLICT DO NOTHING`. Replaying then becomes harmless. This
turns at-least-once delivery into effectively-exactly-once storage, and it is
the difference between a demo and a pipeline you can trust.

Spark's built-in JDBC writer cannot do ON CONFLICT, so each partition opens a
psycopg2 connection and uses execute_values -- fast (one round trip per
thousand rows) and conflict-aware.
"""
from __future__ import annotations

import random
import time
from typing import Any, Dict, Iterable, List, Sequence

import psycopg2
from psycopg2 import OperationalError, extras
from psycopg2.errors import (  # type: ignore[attr-defined]
    CheckViolation, InvalidTextRepresentation, NotNullViolation, UndefinedTable,
)

from src._06_monitoring.logging import get_logger

log = get_logger(__name__)

# Transient: the database is momentarily unreachable or busy. Retry.
TRANSIENT_DB_ERRORS = (OperationalError, psycopg2.InterfaceError)
# Permanent: the statement itself is wrong. Retrying changes nothing.
PERMANENT_DB_ERRORS = (UndefinedTable, NotNullViolation, CheckViolation,
                       InvalidTextRepresentation, psycopg2.ProgrammingError)


class PermanentDBError(Exception):
    """A write that will never succeed as written."""


def connection_kwargs(cfg: Dict[str, Any]) -> Dict[str, Any]:
    pg = cfg["postgres"]
    return {
        "host": pg["host"], "port": pg["port"], "dbname": pg["database"],
        "user": pg["user"], "password": pg["password"],
        # Without connect_timeout a dead host hangs the executor indefinitely.
        "connect_timeout": pg.get("connect_timeout", 10),
    }


def _with_retry(operation, max_retries: int, backoff_base: float,
                backoff_max: float, description: str):
    """Run `operation`, retrying only on transient database errors."""
    attempt = 0
    while True:
        try:
            return operation()
        except PERMANENT_DB_ERRORS as exc:
            log.error("Permanent database error; not retrying",
                      extra={"context": {"op": description, "error": str(exc)}})
            raise PermanentDBError(str(exc)) from exc
        except TRANSIENT_DB_ERRORS as exc:
            attempt += 1
            if attempt > max_retries:
                log.error("Database retries exhausted",
                          extra={"context": {"op": description, "attempts": attempt,
                                             "error": str(exc)}})
                raise
            wait = min(backoff_base * (2 ** (attempt - 1)), backoff_max)
            wait += random.uniform(0, wait * 0.1)   # jitter
            log.warning("Transient database error; retrying",
                        extra={"context": {"op": description, "attempt": attempt,
                                           "sleep_seconds": round(wait, 2),
                                           "error": str(exc)}})
            time.sleep(wait)


def _upsert(conn_kwargs: Dict[str, Any], sql: str, rows: Sequence[tuple],
            page_size: int, retry_cfg: Dict[str, Any], description: str) -> int:
    def operation() -> int:
        with psycopg2.connect(**conn_kwargs) as conn:
            with conn.cursor() as cur:
                extras.execute_values(cur, sql, rows, page_size=page_size)
            conn.commit()
        return len(rows)

    return _with_retry(operation, retry_cfg["max_retries"],
                       retry_cfg["backoff_base"], retry_cfg["backoff_max"],
                       description)


# --------------------------------------------------------------------- #
# Row writers, called from inside foreachPartition on the executors
# --------------------------------------------------------------------- #
def write_events_partition(rows: Iterable[Any], conn_kwargs: Dict[str, Any],
                           table: str, page_size: int,
                           retry_cfg: Dict[str, Any]) -> None:
    """Insert one partition of clean events. Duplicates are ignored."""
    values: List[tuple] = [
        (r.event_id, r.user_id, r.session_id, r.event_type, r.product_id,
         r.category, r.price, r.quantity, r.revenue, r.country, r.device,
         r.event_timestamp, r.ingested_at, r.source_file, r.batch_id)
        for r in rows
    ]
    if not values:
        return

    sql = f"""
        INSERT INTO {table} (
            event_id, user_id, session_id, event_type, product_id, category,
            price, quantity, revenue, country, device, event_timestamp,
            ingested_at, source_file, batch_id
        ) VALUES %s
        ON CONFLICT (event_id) DO NOTHING
    """
    _upsert(conn_kwargs, sql, values, page_size, retry_cfg, f"insert into {table}")


def write_aggregates_partition(rows: Iterable[Any], conn_kwargs: Dict[str, Any],
                               table: str, page_size: int,
                               retry_cfg: Dict[str, Any]) -> None:
    """Upsert windowed aggregates.

    DO UPDATE, not DO NOTHING: a late event legitimately changes a window that
    was already written, so the newer number must win.
    """
    values = [
        (r.window_start, r.window_end, r.event_type, r.event_count,
         r.unique_users, r.total_revenue)
        for r in rows
    ]
    if not values:
        return

    sql = f"""
        INSERT INTO {table} (
            window_start, window_end, event_type, event_count,
            unique_users, total_revenue
        ) VALUES %s
        ON CONFLICT (window_start, event_type) DO UPDATE SET
            window_end    = EXCLUDED.window_end,
            event_count   = EXCLUDED.event_count,
            unique_users  = EXCLUDED.unique_users,
            total_revenue = EXCLUDED.total_revenue,
            updated_at    = NOW()
    """
    _upsert(conn_kwargs, sql, values, page_size, retry_cfg, f"upsert into {table}")


# --------------------------------------------------------------------- #
# Driver-side helpers
# --------------------------------------------------------------------- #
def record_batch_metrics(cfg: Dict[str, Any], run_id: str, batch_id: int,
                         rows_in: int, rows_written: int, rows_quarantined: int,
                         duration_ms: int) -> None:
    """Write one row per micro-batch so health is queryable in SQL.

    Monitoring must never break the pipeline: if this insert fails, log it and
    carry on. Losing a metric is annoying; losing the data is not acceptable.
    """
    pg = cfg["postgres"]
    table = f"{pg['schema']}.{pg['runs_table']}"
    sql = f"""
        INSERT INTO {table} (run_id, batch_id, rows_in, rows_written,
                             rows_quarantined, batch_duration_ms)
        VALUES %s
        ON CONFLICT (run_id, batch_id) DO UPDATE SET
            rows_in = EXCLUDED.rows_in,
            rows_written = EXCLUDED.rows_written,
            rows_quarantined = EXCLUDED.rows_quarantined,
            batch_duration_ms = EXCLUDED.batch_duration_ms
    """
    try:
        _upsert(connection_kwargs(cfg), sql,
                [(run_id, batch_id, rows_in, rows_written, rows_quarantined,
                  duration_ms)],
                page_size=1,
                retry_cfg={"max_retries": 1, "backoff_base": 0.5, "backoff_max": 2},
                description="record batch metrics")
    except Exception as exc:  # noqa: BLE001 - monitoring is best-effort
        log.warning("Could not record batch metrics",
                    extra={"context": {"error": str(exc)}})


def check_connection(cfg: Dict[str, Any]) -> bool:
    """Fail fast at startup instead of at the first micro-batch.

    A streaming job that starts happily and only discovers at batch 1 that the
    database is unreachable has already told the operator "everything is fine".
    """
    try:
        with psycopg2.connect(**connection_kwargs(cfg)) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        log.info("PostgreSQL connection OK",
                 extra={"context": {"host": cfg["postgres"]["host"],
                                    "database": cfg["postgres"]["database"]}})
        return True
    except Exception as exc:  # noqa: BLE001
        log.error("Cannot connect to PostgreSQL", exc_info=True,
                  extra={"context": {"error": str(exc)}})
        return False


def table_count(cfg: Dict[str, Any], table: str) -> int:
    with psycopg2.connect(**connection_kwargs(cfg)) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            return cur.fetchone()[0]
