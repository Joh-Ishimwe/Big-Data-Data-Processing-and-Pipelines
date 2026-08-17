"""Tests for the database layer -- no real PostgreSQL needed.

We fake psycopg2 so the tests are fast and deterministic. What is being tested
is our retry and error-classification decisions, not psycopg2 itself.
"""
from __future__ import annotations

import psycopg2
import pytest
from psycopg2.errors import UndefinedTable  # type: ignore[attr-defined]

from src._04_storage import postgres as pg


RETRY = {"max_retries": 2, "backoff_base": 0.01, "backoff_max": 0.02}


def test_connection_kwargs_include_a_timeout(cfg):
    kwargs = pg.connection_kwargs(cfg)
    assert kwargs["connect_timeout"] == 1
    assert kwargs["dbname"] == "ecommerce"


def test_operational_error_is_retried_then_raised():
    calls = {"n": 0}

    def failing():
        calls["n"] += 1
        raise psycopg2.OperationalError("server closed the connection")

    with pytest.raises(psycopg2.OperationalError):
        pg._with_retry(failing, RETRY["max_retries"], RETRY["backoff_base"],
                       RETRY["backoff_max"], "test")
    assert calls["n"] == RETRY["max_retries"] + 1   # first attempt + retries


def test_undefined_table_is_not_retried():
    calls = {"n": 0}

    def failing():
        calls["n"] += 1
        raise UndefinedTable("relation does not exist")

    with pytest.raises(pg.PermanentDBError):
        pg._with_retry(failing, RETRY["max_retries"], RETRY["backoff_base"],
                       RETRY["backoff_max"], "test")
    assert calls["n"] == 1   # tried exactly once


def test_recovers_after_one_transient_failure():
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] == 1:
            raise psycopg2.OperationalError("temporary blip")
        return "ok"

    assert pg._with_retry(flaky, RETRY["max_retries"], RETRY["backoff_base"],
                          RETRY["backoff_max"], "test") == "ok"
    assert calls["n"] == 2


def test_empty_partition_does_no_work(monkeypatch):
    """An empty partition must not open a database connection at all."""
    def explode(*_a, **_k):
        raise AssertionError("connect() should not have been called")

    monkeypatch.setattr(psycopg2, "connect", explode)
    pg.write_events_partition([], {}, "t", 100, RETRY)
    pg.write_aggregates_partition([], {}, "t", 100, RETRY)


def test_insert_sql_is_idempotent(monkeypatch):
    """The generated SQL must contain ON CONFLICT, or replays duplicate rows."""
    captured = {}

    def fake_upsert(conn_kwargs, sql, rows, page_size, retry_cfg, description):
        captured["sql"] = sql
        return len(rows)

    monkeypatch.setattr(pg, "_upsert", fake_upsert)

    class Row:
        def __init__(self):
            for field in ("event_id", "user_id", "session_id", "event_type",
                          "product_id", "category", "price", "quantity",
                          "revenue", "country", "device", "event_timestamp",
                          "ingested_at", "source_file", "batch_id"):
                setattr(self, field, None)

    pg.write_events_partition([Row()], {}, "ecommerce.user_events", 100, RETRY)
    assert "ON CONFLICT (event_id) DO NOTHING" in captured["sql"]


def test_aggregate_sql_updates_on_conflict(monkeypatch):
    """Aggregates must UPDATE, not DO NOTHING -- late data changes a window."""
    captured = {}

    def fake_upsert(conn_kwargs, sql, rows, page_size, retry_cfg, description):
        captured["sql"] = sql
        return len(rows)

    monkeypatch.setattr(pg, "_upsert", fake_upsert)

    class Row:
        def __init__(self):
            for field in ("window_start", "window_end", "event_type",
                          "event_count", "unique_users", "total_revenue"):
                setattr(self, field, None)

    pg.write_aggregates_partition([Row()], {}, "t", 100, RETRY)
    assert "DO UPDATE" in captured["sql"]
