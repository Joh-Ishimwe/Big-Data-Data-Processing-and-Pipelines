-- ============================================================================
-- postgres_setup.sql
-- Creates the database objects the streaming pipeline writes to.
--
-- Run as a superuser (e.g. postgres):
--     psql -U postgres -f sql/postgres_setup.sql
-- Or, with docker compose running:
--     docker compose exec -T postgres psql -U postgres < sql/postgres_setup.sql
--
-- Safe to run more than once: every statement is IF NOT EXISTS / OR REPLACE.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1. Database and role
-- ---------------------------------------------------------------------------
-- CREATE DATABASE cannot run inside a transaction block, so it is commented
-- out here. docker-compose.yml creates the database for you. Uncomment if you
-- are setting up PostgreSQL by hand:
--
--   CREATE DATABASE ecommerce;
--   CREATE USER pipeline_user WITH PASSWORD 'change_me_in_real_life';
--   GRANT CONNECT ON DATABASE ecommerce TO pipeline_user;
--
-- Then reconnect to the ecommerce database before running the rest.

CREATE SCHEMA IF NOT EXISTS ecommerce;

-- ---------------------------------------------------------------------------
-- 2. Raw event table
-- ---------------------------------------------------------------------------
-- event_id is the PRIMARY KEY on purpose. Structured Streaming guarantees
-- at-least-once delivery to a foreachBatch sink, which means the same batch
-- can legitimately be written twice after a failure. A unique key plus
-- ON CONFLICT DO NOTHING turns "at least once" into "effectively exactly
-- once" -- this is the single most important design decision in the project.
CREATE TABLE IF NOT EXISTS ecommerce.user_events (
    event_id        UUID          PRIMARY KEY,
    user_id         INTEGER       NOT NULL,
    session_id      TEXT,
    event_type      TEXT          NOT NULL,
    product_id      TEXT          NOT NULL,
    category        TEXT,
    price           NUMERIC(12,2),
    quantity        INTEGER,
    revenue         NUMERIC(14,2),
    country         TEXT,
    device          TEXT,
    event_timestamp TIMESTAMPTZ   NOT NULL,
    ingested_at     TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    source_file     TEXT,
    batch_id        BIGINT
);

COMMENT ON TABLE  ecommerce.user_events IS 'One row per e-commerce user event. Idempotent on event_id.';
COMMENT ON COLUMN ecommerce.user_events.revenue IS 'price * quantity, computed in Spark. NULL for non-purchase events.';
COMMENT ON COLUMN ecommerce.user_events.batch_id IS 'Spark micro-batch that wrote the row. Useful when debugging a bad run.';

-- Indexes chosen from the queries the analytics team actually runs.
-- An index makes reads faster and writes slower, so only add ones you can justify.
CREATE INDEX IF NOT EXISTS idx_user_events_ts       ON ecommerce.user_events (event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_user_events_type_ts  ON ecommerce.user_events (event_type, event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_user_events_user     ON ecommerce.user_events (user_id);
CREATE INDEX IF NOT EXISTS idx_user_events_ingested ON ecommerce.user_events (ingested_at DESC);

-- ---------------------------------------------------------------------------
-- 3. Windowed aggregate table
-- ---------------------------------------------------------------------------
-- A late-arriving event can change a window that was already written, so this
-- table is UPSERTed (insert, or update if the key already exists) rather than
-- appended.
CREATE TABLE IF NOT EXISTS ecommerce.event_counts_by_minute (
    window_start  TIMESTAMPTZ NOT NULL,
    window_end    TIMESTAMPTZ NOT NULL,
    event_type    TEXT        NOT NULL,
    event_count   BIGINT      NOT NULL,
    unique_users  BIGINT,
    total_revenue NUMERIC(16,2),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, event_type)
);

-- ---------------------------------------------------------------------------
-- 4. Run / health table
-- ---------------------------------------------------------------------------
-- Written by the pipeline itself so you can answer "is it alive, and how fast
-- is it going?" with SQL instead of by reading log files.
CREATE TABLE IF NOT EXISTS ecommerce.pipeline_runs (
    run_id          TEXT        NOT NULL,
    batch_id        BIGINT      NOT NULL,
    rows_in         BIGINT,
    rows_written    BIGINT,
    rows_quarantined BIGINT,
    batch_duration_ms BIGINT,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, batch_id)
);

-- ---------------------------------------------------------------------------
-- 5. Grants: least privilege
-- ---------------------------------------------------------------------------
-- The pipeline user can read and write data. It cannot DROP anything.
GRANT USAGE ON SCHEMA ecommerce TO pipeline_user;
GRANT SELECT, INSERT, UPDATE ON ecommerce.user_events            TO pipeline_user;
GRANT SELECT, INSERT, UPDATE ON ecommerce.event_counts_by_minute TO pipeline_user;
GRANT SELECT, INSERT, UPDATE ON ecommerce.pipeline_runs          TO pipeline_user;

-- ---------------------------------------------------------------------------
-- 6. Convenience views for verification
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW ecommerce.v_recent_events AS
SELECT event_id, user_id, event_type, product_id, category,
       price, quantity, revenue, event_timestamp, ingested_at,
       EXTRACT(EPOCH FROM (ingested_at - event_timestamp)) AS end_to_end_latency_seconds
FROM   ecommerce.user_events
ORDER  BY ingested_at DESC
LIMIT  200;

CREATE OR REPLACE VIEW ecommerce.v_throughput_per_minute AS
SELECT date_trunc('minute', ingested_at) AS minute,
       COUNT(*)                          AS rows_written,
       ROUND(COUNT(*) / 60.0, 2)         AS rows_per_second
FROM   ecommerce.user_events
GROUP  BY 1
ORDER  BY 1 DESC;

GRANT SELECT ON ecommerce.v_recent_events         TO pipeline_user;
GRANT SELECT ON ecommerce.v_throughput_per_minute TO pipeline_user;
