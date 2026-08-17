-- Queries for checking the pipeline is doing what you think it is.
-- Run these while the stream is running.

-- 1. Is anything arriving at all?
SELECT COUNT(*) AS total_events FROM ecommerce.user_events;

-- 2. Is it still arriving RIGHT NOW? (should keep climbing)
SELECT COUNT(*) AS last_60_seconds
FROM   ecommerce.user_events
WHERE  ingested_at > NOW() - INTERVAL '60 seconds';

-- 3. End-to-end latency: event creation -> row visible in Postgres.
SELECT ROUND(AVG(EXTRACT(EPOCH FROM (ingested_at - event_timestamp)))::numeric, 2) AS avg_seconds,
       ROUND(MAX(EXTRACT(EPOCH FROM (ingested_at - event_timestamp)))::numeric, 2) AS max_seconds,
       COUNT(*) AS sample_rows
FROM   ecommerce.user_events
WHERE  ingested_at > NOW() - INTERVAL '5 minutes';

-- 4. Throughput.
SELECT * FROM ecommerce.v_throughput_per_minute LIMIT 10;

-- 5. Duplicates check -- must return zero rows. If it does not, idempotency
--    is broken.
SELECT event_id, COUNT(*)
FROM   ecommerce.user_events
GROUP  BY event_id HAVING COUNT(*) > 1;

-- 6. Are the transformations right? revenue must equal price * quantity
--    for purchases, and be NULL for views.
SELECT event_type,
       COUNT(*) AS rows,
       COUNT(*) FILTER (WHERE revenue IS NULL) AS null_revenue,
       COUNT(*) FILTER (WHERE event_type = 'purchase'
                        AND revenue IS DISTINCT FROM ROUND(price * quantity, 2)) AS bad_revenue
FROM   ecommerce.user_events
GROUP  BY event_type;

-- 7. Aggregate table health.
SELECT * FROM ecommerce.event_counts_by_minute ORDER BY window_start DESC LIMIT 20;

-- 8. Per-batch performance, straight from the pipeline.
SELECT batch_id, rows_in, rows_written, rows_quarantined, batch_duration_ms,
       ROUND(rows_written / NULLIF(batch_duration_ms, 0)::numeric * 1000, 1) AS rows_per_second
FROM   ecommerce.pipeline_runs
ORDER  BY recorded_at DESC LIMIT 20;
