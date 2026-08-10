# Test Plan

Two layers. **Automated tests** (`pytest`, 37 of them) run without a database
and cover logic. **Manual tests** cover the things automation cannot easily
check — that the system behaves correctly while running, under failure.

Fill in the "Actual" column when you run these. An empty Actual column means
the test was not run, not that it passed.

---

## A. Automated tests

```bash
pytest -q
```

Result at time of writing: **37 passed**.

| File | Tests | What it protects |
|---|---|---|
| `test_generator.py` | 7 | CSV shape, reproducible seeds, no leftover `.tmp_` files, dirty-rate control |
| `test_cleaning.py` | 14 | Every corruption type is caught with the right reason; types cast; revenue rules |
| `test_business_rules.py` | 4 | Event-time windowing, revenue sums, null handling, window boundaries |
| `test_postgres_writer.py` | 7 | Retry on transient errors, no retry on permanent ones, `ON CONFLICT` present |
| `test_streaming_integration.py` | 4 | Stream detects new files while running, rejects bad rows, honours checkpoints, ignores partial files |

Three tests deserve calling out, because they check the properties most likely
to be broken and least likely to be noticed:

- `test_insert_sql_is_idempotent` — asserts the generated SQL contains
  `ON CONFLICT (event_id) DO NOTHING`. Without it, every replayed batch
  duplicates rows.
- `test_checkpoint_prevents_reprocessing` — starts a stream, stops it, restarts
  it against the same files and checkpoint, and asserts the row count did not
  move.
- `test_partial_file_is_ignored_until_renamed` — writes a `.tmp_` file and
  asserts the stream ignores it.

---

## B. Manual test cases

### TC-01 — CSV files are generated correctly

**Steps**
```bash
python data_generator.py --files 3 --rows 100 --interval 1
ls -la data/raw/incoming/
head -3 data/raw/incoming/events_*.csv
```
**Expected** — 3 files named `events_<timestamp>.csv`; each has a header plus
100 rows; the 11 columns are `event_id ... event_timestamp`; no `.tmp_` files
remain.

**Actual** — _______________  **Pass / Fail** — _____

---

### TC-02 — Spark detects new files while it is running

**Steps**
1. Terminal 1: `python spark_streaming_to_postgres.py`
2. Wait for "Streaming started".
3. Terminal 2: `python data_generator.py --files 1 --rows 50`
4. Watch Terminal 1.

**Expected** — Within one trigger interval (10s) a `Batch written to
PostgreSQL` log line appears with `rows_in: 50`. No restart required.

**Actual** — _______________  **Pass / Fail** — _____

---

### TC-03 — Transformations are correct

**Steps**
```sql
SELECT event_type, COUNT(*),
       COUNT(*) FILTER (WHERE revenue IS NULL) AS null_revenue,
       COUNT(*) FILTER (WHERE event_type='purchase'
                        AND revenue IS DISTINCT FROM ROUND(price*quantity,2)) AS bad
FROM ecommerce.user_events GROUP BY event_type;
```
**Expected** — `bad` is 0 for every row. Every non-purchase type has
`null_revenue` equal to its total count (revenue is null, not zero). Purchases
have `null_revenue` 0.

**Actual** — _______________  **Pass / Fail** — _____

---

### TC-04 — Data reaches PostgreSQL without errors

**Steps**
```bash
python scripts/verify_postgres.py
```
**Expected** — "Total events stored" is non-zero and climbing between runs;
"Duplicate event_ids" is 0; no ERROR lines in `logs/pipeline.log`.

**Actual** — _______________  **Pass / Fail** — _____

---

### TC-05 — Bad rows are quarantined, not dropped and not fatal

**Steps**
```bash
python data_generator.py --files 2 --rows 200 --dirty-rate 0.30
# with the stream running
ls data/raw/quarantine/
cat data/raw/quarantine/batch_id=*/part-*.csv | head -5
```
**Expected** — The stream does not crash. Roughly 30% of rows appear under
`data/raw/quarantine/` with a populated `reject_reason` column. Good rows from
the same files still reach `user_events`.

**Actual** — _______________  **Pass / Fail** — _____

---

### TC-06 — Restart does not duplicate data (idempotency)

This is the single most important manual test.

**Steps**
1. Let the pipeline run until `SELECT COUNT(*) FROM ecommerce.user_events;`
   shows, say, 1,000.
2. Kill the streaming job hard: `Ctrl+C`, or `kill -9` the process.
3. Restart it: `python spark_streaming_to_postgres.py`
4. Re-run the duplicate check.

**Expected** — Zero duplicate `event_id`s. The count does not jump backwards or
double.

```sql
SELECT event_id, COUNT(*) FROM ecommerce.user_events
GROUP BY event_id HAVING COUNT(*) > 1;   -- must return no rows
```

**Actual** — _______________  **Pass / Fail** — _____

---

### TC-07 — Checkpoint resumption

**Steps**
1. Note the row count. Stop the streaming job.
2. Generate 3 more files while it is stopped.
3. Restart the job.

**Expected** — Only the 3 new files are processed. Files consumed before the
stop are not read again.

**Actual** — _______________  **Pass / Fail** — _____

---

### TC-08 — Database outage is survived

**Steps**
1. With everything running: `docker compose stop postgres`
2. Watch the logs for ~30 seconds.
3. `docker compose start postgres`

**Expected** — Warning lines: "Transient database error; retrying" with
increasing sleep values. After the database returns, batches resume and no
events are lost (the checkpoint has not advanced past the failed batch).

**Actual** — _______________  **Pass / Fail** — _____

---

### TC-09 — Wrong credentials fail fast

**Steps** — Set a wrong `POSTGRES_PASSWORD` in `.env` and start the job.

**Expected** — The job refuses to start, with a clear "Cannot connect to
PostgreSQL" error. It must NOT start, report healthy, and only fail at the
first micro-batch.

**Actual** — _______________  **Pass / Fail** — _____

---

### TC-10 — Windowed aggregates are correct

**Steps**
```sql
SELECT window_start, event_type, event_count
FROM   ecommerce.event_counts_by_minute
ORDER  BY window_start DESC LIMIT 10;

-- Cross-check one window against the raw table
SELECT COUNT(*) FROM ecommerce.user_events
WHERE  event_type = 'view'
AND    event_timestamp >= '<window_start>' AND event_timestamp < '<window_end>';
```
**Expected** — The two counts match. Windows are exactly 60 seconds. Recent
windows may still be updating (that is the watermark doing its job); compare a
window at least 3 minutes old.

**Actual** — _______________  **Pass / Fail** — _____

---

### TC-11 — Backlog handling

**Steps**
1. Stop the streaming job. 2. `python data_generator.py --files 50 --rows 1000 --interval 0`
3. Start the streaming job and watch.

**Expected** — Files are drained in batches of at most 5 (`maxFilesPerTrigger`),
not in one enormous batch. Memory stays stable. All 50,000 rows eventually
arrive.

**Actual** — _______________  **Pass / Fail** — _____

---

### TC-12 — Performance is within expectations

**Steps** — `python scripts/measure_performance.py 60` with both processes
running.

**Expected** — Throughput comfortably above the generator's rate; average
end-to-end latency under ~15 seconds with a 10-second trigger. See
`performance_metrics.md` for the reasoning behind those numbers.

**Actual** — _______________  **Pass / Fail** — _____

---

## Test coverage gaps (stated honestly)

- No test for PostgreSQL running out of disk.
- No test for a schema change in the incoming CSV (a new column would be
  ignored by the explicit schema — arguably correct, but untested).
- The aggregate stream's watermark behaviour with genuinely late data is tested
  in unit form only, not end to end.
- No load test above ~50,000 rows.
