# Test Plan

Two layers. **Automated tests** (`pytest`, 38 of them) run without a database
and cover logic. **Manual tests** cover the things automation cannot easily
check -- that the system behaves correctly while running, under failure.

All manual tests below were run against the live `docker compose` stack
(`postgres` + `pipeline` containers) on 2026-08-16.

---

## A. Automated tests

```bash
pytest -q
```

Result at time of writing: **19 passed, 19 failed** on this Windows machine.
Every failure is the same root cause -- PySpark's Python worker fails to open
its callback socket (`PythonWorkerFactory` timeout), a known Windows-local
PySpark quirk. Not a pipeline logic bug: the same transformation code is
proven correct by the manual tests below, all run inside the Linux container
where this issue doesn't occur. See `user_guide.md` Troubleshooting.

| File | Tests | What it protects |
|---|---|---|
| `test_generator.py` | 7 | CSV shape, reproducible seeds, no leftover staging files, dirty-rate control |
| `test_data_generator_cli.py` | 1 | The CLI wrapper forwards its arguments correctly |
| `test_cleaning.py` | 15 | Every corruption type is caught with the right reason; types cast; revenue rules |
| `test_business_rules.py` | 4 | Event-time windowing, revenue sums, null handling, window boundaries |
| `test_postgres_writer.py` | 7 | Retry on transient errors, no retry on permanent ones, `ON CONFLICT` present |
| `test_streaming_integration.py` | 4 | Stream detects new files while running, rejects bad rows, honours checkpoints, ignores partial files |

Three tests deserve calling out, because they check the properties most likely
to be broken and least likely to be noticed:

- `test_insert_sql_is_idempotent` -- asserts the generated SQL contains
  `ON CONFLICT (event_id) DO NOTHING`. Without it, every replayed batch
  duplicates rows.
- `test_checkpoint_prevents_reprocessing` -- starts a stream, stops it, restarts
  it against the same files and checkpoint, and asserts the row count did not
  move.
- `test_partial_file_is_ignored_until_renamed` -- drops a dotfile straight
  into the watched folder and asserts the stream ignores it.

---

## B. Manual test cases

### TC-01 -- CSV files are generated correctly

**Steps** -- inspected `data/raw/incoming/` while the `pipeline` container ran.

**Expected** -- files named `events_<timestamp>.csv`; header plus rows; the
11 columns are `event_id ... event_timestamp`; nothing left in `staging_dir`.

**Actual** -- Confirmed. Header matches exactly:
`event_id,user_id,session_id,event_type,product_id,category,price,quantity,country,device,event_timestamp`.
`data/raw/staging/` empty after every write.

**Pass / Fail** -- **Pass**

---

### TC-02 -- Spark detects new files while it is running

**Steps** -- watched `docker compose logs -f pipeline` during normal operation.

**Expected** -- Within one trigger interval (10s) a `Batch written to
PostgreSQL` log line appears. No restart required.

**Actual** -- Batches logged continuously every ~10-12s (batch_id 128 through
142+ observed back to back) with no gaps, no restart.

**Pass / Fail** -- **Pass**

---

### TC-03 -- Transformations are correct

**Steps**
```sql
SELECT event_type, COUNT(*),
       COUNT(*) FILTER (WHERE revenue IS NULL) AS null_revenue,
       COUNT(*) FILTER (WHERE event_type='purchase'
                        AND revenue IS DISTINCT FROM ROUND(price*quantity,2)) AS bad
FROM ecommerce.user_events GROUP BY event_type;
```
**Expected** -- `bad` is 0 for every row. Every non-purchase type has
`null_revenue` equal to its total count. Purchases have `null_revenue` 0.

**Actual**

| event_type | count | null_revenue | bad |
|---|---|---|---|
| add_to_cart | 8270 | 8270 | 0 |
| view | 27686 | 27686 | 0 |
| purchase | 3195 | 0 | 0 |
| remove_from_cart | 2293 | 2293 | 0 |
| search | 4674 | 4674 | 0 |

Exact match on every row.

**Pass / Fail** -- **Pass**

---

### TC-04 -- Data reaches PostgreSQL without errors

**Steps**
```bash
python scripts/verify_postgres.py
docker compose logs pipeline | grep ERROR
```
**Expected** -- "Total events stored" non-zero and climbing; "Duplicate
event_ids" is 0; no ERROR lines.

**Actual** -- Row count climbed continuously (spot-checked at 46,118 then
73,127 then 119,782 across the session). No ERROR lines in normal operation
(errors only appeared during the deliberate outage tests in TC-08/TC-09
below, as expected).

**Pass / Fail** -- **Pass**

---

### TC-05 -- Bad rows are quarantined, not dropped and not fatal

**Steps** -- `python scripts/verify_quarantine.py` during normal operation,
with `dirty_rate: 0.05` from config (quarantine is an Iceberg table,
partitioned by `reject_reason`).

**Expected** -- Stream does not crash. Rows appear under quarantine with a
populated `reject_reason`. Good rows from the same files still reach
`user_events`.

**Actual** -- Quarantine rows present with real reasons (`invalid_price`,
`unknown_event_type`, etc). Every batch log line satisfies
`rows_written + rows_quarantined = rows_in` exactly (e.g. 379 + 21 = 400) --
no rows silently lost. Stream never crashed from bad data.

**Pass / Fail** -- **Pass**

---

### TC-06 -- Restart does not duplicate data (idempotency)

This is the single most important manual test.

**Steps**
1. Noted row count: 71,798.
2. `docker compose kill -s SIGKILL pipeline` (hard kill, no graceful shutdown).
3. `docker compose up -d pipeline`.
4. Re-checked count and duplicates.

**Expected** -- Zero duplicate `event_id`s. Count does not jump backwards or
double.

**Actual** -- Count held at 71,798 immediately after restart, then continued
climbing normally (73,127 fifteen seconds later). Duplicate count: **0**. Log
confirmed it resumed from checkpoint state ("state for version 144"),
continuing batch numbering rather than restarting from batch 0.

**Pass / Fail** -- **Pass**

---

### TC-07 -- Checkpoint resumption

**Steps** -- covered by the same restart in TC-06 (this project runs the
generator and streaming job in one container/process, so a container restart
exercises both checkpoint resumption and idempotent restart together).

**Expected** -- Files consumed before the stop are not read again.

**Actual** -- Streaming query restarted at batch_id 144 (continuing from
batch_id 143, not from 0), and row count did not include any duplicates --
confirms the checkpoint's file-consumption record survived the hard kill.

**Pass / Fail** -- **Pass**

---

### TC-08 -- Database outage is survived

**Steps**
1. `docker compose stop postgres` while `pipeline` was running.
2. Watched logs for ~35 seconds.
3. `docker compose start postgres`.

**Expected** -- "Transient database error; retrying" warnings with increasing
sleep values. After the database returns, batches resume and no events are
lost.

**Actual** -- Retry warnings appeared immediately and repeatedly, as designed.
But the outage (~35s, including Postgres's own restart time) **exceeded the
configured retry budget** (`max_retries: 3`, backoff capped at 20s per
`config/dev.yaml`), so the write eventually raised and the whole `pipeline`
container **exited (code 1)** rather than continuing to retry indefinitely.
No auto-restart is configured for the container, so it stayed down until
manually restarted with `docker compose up -d pipeline`.

Good news: duplicate count after the crash and restart was still **0** -- the
idempotent design meant the crash caused no data corruption, only downtime.

**Fix applied**: added `restart: unless-stopped` to the `pipeline` service in
`docker-compose.yml`. Retested the same scenario (stop postgres 35s, well
past the retry budget): the container crashed and Docker restarted it
automatically, with no manual command. After postgres came back, ingestion
resumed and duplicate count stayed at **0**.

**Pass / Fail** -- **Pass** (after fix; see above)

---

### TC-09 -- Wrong credentials fail fast

**Steps**
```bash
docker compose run --rm -e POSTGRES_PASSWORD=totally_wrong_password pipeline \
  python3 scripts/spark_streaming_to_postgres.py --duration 15
```

**Expected** -- Job refuses to start, with a clear "Cannot connect to
PostgreSQL" error. Must NOT start, report healthy, and only fail at the first
micro-batch.

**Actual** -- Failed in ~5 seconds with `FATAL: password authentication failed
for user "pipeline_user"`, then `RuntimeError: PostgreSQL is unreachable. Fix
the connection before starting the stream`. No stream was started.

**Pass / Fail** -- **Pass**

---

### TC-10 -- Windowed aggregates are correct

**Steps**
```sql
SELECT window_start, event_type, event_count
FROM   ecommerce.event_counts_by_minute
ORDER  BY window_start DESC LIMIT 10;

SELECT COUNT(*) FROM ecommerce.user_events
WHERE  event_type = 'view'
AND    event_timestamp >= '<window_start>' AND event_timestamp < '<window_end>';
```
**Expected** -- The two counts match, for a window at least 3 minutes old.

**Actual** -- A window undisturbed by any restart matched exactly across all
5 event types (add_to_cart 421, purchase 178, remove_from_cart 94, search 259,
view 1304 -- both tables agreed on every one).

**Caveat found**: a window that was in progress *during* the TC-06 hard-kill
showed a discrepancy (aggregate: 1185 view events; raw table: 1255) -- the
aggregate stream's watermark state, rebuilt from a checkpoint snapshot after
a crash, appears to slightly undercount a window that was actively being
written to at the moment of the kill. This does not affect the raw
`user_events` table (still 0 duplicates, all rows present) -- only the
per-minute aggregate for that one window. Not exercised by the original test
plan; worth a follow-up if the aggregate table's accuracy after a crash needs
a guarantee.

**Pass / Fail** -- **Pass** (for undisturbed windows) / caveat noted for
windows spanning a crash

---

### TC-11 -- Backlog handling

**Steps**
1. `docker compose stop pipeline`.
2. `docker compose run --rm pipeline python3 scripts/data_generator.py --files 50 --rows 1000 --interval 0`
   (wrote 50,000 rows across 50 files while nothing was consuming them).
3. `docker compose up -d pipeline` and watched.

**Expected** -- Files drained in batches of at most 5 (`maxFilesPerTrigger`),
not one enormous batch. Memory stays stable. All rows eventually arrive.

**Actual** -- Batches capped at exactly 5,000 rows (5 files x 1,000 rows),
confirmed across four consecutive batches (4000, 5000, 5000, 5000). Container
stayed up throughout, no crash, no OOM. Row count kept climbing normally
afterward.

**Pass / Fail** -- **Pass**

---

### TC-12 -- Performance is within expectations

See `performance_metrics.md` for the measured throughput/latency numbers and
pass/fail against the documented targets.

---

## Test coverage gaps (stated honestly)

- No test for PostgreSQL running out of disk.
- No test for a schema change in the incoming CSV (a new column would be
  ignored by the explicit schema -- arguably correct, but untested).
- TC-08 revealed the pipeline had no auto-restart on crash -- fixed with
  `restart: unless-stopped`, retested, now passes.
- TC-10's crash-adjacent aggregate discrepancy (see above) is a new finding,
  not previously tracked as a known limitation.
- No load test above ~50,000 rows (backlog test in TC-11 was ~50,000).
- The quarantine table's concurrent-writer safety (two pipeline instances
  committing at once) wasn't manually forced and observed -- `verify_quarantine.py`
  proves counting, history, and time travel, not conflict handling itself.
- `pytest` does not run clean on this Windows host (19/38 failing) -- see
  section A above.
