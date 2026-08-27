# Project Overview

## What this system does

It simulates an e-commerce website's activity feed and moves it, continuously
and safely, into a database that anyone can query with SQL.

A fake shop produces events — someone viewed a product, added it to a cart,
bought it. Those events land as CSV files. A Spark Structured Streaming job
watches the folder, and every few seconds it picks up whatever is new, cleans
it, and writes it into PostgreSQL. Nothing is scheduled by hand; the job runs
until you stop it.

## The components, and why each exists

**1. Event generator** — `scripts/data_generator.py`

This first assignment task is implemented in one discoverable file. The old
`src/_02_ingestion/generator.py` path remains only as a compatibility import
for existing tests and pipeline code.

Stands in for a real website's clickstream. It runs as a completely separate
process from Spark, which mirrors reality: the thing producing data and the
thing consuming it never talk to each other, they only agree on a folder.

Two design details carry real weight:

- **Staging folder.** Each CSV is written fully in `staging_dir`, then moved
  into `output_dir` -- the folder Spark actually watches -- once done. Spark
  never sees a file mid-write, because it never looks in staging_dir at all.
- **Deliberate corruption.** Five percent of rows are broken on purpose — a
  price of `"not_a_number"`, a missing id, a date of `31/02/2026`. Clean test
  data proves nothing. If the quarantine path is never exercised, you do not
  know it works.

**2. Landing zone** — `data/raw/incoming/`

Just a folder. The contract between producer and consumer.

**3. Spark Structured Streaming** — `src/_05_pipelines/streaming_pipeline.py`

The core idea of Structured Streaming: **a stream is an unbounded table**. You
write the same DataFrame code you would write for a static file, and Spark
takes care of running it repeatedly over newly-arrived data. The same
`clean_events()` function is used in the streaming job and in the unit tests
against static data — that is not a coincidence, it is the whole point.

Work happens in **micro-batches**: every trigger interval (10 seconds here),
Spark collects the new files and processes them as one small batch.

**4. Transformation and validation** — `src/_03_transformations/cleaning.py`

Everything arrives as a string, because that is what a CSV is. We cast to real
types ourselves rather than letting Spark infer, then check every field against
a rule. Each row gets a `reject_reason` column: null means good.

**5. The fork**

Good rows go to PostgreSQL. Bad rows go to a quarantine **Iceberg table**
(`iceberg.quarantine.events`, rooted at `data/raw/quarantine`), partitioned
by `reject_reason`. Bad rows are **routed, not deleted and not fatal** —
deleting loses the evidence, and crashing loses the 199 good rows that shared
the file. See `docs/architecture.md` for why Iceberg, and
`scripts/verify_quarantine.py` to see it working.

**6. PostgreSQL sink** — `src/_04_storage/postgres.py`

Written via `foreachBatch`, which hands you each micro-batch as an ordinary
static DataFrame to do whatever you want with. Needed here because Spark has no
built-in JDBC streaming sink, and because the write must use `ON CONFLICT`,
which Spark's JDBC writer cannot express.

**7. PostgreSQL** — `sql/postgres_setup.sql`

Three tables: raw events, per-minute aggregates, and a run-health table the
pipeline writes to itself so "is it working?" is answerable in SQL.

## The one thing to understand about this project

Spark guarantees **at-least-once** delivery to a `foreachBatch` sink. If the job
dies after writing batch 7 but before recording that batch 7 finished, it will
write batch 7 again on restart. With a plain `INSERT`, every row in that batch
is now duplicated.

The fix is not more Spark configuration. It is a database design decision:

```sql
event_id UUID PRIMARY KEY
...
INSERT INTO ... VALUES %s ON CONFLICT (event_id) DO NOTHING
```

Replaying a batch now changes nothing. At-least-once delivery plus an
idempotent write equals **effectively exactly-once storage**. This is why the
project deliberately does not try to make Spark itself exactly-once — you
solve it at the sink, where it is cheap and provable.

The aggregate table uses `DO UPDATE` instead, because a late-arriving event
legitimately changes a window that has already been written, and there the
newer number should win.

## Event time vs processing time

Processing time is when Spark happened to see a row. Event time is when the
thing actually happened.

A phone that was offline for 40 seconds sends its events late. Group by
processing time and that purchase is counted in the wrong minute — every
dashboard is quietly wrong. Group by event time and it lands correctly, but now
Spark has to hold windows open waiting for stragglers, and memory grows.

A **watermark** is the answer to "how long do I wait?". Set to 2 minutes here:
Spark keeps a window open for two minutes past its end, then closes it and
forgets the state. Anything later than that is dropped. The generator produces
events backdated by up to 90 seconds precisely so this path is real and not
hypothetical.

## Data flow summary

```
scripts/data_generator.py
  -> data/raw/staging/*.csv -> move -> data/raw/incoming/*.csv
    -> readStream (explicit schema, max 5 files/trigger)
      -> cast -> validate -> enrich
        -> split
           |-- valid ----> foreachBatch -> INSERT ... ON CONFLICT -> ecommerce.user_events
           |-- valid ----> 1-min windows -> UPSERT ---------------> ecommerce.event_counts_by_minute
           |-- invalid --> iceberg.quarantine.events (partitioned by reject_reason)
        -> checkpoint records progress after every batch
```

See `docs/system_architecture.png` for the diagram.
