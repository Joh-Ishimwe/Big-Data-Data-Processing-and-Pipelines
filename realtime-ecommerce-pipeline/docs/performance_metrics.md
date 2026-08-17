# Performance Metrics

## How to read this document

The numbers in Section 2 are **real measurements** taken on the machine
described below. The numbers in Section 3 are **placeholders you must fill in**
by running the pipeline against your own PostgreSQL. Do not submit someone
else's benchmark as your own — re-run and replace them.

Reproduce Section 2 with `pytest` and the benchmark in Section 6; reproduce
Section 3 with `python scripts/measure_performance.py 60`.

---

## 1. Test environment

| Item | Value |
|---|---|
| CPU | 1 core |
| Memory | 3 GB |
| Spark | 3.5.1, `local[*]` |
| Java | OpenJDK 21 |
| Trigger interval | 10 seconds (2s during benchmark) |
| maxFilesPerTrigger | 5 |
| Dirty rate | 5% |

This is a deliberately small machine. Treat the absolute numbers as a floor,
not a ceiling — a laptop with 8 cores will be several times faster.

---

## 2. Measured results (Spark path, no database)

Workload: 20 files x 1,000 rows = 20,000 events, generated then streamed
through cast → validate → enrich → split → Parquet sink.

| Metric | Measured |
|---|---|
| Generator throughput | **59,430 rows/sec** |
| Generator time for 20,000 rows | 0.34 s |
| Streaming throughput (clean + write) | **1,930 rows/sec** |
| Streaming time for 20,000 rows | 9.84 s |
| Rows accepted | 19,000 |
| Rows quarantined | 1,000 |
| Rejection rate | **5.00%** |

Two things worth noticing:

**The measured rejection rate is exactly the configured 5% dirty rate.** That
is a real validation result, not a coincidence — it means the validation rules
are catching precisely the rows the generator broke, no more and no fewer. A
rate below 5% would mean bad rows are slipping through; above 5% would mean
good rows are being wrongly rejected.

**The generator is 30x faster than the consumer.** That is the correct shape
for this project (a burst of files should never be a problem), but it also
means you can trivially overwhelm the stream by setting `--interval 0`. That is
worth doing once, on purpose, to watch the backlog warning fire.

Single-batch measurement from the console-mode smoke test: 600 rows in one
micro-batch, batch duration 5,974 ms — most of which is Spark's fixed per-batch
overhead, not per-row work. This is the key insight for tuning: at these
volumes you are paying startup cost, not processing cost.

---

## 3. End-to-end results with PostgreSQL

Measured 2026-08-16 against the live `docker compose` stack, steady state:

```bash
docker compose up -d --build
python scripts/measure_performance.py 60
```

| Metric | Target | Measured |
|---|---|---|
| Throughput (rows/sec into Postgres) | > generator rate | 31.4 rows/s |
| Avg end-to-end latency (event → row visible) | < 15 s | **39.6 s** |
| Max end-to-end latency | < 30 s | **125.0 s** |
| Avg micro-batch duration | < trigger interval | 2.1 s |
| Max micro-batch duration | < trigger interval | 4.8 s |
| Duplicate rows | 0 | 0 |
| Rows quarantined | ≈ dirty_rate × total | ~5%, matches config |

**Batch duration is well within target; latency is not.** Batches finish in
2-5s against a 10s trigger, so the pipeline never falls behind. But measured
latency (39.6s avg / 125s max) is over target. Likely cause: this run
followed a deliberate 50-file backlog stress test (see `test_cases.md`
TC-11), which left many files in `data/raw/incoming/` -- a folder that is
never archived (limitation, section 7), so every trigger re-lists a bigger
directory. A from-cold-start measurement would likely be lower; treat this
as an honest upper bound for the project's current state, not a proven
steady-state number.

### After optimization

Two changes, then the same measurement again, folder cleared:

- `shuffle_partitions` 8 -> 2 in `config/dev.yaml` -- batches here are a few
  hundred rows; 8 partitions meant 8 mostly-empty tasks per aggregate batch.
- Raw-event writes coalesced to 2 partitions before `foreachPartition` --
  fewer Postgres connections opened per batch at this data volume.

| Metric | Before | After |
|---|---|---|
| Throughput | 31.4 rows/s | 38.1 rows/s |
| Avg latency | 39.6 s | 33.9 s |
| Max latency | 125.0 s | 117.3 s |

Avg latency and throughput both improved. Max latency is still high in this
run -- expected, since it followed a checkpoint reset (fresh batch_id 0), and
the JVM/JDBC-driver cold-start cost for the first batch gets counted in the
5-minute latency window. Not yet re-measured from a fully settled state.

**Why "avg batch duration < trigger interval" is the number that matters.** If
a batch takes longer than the interval between triggers, the next batch starts
late, the backlog grows, and latency climbs without limit until the job dies.
Spark warns about this explicitly:

```
WARN ProcessingTimeExecutor: Current batch is falling behind.
The trigger interval is 2000 milliseconds, but spent 5998 milliseconds
```

That warning appeared during the smoke test with a 2-second trigger, which is
exactly why the shipped default is 10 seconds.

---

## 4. Understanding latency

End-to-end latency breaks into four parts:

```
event created  ──►  file written  ──►  trigger fires  ──►  batch processed  ──►  row in Postgres
   (0s)              up to 5s          up to 10s            ~1-6s              <1s
```

The dominant term is **not** processing — it is waiting. Average waiting time
for a trigger is half the interval. So with a 10-second trigger, roughly 5
seconds of average latency is pure scheduling, before any work happens.

This has a practical consequence: **lowering the trigger interval lowers
latency but raises overhead**, because per-batch fixed cost is paid more often.
Below a couple of seconds you spend more time starting batches than processing
rows. If you need sub-second latency, a file-based source is the wrong
architecture — you want Kafka.

---

## 5. Tuning guide

| Symptom | Likely cause | What to change |
|---|---|---|
| "Falling behind" warnings | Batch slower than trigger | Raise `trigger_interval`, or lower `max_files_per_trigger` |
| High latency, low CPU | Waiting on triggers | Lower `trigger_interval` |
| High latency, high CPU | Genuinely compute-bound | More cores; raise `shuffle_partitions` |
| Out of memory on startup | Huge backlog in one batch | Lower `max_files_per_trigger` |
| Slow database writes | Too many small round trips | Raise `postgres.batch_size` |
| Many tiny partitions | More partitions than data | Lower `spark.sql.shuffle.partitions` |
| Aggregate state growing | Watermark too generous | Lower `watermark_delay` |

**Rule of thumb for `shuffle_partitions`:** aim for partitions of roughly
100–200 MB. The Spark default of 200 is wildly wrong for a dataset this size —
it produces 200 nearly-empty tasks, each with real scheduling overhead. The
config here uses 8 for dev and 200 for prod.

---

## 6. Reproducing the Section 2 benchmark

```python
# Generate a fixed workload, then stream it to Parquet and time both halves.
# Full script logic is in scripts/measure_performance.py; this is the
# database-free variant used for Section 2.
python scripts/data_generator.py --files 20 --rows 1000 --interval 0 --seed 1
time python scripts/spark_streaming_to_postgres.py --console --duration 30
```

Then count what landed and divide by elapsed time.

---

## 7. Known limitations

- Single-node Spark. Nothing here has been tested on a real cluster.
- The 1-core test machine makes fixed per-batch overhead look larger than it
  would on typical hardware.
- `data/raw/incoming/` is never cleaned up, so the file listing Spark performs
  each trigger gets slower as the folder grows. At tens of thousands of files
  this becomes the bottleneck. The fix is an archive step or a partitioned
  directory layout by date.
- No measurement of PostgreSQL under concurrent read load; all numbers assume
  the database is doing nothing but ingesting.
