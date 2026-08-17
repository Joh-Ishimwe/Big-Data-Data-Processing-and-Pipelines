# Data Engineering Projects

Two end-to-end pipelines built with PySpark — one batch, one streaming. Each is
a standalone project with its own README, tests, and docs.

| Project | Pattern | Stack | Tests |
|---|---|---|---|
| [`tmdb-spark-pipeline/`](./tmdb-spark-pipeline) | Batch | PySpark, TMDB API, Parquet, Matplotlib | 49 passing |
| [`realtime-ecommerce-pipeline/`](./realtime-ecommerce-pipeline) | Streaming | Spark Structured Streaming, PostgreSQL, Docker | 38 passing |

---

## 1. TMDB Movie Analysis — batch

Pulls movie data from the TMDB API, flattens the nested JSON with Spark,
computes business KPIs, and writes CSV reports plus charts.

**Focus:** three storage layers (raw → staging → processed), so any stage can be
re-run without repeating the ones before it. API failures are classified as
permanent (404 — never retry) or transient (5xx, timeout — retry with backoff),
and one bad record never kills the run.

```bash
cd tmdb-spark-pipeline
pip install -r requirements.txt
cp .env.example .env          # add your TMDB token
python scripts/run_pipeline.py --env dev
```

## 2. Real-Time E-Commerce Events — streaming

Generates fake user events as CSV files, streams them through Spark Structured
Streaming, and writes continuously into PostgreSQL.

**Focus:** Spark guarantees *at-least-once* delivery, so a crash can replay a
batch. A `PRIMARY KEY` plus `INSERT ... ON CONFLICT DO NOTHING` makes that
replay harmless — at-least-once delivery becomes effectively exactly-once
storage. Also covers event time vs processing time, watermarks, and checkpoint
recovery.

```bash
cd realtime-ecommerce-pipeline
pip install -r requirements.txt
cp .env.example .env          # set POSTGRES_PASSWORD
docker compose up -d postgres

python scripts/data_generator.py                    # terminal 1
python scripts/spark_streaming_to_postgres.py       # terminal 2
```

---

## Conventions shared by both

Same layout and same habits, so moving between them costs nothing:

```
config/       dev.yaml, test.yaml, prod.yaml — no hardcoded settings
src/          ingestion/ transformations/ pipelines/ storage/ monitoring/ utils/
tests/        run offline — APIs and databases are faked
scripts/      CLI entry points
docs/         architecture, data dictionary, design notes
notebooks/    exploration only, never the pipeline itself
```

`realtime-ecommerce-pipeline/src/` numbers those same six folders
(`_01_utils` … `_06_monitoring`) in data-flow order, so reading top to bottom
is reading the pipeline start to end — see that project's own README.

- **Timeouts on every network and database call.** A call without one can hang
  forever.
- **Retry only what retrying can fix.** Transient failures back off
  exponentially with jitter; permanent ones are recorded and skipped.
- **Bad records are routed, not dropped and not fatal.** They go to a
  quarantine file with a reason attached.
- **Structured JSON logging and per-run metrics**, not `print()`.
- **Config and secrets are separate.** YAML is committed; `.env` never is.

## Requirements

Python 3.10+, Java 17 (Spark runs on the JVM), and Docker for the streaming
project's PostgreSQL.

```bash
cd <project>
pytest -q
```

Both test suites run without network access or a live database.
