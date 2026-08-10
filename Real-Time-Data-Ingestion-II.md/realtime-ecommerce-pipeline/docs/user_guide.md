# User Guide

Every command is run from the project root.

## 0. Prerequisites

| Requirement | Check with | Notes |
|---|---|---|
| Python 3.10+ | `python --version` | |
| Java 8, 11 or 17 | `java -version` | Spark runs on the JVM. Java 21 mostly works; 17 is safest. |
| Docker | `docker --version` | Only if you want PostgreSQL via compose |
| Internet, first run only | | Spark downloads the PostgreSQL JDBC driver once |

## 1. Install

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## 2. Configure secrets

```bash
cp .env.example .env
```

Open `.env` and set `POSTGRES_PASSWORD`. The pipeline refuses to start without
it — an unset password should fail loudly at startup, not silently at the first
write.

## 3. Start PostgreSQL

**Option A — Docker (recommended):**

```bash
docker compose up -d postgres
docker compose ps                  # wait until it says "healthy"
```

The schema is created automatically the first time the container starts, from
`sql/postgres_setup.sql`.

**Option B — an existing PostgreSQL:**

```bash
psql -U postgres -c "CREATE DATABASE ecommerce;"
psql -U postgres -c "CREATE USER pipeline_user WITH PASSWORD 'your_password';"
psql -U postgres -d ecommerce -f sql/postgres_setup.sql
```

Verify:

```bash
docker compose exec postgres psql -U pipeline_user -d ecommerce -c "\dt ecommerce.*"
```

You should see three tables: `user_events`, `event_counts_by_minute`,
`pipeline_runs`.

## 4. Run the pipeline

You need **two terminals** — the generator and the streaming job are separate
processes, exactly as a real producer and consumer would be.

**Terminal 1 — produce events:**

```bash
python data_generator.py
```

A new CSV lands in `data/raw/incoming/` every 5 seconds. Leave it running.

**Terminal 2 — consume them:**

```bash
python spark_streaming_to_postgres.py
```

The first launch takes 30–60 seconds while Spark downloads the JDBC driver.
After that you will see one JSON log line per micro-batch.

Stop either with `Ctrl+C`. The streaming job shuts down gracefully and its
checkpoint means restarting resumes rather than reprocessing.

## 5. Verify it is working

```bash
python scripts/verify_postgres.py
```

```
Check                                               Result
----------------------------------------------------------
Total events stored                                   3,214
Events in the last 60 seconds                           400
Duplicate event_ids (must be 0)                           0
Avg end-to-end latency, seconds                        6.41
Purchases with wrong revenue (must be 0)                  0
```

Or query directly:

```bash
docker compose exec postgres psql -U pipeline_user -d ecommerce \
  -f /dev/stdin < sql/verification_queries.sql
```

Or browse the tables at http://localhost:8080 (Adminer — server `postgres`,
user `pipeline_user`, database `ecommerce`).

## 6. Measure performance

With both processes running:

```bash
python scripts/measure_performance.py 60      # sample for 60 seconds
```

Results are printed and saved to `logs/performance_sample.json`.

## 7. Run the tests

```bash
pytest -q                          # all 37 tests, no database required
pytest tests/test_streaming_integration.py -v
```

The tests fake the database and use a temp folder, so they are safe to run at
any time.

## Useful variations

```bash
# See the transformed rows in the terminal without touching PostgreSQL
python spark_streaming_to_postgres.py --console

# Stop automatically after 60 seconds (good for demos)
python spark_streaming_to_postgres.py --duration 60

# Raw events only, skip the windowed aggregates
python spark_streaming_to_postgres.py --no-aggregates

# Reprocess every file from scratch (safe: the write is idempotent)
python spark_streaming_to_postgres.py --reset-checkpoints

# Generate a fixed burst instead of running forever
python data_generator.py --files 10 --rows 500 --interval 0

# Stress the quarantine path
python data_generator.py --dirty-rate 0.5 --files 5

# Reproducible output for testing
python data_generator.py --files 3 --seed 42

# Regenerate the architecture diagram
python scripts/make_architecture_diagram.py
```

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `ConfigError: POSTGRES_PASSWORD is not set` | No `.env` | `cp .env.example .env` and edit |
| `Cannot connect to PostgreSQL` | Container not ready | `docker compose ps`, wait for "healthy" |
| `JAVA_HOME is not set` | No JVM | Install Java 17, set `JAVA_HOME` |
| Job starts but no rows appear | Generator not running | Check `ls data/raw/incoming/` is growing |
| Restart processes nothing | Checkpoint says files are done | Expected. Use `--reset-checkpoints` to redo |
| `UndefinedTable: relation does not exist` | Schema not created | Run `sql/postgres_setup.sql` |
| `Current batch is falling behind` | Backlog growing | Raise `trigger_interval` or lower `max_files_per_trigger`; see performance_metrics.md |
| Downloading jars hangs | No internet | Pre-download the jar and use `--jars` |
| Duplicate rows in `user_events` | Should be impossible | Confirm `event_id` is still the PRIMARY KEY |

## Housekeeping

`data/raw/incoming/` grows forever — nothing deletes consumed files, because
deleting them would break the checkpoint's record of what it has seen. For a
long-running demo, stop both processes and clear the folder along with the
checkpoints:

```bash
rm -rf data/raw/incoming/* data/checkpoints/*
```
