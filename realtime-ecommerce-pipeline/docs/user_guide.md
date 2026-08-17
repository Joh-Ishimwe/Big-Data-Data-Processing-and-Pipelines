# User Guide

Every command is run from the project root.

## 0. Prerequisites

| Requirement | Check with | Notes |
|---|---|---|
| Docker Desktop | `docker --version` | The whole pipeline runs in containers -- no local Spark, Java, or Hadoop setup needed |
| Python 3.10+ | `python --version` | Only needed on the host for verification/measurement scripts, running the unit tests, or running the pipeline without Docker (section 7) |

## 1. Configure secrets

```bash
cp .env.example .env
```

Open `.env` and set `POSTGRES_PASSWORD`. Docker Compose and the pipeline read
the same value, so they always agree.

## 2. Run the whole pipeline -- one command

```bash
docker compose up -d --build
```

This builds the image (only needed again after a code change) and starts
three containers:

| Container | What it does |
|---|---|
| `postgres` | The database. Schema is created automatically on first start from `sql/postgres_setup.sql`. |
| `pipeline` | `scripts/run_pipeline.py` -- the event generator on a background thread and the Spark streaming job on the main thread, together in one process. |
| `adminer` | Web UI for browsing the tables, at http://localhost:8080 |

```bash
docker compose ps                  # check everything is up
docker compose logs -f pipeline    # follow the generator + Spark job's logs live
docker compose down                # stop everything (keeps data)
docker compose down -v             # stop and delete the postgres volume too
```

## 3. Verify it is working

From the host, in a Python venv (`pip install -r requirements.txt`) --
Postgres's port 5432 is published to your machine, so no container access is
needed:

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
docker compose exec postgres psql -U pipeline_user -d ecommerce -f /dev/stdin < sql/verification_queries.sql
```

Or browse the tables at http://localhost:8080 (Adminer -- server `postgres`,
user `pipeline_user`, database `ecommerce`).

## 4. Measure performance

Also runs from the host and only needs `psycopg2` -- no local Spark required:

```bash
python scripts/measure_performance.py 60      # sample for 60 seconds
```

Results are printed and saved to `logs/performance_sample.json`.

## 5. Run the unit tests

```bash
pip install -r requirements.txt
pytest -q                          # all 38 tests, no Docker or database required
pytest tests/test_streaming_integration.py -v
```

The tests fake the database and use a temp folder, so they are safe to run at
any time. **Windows note:** PySpark's Python-worker socket occasionally fails
to bind in a local Windows venv (`PythonWorkerFactory` timeout) -- a known
environment quirk, unrelated to the pipeline's correctness, which is why the
containerized path in section 2 is the recommended way to run this project.

## 6. One-off variations

The `pipeline` container's command is fixed to `scripts/run_pipeline.py --env dev`
for a normal run. To try flags without touching `docker-compose.yml`:

```bash
docker compose run --rm pipeline python3 scripts/run_pipeline.py --duration 60
docker compose run --rm pipeline python3 scripts/run_pipeline.py --console
docker compose run --rm pipeline python3 scripts/run_pipeline.py --dirty-rate 0.5 --files 5
docker compose run --rm pipeline python3 scripts/run_pipeline.py --reset-checkpoints
```

## 7. Running without Docker (optional)

For local debugging of the Spark side, `scripts/data_generator.py` and
`scripts/spark_streaming_to_postgres.py` still work standalone:

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
docker compose up -d postgres      # or point .env at a real Postgres instead

python scripts/data_generator.py                    # terminal 1
python scripts/spark_streaming_to_postgres.py       # terminal 2
```

Or the single-process equivalent of what Docker runs:

```bash
python scripts/run_pipeline.py
```

On Windows this path needs a local Java 17 install, `winutils.exe` on
`HADOOP_HOME` (Spark's file-access shim), and no conflicting `SPARK_HOME`
pointing at a different Spark install -- see Troubleshooting. This is exactly
what section 2's containers avoid, which is why Docker is the recommended way
to run this project.

No database handy at all? See the whole thing work anyway:

```bash
python scripts/data_generator.py --files 3 --rows 200
python scripts/spark_streaming_to_postgres.py --console --duration 30
```

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop isn't running | Start Docker Desktop and retry |
| `ConfigError: POSTGRES_PASSWORD is not set` | No `.env` | `cp .env.example .env` and edit |
| `pipeline` container exits immediately, "Cannot connect to PostgreSQL" | `postgres` not healthy yet | `docker compose ps`, wait for "healthy"; compose already waits on this via `depends_on`, so a repeat usually means the previous volume has a stale password -- try `docker compose down -v` |
| `Wrong basePath ... for the root path` | Checkpoint/data folder has file paths from a different run (e.g. switched from a local host run to Docker, or the reverse) | `docker compose down`, then clear the stale state: `rm -rf data/raw/incoming/* data/raw/quarantine/* data/checkpoints/*`, then `docker compose up -d` |
| `JAVA_HOME is not set` / `winutils.exe` errors | Only affects section 7 (no Docker) | Install Java 17; download `winutils.exe`/`hadoop.dll` and point `HADOOP_HOME` at their folder |
| `Py4JException: Constructor ... does not exist` | Only affects section 7 -- a different Spark install is on `SPARK_HOME` | Unset `SPARK_HOME` for this project's shell session |
| Job starts but no rows appear | Generator not running, or its thread died | `docker compose logs pipeline \| grep generator`; confirm `data/raw/incoming/` is growing |
| Restart processes nothing | Checkpoint says files are done | Expected. Use `--reset-checkpoints` (section 6) to redo |
| `UndefinedTable: relation does not exist` | Schema not created | Confirm `sql/postgres_setup.sql` is mounted at `/docker-entrypoint-initdb.d/`; it only runs on an empty volume, so `docker compose down -v` then `up` if the schema changed |
| `Current batch is falling behind` | Batch slower than trigger | Raise `trigger_interval` in `config/dev.yaml`, or lower `max_files_per_trigger`; see `performance_metrics.md` |
| Downloading jars hangs | No internet on first launch | Pre-download the jar and use `--jars`, or check the container has network access |
| Duplicate rows in `user_events` | Should be impossible | Confirm `event_id` is still the PRIMARY KEY |

## Housekeeping

```bash
docker compose down -v             # stops everything and deletes the postgres volume

# The generator's output isn't inside the volume -- it's a host bind mount,
# so it needs clearing separately for a genuinely clean slate:
rm -rf data/raw/incoming/* data/raw/quarantine/* data/raw/archive/* data/checkpoints/* logs/*.json logs/*.log
```
