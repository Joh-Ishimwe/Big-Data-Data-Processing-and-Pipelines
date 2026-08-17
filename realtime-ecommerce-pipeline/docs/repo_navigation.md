# Repository Navigation Guide

This guide makes the project easy to demo and navigate in 5 minutes.

## 1) Start Here

- `README.md`: quick start, deliverables, and high-level architecture.
- `docs/project_overview.md`: detailed component flow and design choices.
- `docs/user_guide.md`: how to run in Docker and locally.

## 2) Runtime Entry Points

Everything runnable lives in `scripts/`, in run order:

- `scripts/data_generator.py`: required deliverable wrapper for event generation.
- `scripts/spark_streaming_to_postgres.py`: required deliverable wrapper for streaming to Postgres.
- `scripts/run_pipeline.py`: one-process entry point (generator thread + Spark streaming) -- what Docker actually runs; not a graded deliverable, both of the above in one command.

## 3) Core Application Code

`src/` subfolders are numbered in data-flow order -- top to bottom is the
pipeline end to end. The leading `_NN` keeps each folder a valid Python
package name while still sorting and reading in order.

- `src/_01_utils/`: config, schemas, constants, Spark session -- foundation everything else imports.
- `src/_02_ingestion/generator.py`: creates synthetic e-commerce events and writes CSV files atomically -- where events originate.
- `src/_03_transformations/cleaning.py`: type conversion, validation, and quarantine split.
- `src/_03_transformations/business_rules.py`: event-time windowed metrics.
- `src/_04_storage/postgres.py`: idempotent writes/upserts into PostgreSQL -- where events land.
- `src/_05_pipelines/streaming_pipeline.py`: the orchestrator -- reads incoming CSVs with Spark Structured Streaming, calls `_03_transformations`, writes via `_04_storage`.
- `src/_06_monitoring/logging.py` and `metrics.py`: logs and run metrics, used across every stage above.

## 4) Configuration and SQL

- `config/dev.yaml`, `config/test.yaml`, `config/prod.yaml`: environment-specific runtime settings.
- `sql/postgres_setup.sql`: schema and table setup.
- `sql/verification_queries.sql`: checks to confirm ingestion results.

## 5) Validation and Reporting

- `tests/`: unit and integration tests.
- `scripts/verify_postgres.py`: checks table counts and sample records.
- `scripts/measure_performance.py`: captures throughput and latency metrics.

## 6) Data and Logs (Generated at Runtime)

- `data/raw/incoming/`: files produced by the generator and consumed by Spark.
- `data/raw/quarantine/`: invalid rows grouped by batch.
- `data/checkpoints/`: Spark streaming state.
- `logs/`: pipeline and metric output.

These folders are runtime artifacts, not source code. Keep them clean when presenting structure.

To reset them by hand, delete everything under each folder except its
`.gitkeep` (and `data/samples/events_sample.csv`, which is a committed
fixture, not runtime output) -- e.g. `data/raw/incoming/*.csv`,
`data/raw/quarantine/batch_id=*/`, `data/checkpoints/*`, `logs/*`.
`git status --short` afterwards should show nothing under `data/` or `logs/`.

## 7) Demo Flow

Code first, then the running pipeline as proof.

1. Top-level folders (`src`, `config`, `sql`, `tests`, `docs`) -- `src/`'s
   subfolders are numbered in data-flow order.
2. `scripts/run_pipeline.py` -- single-entry execution.
3. `src/_05_pipelines/streaming_pipeline.py` -- the read-transform-write flow.
4. `src/_03_transformations/cleaning.py` -- validation and quarantine handling.
5. `src/_04_storage/postgres.py` -- idempotent writes.
6. Run it:

   ```bash
   docker compose up -d --build      # postgres + generator + Spark streaming
   docker compose ps                 # all three containers healthy
   docker compose logs -f pipeline   # a few batches landing
   python scripts/verify_postgres.py       # row counts, zero duplicates, latency
   python scripts/measure_performance.py 30  # throughput/latency sampled live
   ```

   Adminer at http://localhost:8080 (server `postgres`, user `pipeline_user`,
   database `ecommerce`) shows the table contents directly, as an alternative
   to or alongside `verify_postgres.py`.
7. Wrap up: `docker compose down` (keeps the postgres volume). Clear
   `data/` and `logs/` by hand (see section 6) before the next run.
