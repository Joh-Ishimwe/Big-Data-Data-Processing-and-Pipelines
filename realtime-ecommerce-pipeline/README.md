# Real-Time E-Commerce Pipeline — Spark Structured Streaming → PostgreSQL

Fake e-commerce events land as CSV files. A Spark Structured Streaming job
watches the folder, cleans and validates each new file, and writes the result
into PostgreSQL continuously.

![architecture](docs/system_architecture.png)

## Quick start

One entry point runs the whole pipeline -- Postgres, the generator, and the
Spark streaming job together, each in its own container:

```bash
cp .env.example .env                 # set POSTGRES_PASSWORD
docker compose up -d --build         # schema is created automatically
```

```bash
docker compose ps                    # check everything is up
docker compose logs -f streaming     # follow the Spark job's logs
python scripts/verify_postgres.py    # from the host venv, or use Adminer below
docker compose down                  # stop everything (keeps data)
```

Browse the tables at http://localhost:8080 (Adminer -- server `postgres`,
user `pipeline_user`, database `ecommerce`).

No database handy? Run the Spark side alone, no Docker, no Postgres, straight
to console:

```bash
pip install -r requirements.txt
python scripts/data_generator.py --files 3 --rows 200
python scripts/spark_streaming_to_postgres.py --console --duration 30
```

## Required deliverables

| Deliverable | Location |
|---|---|
| `data_generator.py` | `scripts/data_generator.py` |
| `spark_streaming_to_postgres.py` | `scripts/spark_streaming_to_postgres.py` |
| `postgres_setup.sql` | `sql/postgres_setup.sql` |
| `postgres_connection_details.txt` | project root |
| `project_overview.md` | `docs/project_overview.md` |
| `user_guide.md` | `docs/user_guide.md` |
| `test_cases.md` | `docs/test_cases.md` |
| `performance_metrics.md` | `docs/performance_metrics.md` |
| `system_architecture.png` | `docs/system_architecture.png` |

The first graded Python file is intentionally self-contained so the event
generation task is easy to read from start to finish. The old import path in
`src/_02_ingestion/generator.py` remains as a compatibility shim for tests and
the rest of the pipeline.

## Layout

Top to bottom is the project's build order: entry points first, then the
numbered stages each one calls into.

```text
realtime-ecommerce-pipeline/
├── scripts/                            # entry points, in run order
│   ├── data_generator.py               # 1. deliverable: generate CSV events
│   ├── spark_streaming_to_postgres.py  # 2. deliverable: stream to Postgres
│   ├── run_pipeline.py                 # both, one process -- what Docker runs
│   ├── verify_postgres.py              # 3. health checks against the table
│   ├── verify_quarantine.py            # 4. quarantine Iceberg table: counts, history, time travel
│   └── measure_performance.py          # 5. throughput/latency, sampled live
├── src/                                # numbered in data-flow order
│   ├── _01_utils/                      # config, schemas, constants
│   ├── _02_ingestion/                  # compatibility import for generator
│   ├── _03_transformations/            # cleaning, business rules
│   ├── _04_storage/                    # idempotent upserts, retry logic
│   ├── _05_pipelines/                  # the orchestrator
│   └── _06_monitoring/                 # logging and metrics
├── tests/                              # 38 tests, offline
├── config/                             # dev.yaml, test.yaml, prod.yaml
├── sql/                                # setup + verification queries
├── docs/                               # design docs, guides, test evidence
├── notebooks/                          # exploration only
├── data/
│   ├── raw/incoming/                   # landing zone Spark watches
│   ├── raw/quarantine/                 # rejected rows, Iceberg table (transaction log)
│   ├── raw/archive/                    # reserved, not yet used
│   ├── checkpoints/                    # Spark streaming state
│   └── samples/                        # fixture data for tests
├── logs/                               # pipeline log, run metrics
├── docker-compose.yml
├── Dockerfile
├── pyproject.toml
├── requirements.txt
├── README.md
├── postgres_connection_details.txt     # deliverable
└── .env.example
```

## Tests

```bash
pytest -q      # 38 passed
```

Everything runs offline: the database is faked, Spark runs locally, and the
streaming tests use a temp folder.

## The idea worth taking away

Spark guarantees **at-least-once** delivery to a `foreachBatch` sink. A crash
after writing but before checkpointing means the batch is written twice.

The solution is not a Spark setting. It is `event_id UUID PRIMARY KEY` plus
`INSERT ... ON CONFLICT (event_id) DO NOTHING`. Replaying becomes harmless, and
at-least-once delivery turns into effectively exactly-once storage.

`docs/project_overview.md` explains this properly, along with event time vs
processing time and why watermarks exist.

## Limitations

- Consumed files are never archived, so the folder Spark lists each trigger
  grows without bound.
- Single-node Spark (`local[*]`); nothing here runs on a real cluster.
- A new column in the incoming CSV is silently ignored (explicit schema).
