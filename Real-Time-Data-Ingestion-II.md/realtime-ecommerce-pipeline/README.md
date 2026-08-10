# Real-Time E-Commerce Pipeline — Spark Structured Streaming → PostgreSQL

Fake e-commerce events land as CSV files. A Spark Structured Streaming job
watches the folder, cleans and validates each new file, and writes the result
into PostgreSQL continuously.

![architecture](docs/system_architecture.png)

## Quick start

```bash
pip install -r requirements.txt
cp .env.example .env                 # set POSTGRES_PASSWORD
docker compose up -d postgres        # schema is created automatically

python data_generator.py                    # terminal 1
python spark_streaming_to_postgres.py       # terminal 2
python scripts/verify_postgres.py           # terminal 3
```

No database handy? See the whole thing work anyway:

```bash
python data_generator.py --files 3 --rows 200
python spark_streaming_to_postgres.py --console --duration 30
```

## Required deliverables

| Deliverable | Location |
|---|---|
| `data_generator.py` | project root |
| `spark_streaming_to_postgres.py` | project root |
| `postgres_setup.sql` | `sql/postgres_setup.sql` |
| `postgres_connection_details.txt` | project root |
| `project_overview.md` | `docs/project_overview.md` |
| `user_guide.md` | `docs/user_guide.md` |
| `test_cases.md` | `docs/test_cases.md` |
| `performance_metrics.md` | `docs/performance_metrics.md` |
| `system_architecture.png` | `docs/system_architecture.png` |

The two root-level Python files are thin CLI wrappers. The logic lives in
`src/` so it can be imported and unit tested — a script you can only run is a
script you cannot test.

## Layout

```
├── data_generator.py               # deliverable: CLI wrapper
├── spark_streaming_to_postgres.py  # deliverable: CLI wrapper
├── postgres_connection_details.txt
├── config/                         # dev.yaml, test.yaml, prod.yaml
├── sql/                            # postgres_setup.sql, verification_queries.sql
├── src/
│   ├── ingestion/generator.py      # fake event producer, atomic writes
│   ├── transformations/
│   │   ├── cleaning.py             # cast, validate, enrich, split
│   │   └── business_rules.py       # event-time windowed aggregates
│   ├── pipelines/streaming_pipeline.py
│   ├── storage/postgres.py         # idempotent upserts, retry logic
│   ├── monitoring/                 # structured logs, StreamingQueryListener
│   └── utils/                      # config, schemas, constants, Spark session
├── tests/                          # 37 tests, no database required
├── scripts/                        # verify, measure performance, build diagram
├── docs/
└── data/
    ├── raw/incoming/               # the landing zone Spark watches
    ├── raw/quarantine/             # rejected rows, with reasons
    └── checkpoints/                # streaming progress state
```

## Tests

```bash
pytest -q      # 37 passed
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
- Single-node Spark only; nothing here has been run on a cluster.
- A new column in the incoming CSV is silently ignored (explicit schema).
- Section 3 of `docs/performance_metrics.md` is a template — the end-to-end
  database numbers must be measured on your own machine.
