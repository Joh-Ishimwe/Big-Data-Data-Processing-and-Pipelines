# TMDB Movie Analysis Pipeline (PySpark)

An end-to-end data pipeline that pulls movie data from the TMDB API, cleans it
with PySpark, computes business KPIs, and produces charts and CSV reports.

See [docs/report.md](docs/report.md) for the full write-up of findings,
methodology, and conclusions from an actual run.

## What this project demonstrates

| Concern | Where it lives |
|---|---|
| API extraction with retries, timeouts, dead-letter handling | `src/ingestion/` |
| Cleaning, typing, flattening nested JSON | `src/transformations/cleaning.py` |
| Data quality gates | `src/transformations/validation.py` |
| KPIs, rankings, searches, aggregations | `src/transformations/business_rules.py` |
| Storage layers (raw / staging / processed) | `src/storage/` |
| Orchestration | `src/pipelines/` |
| Structured logging + run metrics | `src/monitoring/` |
| Charts | `src/visualization/plots.py` |
| Tests | `tests/` |

## Repository structure

```text
tmdb-spark-pipeline/
├── config/                     # environment config files (dev/prod/test)
│   ├── dev.yaml
│   ├── prod.yaml
│   └── test.yaml
├── data/
│   ├── raw/                    # untouched TMDB API responses
│   ├── staging/                # cleaned parquet tables
│   ├── processed/              # KPI CSV outputs and analytics tables
│   └── samples/                # small fixture data for offline tests
├── docs/
│   ├── architecture.md
│   ├── data_dictionary.md
│   ├── pipeline_design.md
│   ├── report.md
│   └── figures/                # generated charts
├── logs/                       # pipeline logs and run metrics
├── scripts/
│   ├── fetch_sample.py
│   └── run_pipeline.py         # main entry point
├── src/
│   ├── ingestion/              # API + file ingestion code
│   ├── monitoring/             # logging and metrics
│   ├── pipelines/              # orchestration layers
│   ├── storage/                # parquet and CSV writers/readers
│   ├── transformations/        # cleaning, validation, KPI logic
│   ├── utils/                  # config, constants, helpers
│   ├── visualization/          # Matplotlib chart generation
│   └── __init__.py
├── tests/                      # unit and integration tests
├── docker-compose.yml
├── Dockerfile
├── pyproject.toml
├── requirements.txt
├── README.md
└── .env.example                # example env file for TMDB credentials
```

## Architecture

![Pipeline architecture: TMDB API through ingestion, cleaning, validation, staging, KPIs, processed reports, and visualization, with a dead-letter path on ingestion failure and an operations side-channel for logs and metrics](docs/images/architecture.png)

```
TMDB API -> data/raw (untouched JSON) -> data/staging (clean parquet) -> data/processed (KPI reports) -> docs/figures (charts)
```

Each layer is written to disk before the next one starts, so any stage can be
re-run without repeating the ones before it — see [docs/architecture.md](docs/architecture.md)
for why, and [docs/pipeline_design.md](docs/pipeline_design.md) for the
stage-by-stage walkthrough.

## Setup

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

cp .env.example .env      # then paste your TMDB token into .env
```

You need Java 8/11/17 installed for Spark. Check with `java -version`. Or
skip all of that — see [Challenges](#challenges) below.

## Run it

**Recommended: Docker** — sidesteps every issue in [Challenges](#challenges)
below by running in a container with a known-good JDK and Python, regardless
of what's installed on your machine:

```bash
docker compose run --rm pipeline                                                   # incremental (default)
docker compose run --rm pipeline python3 scripts/run_pipeline.py --env dev --mode daily  # full refetch
```

**Or directly**, once Setup above is done:

```bash
python scripts/run_pipeline.py --env dev                 # full run
python scripts/run_pipeline.py --env dev --skip-ingest   # reuse raw data, no API calls
python scripts/run_pipeline.py --env dev --mode incremental
python scripts/fetch_sample.py                           # refresh data/samples/
```

Incremental mode only fetches movie IDs that are missing from staging, and it
returns cleanly when there is nothing new to process.

## Test it

```bash
pytest -q
```

Tests run entirely offline: cleaning and KPI tests use `data/samples/`, and the
API tests fake the HTTP layer.

## Outputs

- `data/staging/movies/` — cleaned parquet table (22 columns, one row per film)
- `data/processed/rankings/*` — the ten best/worst tables
- `data/processed/searches/*` — the two named searches (Bruce Willis Sci-Fi/Action, Uma Thurman + Tarantino)
- `data/processed/{franchise_vs_standalone,top_franchises,top_directors,roi_by_genre,yearly_box_office}/`
- `docs/figures/*.png` — the five required charts
- `logs/pipeline.log`, `logs/metrics_<run_id>.json` — what happened and how long it took

## Docs

- [docs/architecture.md](docs/architecture.md) — why the layers are shaped this way
- [docs/pipeline_design.md](docs/pipeline_design.md) — stage-by-stage walkthrough and failure handling
- [docs/data_dictionary.md](docs/data_dictionary.md) — every column, its type, and its meaning
- [docs/report.md](docs/report.md) — the final written report: findings, methodology, conclusions
- [Challenges](#challenges) — real environment/version issues hit while setting this up, and how Docker avoids them

## Challenges

Getting this running directly on a Windows host (no container) surfaced
several real package/environment incompatibilities, each one a genuine
version mismatch, not a code bug:

- **Python version vs. prebuilt wheels** — a brand-new Python release had no
  prebuilt `matplotlib`/`numpy` wheels yet, forcing a from-source build that
  needs an MSVC compiler most machines don't have installed. Fixed by using
  Python 3.12 instead.
- **JDK version vs. Spark 3.5.1** — JDK 24+ permanently removed the Security
  Manager, which breaks Hadoop's `UserGroupInformation` (used even in plain
  local mode) with `UnsupportedOperationException: getSubject is not
  supported`. Fixed by using JDK 17/21.
- **A different Spark install already on `SPARK_HOME`** — PySpark silently
  launched *that* version's JVM instead of the one matching the pinned
  `pyspark==3.5.1`, failing with a Py4J constructor mismatch. Fixed by
  unsetting `SPARK_HOME` for this project.
- **Missing `winutils.exe`/`hadoop.dll`** — Windows-only: local parquet/CSV
  writes fail without Hadoop's native file-access shim available on
  `HADOOP_HOME`.
- **`distutils` removed from Python 3.12** — pyspark's own `toPandas()`
  (used by every chart) still imports it internally. Fixed by importing
  `setuptools` (which restores it) first thing in `scripts/run_pipeline.py`.

**Docker solves all five of these at once.** The `Dockerfile`/
`docker-compose.yml` in this repo build a container from a known-good JDK 17
base image with its own isolated Python — none of the host's Java, Python,
or Spark installs matter once you're inside it. Verified directly: `docker
compose run --rm pipeline` ran the full pipeline successfully on the very
first attempt, with none of the setup above. That's why it's the
recommended way to run this project.

## Notes / known limitations

- `coalesce(1)` on writes is fine at this data size and must be removed at scale.
- `data/processed` is fully overwritten each run — no history is kept yet.
- TMDB rate limits are handled by backoff (honoring `Retry-After` when the API
  sends one) plus a circuit breaker that gives up on the batch after too many
  consecutive transient failures — still not a token bucket.
