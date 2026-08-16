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

You need Java 8/11/17 installed for Spark. Check with `java -version`.

**Windows, tested with:** Python 3.12, JDK 21 (Java 24+ breaks Hadoop on
Spark 3.5.x), and `winutils.exe`/`hadoop.dll` on `HADOOP_HOME` (required for
local file writes). If another Spark install already sets `SPARK_HOME`,
unset it for this project so PySpark uses the pinned `pyspark==3.5.1`
instead.

## Run it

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

## Notes / known limitations

- `coalesce(1)` on writes is fine at this data size and must be removed at scale.
- `data/processed` is fully overwritten each run — no history is kept yet.
- TMDB rate limits are handled by backoff (honoring `Retry-After` when the API
  sends one) plus a circuit breaker that gives up on the batch after too many
  consecutive transient failures — still not a token bucket.
