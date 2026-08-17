# Architecture

![Pipeline architecture: TMDB API through ingestion, cleaning, validation, staging, KPIs, processed reports, and visualization, with a dead-letter path on ingestion failure and an operations side-channel for logs and metrics](images/architecture.png)

## The three storage layers

```
        TMDB API
           |
           v
   +----------------+   raw: exactly what the API sent, one JSON object per line,
   |  data/raw/     |   partitioned by ingest_date. Never edited. This is your
   +----------------+   "receipt" — you can always prove what the source said.
           |
           v
   +----------------+   staging: cleaned, typed, deduplicated, validated.
   | data/staging/  |   Parquet. One row per movie, 22 columns.
   +----------------+   This is the table analysts would query.
           |
           v
   +----------------+   processed: business aggregates. Small CSVs meant for
   | data/processed/|   humans and dashboards, not for further processing.
   +----------------+
```

This is often called bronze / silver / gold, or raw / staging / processed. The
names differ; the idea never does: **never overwrite the thing you cannot
re-create.** The API might delete a movie tomorrow; your raw file will still
have it.

## Why separate ingestion from transformation

Ingestion talks to the outside world, so it is slow and it fails in ways you do
not control. Transformation is pure computation on data you already have. If
they lived in one function, a bug in a genre split would force you to re-download
everything. Separated, you run:

```bash
python scripts/run_pipeline.py --skip-ingest
```

and iterate on the logic in seconds.

## Why Spark for 19 movies

You do not need Spark for 19 rows — pandas would be faster. The point is that
the *code you write* is the same for 19 rows and 19 million: the exact same
`clean_movies()` runs on a laptop or on a 50-node cluster, because Spark
describes *what* to compute and decides *how* to distribute it at run time.
Learning the API on small data is cheap; learning it during an incident is not.

## Key Spark ideas used here

- **DataFrame**: a distributed table with a schema. Immutable — every operation
  returns a new one.
- **Lazy evaluation**: `filter`, `withColumn`, `groupBy` build a *plan*. Nothing
  runs until an *action* (`count`, `collect`, `write`) asks for a result. This
  lets Spark optimise the whole chain at once.
- **Shuffle**: moving rows between machines so that all rows with the same key
  land together (needed by `groupBy`, `join`, `distinct`). Shuffles are the
  expensive part of any Spark job. `spark.sql.shuffle.partitions` controls how
  many pieces the data is split into afterwards.
- **cache()**: keep a DataFrame in memory because you are about to use it more
  than once. Without it, Spark recomputes the whole chain each time.
- **Explicit schema**: we declare the shape of the JSON rather than letting
  Spark infer it, so the pipeline is deterministic and reads the file once.

## Failure philosophy

| Failure | Response |
|---|---|
| API timeout, 5xx, connection reset | Retry with exponential backoff + jitter |
| 404 / 401 / 403 | Do not retry — record in `failures.json` and continue |
| One movie fails entirely | Log it, keep the other 18 |
| Zero movies fetched | Abort the run (empty output is worse than no output) |
| Data quality error (dupes, missing ids) | Abort before writing to staging |
| Data quality warning (odd runtime) | Log and continue |
| A chart fails to render | Log and continue — charts are not the product |
