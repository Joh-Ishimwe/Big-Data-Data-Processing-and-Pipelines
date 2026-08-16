# Pipeline design

## Stage 1 — Ingestion (`src/ingestion/api.py`, `files.py`)

For each movie id, call `GET /movie/{id}?append_to_response=credits`.

`append_to_response` bundles cast and crew into the same response. Two API calls
per movie becomes one — with 19 films that is 19 fewer round trips; with 19,000
it is the difference between a 20-minute job and a 40-minute one.

Failure handling, in the order the code checks it:

1. `requests.Timeout` / `ConnectionError` -> **transient** -> retry.
2. Status in {408, 429, 500, 502, 503, 504} -> **transient** -> retry.
3. Status in {400, 401, 403, 404, 405, 422} -> **permanent** -> record and skip.
4. A 200 whose body is not JSON -> transient (usually a proxy error page).

Backoff waits 1s, 2s, 4s, 8s..., capped, plus up to 10% random jitter. The
jitter matters when many workers retry at once: without it they all wake at the
same instant and knock the server over again ("thundering herd"). If a
transient response carries a `Retry-After` header (seconds or an HTTP-date),
that value is used as a floor over the backoff instead of being ignored — the
server is telling us exactly how long to wait, not guessing.

`fetch_many()` also runs a circuit breaker: if `circuit_breaker_threshold`
(config, per environment) ids in a row exhaust their retries, the rest of the
batch is skipped immediately instead of each retrying to exhaustion in turn.
That distinguishes "the API itself is down" (one clear signal, fast) from "a
few unlucky movies failed" (which keeps going normally). A one-off permanent
failure (a 404) does not count toward or reset that streak — it says nothing
about whether the API is healthy.

Movie id `0` is in the required list and does not exist. That is deliberate:
it forces the pipeline to prove it survives a 404. The failure is written to
`data/raw/ingest_date=.../failures.json` — a **dead-letter file**, the standard
pattern for "we could not process this, do not lose the fact that it happened".

## Stage 2 — Transformation (`src/transformations/cleaning.py`)

Order matters, and each step assumes the one before it ran:

1. **Flatten** nested structures. `genres` arrives as a list of objects; we turn
   it into `"Action|Adventure|Sci-Fi"`. `belongs_to_collection` becomes just its
   name. Cast is sorted by billing order before being joined. `director` is the
   crew members whose `job` is `Director`.
2. **Cast types.** Strings become dates, numbers, longs. Spark's `cast()`
   returns `null` for anything unconvertible, which is exactly the requested
   "set invalid values to NaN".
3. **Fix impossible values.** `budget = 0` means "unknown", not "free", so it
   becomes null. Same for revenue and runtime. A `vote_average` backed by zero
   votes becomes null. Placeholder text like `"No Data"` becomes null.
4. **Convert money to millions.**
5. **Filter rows**: require id and title, drop duplicate ids, require at least
   10 non-null columns, keep only `status = 'Released'`, then drop `status`.
6. **Finalize**: drop the forbidden columns, apply the required column order.

Each function takes a DataFrame and returns a DataFrame, so they compose with
`.transform(...)` and every one is independently testable.

## Stage 3 — Validation (`validation.py`)

Runs *after* cleaning and *before* writing. Two severities: `error` stops the
run; `warning` is logged. The reason this exists: a pipeline that finishes
green while writing garbage is the most expensive kind of bug, because nobody
finds it until a decision has been made on the bad numbers.

## Stage 4 — KPIs (`business_rules.py`)

`rank_movies()` is the single reusable ranking function behind all ten
best/worst tables. It takes a metric, a direction, and optional floors on budget
and vote count. It drops nulls first — otherwise a film with unknown revenue
would win "lowest revenue", which is a classic silent bug.

`required_searches()` names the two specific lookups the brief asks for
(Bruce Willis Sci-Fi/Action films; Uma Thurman films directed by Tarantino) on
top of the generic `search_by_cast_and_genres` / `search_by_cast_and_director`
helpers, and the pipeline writes each to `data/processed/searches/`.

Aggregations use `explode()` where a row holds a packed list: one film with
`"Action|Sci-Fi"` becomes two rows, one per genre, so `groupBy("genre")` works.

Median uses `percentile_approx`. An exact median requires a full sort of all
data in one place; the approximate version is distributed and is what you use
in practice.

## Stage 5 — Visualisation (`visualization/plots.py`)

Always aggregate in Spark first, then `.toPandas()` on the small result.
Calling `toPandas()` on a full table pulls every row into the driver process
and is one of the most common ways beginners crash a Spark job.

## Idempotency

Re-running the same day produces the same output — writes use
`mode("overwrite")` and the raw zone is partitioned by ingest date. A pipeline
you cannot safely re-run is a pipeline you cannot fix at 3am.
