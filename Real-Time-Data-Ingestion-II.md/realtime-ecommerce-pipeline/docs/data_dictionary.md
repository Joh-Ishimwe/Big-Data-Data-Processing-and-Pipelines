# Data Dictionary

## Input CSV — `data/raw/incoming/events_*.csv`

Every column is read as text. Casting happens in Spark, not on read, so that
bad values can be caught and reported rather than silently becoming null.

| Column | Example | Meaning |
|---|---|---|
| event_id | `ada6b2eb-...` | UUID, unique per event. Becomes the primary key. |
| user_id | `190` | Integer user identifier |
| session_id | `sess_387` | Browsing session |
| event_type | `view` | One of: view, add_to_cart, purchase, remove_from_cart, search |
| product_id | `P00018` | Product code |
| category | `toys` | Product category |
| price | `519.52` | Unit price, USD |
| quantity | `1` | Units. Only meaningful for purchases. |
| country | `NG` | ISO country code |
| device | `tablet` | mobile / desktop / tablet |
| event_timestamp | `2026-08-10 07:59:01` | When the event happened (UTC) |

## `ecommerce.user_events`

| Column | Type | Notes |
|---|---|---|
| event_id | UUID | **PRIMARY KEY.** This is what makes replays safe. |
| user_id | INTEGER | NOT NULL |
| session_id | TEXT | |
| event_type | TEXT | NOT NULL, lowercased and trimmed |
| product_id | TEXT | NOT NULL |
| category | TEXT | lowercased |
| price | NUMERIC(12,2) | |
| quantity | INTEGER | |
| revenue | NUMERIC(14,2) | `price * quantity` for purchases; **NULL otherwise** |
| country | TEXT | uppercased |
| device | TEXT | lowercased |
| event_timestamp | TIMESTAMPTZ | Event time, from the payload |
| ingested_at | TIMESTAMPTZ | Processing time, set by Spark |
| source_file | TEXT | Which CSV the row came from — the cheapest debugging tool you have |
| batch_id | BIGINT | Which micro-batch wrote it |

**Why revenue is NULL and not 0 for a view.** Zero is a number; it participates
in averages. If every view carried revenue 0, `AVG(revenue)` across all events
would be dragged toward zero and would answer a question nobody asked. NULL
means "not applicable", and SQL aggregates skip it.

**ingested_at minus event_timestamp is your end-to-end latency**, available in
SQL at any time. This is deliberate: latency you cannot query is latency you
will not monitor.

## `ecommerce.event_counts_by_minute`

| Column | Type | Notes |
|---|---|---|
| window_start | TIMESTAMPTZ | Part of the primary key |
| window_end | TIMESTAMPTZ | Always window_start + 1 minute |
| event_type | TEXT | Part of the primary key |
| event_count | BIGINT | |
| unique_users | BIGINT | `approx_count_distinct` — approximate on purpose |
| total_revenue | NUMERIC(16,2) | Nulls coalesced to 0 before summing |
| updated_at | TIMESTAMPTZ | Set on every upsert |

`unique_users` uses an approximation (HyperLogLog) because an exact distinct
count requires holding every user id in state. On a stream that runs for weeks,
that state grows without bound. The approximation has a small error, typically
a few percent, in exchange for constant memory.

Windows are UPSERTed, not appended, because a late event legitimately changes a
window that was already written.

## `ecommerce.pipeline_runs`

One row per micro-batch, written by the pipeline itself.

| Column | Type | Notes |
|---|---|---|
| run_id | TEXT | One per process launch |
| batch_id | BIGINT | Spark's micro-batch number |
| rows_in | BIGINT | Rows read |
| rows_written | BIGINT | Rows accepted |
| rows_quarantined | BIGINT | Rows rejected |
| batch_duration_ms | BIGINT | Wall clock for the batch |
| recorded_at | TIMESTAMPTZ | |

## Quarantine files — `data/raw/quarantine/batch_id=N/*.csv`

All the input columns plus `reject_reason`:

| reject_reason | Meaning |
|---|---|
| `missing_event_id` | Blank or absent id |
| `invalid_user_id` | Not an integer |
| `missing_product_id` | Blank product code |
| `invalid_timestamp` | Unparseable date |
| `unknown_event_type` | Not in the allowed list |
| `invalid_price` | Not a number |
| `price_out_of_range` | Outside 0.01 – 100,000 |
| `invalid_quantity` | Not a number |
| `quantity_out_of_range` | Outside 1 – 100 |
| `timestamp_in_future` | More than an hour ahead of now |

Only the **first** failing rule is reported, which keeps the column readable.
If you need every failure per row, that is a change to `add_validation_flag`.
