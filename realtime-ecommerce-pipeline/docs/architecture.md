# Architecture Notes

## Why a folder is the interface

The generator and the Spark job share nothing but a directory. No shared
library, no API, no coordination. That is not laziness — it is the property
that makes the system replaceable. Swap the generator for a real webserver's
log shipper and Spark does not change. Swap Spark for something else and the
generator does not change.

The cost is that a folder has no schema and no acknowledgement. You cannot ask
it "did you get my message?". Everything the checkpoint does is compensating
for that missing acknowledgement.

## Why the checkpoint exists

The checkpoint directory holds two things: which input files have already been
processed, and the state of any stateful operation (the open aggregate
windows).

Delete it, and the stream reprocesses every file it can see. That is survivable
here **only** because the database write is idempotent. On a non-idempotent
sink, deleting a checkpoint duplicates your entire history.

Each streaming query needs its **own** checkpoint directory. The events query
and the aggregates query in this project use `checkpoints/events` and
`checkpoints/aggregates`. Sharing one would corrupt both.

## Why two queries instead of one

The raw events go to Postgres in `append` mode. The aggregates go in `update`
mode. A single streaming query has one output mode, so these must be two
queries.

The cost is that the source files are read twice. At this scale that is fine.
At a larger scale you would write the clean events to a durable stream (Kafka,
or Delta/Iceberg) once, and run the aggregation off that — which is exactly
the medallion pattern from batch work, applied to streams.

## Output modes, plainly

| Mode | Emits | Use when |
|---|---|---|
| `append` | Only brand-new rows | Non-aggregated data, or aggregates whose window is closed for good |
| `update` | Rows that changed since last trigger | Aggregates you are UPSERTing — what this project uses |
| `complete` | The entire result table, every trigger | Small aggregates only; the output grows forever otherwise |

## Why quarantine is an Iceberg table, not plain CSVs

Postgres already has a metadata layer -- it's an ACID database. Quarantine
didn't: plain CSVs have no transaction log, which causes five problems:

| Problem | Plain files | Iceberg |
|---|---|---|
| Counting rows | Open every file | Read from manifest stats |
| Crash mid-write | Readers see a half-written table | Commit is atomic |
| Two writers at once | Corrupt each other | One commits, the other retries |
| Adding a column | Rewrite everything | Schema evolution, no rewrite |
| "What did this look like last Tuesday?" | Impossible | `VERSION AS OF` |

Table: `iceberg.quarantine.events`, a Hadoop catalog (no metastore) rooted at
`quarantine_dir`. Partitioned by `reject_reason`, not `batch_id` (unbounded,
would recreate the small-files problem). `scripts/verify_quarantine.py`
exercises counting, history, and time travel against it.

## What is deliberately not built

- **No Kafka.** The brief specifies files. Files are also the right teaching
  tool: they make "what counts as a new record?" a visible, physical question.
- **No exactly-once Spark configuration.** Solved at the sink instead, where it
  is cheap and provable. This is what production systems actually do.
- **No archiving of consumed files.** Spark's `cleanSource` option can move or
  delete processed files, but it interacts badly with checkpoints and is worth
  understanding before enabling. Noted as a limitation rather than half-done.
- **No schema evolution.** A new column in the CSV is ignored by the explicit
  schema. That is arguably the right default — silent acceptance of unknown
  columns is how bad data gets in — but it means a genuine schema change needs
  a code change.
