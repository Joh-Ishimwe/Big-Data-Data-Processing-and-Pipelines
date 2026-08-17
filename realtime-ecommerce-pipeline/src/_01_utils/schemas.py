"""Spark schemas.

For a streaming file source an explicit schema is NOT optional. Spark cannot
infer a schema from files that do not exist yet, and even if it could, schema
inference sampling different files at different times would make the stream
non-deterministic. Declaring the schema is what lets the job start before any
data has arrived.

Everything is read as StringType first, then cast in the transformation layer.
This is deliberate: if Spark casts on read, a bad value becomes a silent null
and you never learn it was bad. Casting ourselves lets us catch it and
quarantine the row.
"""
from pyspark.sql.types import StringType, StructField, StructType

from src._01_utils.constants import CSV_COLUMNS

RAW_EVENT_SCHEMA = StructType(
    [StructField(name, StringType(), True) for name in CSV_COLUMNS]
)

# Column list of the cleaned table, in the order it is written to Postgres.
CLEAN_EVENT_COLUMNS = [
    "event_id", "user_id", "session_id", "event_type", "product_id",
    "category", "price", "quantity", "revenue", "country", "device",
    "event_timestamp", "ingested_at", "source_file", "batch_id",
]
