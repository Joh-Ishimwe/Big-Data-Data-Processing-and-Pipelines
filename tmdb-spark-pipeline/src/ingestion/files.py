"""Reading/writing the raw JSON landing zone.

Raw data is written to disk exactly as the API returned it, before any
cleaning. That way you can re-run the whole transformation without hitting the
API again — and you can prove what the source actually said on a given day.
"""
from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any, Dict, List

from src.monitoring.logging import get_logger

log = get_logger(__name__)


def write_raw_json(records: List[Dict[str, Any]], raw_dir: str,
                   run_date: str | None = None) -> str:
    """Write one newline-delimited JSON file (one movie per line).

    NDJSON, not a JSON array: Spark reads line-delimited JSON natively and can
    split the file across workers.
    """
    run_date = run_date or date.today().isoformat()
    out_dir = Path(raw_dir) / f"ingest_date={run_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "movies.json"
    with path.open("w", encoding="utf-8") as fh:
        for record in records:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
    # DEBUG, not INFO: TMDBClient.fetch_many() already logged the headline
    # "Fetched N/M movies" -- this is the implementation detail behind it.
    log.debug("Wrote raw file",
              extra={"context": {"path": str(path), "records": len(records)}})
    return str(path)


def write_failures(failures: List[Dict[str, Any]], raw_dir: str,
                   run_date: str | None = None) -> str | None:
    """Persist the dead-letter list: what we could not fetch and why."""
    if not failures:
        return None
    run_date = run_date or date.today().isoformat()
    out_dir = Path(raw_dir) / f"ingest_date={run_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "failures.json"
    path.write_text(json.dumps(failures, indent=2), encoding="utf-8")
    # DEBUG, not WARNING: each failed movie already got its own warning/error
    # log -- this is just where the dead-letter file for them landed.
    log.debug("Wrote failure report",
              extra={"context": {"path": str(path), "count": len(failures)}})
    return str(path)


def latest_raw_path(raw_dir: str) -> str:
    """Find the newest ingest_date=... folder in the raw zone."""
    base = Path(raw_dir)
    partitions = sorted(p for p in base.glob("ingest_date=*") if p.is_dir())
    if not partitions:
        raise FileNotFoundError(f"No raw partitions under {base}")
    return str(partitions[-1] / "movies.json")
