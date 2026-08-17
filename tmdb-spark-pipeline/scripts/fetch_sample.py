#!/usr/bin/env python
"""Fetch a couple of movies and save them to data/samples/.

Sample data lets you (and your tests) run the transformation logic without an
API key and without a network. Commit samples; never commit full raw data.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.ingestion.api import TMDBClient  # noqa: E402
from src.monitoring.logging import setup_logging  # noqa: E402
from src.utils.config import load_config  # noqa: E402

SAMPLE_IDS = [19995, 597, 0]  # two real films plus one deliberate 404


def main() -> int:
    setup_logging("INFO", None, as_json=False)
    cfg = load_config()
    out = Path(cfg["project_root"]) / "data" / "samples" / "movies_sample.json"
    out.parent.mkdir(parents=True, exist_ok=True)

    with TMDBClient(cfg) as client:
        records, failures = client.fetch_many(SAMPLE_IDS)

    with out.open("w", encoding="utf-8") as fh:
        for record in records:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
    print(f"Wrote {len(records)} sample records to {out} ({len(failures)} failed)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
