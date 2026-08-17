#!/usr/bin/env python
"""spark_streaming_to_postgres.py -- required project deliverable.

Thin command line wrapper around src/_05_pipelines/streaming_pipeline.py.

Usage:
    python scripts/spark_streaming_to_postgres.py                    # run until Ctrl+C
    python scripts/spark_streaming_to_postgres.py --duration 60      # stop after 60s
    python scripts/spark_streaming_to_postgres.py --console          # print, no database
    python scripts/spark_streaming_to_postgres.py --no-aggregates    # raw events only
    python scripts/spark_streaming_to_postgres.py --reset-checkpoints

Exit code 0 = clean stop, 1 = failure. Schedulers and supervisors read this.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src._06_monitoring.logging import get_logger, setup_logging  # noqa: E402
from src._05_pipelines import streaming_pipeline  # noqa: E402
from src._01_utils.config import load_config  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Stream CSV events into PostgreSQL with Spark")
    parser.add_argument("--env", default=None, help="dev | test | prod")
    parser.add_argument("--duration", type=int, default=None,
                        help="Stop automatically after N seconds")
    parser.add_argument("--console", action="store_true",
                        help="Print to the terminal instead of writing to Postgres")
    parser.add_argument("--no-aggregates", action="store_true",
                        help="Skip the windowed aggregate query")
    parser.add_argument("--reset-checkpoints", action="store_true",
                        help="Delete streaming state and reprocess every file")
    args = parser.parse_args()

    cfg = load_config(args.env)
    setup_logging(cfg["logging"]["level"], cfg["logging"]["file"],
                  cfg["logging"]["json"])
    log = get_logger("spark_streaming_to_postgres")

    try:
        if args.reset_checkpoints:
            streaming_pipeline.reset_checkpoints(cfg)
        result = streaming_pipeline.run(
            cfg,
            duration_seconds=args.duration,
            with_aggregates=not args.no_aggregates,
            console_only=args.console,
        )
        log.info("Run summary", extra={"context": result})
        return 0
    except Exception:  # noqa: BLE001
        log.error("Streaming job aborted", exc_info=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
