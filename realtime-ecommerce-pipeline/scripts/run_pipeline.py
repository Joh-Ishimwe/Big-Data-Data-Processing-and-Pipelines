#!/usr/bin/env python
"""run_pipeline.py -- the single entry point: one process, one main().

Not one of the graded deliverables (those are data_generator.py and
spark_streaming_to_postgres.py, which stay standalone and untouched for
manual/local use). This script is what actually runs in the Docker
container: it starts the event generator on a background thread and the
Spark streaming job on the main thread, so the whole pipeline is one
process, one container, one command.

Usage:
    python scripts/run_pipeline.py                     # generator + streaming, forever
    python scripts/run_pipeline.py --duration 60        # stop everything after 60s
    python scripts/run_pipeline.py --console            # skip Postgres, print to terminal
    python scripts/run_pipeline.py --files 10 --rows 500 --dirty-rate 0.2
    python scripts/run_pipeline.py --reset-checkpoints

Stopping: Ctrl+C (SIGINT) is caught by the main thread, which stops the Spark
queries gracefully (see src/_05_pipelines/streaming_pipeline.py). The generator
runs as a daemon thread and dies with the process -- its writes are atomic
(temp name, then rename), so the worst case is one orphaned .tmp_ file, which
Spark's file source already ignores.
"""
from __future__ import annotations

import argparse
import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src._02_ingestion.generator import EventGenerator  # noqa: E402
from src._06_monitoring.logging import get_logger, setup_logging  # noqa: E402
from src._05_pipelines import streaming_pipeline  # noqa: E402
from src._01_utils.config import load_config  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run the whole real-time pipeline (generator + Spark streaming) in one process")
    parser.add_argument("--env", default=None, help="dev | test | prod")
    parser.add_argument("--duration", type=int, default=None,
                         help="Stop everything automatically after N seconds")
    parser.add_argument("--console", action="store_true",
                         help="Skip Postgres; print transformed rows instead")
    parser.add_argument("--no-aggregates", action="store_true")
    parser.add_argument("--reset-checkpoints", action="store_true")
    parser.add_argument("--files", type=int, default=None,
                         help="Generator: write this many files, then stop generating")
    parser.add_argument("--rows", type=int, default=None, help="Generator: rows per file")
    parser.add_argument("--interval", type=float, default=None, help="Generator: seconds between files")
    parser.add_argument("--dirty-rate", type=float, default=None, help="Generator: fraction of corrupted rows")
    parser.add_argument("--seed", type=int, default=None, help="Generator: random seed")
    args = parser.parse_args()

    cfg = load_config(args.env)
    setup_logging(cfg["logging"]["level"], cfg["logging"]["file"], cfg["logging"]["json"])
    log = get_logger("run_pipeline")

    if args.rows is not None:
        cfg["generator"]["events_per_file"] = args.rows
    if args.interval is not None:
        cfg["generator"]["interval_seconds"] = args.interval
    if args.dirty_rate is not None:
        cfg["generator"]["dirty_rate"] = args.dirty_rate

    if args.reset_checkpoints:
        streaming_pipeline.reset_checkpoints(cfg)

    generator = EventGenerator(cfg, seed=args.seed)
    gen_thread = threading.Thread(
        target=generator.run,
        kwargs={"num_files": args.files},
        name="event-generator",
        daemon=True,
    )
    gen_thread.start()
    log.info("Generator started on background thread",
             extra={"context": {"output_dir": str(generator.output_dir),
                                 "rows_per_file": generator.events_per_file,
                                 "interval_seconds": generator.interval_seconds,
                                 "dirty_rate": generator.dirty_rate,
                                 "files": "unlimited" if args.files is None else args.files}})

    try:
        result = streaming_pipeline.run(
            cfg,
            duration_seconds=args.duration,
            with_aggregates=not args.no_aggregates,
            console_only=args.console,
        )
        log.info("Run summary", extra={"context": result})
        return 0
    except Exception:  # noqa: BLE001
        log.error("Pipeline aborted", exc_info=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
