#!/usr/bin/env python
"""run_pipeline.py -- the single entry point, what Docker actually runs.

Not a graded deliverable (those are data_generator.py and
spark_streaming_to_postgres.py, kept standalone for manual use). Runs the
generator on a background thread and the Spark job on the main thread --
one process, one container, one command.

Usage:
    python scripts/run_pipeline.py                     # generator + streaming, forever
    python scripts/run_pipeline.py --duration 60        # stop everything after 60s
    python scripts/run_pipeline.py --console            # skip Postgres, print to terminal
    python scripts/run_pipeline.py --files 10 --rows 500 --dirty-rate 0.2
    python scripts/run_pipeline.py --reset-checkpoints

Ctrl+C stops the generator first (no new files after that), then Spark
drains whatever's already on disk and stops itself once it has caught up --
see on_interrupt in spark_streaming_to_postgres.run().
"""
from __future__ import annotations

import argparse
import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.data_generator import EventGenerator  # noqa: E402
from scripts import spark_streaming_to_postgres as streaming  # noqa: E402
from scripts.spark_streaming_to_postgres import get_logger, load_config, setup_logging  # noqa: E402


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
        streaming.reset_checkpoints(cfg)

    generator = EventGenerator(cfg, seed=args.seed)
    stop_generator_event = threading.Event()
    gen_thread = threading.Thread(
        target=generator.run,
        kwargs={"num_files": args.files, "stop_event": stop_generator_event},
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

    def stop_generator() -> None:
        """Ctrl+C hook: stop new files first, so Spark's drain-then-stop
        below sees a folder that has genuinely stopped growing."""
        log.info("Stopping generator; Spark will drain remaining files then stop")
        stop_generator_event.set()
        gen_thread.join(timeout=30)

    try:
        result = streaming.run(
            cfg,
            duration_seconds=args.duration,
            with_aggregates=not args.no_aggregates,
            console_only=args.console,
            on_interrupt=stop_generator,
        )
        log.info("Run summary", extra={"context": result})
        return 0
    except Exception:  # noqa: BLE001
        log.error("Pipeline aborted", exc_info=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
