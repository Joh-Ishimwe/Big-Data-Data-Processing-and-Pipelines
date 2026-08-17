#!/usr/bin/env python
"""data_generator.py -- required project deliverable.

Thin command line wrapper. The real logic lives in
src/_02_ingestion/generator.py so that it can be imported and unit tested;
this file only parses arguments.

Usage:
    python scripts/data_generator.py                       # run forever, 5s interval
    python scripts/data_generator.py --files 10            # write 10 files, then stop
    python scripts/data_generator.py --interval 1 --rows 500
    python scripts/data_generator.py --dirty-rate 0.2      # stress the quarantine path
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src._02_ingestion.generator import EventGenerator  # noqa: E402
from src._06_monitoring.logging import get_logger, setup_logging  # noqa: E402
from src._01_utils.config import load_config  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate fake e-commerce events")
    parser.add_argument("--env", default=None, help="dev | test | prod")
    parser.add_argument("--files", type=int, default=None,
                        help="Number of CSV files to write (default: forever)")
    parser.add_argument("--rows", type=int, default=None,
                        help="Rows per file (overrides config)")
    parser.add_argument("--interval", type=float, default=None,
                        help="Seconds between files (overrides config)")
    parser.add_argument("--dirty-rate", type=float, default=None,
                        help="Fraction of corrupted rows, 0.0 to 1.0")
    parser.add_argument("--seed", type=int, default=None,
                        help="Random seed for reproducible output")
    args = parser.parse_args()

    cfg = load_config(args.env)
    setup_logging(cfg["logging"]["level"], cfg["logging"]["file"],
                  cfg["logging"]["json"])
    log = get_logger("data_generator")

    if args.rows is not None:
        cfg["generator"]["events_per_file"] = args.rows
    if args.interval is not None:
        cfg["generator"]["interval_seconds"] = args.interval
    if args.dirty_rate is not None:
        cfg["generator"]["dirty_rate"] = args.dirty_rate

    generator = EventGenerator(cfg, seed=args.seed)
    log.info("Generator starting",
             extra={"context": {"output_dir": str(generator.output_dir),
                                "rows_per_file": generator.events_per_file,
                                "interval_seconds": generator.interval_seconds,
                                "dirty_rate": generator.dirty_rate,
                                "files": "unlimited" if args.files is None else args.files}})
    try:
        written = generator.run(num_files=args.files)
        log.info("Generator finished", extra={"context": {"files_written": written}})
        return 0
    except Exception:  # noqa: BLE001
        log.error("Generator aborted", exc_info=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
