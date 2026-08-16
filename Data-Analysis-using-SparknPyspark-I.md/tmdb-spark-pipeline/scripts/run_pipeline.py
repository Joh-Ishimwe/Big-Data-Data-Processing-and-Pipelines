#!/usr/bin/env python
"""Command line entry point.

    python scripts/run_pipeline.py --env dev
    python scripts/run_pipeline.py --env dev --skip-ingest   # reuse raw data
    python scripts/run_pipeline.py --env dev --mode incremental

Exit code 0 = success, 1 = failure. Schedulers (cron, Airflow) read that code
to decide whether to alert, so never swallow an error silently.
"""
from __future__ import annotations

# pyspark 3.5.x's toPandas() (used by every chart in visualization/plots.py)
# still does `from distutils.version import LooseVersion` internally, and
# distutils was removed from the standard library in Python 3.12. Importing
# setuptools activates its bundled distutils shim -- this must happen before
# anything calls toPandas(), so it's the very first thing this script does.
import setuptools  # noqa: F401,E402

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.monitoring.logging import get_logger, setup_logging  # noqa: E402
from src.pipelines import daily_pipeline, incremental_pipeline  # noqa: E402
from src.utils.config import load_config, project_path  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the TMDB pipeline")
    parser.add_argument("--env", default=None, help="dev | test | prod")
    parser.add_argument("--mode", default="daily", choices=["daily", "incremental"])
    parser.add_argument("--skip-ingest", action="store_true",
                        help="Reuse the latest raw file instead of calling the API")
    args = parser.parse_args()

    cfg = load_config(args.env)
    log_file = cfg["logging"]["file"]
    setup_logging(level=cfg["logging"]["level"],
                  # Anchored to the project root, not the current working
                  # directory -- otherwise `cd scripts && python run_pipeline.py`
                  # would silently write to scripts/logs/ instead of logs/.
                  log_file=project_path(cfg, log_file) if log_file else None,
                  as_json=cfg["logging"]["json"],
                  # .get(): older configs without this key just default to INFO
                  console_level=cfg["logging"].get("console_level", "INFO"))
    log = get_logger("run_pipeline")

    try:
        if args.mode == "daily":
            result = daily_pipeline.run(cfg, skip_ingest=args.skip_ingest)
        else:
            result = incremental_pipeline.run(cfg)
        # DEBUG, not INFO: daily_pipeline/incremental_pipeline already logged
        # their own short "finished successfully in Xs" summary -- this is
        # the same data again, kept in full in the file.
        log.debug("Run summary", extra={"context": result})
        return 0
    except Exception:  # noqa: BLE001
        log.error("Run aborted", exc_info=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
