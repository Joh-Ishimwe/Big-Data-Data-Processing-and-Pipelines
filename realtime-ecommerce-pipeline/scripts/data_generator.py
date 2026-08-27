#!/usr/bin/env python
"""Generate fake e-commerce events and write them as CSV files.

"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import random
import shutil
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml
from dotenv import load_dotenv

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #
EVENT_TYPES = ["view", "add_to_cart", "purchase", "remove_from_cart", "search"]

# Weights: most events are views, few are purchases. A realistic funnel makes
# the aggregates meaningful instead of uniform noise.
EVENT_TYPE_WEIGHTS = [0.60, 0.18, 0.07, 0.05, 0.10]

CATEGORIES = ["electronics", "books", "clothing", "home", "toys",
              "sports", "beauty", "grocery"]

COUNTRIES = ["RW", "KE", "NG", "ZA", "US", "GB", "DE", "IN", "BR", "FR"]

DEVICES = ["mobile", "desktop", "tablet"]

# CSV header, in order. Kept in sync by hand with the Spark schema in
# scripts/spark_streaming_to_postgres.py.
CSV_COLUMNS = [
    "event_id", "user_id", "session_id", "event_type", "product_id",
    "category", "price", "quantity", "country", "device", "event_timestamp",
]

# Only these event types generate money.
REVENUE_EVENT_TYPES = ["purchase"]


# --------------------------------------------------------------------------- #
# Config + logging (duplicated in spark_streaming_to_postgres.py on purpose,
# so each script stays readable standalone)
# --------------------------------------------------------------------------- #
PROJECT_ROOT = Path(__file__).resolve().parents[1]


class ConfigError(RuntimeError):
    """Config is missing or unusable. Fail loudly, fail early."""


def load_config(env: str | None = None) -> Dict[str, Any]:
    load_dotenv(PROJECT_ROOT / ".env")
    env = env or os.getenv("APP_ENV", "dev")
    path = PROJECT_ROOT / "config" / f"{env}.yaml"
    if not path.exists():
        raise ConfigError(f"No config file for env '{env}' at {path}")

    with path.open("r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh) or {}

    cfg["project_root"] = str(PROJECT_ROOT)
    cfg["postgres"].update({
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "database": os.getenv("POSTGRES_DB", "ecommerce"),
        "user": os.getenv("POSTGRES_USER", "pipeline_user"),
        "password": os.getenv("POSTGRES_PASSWORD"),
    })
    if not cfg["postgres"]["password"]:
        raise ConfigError(
            "POSTGRES_PASSWORD is not set. Copy .env.example to .env and fill it in."
        )
    return cfg


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if hasattr(record, "context"):
            payload["context"] = record.context
        if record.exc_info:
            payload["error"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def setup_logging(level: str = "INFO", log_file: str | None = None,
                  as_json: bool = True) -> None:
    root = logging.getLogger()
    root.setLevel(level.upper())
    root.handlers.clear()

    formatter: logging.Formatter = (
        JsonFormatter() if as_json
        else logging.Formatter("%(asctime)s %(levelname)-8s %(name)s | %(message)s")
    )
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    root.addHandler(console)

    if log_file:
        Path(log_file).parent.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(log_file, encoding="utf-8")
        handler.setFormatter(formatter)
        root.addHandler(handler)

    for noisy in ("py4j", "urllib3", "matplotlib"):
        logging.getLogger(noisy).setLevel("WARNING")


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


log = get_logger(__name__)


# --------------------------------------------------------------------------- #
# The generator
# --------------------------------------------------------------------------- #
class EventGenerator:
    """Create fake events and write them to the configured input folder."""

    def __init__(self, cfg: Dict[str, Any], seed: int | None = None) -> None:
        generator_cfg = cfg["generator"]
        self.output_dir = Path(cfg["project_root"]) / generator_cfg["output_dir"]
        # In-progress writes go here; Spark only watches output_dir.
        self.staging_dir = Path(cfg["project_root"]) / generator_cfg["staging_dir"]
        self.events_per_file = generator_cfg["events_per_file"]
        self.interval_seconds = generator_cfg["interval_seconds"]
        self.num_users = generator_cfg["num_users"]
        self.num_products = generator_cfg["num_products"]
        self.dirty_rate = generator_cfg.get("dirty_rate", 0.0)
        self.rng = random.Random(seed)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.staging_dir.mkdir(parents=True, exist_ok=True)

    def make_event(self) -> Dict[str, Any]:
        """Create one event with user, product, action, and time data."""
        event_type = self.rng.choices(EVENT_TYPES, weights=EVENT_TYPE_WEIGHTS)[0]
        price = round(self.rng.uniform(1.5, 899.99), 2)
        quantity = self.rng.randint(1, 5) if event_type in REVENUE_EVENT_TYPES else 1
        delay = timedelta(seconds=self.rng.choice([0, 0, 0, 0, 5, 15, 45, 90]))
        event_time = datetime.now(timezone.utc) - delay

        return {
            "event_id": str(uuid.uuid4()),
            "user_id": self.rng.randint(1, self.num_users),
            "session_id": f"sess_{self.rng.randint(1, self.num_users * 3)}",
            "event_type": event_type,
            "product_id": f"P{self.rng.randint(1, self.num_products):05d}",
            "category": self.rng.choice(CATEGORIES),
            "price": price,
            "quantity": quantity,
            "country": self.rng.choice(COUNTRIES),
            "device": self.rng.choice(DEVICES),
            "event_timestamp": event_time.strftime("%Y-%m-%d %H:%M:%S"),
        }

    def corrupt(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Add one realistic error so the later quarantine path can be tested."""
        broken = dict(event)
        corruption = self.rng.choice([
            "bad_price", "bad_quantity", "missing_id", "bad_timestamp",
            "unknown_type", "negative_price", "empty_product",
        ])
        if corruption == "bad_price":
            broken["price"] = "not_a_number"
        elif corruption == "negative_price":
            broken["price"] = -19.99
        elif corruption == "bad_quantity":
            broken["quantity"] = 999999
        elif corruption == "missing_id":
            broken["event_id"] = ""
        elif corruption == "bad_timestamp":
            broken["event_timestamp"] = "31/02/2026 99:99"
        elif corruption == "unknown_type":
            broken["event_type"] = "teleport"
        elif corruption == "empty_product":
            broken["product_id"] = ""
        broken["_corruption"] = corruption
        return broken

    def make_batch(self, size: int | None = None) -> List[Dict[str, Any]]:
        """Create one batch, corrupting rows according to ``dirty_rate``."""
        batch = []
        for _ in range(size or self.events_per_file):
            event = self.make_event()
            if self.rng.random() < self.dirty_rate:
                event = self.corrupt(event)
            batch.append(event)
        return batch

    def write_batch(self, events: List[Dict[str, Any]]) -> Path:
        """Write a complete CSV in staging, then move it into the watched folder.

        Spark only watches output_dir, never staging_dir, so a file mid-write
        is never visible to it. The move is a fast rename on the same
        filesystem (or a safe copy+delete fallback otherwise).
        """
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%f")
        filename = f"events_{stamp}.csv"
        staging_path = self.staging_dir / filename
        final_path = self.output_dir / filename

        with staging_path.open("w", newline="", encoding="utf-8") as file_handle:
            writer = csv.DictWriter(file_handle, fieldnames=CSV_COLUMNS,
                                    extrasaction="ignore")
            writer.writeheader()
            writer.writerows(events)

        shutil.move(str(staging_path), str(final_path))
        log.info("Wrote event file",
                 extra={"context": {"path": str(final_path), "rows": len(events)}})
        return final_path

    def run(self, num_files: int | None = None,
            stop_event: Optional[threading.Event] = None) -> int:
        """Write files until num_files is reached, stop_event is set, or
        Ctrl+C. Ctrl+C only applies when this runs on the main thread --
        run_pipeline.py runs it on a background thread instead and stops it
        via stop_event, since a background thread never sees SIGINT."""
        written = 0
        try:
            while num_files is None or written < num_files:
                if stop_event is not None and stop_event.is_set():
                    break
                try:
                    self.write_batch(self.make_batch())
                    written += 1
                except OSError as exc:
                    log.error("Failed to write event file", exc_info=True,
                              extra={"context": {"error": str(exc)}})
                if num_files is None or written < num_files:
                    if stop_event is not None:
                        if stop_event.wait(self.interval_seconds):
                            break
                    else:
                        time.sleep(self.interval_seconds)
        except KeyboardInterrupt:
            log.info("Generator stopped by user",
                     extra={"context": {"files_written": written}})
        return written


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

    if args.rows is not None:
        cfg["generator"]["events_per_file"] = args.rows
    if args.interval is not None:
        cfg["generator"]["interval_seconds"] = args.interval
    if args.dirty_rate is not None:
        cfg["generator"]["dirty_rate"] = args.dirty_rate

    generator = EventGenerator(cfg, seed=args.seed)
    log.info("Generator starting",
             extra={"context": {"output_dir": str(generator.output_dir),
                                "staging_dir": str(generator.staging_dir),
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
