"""Fake e-commerce event generator.

Stands in for the real world: a website's clickstream landing as files. It runs
as a separate process from the Spark job on purpose, because that is how the
real thing works -- the producer and the consumer know nothing about each
other, they only share a folder.

Two details that matter more than they look:

1. **Atomic file writes.** Each CSV is written to a temporary name and then
   renamed into place. Spark's file source picks up a file the moment it sees
   it; if you wrote directly, Spark could start reading a half-written file and
   process a truncated final row. Rename is atomic on a POSIX filesystem, so
   the file is either absent or complete -- never partial.

2. **Deliberate dirty rows.** A configurable fraction of events are corrupted
   (bad numbers, missing ids, impossible timestamps). Clean test data proves
   nothing; the quarantine path has to be exercised.
"""
from __future__ import annotations

import csv
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

from src._06_monitoring.logging import get_logger
from src._01_utils.constants import (
    CATEGORIES, COUNTRIES, CSV_COLUMNS, DEVICES, EVENT_TYPES,
    EVENT_TYPE_WEIGHTS, REVENUE_EVENT_TYPES,
)

log = get_logger(__name__)


class EventGenerator:
    def __init__(self, cfg: Dict[str, Any], seed: int | None = None) -> None:
        gen = cfg["generator"]
        self.output_dir = Path(cfg["project_root"]) / gen["output_dir"]
        self.events_per_file = gen["events_per_file"]
        self.interval_seconds = gen["interval_seconds"]
        self.num_users = gen["num_users"]
        self.num_products = gen["num_products"]
        self.dirty_rate = gen.get("dirty_rate", 0.0)
        self.rng = random.Random(seed)  # seedable => reproducible tests
        self.output_dir.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------ #
    def make_event(self) -> Dict[str, Any]:
        """One well-formed event."""
        event_type = self.rng.choices(EVENT_TYPES, weights=EVENT_TYPE_WEIGHTS)[0]
        price = round(self.rng.uniform(1.5, 899.99), 2)
        quantity = self.rng.randint(1, 5) if event_type in REVENUE_EVENT_TYPES else 1

        # A few events are backdated by up to 90 seconds, simulating the
        # network delays and mobile buffering that produce "late data".
        offset = timedelta(seconds=self.rng.choice([0, 0, 0, 0, 5, 15, 45, 90]))
        ts = datetime.now(timezone.utc) - offset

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
            "event_timestamp": ts.strftime("%Y-%m-%d %H:%M:%S"),
        }

    def corrupt(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Break an event in one of several realistic ways."""
        broken = dict(event)
        how = self.rng.choice([
            "bad_price", "bad_quantity", "missing_id", "bad_timestamp",
            "unknown_type", "negative_price", "empty_product",
        ])
        if how == "bad_price":
            broken["price"] = "not_a_number"
        elif how == "negative_price":
            broken["price"] = -19.99
        elif how == "bad_quantity":
            broken["quantity"] = 999999
        elif how == "missing_id":
            broken["event_id"] = ""
        elif how == "bad_timestamp":
            broken["event_timestamp"] = "31/02/2026 99:99"
        elif how == "unknown_type":
            broken["event_type"] = "teleport"
        elif how == "empty_product":
            broken["product_id"] = ""
        broken["_corruption"] = how
        return broken

    def make_batch(self, size: int | None = None) -> List[Dict[str, Any]]:
        size = size or self.events_per_file
        batch = []
        for _ in range(size):
            event = self.make_event()
            if self.rng.random() < self.dirty_rate:
                event = self.corrupt(event)
            batch.append(event)
        return batch

    # ------------------------------------------------------------------ #
    def write_batch(self, events: List[Dict[str, Any]]) -> Path:
        """Write one CSV atomically: temp name first, then rename."""
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%f")
        final_path = self.output_dir / f"events_{stamp}.csv"
        temp_path = self.output_dir / f".tmp_events_{stamp}.csv"

        with temp_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS,
                                    extrasaction="ignore")
            writer.writeheader()
            writer.writerows(events)

        temp_path.rename(final_path)  # atomic: Spark never sees a partial file
        log.info("Wrote event file",
                 extra={"context": {"path": str(final_path), "rows": len(events)}})
        return final_path

    def run(self, num_files: int | None = None) -> int:
        """Produce files forever (num_files=None) or a fixed number.

        A failure writing one file must not kill the generator -- if the disk
        hiccups, log it and try again on the next tick.
        """
        written = 0
        try:
            while num_files is None or written < num_files:
                try:
                    self.write_batch(self.make_batch())
                    written += 1
                except OSError as exc:
                    log.error("Failed to write event file", exc_info=True,
                              extra={"context": {"error": str(exc)}})
                if num_files is None or written < num_files:
                    time.sleep(self.interval_seconds)
        except KeyboardInterrupt:
            log.info("Generator stopped by user",
                     extra={"context": {"files_written": written}})
        return written
