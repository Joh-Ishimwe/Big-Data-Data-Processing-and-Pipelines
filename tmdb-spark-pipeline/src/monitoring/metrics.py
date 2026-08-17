"""A tiny run-metrics collector.

Every pipeline run should answer: how many records did I ask for, how many did
I get, how many did I drop, and how long did it take? Without this you cannot
tell a healthy run from a silently broken one.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict

from src.monitoring.logging import get_logger

log = get_logger(__name__)


@dataclass
class RunMetrics:
    run_id: str
    started_at: float = field(default_factory=time.time)
    counters: Dict[str, int] = field(default_factory=dict)
    values: Dict[str, Any] = field(default_factory=dict)

    def incr(self, name: str, by: int = 1) -> None:
        self.counters[name] = self.counters.get(name, 0) + by

    def set(self, name: str, value: Any) -> None:
        self.values[name] = value

    def as_dict(self) -> Dict[str, Any]:
        return {
            "run_id": self.run_id,
            "duration_seconds": round(time.time() - self.started_at, 2),
            "counters": self.counters,
            "values": self.values,
        }

    def flush(self, directory: str = "logs") -> str:
        """Write metrics to disk and log them. Returns the file path."""
        Path(directory).mkdir(parents=True, exist_ok=True)
        path = Path(directory) / f"metrics_{self.run_id}.json"
        payload = self.as_dict()
        path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        # DEBUG, not INFO: the pipeline's own "finished successfully in Xs"
        # (or "failed after Xs") message is the console-facing signal --
        # this is the same data again, kept in full in the file for later.
        log.debug("Run metrics", extra={"context": payload})
        return str(path)
