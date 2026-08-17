"""Streaming health monitoring.

A StreamingQueryListener is Spark's callback interface: Spark calls your code
after every micro-batch and hands you its own statistics. That is far more
reliable than measuring from outside, because it reports what Spark actually
did rather than what you assume it did.

The two numbers that matter most:
  inputRowsPerSecond     - how fast data is arriving
  processedRowsPerSecond - how fast you are consuming it

If input > processed for a sustained period, the backlog grows and latency
climbs until the job falls over. That is the alert to build first.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List

from src._06_monitoring.logging import get_logger

log = get_logger(__name__)


@dataclass
class RunMetrics:
    run_id: str
    started_at: float = field(default_factory=time.time)
    counters: Dict[str, int] = field(default_factory=dict)
    values: Dict[str, Any] = field(default_factory=dict)
    batches: List[Dict[str, Any]] = field(default_factory=list)

    def incr(self, name: str, by: int = 1) -> None:
        self.counters[name] = self.counters.get(name, 0) + by

    def set(self, name: str, value: Any) -> None:
        self.values[name] = value

    def record_batch(self, batch: Dict[str, Any]) -> None:
        self.batches.append(batch)

    def as_dict(self) -> Dict[str, Any]:
        durations = [b["duration_ms"] for b in self.batches if b.get("duration_ms")]
        summary = {
            "run_id": self.run_id,
            "uptime_seconds": round(time.time() - self.started_at, 2),
            "counters": self.counters,
            "values": self.values,
            "batches_processed": len(self.batches),
        }
        if durations:
            ordered = sorted(durations)
            summary["batch_duration_ms"] = {
                "min": ordered[0],
                "avg": round(sum(ordered) / len(ordered), 1),
                "p95": ordered[int(len(ordered) * 0.95) - 1] if len(ordered) > 1 else ordered[0],
                "max": ordered[-1],
            }
        return summary

    def flush(self, directory: str = "logs") -> str:
        Path(directory).mkdir(parents=True, exist_ok=True)
        path = Path(directory) / f"metrics_{self.run_id}.json"
        payload = {**self.as_dict(), "batches": self.batches}
        path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
        log.info("Run metrics written",
                 extra={"context": {"path": str(path), **self.as_dict()}})
        return str(path)


def make_listener(metrics: RunMetrics):
    """Build a StreamingQueryListener bound to this run's metrics object.

    Imported lazily so that modules which only need RunMetrics do not require
    a running JVM.
    """
    from pyspark.sql.streaming import StreamingQueryListener

    class PipelineListener(StreamingQueryListener):
        def onQueryStarted(self, event) -> None:  # noqa: N802 (Spark's naming)
            log.info("Streaming query started",
                     extra={"context": {"name": event.name, "id": str(event.id)}})

        def onQueryProgress(self, event) -> None:  # noqa: N802
            progress = event.progress
            payload = {
                "batch_id": progress.batchId,
                "num_input_rows": progress.numInputRows,
                "input_rows_per_second": progress.inputRowsPerSecond,
                "processed_rows_per_second": progress.processedRowsPerSecond,
                "duration_ms": progress.batchDuration,
            }
            metrics.record_batch(payload)
            metrics.incr("rows_seen", int(progress.numInputRows or 0))

            # The backlog alarm.
            input_rate = progress.inputRowsPerSecond or 0
            processed_rate = progress.processedRowsPerSecond or 0
            if input_rate > 0 and processed_rate > 0 and input_rate > processed_rate * 1.2:
                log.warning("Stream is falling behind",
                            extra={"context": payload})
            else:
                log.info("Batch complete", extra={"context": payload})

        def onQueryTerminated(self, event) -> None:  # noqa: N802
            log.info("Streaming query terminated",
                     extra={"context": {"id": str(event.id),
                                        "exception": event.exception}})

    return PipelineListener()
