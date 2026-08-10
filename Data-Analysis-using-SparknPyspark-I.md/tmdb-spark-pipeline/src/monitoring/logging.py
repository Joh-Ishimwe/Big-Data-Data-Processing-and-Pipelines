"""Structured logging.

Why not print()? A print statement is a string on a screen. A log record is
data: it has a level, a timestamp, a logger name, and (here) extra fields you
can search. When this pipeline runs at 3am inside a scheduler, the only thing
you will have is the log file — so make it machine-readable.
"""
from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from typing import Any, Dict


class JsonFormatter(logging.Formatter):
    """Render each log record as one line of JSON."""

    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        # Anything passed as logger.info("...", extra={"context": {...}})
        if hasattr(record, "context"):
            payload["context"] = record.context
        if record.exc_info:
            payload["error"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def setup_logging(level: str = "INFO", log_file: str | None = None,
                  as_json: bool = True) -> None:
    """Configure the root logger once, at the start of a run."""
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
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        root.addHandler(file_handler)

    # Third-party libraries are chatty; quiet them down.
    logging.getLogger("urllib3").setLevel("WARNING")
    logging.getLogger("py4j").setLevel("ERROR")
    logging.getLogger("matplotlib").setLevel("WARNING")


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)
