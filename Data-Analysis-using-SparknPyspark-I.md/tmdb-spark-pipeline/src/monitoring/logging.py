"""Structured logging.

Why not print()? A print statement is a string on a screen. A log record is
data: it has a level, a timestamp, a logger name, and (here) extra fields you
can search. When this pipeline runs at 3am inside a scheduler, the only thing
you will have is the log file — so make it machine-readable.

Two different audiences read this, though, and one format cannot serve both:
  - The FILE is for debugging after the fact: every DEBUG line, full context
    dicts, full tracebacks, one JSON object per line so it's greppable/parseable.
  - The CONSOLE is for a human watching a run happen right now: short lines,
    no raw JSON, no per-record chatter, no wall of stack trace. That person
    can always open the file for the rest.
"""
from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from typing import Any, Dict

# How long a single context value can be before the console drops it entirely
# (absolute paths, raw API error bodies, ...). Not truncated with an ellipsis:
# half a file path or half a JSON blob reads as noise, not information. The
# file formatter never drops anything — this is a console-only readability cap.
_CONSOLE_VALUE_LIMIT = 60

# Spelled out explicitly rather than relying on logging.getLevelName()'s
# ambiguous dual direction (name->int for a string, int->name for a number).
_LEVELS = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40, "CRITICAL": 50}


class JsonFormatter(logging.Formatter):
    """Render each log record as one line of JSON. Used for the log file."""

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


class ConsoleFormatter(logging.Formatter):
    """One short, human-readable line per record — never raw JSON.

    A traceback is noted with a one-line pointer instead of being dumped
    inline: the file handler (if configured) already has the full detail.
    """

    def format(self, record: logging.LogRecord) -> str:
        line = f"{record.levelname:<8} {record.getMessage()}"

        context = getattr(record, "context", None)
        if context and not record.exc_info:
            shown = {k: v for k, v in
                     ((k, self._display(v)) for k, v in context.items())
                     if v is not None}
            if shown:
                summary = ", ".join(f"{k}={v}" for k, v in shown.items())
                line += f"  ({summary})"

        if record.exc_info:
            # Plain ASCII, not an em-dash: default Windows console codepages
            # (cp1252 etc.) render non-ASCII punctuation as mojibake here.
            line += "  -- see the log file for the full traceback"

        return line

    @staticmethod
    def _display(value: Any) -> str | None:
        """Return a short display string, or None to drop the value entirely."""
        text = str(value)
        return text if len(text) <= _CONSOLE_VALUE_LIMIT else None


def setup_logging(level: str = "INFO", log_file: str | None = None,
                  as_json: bool = True, console_level: str = "INFO") -> None:
    """Configure the root logger once, at the start of a run.

    `level` gates the file handler (can be DEBUG for full detail). `console_level`
    gates the console independently, so a DEBUG-level file doesn't also mean a
    DEBUG-level (spammy) terminal — the two default to the same thing (INFO)
    but don't have to.
    """
    root = logging.getLogger()
    root.setLevel(min(_LEVELS[level.upper()], _LEVELS[console_level.upper()]))
    root.handlers.clear()

    console = logging.StreamHandler(sys.stdout)
    console.setLevel(console_level.upper())
    console.setFormatter(ConsoleFormatter())
    root.addHandler(console)

    if log_file:
        Path(log_file).parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setLevel(level.upper())
        file_handler.setFormatter(
            JsonFormatter() if as_json
            else logging.Formatter("%(asctime)s %(levelname)-8s %(name)s | %(message)s")
        )
        root.addHandler(file_handler)

    # Third-party libraries are chatty; quiet them down.
    logging.getLogger("urllib3").setLevel("WARNING")
    logging.getLogger("py4j").setLevel("ERROR")
    logging.getLogger("matplotlib").setLevel("WARNING")


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)
