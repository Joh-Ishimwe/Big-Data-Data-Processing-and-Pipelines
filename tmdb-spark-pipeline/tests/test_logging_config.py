"""Tests for the console/file logging split."""
from __future__ import annotations

import logging

from src.monitoring.logging import setup_logging


def _reset_logging():
    root = logging.getLogger()
    for handler in list(root.handlers):
        handler.close()
        root.removeHandler(handler)


def test_console_stays_at_info_even_when_file_is_debug(tmp_path, capsys):
    """A DEBUG file level must not make the console spammy too."""
    try:
        setup_logging(level="DEBUG", log_file=str(tmp_path / "pipeline.log"),
                      as_json=True, console_level="INFO")
        log = logging.getLogger("demo")
        log.debug("Fetched movie", extra={"context": {"movie_id": 1}})
        log.info("Pipeline starting")

        console_out = capsys.readouterr().out
        assert "Fetched movie" not in console_out   # DEBUG filtered from console
        assert "Pipeline starting" in console_out
        assert "{" not in console_out               # no raw JSON on the console
    finally:
        _reset_logging()


def test_file_keeps_debug_and_full_context_regardless_of_console_level(tmp_path):
    log_file = tmp_path / "pipeline.log"
    try:
        setup_logging(level="DEBUG", log_file=str(log_file),
                      as_json=True, console_level="INFO")
        log = logging.getLogger("demo")
        log.debug("Fetched movie", extra={"context": {"movie_id": 299534}})
    finally:
        _reset_logging()

    contents = log_file.read_text(encoding="utf-8")
    assert '"level": "DEBUG"' in contents
    assert '"movie_id": 299534' in contents


def test_console_drops_long_context_values_instead_of_truncating(capsys, tmp_path):
    """A long path or raw API error body should vanish, not end mid-word."""
    try:
        setup_logging(level="INFO", log_file=str(tmp_path / "pipeline.log"),
                      as_json=True, console_level="INFO")
        log = logging.getLogger("demo")
        long_path = "C:\\" + ("x" * 200)
        log.info("Wrote report", extra={"context": {"count": 5, "path": long_path}})

        console_out = capsys.readouterr().out
        assert "count=5" in console_out
        assert long_path not in console_out
        assert "…" not in console_out
    finally:
        _reset_logging()


def test_console_shows_pointer_not_full_traceback_on_error(capsys, tmp_path):
    try:
        setup_logging(level="INFO", log_file=str(tmp_path / "pipeline.log"),
                      as_json=True, console_level="INFO")
        log = logging.getLogger("demo")
        try:
            raise ValueError("boom")
        except ValueError:
            log.error("Pipeline failed", exc_info=True)

        console_out = capsys.readouterr().out
        assert "Traceback" not in console_out
        assert "see the log file" in console_out
    finally:
        _reset_logging()
