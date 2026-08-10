"""Data quality gates.

A pipeline that runs successfully but writes garbage is worse than one that
crashes, because nobody notices. These checks turn 'silently wrong' into
'loudly failed'.

Two severities:
  - error   -> stop the run (the output would be unusable)
  - warning -> log it, keep going (suspicious, not fatal)
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List

from pyspark.sql import DataFrame, functions as F

from src.monitoring.logging import get_logger

log = get_logger(__name__)


class DataQualityError(Exception):
    """Raised when an 'error'-severity expectation fails."""


@dataclass
class CheckResult:
    name: str
    passed: bool
    severity: str
    details: Dict[str, Any]


def _result(name, passed, severity, **details) -> CheckResult:
    return CheckResult(name=name, passed=passed, severity=severity, details=details)


def check_not_empty(df: DataFrame) -> CheckResult:
    count = df.count()
    return _result("not_empty", count > 0, "error", row_count=count)


def check_unique_ids(df: DataFrame) -> CheckResult:
    total = df.count()
    distinct = df.select("id").distinct().count()
    return _result("unique_ids", total == distinct, "error",
                   rows=total, distinct_ids=distinct)


def check_required_columns(df: DataFrame, required: List[str]) -> CheckResult:
    missing = [c for c in required if c not in df.columns]
    return _result("required_columns", not missing, "error", missing=missing)


def check_no_nulls(df: DataFrame, columns: List[str]) -> CheckResult:
    counts = df.select([
        F.sum(F.col(c).isNull().cast("int")).alias(c) for c in columns
    ]).collect()[0].asDict()
    offenders = {k: v for k, v in counts.items() if v and v > 0}
    return _result("no_nulls", not offenders, "error", null_counts=offenders)


def check_value_range(df: DataFrame, column: str,
                      minimum: float, maximum: float) -> CheckResult:
    bad = df.filter(F.col(column).isNotNull() &
                    (~F.col(column).between(minimum, maximum))).count()
    return _result(f"range_{column}", bad == 0, "warning",
                   out_of_range=bad, minimum=minimum, maximum=maximum)


def validate_clean_movies(df: DataFrame) -> List[CheckResult]:
    """Run the standard suite against the cleaned table."""
    results = [
        check_not_empty(df),
        check_required_columns(df, ["id", "title", "release_date", "genres"]),
        check_unique_ids(df),
        check_no_nulls(df, ["id", "title"]),
        check_value_range(df, "vote_average", 0, 10),
        check_value_range(df, "runtime", 1, 600),
    ]

    failures = [r for r in results if not r.passed]
    for result in failures:
        payload = {"check": result.name, **result.details}
        if result.severity == "error":
            log.error("Data quality check FAILED", extra={"context": payload})
        else:
            log.warning("Data quality check warning", extra={"context": payload})

    hard_failures = [r.name for r in failures if r.severity == "error"]
    if hard_failures:
        raise DataQualityError(f"Blocking data quality failures: {hard_failures}")

    log.info("Data quality checks passed",
             extra={"context": {"checks_run": len(results),
                                "warnings": len(failures)}})
    return results
