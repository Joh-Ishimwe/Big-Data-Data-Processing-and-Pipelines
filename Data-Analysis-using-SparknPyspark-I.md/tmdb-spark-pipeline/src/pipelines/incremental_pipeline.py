"""Incremental run: only fetch movies we do not already have.

The daily pipeline refetches everything, which is fine for 19 ids and very
much not fine for 50,000. The incremental version reads the ids already in
staging and asks the API only for the difference.
"""
from __future__ import annotations

from typing import Any, Dict, List

from src.monitoring.logging import get_logger
from src.monitoring.metrics import RunMetrics
from src.pipelines.daily_pipeline import analyse, ingest, transform
from src.utils.config import project_path, resolve_path
from src.utils.constants import MOVIE_IDS
from src.utils.helpers import build_spark, new_run_id

log = get_logger(__name__)


def existing_ids(spark, staging_path: str) -> List[int]:
    """Ids already stored. An empty/missing table simply means 'none yet'."""
    try:
        rows = spark.read.parquet(staging_path).select("id").distinct().collect()
        return [row["id"] for row in rows]
    except Exception:  # noqa: BLE001 - first ever run: nothing to read
        log.info("No existing staging table; treating every id as new")
        return []


def run(cfg: Dict[str, Any], movie_ids: List[int] | None = None) -> Dict[str, Any]:
    movie_ids = MOVIE_IDS if movie_ids is None else movie_ids
    metrics = RunMetrics(run_id=new_run_id())
    spark = build_spark(cfg)
    staging_path = f"{resolve_path(cfg, 'staging')}/movies"
    try:
        known = set(existing_ids(spark, staging_path))
        todo = [i for i in movie_ids if i not in known]
        metrics.set("new_ids", len(todo))
        log.info("Incremental scope",
                 extra={"context": {"known": len(known), "to_fetch": len(todo)}})
        if not todo:
            metrics.set("status", "no_new_data")
            return metrics.as_dict()

        raw_path = ingest(cfg, metrics, movie_ids=todo)
        transform(cfg, metrics, spark, raw_path)
        analyse(cfg, metrics, spark, staging_path)
        metrics.set("status", "success")
        return metrics.as_dict()
    except Exception as exc:  # noqa: BLE001
        metrics.set("status", "failed")
        metrics.set("error", str(exc))
        log.error("Incremental pipeline failed", exc_info=True)
        raise
    finally:
        # Anchored to the project root -- see project_path()'s docstring for why.
        metrics.flush(directory=project_path(cfg, "logs"))
        spark.stop()
