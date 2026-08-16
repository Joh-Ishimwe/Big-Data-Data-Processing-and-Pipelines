"""The orchestrator: the one file that says what happens, in what order.

Stages follow the classic medallion layout:
    raw       -> exactly what the API returned (immutable, replayable)
    staging   -> cleaned, typed, deduplicated, validated
    processed -> business aggregates ready for reporting

Each stage is written to disk before the next begins. If step 3 fails at 3am,
you rerun from step 3 — you do not re-hammer the API.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Optional

from src.ingestion.api import TMDBClient
from src.ingestion.files import latest_raw_path, write_failures, write_raw_json
from src.monitoring.logging import get_logger
from src.monitoring.metrics import RunMetrics
from src.storage.parquet import read_raw_json, write_parquet, write_report_csv
from src.transformations import business_rules as br
from src.transformations.cleaning import clean_movies
from src.transformations.validation import validate_clean_movies
from src.utils.config import project_path, resolve_path
from src.utils.constants import MOVIE_IDS
from src.utils.helpers import build_spark, new_run_id
from src.visualization import plots

log = get_logger(__name__)


def ingest(cfg: Dict[str, Any], metrics: RunMetrics,
           movie_ids: Optional[List[int]] = None,
           allow_empty: bool = False) -> Optional[str]:
    """Stage 1 — pull from the API, land untouched JSON in the raw zone.

    allow_empty=False (the daily-run default): zero records out of the full
    id list means something is badly wrong (API down, bad key) -- abort loudly
    rather than write nothing and let later stages fail more confusingly.

    allow_empty=True (used by the incremental run): the ids being fetched
    here are only the ones missing from staging, which can be *just* a
    permanently-invalid id (like 0) that will never make it into staging and
    so looks "missing" forever. Zero records in that case isn't a systemic
    failure, it's "nothing new to add" -- return None instead of raising.
    """
    # `or` would treat an intentionally empty list the same as "not passed"
    # and silently fall back to fetching everything — check for None instead.
    movie_ids = MOVIE_IDS if movie_ids is None else movie_ids
    raw_dir = resolve_path(cfg, "raw")
    run_date = date.today().isoformat()

    with TMDBClient(cfg) as client:
        records, failures = client.fetch_many(movie_ids)

    metrics.incr("movies_requested", len(movie_ids))
    metrics.incr("movies_fetched", len(records))
    metrics.incr("movies_failed", len(failures))

    if not records:
        if allow_empty:
            return None
        raise RuntimeError("Ingestion returned zero records; aborting run.")

    path = write_raw_json(records, raw_dir, run_date)
    write_failures(failures, raw_dir, run_date)
    metrics.set("raw_path", path)
    return path


def transform(cfg: Dict[str, Any], metrics: RunMetrics, spark,
              raw_path: Optional[str] = None) -> str:
    """Stage 2 — clean, validate and store the staging table."""
    raw_path = raw_path or latest_raw_path(resolve_path(cfg, "raw"))
    staging_path = f"{resolve_path(cfg, 'staging')}/movies"

    raw_df = read_raw_json(spark, raw_path)
    metrics.set("raw_rows", raw_df.count())

    clean_df = clean_movies(raw_df).cache()  # cache: reused by validation + write
    metrics.set("clean_rows", clean_df.count())

    validate_clean_movies(clean_df)
    write_parquet(clean_df, staging_path)
    clean_df.unpersist()
    log.info(f"Wrote staging table ({metrics.values['clean_rows']} rows)")
    return staging_path


def analyse(cfg: Dict[str, Any], metrics: RunMetrics, spark,
            staging_path: Optional[str] = None) -> Dict[str, str]:
    """Stage 3 — compute KPIs, write reports and charts."""
    staging_path = staging_path or f"{resolve_path(cfg, 'staging')}/movies"
    processed_dir = resolve_path(cfg, "processed")
    figures_dir = resolve_path(cfg, "figures")

    df = br.add_derived_metrics(spark.read.parquet(staging_path)).cache()

    outputs: Dict[str, str] = {}
    for name, table in br.all_rankings(df).items():
        outputs[name] = write_report_csv(table, f"{processed_dir}/rankings/{name}")

    for name, table in br.required_searches(df).items():
        outputs[name] = write_report_csv(table, f"{processed_dir}/searches/{name}")

    compare_df = br.franchise_vs_standalone(df)
    franchise_df = br.top_franchises(df)
    director_df = br.top_directors(df)
    genre_df = br.roi_by_genre(df)
    yearly_df = br.yearly_box_office(df)

    for name, table in {
        "franchise_vs_standalone": compare_df,
        "top_franchises": franchise_df,
        "top_directors": director_df,
        "roi_by_genre": genre_df,
        "yearly_box_office": yearly_df,
    }.items():
        outputs[name] = write_report_csv(table, f"{processed_dir}/{name}")

    log.info(f"Wrote {len(outputs)} report tables to data/processed")

    # genre_df (the mean/median aggregate) isn't passed here -- the ROI box
    # plot needs the raw per-movie values, so it explodes clean_df itself.
    figure_paths = plots.build_all(df, yearly_df, compare_df, figures_dir)
    metrics.set("figures", figure_paths)
    metrics.set("reports", list(outputs))

    df.unpersist()
    return outputs


def run(cfg: Dict[str, Any], skip_ingest: bool = False) -> Dict[str, Any]:
    """Run the whole pipeline end to end and always emit metrics."""
    metrics = RunMetrics(run_id=new_run_id())
    log.info("Pipeline starting",
             extra={"context": {"run_id": metrics.run_id, "env": cfg.get("env")}})
    spark = build_spark(cfg)
    try:
        raw_path = None if skip_ingest else ingest(cfg, metrics)
        staging_path = transform(cfg, metrics, spark, raw_path)
        analyse(cfg, metrics, spark, staging_path)
        metrics.set("status", "success")
        summary = metrics.as_dict()
        # Short and self-contained: duration + counts in the message/context
        # so this one line is the answer to "did it work", without needing
        # the full metrics dump that used to follow it.
        log.info(f"Pipeline finished successfully in {summary['duration_seconds']}s",
                 extra={"context": summary["counters"]})
        return summary
    except Exception as exc:  # noqa: BLE001 - top-level guard, then re-raise
        metrics.set("status", "failed")
        metrics.set("error", str(exc))
        duration = metrics.as_dict()["duration_seconds"]
        # Duration in the message, not context: a traceback (exc_info=True)
        # suppresses context on the console -- see ConsoleFormatter.
        log.error(f"Pipeline failed after {duration}s", exc_info=True)
        raise
    finally:
        # Anchored to the project root -- see project_path()'s docstring for why.
        metrics.flush(directory=project_path(cfg, "logs"))
        spark.stop()
