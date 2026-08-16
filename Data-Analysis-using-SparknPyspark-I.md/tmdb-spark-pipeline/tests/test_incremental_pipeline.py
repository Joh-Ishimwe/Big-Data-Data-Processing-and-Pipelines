"""Tests for the incremental pipeline control flow."""
from __future__ import annotations

from src.pipelines import incremental_pipeline as inc


def test_incremental_run_skips_work_when_all_ids_exist(monkeypatch):
    calls = {"ingest": 0, "transform": 0, "analyse": 0, "flush": 0, "stop": 0}

    class FakeSpark:
        def stop(self):
            calls["stop"] += 1

    def fake_build_spark(_cfg):
        return FakeSpark()

    def fake_existing_ids(_spark, _staging_path):
        return [1, 2, 3]

    def fake_ingest(*_args, **_kwargs):
        calls["ingest"] += 1

    def fake_transform(*_args, **_kwargs):
        calls["transform"] += 1

    def fake_analyse(*_args, **_kwargs):
        calls["analyse"] += 1

    def fake_flush(self, directory="logs"):
        calls["flush"] += 1
        return f"{directory}/metrics_test.json"

    monkeypatch.setattr(inc, "build_spark", fake_build_spark)
    monkeypatch.setattr(inc, "existing_ids", fake_existing_ids)
    monkeypatch.setattr(inc, "ingest", fake_ingest)
    monkeypatch.setattr(inc, "transform", fake_transform)
    monkeypatch.setattr(inc, "analyse", fake_analyse)
    monkeypatch.setattr(inc.RunMetrics, "flush", fake_flush, raising=False)

    cfg = {"env": "test", "spark": {}, "project_root": "/fake/project",
           "paths": {"staging": "data/staging"}}
    result = inc.run(cfg, movie_ids=[1, 2, 3])

    assert result["values"]["status"] == "no_new_data"
    assert result["values"]["new_ids"] == 0
    assert calls == {"ingest": 0, "transform": 0, "analyse": 0, "flush": 1, "stop": 1}


def test_incremental_run_honors_an_explicit_empty_list(monkeypatch):
    calls = {"ingest": 0, "transform": 0, "analyse": 0, "flush": 0, "stop": 0}

    class FakeSpark:
        def stop(self):
            calls["stop"] += 1

    def fake_build_spark(_cfg):
        return FakeSpark()

    def fake_existing_ids(_spark, _staging_path):
        return [1, 2, 3]

    def fake_ingest(*_args, **_kwargs):
        calls["ingest"] += 1

    def fake_transform(*_args, **_kwargs):
        calls["transform"] += 1

    def fake_analyse(*_args, **_kwargs):
        calls["analyse"] += 1

    def fake_flush(self, directory="logs"):
        calls["flush"] += 1
        return f"{directory}/metrics_test.json"

    monkeypatch.setattr(inc, "build_spark", fake_build_spark)
    monkeypatch.setattr(inc, "existing_ids", fake_existing_ids)
    monkeypatch.setattr(inc, "ingest", fake_ingest)
    monkeypatch.setattr(inc, "transform", fake_transform)
    monkeypatch.setattr(inc, "analyse", fake_analyse)
    monkeypatch.setattr(inc.RunMetrics, "flush", fake_flush, raising=False)

    cfg = {"env": "test", "spark": {}, "project_root": "/fake/project",
           "paths": {"staging": "data/staging"}}
    result = inc.run(cfg, movie_ids=[])

    assert result["values"]["status"] == "no_new_data"
    assert result["values"]["new_ids"] == 0
    assert calls == {"ingest": 0, "transform": 0, "analyse": 0, "flush": 1, "stop": 1}