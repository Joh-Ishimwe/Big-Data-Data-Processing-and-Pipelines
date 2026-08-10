"""Tests for small config helpers."""
from __future__ import annotations

from src.utils.config import resolve_path


def test_resolve_path_joins_relative_paths(tmp_path):
    project_root = tmp_path / "project"
    cfg = {"project_root": str(project_root), "paths": {"staging": "data/staging"}}

    assert resolve_path(cfg, "staging") == str(project_root / "data/staging")


def test_resolve_path_preserves_uri_paths(tmp_path):
    cfg = {"project_root": str(tmp_path), "paths": {"raw": "s3a://bucket/raw"}}

    assert resolve_path(cfg, "raw") == "s3a://bucket/raw"