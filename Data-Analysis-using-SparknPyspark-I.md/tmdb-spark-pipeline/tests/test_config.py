"""Tests for small config helpers."""
from __future__ import annotations

import pytest

from src.utils.config import ConfigError, load_config, project_path, resolve_path


def test_project_path_anchors_to_project_root_not_cwd(tmp_path):
    """A relative path must resolve the same way no matter the caller's cwd."""
    cfg = {"project_root": str(tmp_path)}

    assert project_path(cfg, "logs/pipeline.log") == str(tmp_path / "logs" / "pipeline.log")


def test_resolve_path_joins_relative_paths(tmp_path):
    project_root = tmp_path / "project"
    cfg = {"project_root": str(project_root), "paths": {"staging": "data/staging"}}

    assert resolve_path(cfg, "staging") == str(project_root / "data/staging")


def test_resolve_path_preserves_uri_paths(tmp_path):
    cfg = {"project_root": str(tmp_path), "paths": {"raw": "s3a://bucket/raw"}}

    assert resolve_path(cfg, "raw") == "s3a://bucket/raw"


def test_secrets_are_stripped_of_pasted_whitespace(monkeypatch):
    """A trailing space/newline from a copy-paste must not end up in the header."""
    monkeypatch.setenv("TMDB_BEARER_TOKEN", "  abc123  \n")
    monkeypatch.delenv("TMDB_API_KEY", raising=False)

    cfg = load_config("test")

    assert cfg["secrets"]["bearer_token"] == "abc123"


def test_blank_secret_after_stripping_is_treated_as_missing(monkeypatch):
    monkeypatch.setenv("TMDB_BEARER_TOKEN", "   ")
    monkeypatch.delenv("TMDB_API_KEY", raising=False)

    with pytest.raises(ConfigError):
        load_config("test")