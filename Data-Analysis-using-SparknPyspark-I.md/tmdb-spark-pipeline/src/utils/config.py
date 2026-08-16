"""Load YAML config + secrets from the environment.

Config (safe to commit) lives in config/*.yaml.
Secrets (never committed) live in .env / real environment variables.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Dict

import yaml
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class ConfigError(RuntimeError):
    """Raised when config is missing or unusable. Fail loudly, fail early."""


def _clean_secret(value: str | None) -> str | None:
    """Strip stray whitespace/newlines from a pasted credential.

    A trailing space or newline from a copy-paste is invisible in a .env
    file but turns into a silent 401 from TMDB — better to normalise it here
    than to debug it from an API error later.
    """
    if value is None:
        return None
    value = value.strip()
    return value or None


def load_config(env: str | None = None) -> Dict[str, Any]:
    """Return the config dict for an environment ('dev', 'test', 'prod')."""
    load_dotenv(PROJECT_ROOT / ".env")  # no-op if the file is absent
    env = env or os.getenv("APP_ENV", "dev")
    path = PROJECT_ROOT / "config" / f"{env}.yaml"
    if not path.exists():
        raise ConfigError(f"No config file for env '{env}' at {path}")

    with path.open("r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh) or {}

    cfg["project_root"] = str(PROJECT_ROOT)
    cfg["secrets"] = {
        "bearer_token": _clean_secret(os.getenv("TMDB_BEARER_TOKEN")),
        "api_key": _clean_secret(os.getenv("TMDB_API_KEY")),
    }
    if not (cfg["secrets"]["bearer_token"] or cfg["secrets"]["api_key"]):
        raise ConfigError(
            "No TMDB credentials found. Copy .env.example to .env and fill it in."
        )
    return cfg


def project_path(cfg: Dict[str, Any], relative: str) -> str:
    """Anchor a relative path to the project root.

    Without this, a relative path (e.g. 'logs/pipeline.log') resolves against
    whatever directory the script happened to be *run* from -- cd into
    scripts/ and run `python run_pipeline.py` and the log file silently ends
    up in scripts/logs/ instead of the project's logs/. Every configured
    path should go through this (or resolve_path, below) rather than being
    used as-is.
    """
    return str(Path(cfg["project_root"]) / relative)


def resolve_path(cfg: Dict[str, Any], key: str) -> str:
    """Turn a configured path into an absolute one (unless it is a URI like s3a://)."""
    raw = cfg["paths"][key]
    if "://" in raw:
        return raw
    return project_path(cfg, raw)
