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
        "bearer_token": os.getenv("TMDB_BEARER_TOKEN"),
        "api_key": os.getenv("TMDB_API_KEY"),
    }
    if not (cfg["secrets"]["bearer_token"] or cfg["secrets"]["api_key"]):
        raise ConfigError(
            "No TMDB credentials found. Copy .env.example to .env and fill it in."
        )
    return cfg


def resolve_path(cfg: Dict[str, Any], key: str) -> str:
    """Turn a configured path into an absolute one (unless it is a URI like s3a://)."""
    raw = cfg["paths"][key]
    if "://" in raw:
        return raw
    return str(Path(cfg["project_root"]) / raw)
