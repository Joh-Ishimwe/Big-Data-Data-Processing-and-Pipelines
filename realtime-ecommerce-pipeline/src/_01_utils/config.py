"""Load YAML config plus secrets from the environment."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Dict

import yaml
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class ConfigError(RuntimeError):
    """Config is missing or unusable. Fail loudly, fail early."""


def load_config(env: str | None = None) -> Dict[str, Any]:
    load_dotenv(PROJECT_ROOT / ".env")
    env = env or os.getenv("APP_ENV", "dev")
    path = PROJECT_ROOT / "config" / f"{env}.yaml"
    if not path.exists():
        raise ConfigError(f"No config file for env '{env}' at {path}")

    with path.open("r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh) or {}

    cfg["project_root"] = str(PROJECT_ROOT)
    cfg["postgres"].update({
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "database": os.getenv("POSTGRES_DB", "ecommerce"),
        "user": os.getenv("POSTGRES_USER", "pipeline_user"),
        "password": os.getenv("POSTGRES_PASSWORD"),
    })
    if not cfg["postgres"]["password"]:
        raise ConfigError(
            "POSTGRES_PASSWORD is not set. Copy .env.example to .env and fill it in."
        )
    return cfg


def resolve_path(cfg: Dict[str, Any], section: str, key: str) -> str:
    """Absolute path for a configured directory (URIs like s3a:// pass through)."""
    raw = cfg[section][key]
    if "://" in raw:
        return raw
    return str(Path(cfg["project_root"]) / raw)


def jdbc_url(cfg: Dict[str, Any]) -> str:
    pg = cfg["postgres"]
    return f"jdbc:postgresql://{pg['host']}:{pg['port']}/{pg['database']}"
