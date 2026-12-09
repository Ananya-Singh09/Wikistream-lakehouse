"""Settings and lake paths shared by every job.

LAKE_ROOT decides where Delta tables live:
  * unset / empty      -> ./lake inside the repo (local development)
  * abfss://...        -> Azure Data Lake Storage Gen2
  * any absolute path  -> that folder
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]

TABLES = {
    "bronze_recentchange": "bronze/recentchange",
    "silver_recentchange": "silver/recentchange",
    "silver_late_events": "silver/recentchange_late",
    "quarantine_recentchange": "quarantine/recentchange",
    "gold_edits_5min": "gold/edits_5min",
    "gold_article_edits_hourly": "gold/article_edits_hourly",
    "silver_pageviews_hourly": "silver/pageviews_hourly",
    "gold_pageviews_daily": "gold/pageviews_daily",
    "quarantine_pageviews": "quarantine/pageviews",
}


def _load_env() -> None:
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    load_dotenv(ROOT / ".env")


@lru_cache(maxsize=1)
def settings() -> dict:
    _load_env()
    with open(ROOT / "config" / "settings.yaml", encoding="utf-8") as f:
        return yaml.safe_load(f)


def lake_root() -> str:
    _load_env()
    root = os.getenv("LAKE_ROOT", "").strip()
    if not root:
        return (ROOT / "lake").as_posix()
    if "://" in root or Path(root).is_absolute():
        return root.rstrip("/")
    return (ROOT / root).as_posix()


def table_path(name: str) -> str:
    return f"{lake_root()}/{TABLES[name]}"


def checkpoint_path(query_name: str) -> str:
    return f"{lake_root()}/_checkpoints/{query_name}"


def repo_path(relative: str) -> Path:
    """Resolve a path from settings.yaml relative to the repo root."""
    p = Path(relative)
    return p if p.is_absolute() else ROOT / p
