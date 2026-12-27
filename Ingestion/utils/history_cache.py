"""On-disk cache of raw Open-Meteo history responses, one gzip JSON file per city and period."""
from __future__ import annotations

import gzip
import json
import os
from datetime import date
from pathlib import Path
from typing import Any


def cache_path(cache_dir: str | Path, dataset: str, city: str, start_date: str, end_date: str) -> Path:
    slug = city.strip().lower().replace(" ", "_")
    return Path(cache_dir) / dataset / f"{start_date}_{end_date}" / f"{slug}.json.gz"


def expected_hours(start_date: str, end_date: str) -> int:
    return ((date.fromisoformat(end_date) - date.fromisoformat(start_date)).days + 1) * 24


def check_payload(payload: dict[str, Any], variables: list[str], start_date: str, end_date: str) -> None:
    """Reject truncated responses so an incomplete file is never treated as downloaded."""
    hourly = payload.get("hourly") or {}
    expected = expected_hours(start_date, end_date)
    for name in ["time", *variables]:
        actual = len(hourly.get(name) or [])
        if actual != expected:
            raise ValueError(f"{name} has {actual} hourly values, expected {expected}")


def save_payload(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with gzip.open(temporary, "wt", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, separators=(",", ":"))
    os.replace(temporary, path)


def load_payload(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise FileNotFoundError(f"No cached history at {path}; run scripts/download_history.py first")
    with gzip.open(path, "rt", encoding="utf-8") as handle:
        return json.load(handle)
