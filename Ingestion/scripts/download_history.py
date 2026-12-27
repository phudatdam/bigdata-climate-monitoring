"""Download Open-Meteo history to disk. Needs neither Kafka nor Docker.

Safe to stop at any time: finished files are skipped on the next run. Load the result into
Kafka with the batch collectors and the same date range, plus --cache-dir.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import requests


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from collectors.air_quality_batch_collector import OPEN_METEO_AIR_QUALITY_URL, build_air_quality_params
from collectors.weather_batch_collector import OPEN_METEO_ARCHIVE_URL, build_weather_params
from utils.history_cache import cache_path, check_payload, expected_hours, save_payload
from utils.locations import OPEN_METEO_LOCATIONS, filter_locations, location_names


DEFAULT_CACHE_DIR = ROOT_DIR.parent / "data" / "open_meteo_history"
AIR_QUALITY_START = date(2022, 8, 1)
SOURCES: dict[str, tuple[str, Callable[..., dict[str, Any]]]] = {
    "air_quality": (OPEN_METEO_AIR_QUALITY_URL, build_air_quality_params),
    "weather": (OPEN_METEO_ARCHIVE_URL, build_weather_params),
}
# Free tier: under 600 calls/minute, 5,000/hour, 10,000/day. Leave about 2% spare.
MINUTE_BUDGET, HOUR_BUDGET, DAY_BUDGET = 580.0, 4900.0, 9800.0
MAX_ATTEMPTS = 4


@dataclass(frozen=True)
class Job:
    dataset: str
    city: str
    latitude: float
    longitude: float
    start_date: str
    end_date: str

    @property
    def params(self) -> dict[str, Any]:
        location = {"latitude": self.latitude, "longitude": self.longitude}
        return SOURCES[self.dataset][1](location, self.start_date, self.end_date)

    @property
    def variables(self) -> list[str]:
        return self.params["hourly"].split(",")

    @property
    def cost(self) -> float:
        """API calls charged: more than 10 variables or 2 weeks counts as several calls."""
        days = expected_hours(self.start_date, self.end_date) / 24
        return max(1.0, len(self.variables) / 10) * max(1.0, days / 14)

    def path(self, cache_dir: Path) -> Path:
        return cache_path(cache_dir, self.dataset, self.city, self.start_date, self.end_date)


class CallBudget:
    """Persisted ledger of charged calls, so restarts do not forget what was already used."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.entries: list[list[float]] = json.loads(path.read_text("utf-8")) if path.is_file() else []

    def wait_seconds(self, cost: float, now: float) -> float:
        waits = [0.0]
        for window, budget in ((60, MINUTE_BUDGET), (3600, HOUR_BUDGET)):
            recent = [entry for entry in self.entries if entry[0] > now - window]
            used = sum(entry[1] for entry in recent)
            for timestamp, spent in recent:
                if used + cost <= budget:
                    break
                used -= spent
                waits.append(timestamp + window - now + 1)
        day_start = now - now % 86400  # the daily quota is tracked per UTC day
        if sum(entry[1] for entry in self.entries if entry[0] >= day_start) + cost > DAY_BUDGET:
            waits.append(seconds_to_next_utc_day(now))
        return max(waits)

    def charge(self, cost: float, now: float) -> None:
        self.entries = [entry for entry in self.entries if entry[0] > now - 2 * 86400]
        self.entries.append([now, cost])
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(self.entries), encoding="utf-8")


def seconds_to_next_utc_day(now: float) -> float:
    return 86400 - now % 86400 + 300


def build_jobs(
    datasets: list[str], start_year: int, end_year: int, locations: list[dict[str, Any]]
) -> list[Job]:
    """Newest year first, so an interrupted download still leaves the most useful data."""
    jobs = []
    for year in range(end_year, start_year - 1, -1):
        for dataset in datasets:
            start = date(year, 1, 1)
            if dataset == "air_quality":
                if year < AIR_QUALITY_START.year:
                    continue
                start = max(start, AIR_QUALITY_START)
            for location in locations:
                jobs.append(
                    Job(
                        dataset,
                        str(location["city"]),
                        location["latitude"],
                        location["longitude"],
                        start.isoformat(),
                        f"{year}-12-31",
                    )
                )
    return jobs


def rate_limit_wait(reason: str, now: float) -> float:
    lowered = reason.lower()
    if "daily" in lowered:
        return seconds_to_next_utc_day(now)
    if "hourly" in lowered:
        return 3600 - now % 3600 + 60
    return 70


def log(message: str) -> None:
    print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} {message}", flush=True)


def pause(seconds: float, why: str) -> None:
    if seconds >= 60:
        resume = datetime.now() + timedelta(seconds=seconds)
        log(f"waiting until {resume.strftime('%Y-%m-%d %H:%M:%S')}: {why}")
    time.sleep(seconds)


def download(job: Job, cache_dir: Path, budget: CallBudget) -> bool:
    url = SOURCES[job.dataset][0]
    attempt = 0
    while attempt < MAX_ATTEMPTS:
        # Re-check after sleeping: the wait covers the windows as they were before it.
        while (wait := budget.wait_seconds(job.cost, time.time())) > 0:
            pause(wait, "staying inside the Open-Meteo quota")
        budget.charge(job.cost, time.time())
        try:
            response = requests.get(url, params=job.params, timeout=90)
            if response.status_code == 429:
                pause(rate_limit_wait(response.text, time.time()), f"HTTP 429 {response.text[:120]}")
                continue
            response.raise_for_status()
            payload = response.json()
            check_payload(payload, job.variables, job.start_date, job.end_date)
            save_payload(job.path(cache_dir), payload)
            return True
        except (requests.RequestException, ValueError) as exc:
            attempt += 1
            log(f"attempt {attempt} failed {job.dataset} {job.city} {job.start_date}: {exc}")
            if attempt < MAX_ATTEMPTS:
                pause(5 * 3**attempt, "retrying")
    return False


def print_status(jobs: list[Job], cache_dir: Path) -> int:
    groups: dict[tuple[str, str, str], list[Job]] = {}
    for job in jobs:
        groups.setdefault((job.dataset, job.start_date, job.end_date), []).append(job)
    missing_total = records = size = 0
    for (dataset, start, end), members in groups.items():
        missing = [job.city for job in members if not job.path(cache_dir).is_file()]
        done = [job for job in members if job.city not in missing]
        missing_total += len(missing)
        records += len(done) * expected_hours(start, end)
        size += sum(job.path(cache_dir).stat().st_size for job in done)
        note = "" if not missing else f"  missing: {', '.join(missing)}"
        print(f"{dataset:12} {start}..{end}  {len(done):2}/{len(members)}{note}")
    print(f"hourly records: {records:,}  compressed size: {size / 1e6:.1f} MB  missing files: {missing_total}")
    return missing_total


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--datasets", nargs="+", choices=list(SOURCES), default=list(SOURCES))
    parser.add_argument("--start-year", type=int, default=2016)
    parser.add_argument("--end-year", type=int, default=2025)
    parser.add_argument("--locations", nargs="*", default=location_names(OPEN_METEO_LOCATIONS))
    parser.add_argument("--cache-dir", type=Path, default=DEFAULT_CACHE_DIR)
    parser.add_argument("--status", action="store_true", help="Report downloaded and missing files, then exit.")
    args = parser.parse_args()
    if args.start_year > args.end_year or args.end_year >= datetime.now(timezone.utc).year:
        parser.error("years must be complete, with start-year <= end-year")

    locations = filter_locations(OPEN_METEO_LOCATIONS, args.locations)
    if not locations:
        parser.error("No matching locations were selected")
    jobs = build_jobs(args.datasets, args.start_year, args.end_year, locations)
    if args.status:
        print_status(jobs, args.cache_dir)
        return

    pending = [job for job in jobs if not job.path(args.cache_dir).is_file()]
    log(f"{len(pending)} of {len(jobs)} files to download, about {sum(job.cost for job in pending):,.0f} API calls")
    budget = CallBudget(args.cache_dir / "call_ledger.json")
    failures_in_a_row = 0
    for index, job in enumerate(pending, start=1):
        if download(job, args.cache_dir, budget):
            failures_in_a_row = 0
            log(f"[{index}/{len(pending)}] {job.dataset} {job.city} {job.start_date}..{job.end_date}")
            continue
        failures_in_a_row += 1
        if failures_in_a_row >= 3:
            pause(600, "several files failed in a row, the network or API may be down")
    if print_status(jobs, args.cache_dir):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
