"""Publish history saved by download_history.py to the Kafka batch topics, one year at a time.

Export the topics within Kafka's 7-day retention. Running this twice publishes the records
twice; the Spark batch removes the duplicates by document ID.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from producers.kafka_producer import load_kafka_config
from scripts.download_history import DEFAULT_CACHE_DIR, SOURCES, build_jobs
from utils.locations import OPEN_METEO_LOCATIONS, filter_locations, location_names


COLLECTORS = {
    "weather": ROOT_DIR / "collectors" / "weather_batch_collector.py",
    "air_quality": ROOT_DIR / "collectors" / "air_quality_batch_collector.py",
}


def build_commands(
    datasets: list[str], start_year: int, end_year: int, locations: list[dict], cache_dir: Path
) -> list[list[str]]:
    """One collector command per dataset and year, oldest first, covering only downloaded cities."""
    cities: dict[tuple[str, str, str], list[str]] = {}
    for job in build_jobs(datasets, start_year, end_year, locations):
        if job.path(cache_dir).is_file():
            cities.setdefault((job.dataset, job.start_date, job.end_date), []).append(job.city)
    return [
        [
            sys.executable, str(COLLECTORS[dataset]),
            "--start-date", start, "--end-date", end,
            "--cache-dir", str(cache_dir),
            "--locations", *names,
        ]
        for (dataset, start, end), names in sorted(cities.items(), key=lambda item: item[0][1])
    ]


def require_kafka() -> None:
    from confluent_kafka.admin import AdminClient

    servers = ",".join(load_kafka_config()["bootstrap_servers"])
    try:
        topics = AdminClient({"bootstrap.servers": servers}).list_topics(timeout=10).topics
    except Exception as exc:
        raise SystemExit(f"Kafka is not reachable at {servers}: {exc}")
    missing = {"weather.raw.batch", "air_quality.raw.batch"} - set(topics)
    if missing:
        raise SystemExit(f"Missing topics {sorted(missing)}; run Ingestion/scripts/create_kafka_topics.py first")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--datasets", nargs="+", choices=list(SOURCES), default=list(SOURCES))
    parser.add_argument("--start-year", type=int, default=2016)
    parser.add_argument("--end-year", type=int, default=2025)
    parser.add_argument("--locations", nargs="*", default=location_names(OPEN_METEO_LOCATIONS))
    parser.add_argument("--cache-dir", type=Path, default=DEFAULT_CACHE_DIR)
    args = parser.parse_args()

    locations = filter_locations(OPEN_METEO_LOCATIONS, args.locations)
    commands = build_commands(args.datasets, args.start_year, args.end_year, locations, args.cache_dir.resolve())
    if not commands:
        raise SystemExit(f"No downloaded history in {args.cache_dir}; run download_history.py first")
    require_kafka()

    failed = []
    for index, command in enumerate(commands, start=1):
        label = f"{Path(command[1]).stem} {command[3]}..{command[5]} ({len(command) - 9} cities)"
        print(f"[{index}/{len(commands)}] {label}", flush=True)
        if subprocess.run(command).returncode:
            failed.append(label)
    if failed:
        raise SystemExit("Finished with failures: " + "; ".join(failed))


if __name__ == "__main__":
    main()
