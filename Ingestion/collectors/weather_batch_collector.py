from __future__ import annotations

import argparse
import sys
import time
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import requests


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from producers.dlq_producer import build_dlq_message, send_to_dlq
from producers.kafka_producer import build_producer, enqueue_json_message
from utils.history_cache import cache_path, load_payload
from utils.logger import get_logger, log_event
from utils.locations import OPEN_METEO_LOCATIONS, filter_locations, location_names
from utils.metadata import build_batch_id, enrich_ingestion_metadata
from utils.partitioning import station_key
from utils.retry import retry_call
from utils.serialization import serialize_record
from validators.normalized_schema import normalize_weather
from validators.weather_validator import validate_weather_record


LOGGER = get_logger("weather_batch_collector")
WEATHER_BATCH_TOPIC = "weather.raw.batch"
WEATHER_DLQ_TOPIC = "weather.raw.dlq"
OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
PIPELINE_NAME = "weather_batch_ingestion"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Batch ingest historical weather data to Kafka.")
    parser.add_argument("--start-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--end-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--topic", default=WEATHER_BATCH_TOPIC)
    parser.add_argument("--dlq-topic", default=WEATHER_DLQ_TOPIC)
    parser.add_argument("--sleep-seconds", type=float, default=0.2)
    parser.add_argument("--locations", nargs="*", default=location_names(OPEN_METEO_LOCATIONS))
    parser.add_argument(
        "--cache-dir",
        default=None,
        help="Read responses saved by scripts/download_history.py instead of calling the API.",
    )
    return parser.parse_args()


def build_weather_params(location: dict[str, Any], start_date: str, end_date: str) -> dict[str, Any]:
    return {
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "start_date": start_date,
        "end_date": end_date,
        "hourly": (
            "temperature_2m,relative_humidity_2m,pressure_msl,"
            "wind_speed_10m,wind_direction_10m,precipitation,cloud_cover,"
            "shortwave_radiation,soil_temperature_0_to_7cm,weather_code"
        ),
        "timezone": "UTC",
    }


def fetch_weather_history(location: dict[str, Any], start_date: str, end_date: str) -> dict[str, Any]:
    params = build_weather_params(location, start_date, end_date)

    def make_request() -> dict[str, Any]:
        response = requests.get(OPEN_METEO_ARCHIVE_URL, params=params, timeout=30)
        response.raise_for_status()
        return response.json()

    return retry_call(make_request, retries=3, base_delay_seconds=1.5, retryable_exceptions=(requests.RequestException,))


def iter_hourly_weather_records(payload: dict[str, Any], city: str) -> list[dict[str, Any]]:
    hourly = payload.get("hourly") or {}
    times = hourly.get("time") or []
    records: list[dict[str, Any]] = []
    for index, event_time in enumerate(times):
        records.append(
            {
                "source": "open-meteo",
                "city": city,
                "latitude": payload.get("latitude"),
                "longitude": payload.get("longitude"),
                "current": {
                    "time": event_time,
                    "temperature_2m": _safe_array_value(hourly.get("temperature_2m"), index),
                    "relative_humidity_2m": _safe_array_value(hourly.get("relative_humidity_2m"), index),
                    "pressure_msl": _safe_array_value(hourly.get("pressure_msl"), index),
                    "wind_speed_10m": _safe_array_value(hourly.get("wind_speed_10m"), index),
                    "wind_direction_10m": _safe_array_value(hourly.get("wind_direction_10m"), index),
                    "precipitation": _safe_array_value(hourly.get("precipitation"), index),
                    "cloud_cover": _safe_array_value(hourly.get("cloud_cover"), index),
                    "shortwave_radiation": _safe_array_value(hourly.get("shortwave_radiation"), index),
                    "soil_temperature_0_to_7cm": _safe_array_value(hourly.get("soil_temperature_0_to_7cm"), index),
                    "weather_code": _safe_array_value(hourly.get("weather_code"), index),
                },
            }
        )
    return records


def _safe_array_value(values: Any, index: int) -> Any:
    if not isinstance(values, list) or index >= len(values):
        return None
    return values[index]


def main() -> None:
    args = parse_args()
    _validate_date_range(args.start_date, args.end_date)
    locations = filter_locations(OPEN_METEO_LOCATIONS, args.locations)
    if not locations:
        raise ValueError("No matching locations were selected")

    producer = build_producer()
    seen_keys: set[tuple[str, str, str, str]] = set()
    success_count = 0
    failed_count = 0
    skipped_duplicates = 0
    delivery_failures: list[dict[str, Any]] = []
    delivered_by_city: dict[str, int] = {}
    started_at = datetime.now(UTC).isoformat()
    batch_id = build_batch_id("weather_batch", args.start_date, args.end_date)

    def handle_delivery(
        error: Any,
        kafka_message: Any,
        city: str,
        event_time: str,
        raw_payload: dict[str, Any],
        normalized_payload: dict[str, Any],
    ) -> None:
        nonlocal success_count, failed_count
        if error is not None:
            failed_count += 1
            delivery_failures.append(
                {
                    "city": city,
                    "event_time": event_time,
                    "error": str(error),
                    "raw_payload": raw_payload,
                    "normalized_payload": normalized_payload,
                }
            )
            return
        success_count += 1
        delivered_by_city[city] = delivered_by_city.get(city, 0) + 1

    log_event(
        LOGGER,
        "weather_batch_started",
        topic=args.topic,
        start_date=args.start_date,
        end_date=args.end_date,
        locations=[location["city"] for location in locations],
        batch_id=batch_id,
        started_at=started_at,
    )

    try:
        for location in locations:
            try:
                if args.cache_dir:
                    payload = load_payload(
                        cache_path(args.cache_dir, "weather", location["city"], args.start_date, args.end_date)
                    )
                else:
                    payload = fetch_weather_history(location, args.start_date, args.end_date)
            except Exception as exc:
                failed_count += 1
                log_event(LOGGER, "weather_fetch_failed", city=location["city"], error=str(exc))
                _send_dlq_event(
                    producer,
                    dlq_topic=args.dlq_topic,
                    batch_id=batch_id,
                    error_type="fetch_failed",
                    error_message=str(exc),
                    raw_payload={"location": location, "start_date": args.start_date, "end_date": args.end_date},
                    city=location["city"],
                    topic=args.topic,
                )
                continue

            city_failed_before = failed_count
            for raw_record in iter_hourly_weather_records(payload, city=location["city"]):
                try:
                    normalized = normalize_weather(raw_record, source="open-meteo").dict()
                    dedup_key = (
                        normalized["source"],
                        normalized["city"],
                        normalized["station_id"],
                        normalized["event_time"].isoformat(),
                    )
                    if dedup_key in seen_keys:
                        skipped_duplicates += 1
                        _send_dlq_event(
                            producer,
                            dlq_topic=args.dlq_topic,
                            batch_id=batch_id,
                            error_type="duplicate_record",
                            error_message="Duplicate weather record skipped",
                            raw_payload=raw_record,
                            normalized_payload=serialize_record(normalized),
                            city=location["city"],
                            event_time=normalized["event_time"].isoformat(),
                            topic=args.topic,
                            extra={"dedup_key": list(dedup_key)},
                        )
                        continue

                    validation_errors = validate_weather_record(normalized)
                    if validation_errors:
                        failed_count += 1
                        log_event(
                            LOGGER,
                            "weather_validation_failed",
                            city=location["city"],
                            event_time=normalized.get("event_time"),
                            errors=validation_errors,
                        )
                        _send_dlq_event(
                            producer,
                            dlq_topic=args.dlq_topic,
                            batch_id=batch_id,
                            error_type="validation_failed",
                            error_message="; ".join(validation_errors),
                            raw_payload=raw_record,
                            normalized_payload=serialize_record(normalized),
                            city=location["city"],
                            event_time=normalized["event_time"].isoformat(),
                            topic=args.topic,
                        )
                        continue

                    normalized_payload = serialize_record(normalized)
                    enriched = enrich_ingestion_metadata(
                        normalized_payload,
                        pipeline_name=PIPELINE_NAME,
                        batch_id=batch_id,
                        source_endpoint=OPEN_METEO_ARCHIVE_URL,
                    )
                    enqueue_json_message(
                        producer,
                        topic=args.topic,
                        key=station_key(normalized),
                        message=enriched,
                        on_delivery=lambda error, kafka_message, city=normalized["city"], event_time=normalized["event_time"].isoformat(), raw=raw_record, record=normalized_payload: handle_delivery(
                            error,
                            kafka_message,
                            city,
                            event_time,
                            raw,
                            record,
                        ),
                    )
                    seen_keys.add(dedup_key)
                except Exception as exc:
                    failed_count += 1
                    log_event(LOGGER, "weather_record_failed", city=location["city"], error=str(exc))
                    _send_dlq_event(
                        producer,
                        dlq_topic=args.dlq_topic,
                        batch_id=batch_id,
                        error_type="record_failed",
                        error_message=str(exc),
                        raw_payload=raw_record,
                        city=location["city"],
                        topic=args.topic,
                    )
            remaining_messages = producer.flush(timeout=30.0)
            if remaining_messages:
                failed_count += remaining_messages
                log_event(
                    LOGGER,
                    "weather_delivery_flush_incomplete",
                    city=location["city"],
                    remaining_messages=remaining_messages,
                )
            for delivery_failure in delivery_failures:
                _send_dlq_event(
                    producer,
                    dlq_topic=args.dlq_topic,
                    batch_id=batch_id,
                    error_type="delivery_failed",
                    error_message=delivery_failure["error"],
                    raw_payload=delivery_failure["raw_payload"],
                    normalized_payload=delivery_failure["normalized_payload"],
                    city=delivery_failure["city"],
                    event_time=delivery_failure["event_time"],
                    topic=args.topic,
                )
            delivery_failures.clear()
            log_event(
                LOGGER,
                "weather_location_batch_completed",
                city=location["city"],
                produced_count=delivered_by_city.get(location["city"], 0),
                failed_count=failed_count - city_failed_before,
                event_count=len(payload.get("hourly", {}).get("time", [])),
            )
            time.sleep(args.sleep_seconds)
    finally:
        producer.flush(timeout=30.0)

    log_event(
        LOGGER,
        "weather_batch_completed",
        topic=args.topic,
        start_date=args.start_date,
        end_date=args.end_date,
        success_count=success_count,
        failed_count=failed_count,
        skipped_duplicates=skipped_duplicates,
        finished_at=datetime.now(UTC).isoformat(),
    )
    if failed_count:
        raise SystemExit(1)


def _validate_date_range(start_date_text: str, end_date_text: str) -> None:
    start = date.fromisoformat(start_date_text)
    end = date.fromisoformat(end_date_text)
    if start > end:
        raise ValueError("start_date must be <= end_date")


def _send_dlq_event(
    producer: Any,
    dlq_topic: str,
    batch_id: str,
    error_type: str,
    error_message: str,
    raw_payload: dict[str, Any] | None,
    city: str | None,
    topic: str,
    normalized_payload: dict[str, Any] | None = None,
    event_time: str | None = None,
    extra: dict[str, Any] | None = None,
) -> None:
    try:
        send_to_dlq(
            producer=producer,
            dlq_topic=dlq_topic,
            key=f"city_{city.lower().replace(' ', '_')}" if city else None,
            message=build_dlq_message(
                pipeline_name=PIPELINE_NAME,
                batch_id=batch_id,
                entity="weather",
                source="open-meteo",
                city=city,
                event_time=event_time,
                topic=topic,
                error_type=error_type,
                error_message=error_message,
                raw_payload=raw_payload,
                normalized_payload=normalized_payload,
                extra=extra,
            ),
        )
    except Exception as exc:
        log_event(LOGGER, "weather_dlq_failed", city=city, error=str(exc), original_error=error_message)


if __name__ == "__main__":
    main()
