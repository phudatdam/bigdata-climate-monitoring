from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime, timezone
UTC = timezone.utc
from pathlib import Path
from typing import Any

import requests


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from producers.dlq_producer import build_dlq_message, send_to_dlq
from producers.kafka_producer import build_producer, produce_json_message
from utils.checkpoint import (
    get_location_checkpoint,
    load_checkpoint,
    save_checkpoint,
    update_location_checkpoint,
)
from utils.env import load_env_file
from utils.logger import get_logger, log_event
from utils.locations import OPEN_METEO_LOCATIONS, filter_locations, location_names
from utils.metadata import build_cycle_id, enrich_ingestion_metadata
from utils.partitioning import station_key
from utils.retry import retry_call
from utils.runtime_config import ENV_PATH, build_checkpoint_path
from utils.serialization import model_to_dict, serialize_record
from validators.normalized_schema import normalize_weather
from validators.weather_validator import validate_weather_record


LOGGER = get_logger("openweathermap_weather_stream_collector")
WEATHER_STREAM_TOPIC = "weather.raw.stream"
WEATHER_DLQ_TOPIC = "weather.raw.dlq"
CHECKPOINT_PATH = build_checkpoint_path("weather_stream_openweathermap_checkpoint.json")
OPENWEATHERMAP_WEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"
PIPELINE_NAME = "weather_stream_ingestion_openweathermap"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Stream ingest latest weather data from OpenWeatherMap to Kafka.")
    parser.add_argument("--topic", default=WEATHER_STREAM_TOPIC)
    parser.add_argument("--dlq-topic", default=WEATHER_DLQ_TOPIC)
    parser.add_argument("--poll-seconds", type=float, default=300)
    parser.add_argument("--sleep-seconds", type=float, default=0.2)
    parser.add_argument("--locations", nargs="*", default=location_names(OPEN_METEO_LOCATIONS))
    parser.add_argument("--checkpoint-file", default=str(CHECKPOINT_PATH))
    parser.add_argument("--api-key", default=None)
    parser.add_argument("--run-once", action="store_true")
    return parser.parse_args()


def resolve_api_key(cli_api_key: str | None) -> str:
    load_env_file(ENV_PATH)
    api_key = cli_api_key or os.getenv("OWM_API_KEY")
    if not api_key:
        raise ValueError("OWM_API_KEY is required. Put it in Ingestion/config/.env or pass --api-key.")
    return api_key


def fetch_openweathermap_weather(location: dict[str, Any], api_key: str) -> dict[str, Any]:
    params = {
        "lat": location["latitude"],
        "lon": location["longitude"],
        "appid": api_key,
        "units": "metric",
    }

    def make_request() -> dict[str, Any]:
        response = requests.get(OPENWEATHERMAP_WEATHER_URL, params=params, timeout=30)
        response.raise_for_status()
        return response.json()

    payload = retry_call(make_request, retries=3, base_delay_seconds=1.5, retryable_exceptions=(requests.RequestException,))
    payload["city"] = location["city"]
    payload["lat"] = payload.get("lat") or location["latitude"]
    payload["lon"] = payload.get("lon") or location["longitude"]
    return payload


def main() -> None:
    args = parse_args()
    locations = filter_locations(OPEN_METEO_LOCATIONS, args.locations)
    if not locations:
        raise ValueError("No matching locations were selected")

    api_key = resolve_api_key(args.api_key)
    checkpoint_path = Path(args.checkpoint_file)
    producer = build_producer()

    log_event(
        LOGGER,
        "openweathermap_weather_stream_started",
        topic=args.topic,
        locations=[location["city"] for location in locations],
        checkpoint_file=str(checkpoint_path),
        started_at=datetime.now(UTC).isoformat(),
    )

    try:
        while True:
            checkpoint = load_checkpoint(checkpoint_path)
            produced_count = 0
            skipped_count = 0
            failed_count = 0
            cycle_id = build_cycle_id("weather_stream_openweathermap")

            for location in locations:
                try:
                    payload = fetch_openweathermap_weather(location, api_key)
                    normalized = model_to_dict(normalize_weather(payload, source="openweathermap"))
                    serialized = serialize_record(normalized)
                    validation_errors = validate_weather_record(normalized)
                    if validation_errors:
                        failed_count += 1
                        log_event(
                            LOGGER,
                            "openweathermap_weather_validation_failed",
                            city=location["city"],
                            errors=validation_errors,
                        )
                        _send_dlq_event(
                            producer=producer,
                            dlq_topic=args.dlq_topic,
                            error_type="validation_failed",
                            error_message="; ".join(validation_errors),
                            raw_payload=payload,
                            normalized_payload=serialized,
                            city=location["city"],
                            event_time=serialized.get("event_time"),
                            topic=args.topic,
                        )
                        continue

                    event_time = serialized["event_time"]
                    if not _is_new_record(checkpoint, location["city"], event_time):
                        skipped_count += 1
                        log_event(
                            LOGGER,
                            "openweathermap_weather_skipped_duplicate",
                            city=location["city"],
                            event_time=event_time,
                        )
                        continue

                    metadata = produce_json_message(
                        producer,
                        topic=args.topic,
                        key=station_key(serialized),
                        message=enrich_ingestion_metadata(
                            serialized,
                            pipeline_name=PIPELINE_NAME,
                            batch_id=cycle_id,
                            source_endpoint=OPENWEATHERMAP_WEATHER_URL,
                        ),
                    )
                    update_location_checkpoint(
                        checkpoint,
                        city=location["city"],
                        event_time=event_time,
                        metadata={"topic": args.topic, "offset": metadata["offset"], "source": "openweathermap"},
                    )
                    save_checkpoint(checkpoint_path, checkpoint)
                    produced_count += 1
                    log_event(
                        LOGGER,
                        "openweathermap_weather_record_produced",
                        city=serialized["city"],
                        event_time=event_time,
                        partition=metadata["partition"],
                        offset=metadata["offset"],
                    )
                except Exception as exc:
                    failed_count += 1
                    log_event(
                        LOGGER,
                        "openweathermap_weather_record_failed",
                        city=location["city"],
                        error=str(exc),
                    )
                    _send_dlq_event(
                        producer=producer,
                        dlq_topic=args.dlq_topic,
                        error_type="record_failed",
                        error_message=str(exc),
                        raw_payload={"location": location},
                        city=location["city"],
                        topic=args.topic,
                    )
                time.sleep(args.sleep_seconds)

            log_event(
                LOGGER,
                "openweathermap_weather_cycle_completed",
                topic=args.topic,
                batch_id=cycle_id,
                produced_count=produced_count,
                skipped_count=skipped_count,
                failed_count=failed_count,
                finished_at=datetime.now(UTC).isoformat(),
            )

            if args.run_once:
                break
            time.sleep(args.poll_seconds)
    finally:
        producer.flush()


def _is_new_record(checkpoint: dict[str, Any], city: str, event_time: str) -> bool:
    saved = get_location_checkpoint(checkpoint, city).get("event_time")
    if not saved:
        return True
    return _parse_iso_datetime(event_time) > _parse_iso_datetime(saved)


def _parse_iso_datetime(value: str) -> datetime:
    text = value.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _send_dlq_event(
    producer: Any,
    dlq_topic: str,
    error_type: str,
    error_message: str,
    raw_payload: dict[str, Any] | None,
    city: str | None,
    topic: str,
    normalized_payload: dict[str, Any] | None = None,
    event_time: str | None = None,
) -> None:
    try:
        send_to_dlq(
            producer=producer,
            dlq_topic=dlq_topic,
            key=f"city_{city.lower().replace(' ', '_')}" if city else None,
            message=build_dlq_message(
                pipeline_name=PIPELINE_NAME,
                batch_id=build_cycle_id("weather_stream_openweathermap_dlq"),
                entity="weather",
                source="openweathermap",
                city=city,
                event_time=event_time,
                topic=topic,
                error_type=error_type,
                error_message=error_message,
                raw_payload=raw_payload,
                normalized_payload=normalized_payload,
            ),
        )
    except Exception as exc:
        log_event(
            LOGGER,
            "openweathermap_weather_dlq_failed",
            city=city,
            error=str(exc),
            original_error=error_message,
        )


if __name__ == "__main__":
    main()
