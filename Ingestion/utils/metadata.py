from __future__ import annotations

from datetime import datetime, timezone
UTC = timezone.utc
from typing import Any

from utils.partitioning import station_key


def build_cycle_id(prefix: str) -> str:
    return f"{prefix}_{datetime.now(UTC).strftime('%Y%m%d_%H%M%S')}"


def build_batch_id(prefix: str, start_date: str, end_date: str) -> str:
    return f"{prefix}_{start_date}_{end_date}"


def enrich_ingestion_metadata(
    record: dict[str, Any],
    pipeline_name: str,
    batch_id: str,
    source_endpoint: str,
    ingestion_status: str = "success",
) -> dict[str, Any]:
    enriched = dict(record)
    enriched.update(
        {
            "pipeline_name": pipeline_name,
            "batch_id": batch_id,
            "source_endpoint": source_endpoint,
            "ingestion_status": ingestion_status,
            "partition_key": station_key(enriched),
        }
    )
    return enriched
