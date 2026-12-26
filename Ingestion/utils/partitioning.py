from __future__ import annotations

from typing import Any


def station_key(record: dict[str, Any]) -> str:
    """Kafka key of a normalized record: the lowercase canonical city name.

    This equals the ``station_id`` Spark derives in ``build_feature_frame``. The record's own
    ``station_id`` is provider-specific (``open-meteo_hanoi``, an AQICN station number), so using it
    would spread one province over several keys.
    """
    city = str(record.get("city") or "").strip().lower()
    if not city:
        raise ValueError("city is required to build the Kafka key")
    return city
