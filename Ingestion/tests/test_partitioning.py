import re
import unittest
import zlib
from collections import Counter
from pathlib import Path

import Ingestion.collectors.weather_stream_collector  # noqa: F401  (puts Ingestion/ on sys.path)
from Ingestion.utils.locations import OPEN_METEO_LOCATIONS
from Ingestion.utils.metadata import enrich_ingestion_metadata
from Ingestion.utils.partitioning import station_key
from Ingestion.validators.normalized_schema import normalize_air_quality, normalize_weather


COLLECTORS_DIR = Path(__file__).resolve().parents[1] / "collectors"
EVENT_TIME = "2026-12-27T00:00:00+00:00"


class PartitioningTests(unittest.TestCase):
    def test_every_provider_gives_one_key_per_province(self):
        for name in ("HCMC", "Ho Chi Minh City"):
            records = [
                normalize_weather({"city": name, "current": {"time": EVENT_TIME}}, source="open-meteo"),
                normalize_air_quality(
                    {"city": name, "data": {"idx": 8767, "aqi": 90, "time": {"iso": EVENT_TIME}}},
                    source="aqicn",
                ),
                normalize_air_quality(
                    {"city": name, "current": {"pollution": {"ts": EVENT_TIME, "aqius": 90}}},
                    source="iqair",
                ),
            ]
            self.assertEqual(len({record.station_id for record in records}), 3)
            self.assertEqual(len({station_key(record.dict()) for record in records}), 1)

    def test_provinces_use_every_partition_without_a_near_empty_one(self):
        keys = {station_key(location) for location in OPEN_METEO_LOCATIONS}
        self.assertEqual(len(keys), len(OPEN_METEO_LOCATIONS))
        # librdkafka's default partitioner is CRC32(key) % partitions.
        load = Counter(zlib.crc32(key.encode()) % 3 for key in keys)
        self.assertEqual(len(load), 3)
        self.assertGreaterEqual(min(load.values()), len(keys) // 4)

    def test_no_collector_keys_by_region(self):
        for path in COLLECTORS_DIR.glob("*_collector.py"):
            source = path.read_text(encoding="utf-8")
            self.assertIsNone(re.search(r"key=f\"region_", source), path.name)
            self.assertEqual(len(re.findall(r"key=station_key\(", source)), 1, path.name)

    def test_metadata_reports_the_key_that_was_used(self):
        record = {"city": "Hanoi", "region": "bac"}
        enriched = enrich_ingestion_metadata(record, "pipeline", "batch", "endpoint")
        self.assertEqual(enriched["partition_key"], station_key(record))

    def test_missing_city_is_rejected(self):
        with self.assertRaises(ValueError):
            station_key({"city": " "})


if __name__ == "__main__":
    unittest.main()
