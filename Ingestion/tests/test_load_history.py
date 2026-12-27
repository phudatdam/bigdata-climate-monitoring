import tempfile
import unittest
from pathlib import Path

from Ingestion.scripts.load_history_to_kafka import build_commands
from Ingestion.utils.history_cache import cache_path, save_payload


LOCATIONS = [
    {"city": "Hanoi", "latitude": 21.0, "longitude": 105.8},
    {"city": "Da Nang", "latitude": 16.0, "longitude": 108.2},
]


class LoadHistoryTests(unittest.TestCase):
    def test_only_downloaded_files_are_loaded_oldest_first(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory)
            for dataset, city, start, end in (
                ("weather", "Hanoi", "2023-01-01", "2023-12-31"),
                ("weather", "Da Nang", "2022-01-01", "2022-12-31"),
                ("air_quality", "Hanoi", "2022-08-01", "2022-12-31"),
            ):
                save_payload(cache_path(cache, dataset, city, start, end), {})

            commands = build_commands(["air_quality", "weather"], 2021, 2023, LOCATIONS, cache)

        summary = [(Path(c[1]).stem, c[3], c[5], c[c.index("--locations") + 1:]) for c in commands]
        self.assertEqual(
            summary,
            [
                ("weather_batch_collector", "2022-01-01", "2022-12-31", ["Da Nang"]),
                ("air_quality_batch_collector", "2022-08-01", "2022-12-31", ["Hanoi"]),
                ("weather_batch_collector", "2023-01-01", "2023-12-31", ["Hanoi"]),
            ],
        )


if __name__ == "__main__":
    unittest.main()
