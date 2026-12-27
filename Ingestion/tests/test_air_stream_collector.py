import unittest
from unittest.mock import Mock, patch

from Ingestion.collectors.air_stream_collector import fetch_air_current


class AirStreamCollectorTests(unittest.TestCase):
    def test_current_values_are_requested_in_utc(self):
        # Open-Meteo returns times without an offset and the normalizer reads those as UTC, so any
        # other timezone here shifts event_time (Asia/Bangkok put it 7 hours in the future).
        response = Mock()
        response.json.return_value = {"current": {"time": "2026-12-27T00:00"}}
        location = {"city": "Hanoi", "latitude": 21.0285, "longitude": 105.8542}
        with patch("Ingestion.collectors.air_stream_collector.requests.get", return_value=response) as get:
            fetch_air_current(location)
        self.assertEqual(get.call_args.kwargs["params"]["timezone"], "UTC")


if __name__ == "__main__":
    unittest.main()
