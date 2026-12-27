import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from Ingestion.scripts import download_history as dh
from Ingestion.utils.history_cache import load_payload


LOCATIONS = [{"city": "Hanoi", "latitude": 21.0285, "longitude": 105.8542}]


def response(status=200, payload=None, text=""):
    mock = Mock(status_code=status, text=text)
    mock.json.return_value = payload
    return mock


def payload_for(job, hours):
    return {"hourly": {name: [1] * hours for name in ["time", *job.variables]}}


class DownloadHistoryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.cache = Path(directory.name)
        self.budget = dh.CallBudget(self.cache / "call_ledger.json")
        self.job = dh.build_jobs(["weather"], 2024, 2024, LOCATIONS)[0]

    def test_jobs_run_newest_first_and_clip_air_quality(self):
        jobs = dh.build_jobs(["air_quality", "weather"], 2021, 2023, LOCATIONS)
        self.assertEqual(
            [(job.dataset, job.start_date) for job in jobs],
            [
                ("air_quality", "2023-01-01"),
                ("weather", "2023-01-01"),
                ("air_quality", "2022-08-01"),
                ("weather", "2022-01-01"),
                ("weather", "2021-01-01"),
            ],
        )

    def test_cost_scales_with_two_week_blocks(self):
        self.assertAlmostEqual(self.job.cost, 366 / 14)

    def test_budget_survives_restart_and_waits_for_each_window(self):
        noon = 20_000 * 86400 + 43200
        self.budget.charge(dh.HOUR_BUDGET, noon)
        restarted = dh.CallBudget(self.budget.path)
        self.assertAlmostEqual(restarted.wait_seconds(10, noon + 100), 3501, delta=1)
        self.assertEqual(restarted.wait_seconds(10, noon + 3700), 0)
        restarted.charge(dh.HOUR_BUDGET, noon + 3700)
        self.assertAlmostEqual(restarted.wait_seconds(10, noon + 7400), 43200 - 7400 + 300, delta=1)

    def test_rate_limit_is_waited_out_then_saved(self):
        good = response(payload=payload_for(self.job, 366 * 24))
        limited = response(429, text='{"reason":"Minutely API request limit exceeded."}')
        with patch.object(dh.requests, "get", side_effect=[limited, good]), patch.object(
            dh.time, "sleep"
        ) as sleep:
            self.assertTrue(dh.download(self.job, self.cache, self.budget))
        sleep.assert_called_once_with(70)
        self.assertEqual(len(load_payload(self.job.path(self.cache))["hourly"]["time"]), 366 * 24)

    def test_truncated_response_is_not_saved(self):
        short = response(payload=payload_for(self.job, 24))
        with patch.object(dh.requests, "get", return_value=short), patch.object(dh.time, "sleep"):
            self.assertFalse(dh.download(self.job, self.cache, self.budget))
        self.assertFalse(self.job.path(self.cache).exists())


if __name__ == "__main__":
    unittest.main()
