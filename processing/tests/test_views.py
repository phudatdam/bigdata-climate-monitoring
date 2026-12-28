import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from processing.batch.views import build_daily, build_hourly, build_views, read_exports


def local_midnight(year, month, day):
    """Midnight in Vietnam, as UTC."""
    return datetime(year, month, day, tzinfo=timezone.utc) - timedelta(hours=7)


def envelope(kind, time, city="Hanoi", source="open-meteo", kafka_time=None, **values):
    return {
        "kafka_topic": f"{kind}.raw.batch",
        "kafka_timestamp_ms": int(kafka_time.timestamp() * 1000) if kafka_time else None,
        "value": {
            "source": source,
            "city": city,
            "region": "bac",
            "event_time": time.isoformat(),
            **values,
        },
    }


def air_day(start, pm25, hours=24, **kwargs):
    return [
        envelope("air_quality", start + timedelta(hours=h), pm25=pm25, **kwargs)
        for h in range(hours)
    ]


def weather_days(start, days, temperature):
    return [
        envelope("weather", start + timedelta(hours=h), temperature_c=temperature)
        for h in range(24 * days)
    ]


class BatchViewsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("climate-batch-views-tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def views(self, records, *names):
        """Compute only the named views; the hourly rows are cached as in the real job."""
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        path = Path(workspace.name) / "export.jsonl"
        path.write_text("\n".join(json.dumps(record) for record in records), encoding="utf-8")
        hourly = build_hourly(read_exports(self.spark, [path.as_posix()])).persist()
        self.addCleanup(hourly.unpersist)
        views = build_views(hourly, build_daily(hourly))
        return {name: [row.asDict() for row in views[name].collect()] for name in names}

    def test_days_follow_vietnamese_time_and_replays_count_once(self):
        day = air_day(local_midnight(2025, 1, 2), pm25=20.0)
        views = self.views(day + day, "batch_daily")

        (daily,) = views["batch_daily"]
        self.assertEqual(daily["_id"], "hanoi|open-meteo|2025-01-02")
        self.assertEqual((daily["records"], daily["pm25_hours"]), (24, 24))
        self.assertTrue(daily["pm25_over_who"])

    def test_extra_readings_inside_an_hour_do_not_shift_the_daily_mean(self):
        start = local_midnight(2025, 1, 2)
        records = air_day(start, pm25=10.0, hours=12)
        records += air_day(start + timedelta(hours=12), pm25=30.0, hours=12)
        records += [
            envelope("air_quality", start + timedelta(minutes=m), pm25=10.0) for m in (15, 30, 45)
        ]
        (daily,) = self.views(records, "batch_daily")["batch_daily"]
        self.assertAlmostEqual(daily["pm25_avg"], 20.0)

    def test_who_limit_is_exclusive_and_ignores_incomplete_days(self):
        records = air_day(local_midnight(2025, 1, 1), pm25=15.0)
        records += air_day(local_midnight(2025, 1, 2), pm25=15.1)
        records += air_day(local_midnight(2025, 1, 3), pm25=90.0, hours=17)
        views = self.views(records, "batch_monthly")

        (monthly,) = views["batch_monthly"]
        self.assertEqual((monthly["pm25_days"], monthly["pm25_days_over_who"]), (2, 1))
        self.assertAlmostEqual(monthly["pm25_avg"], 15.05)

    def test_sources_and_units_stay_separate(self):
        start = local_midnight(2025, 1, 1)
        records = air_day(start, pm25=20.0, aqi=70.0)
        records += air_day(start, pm25=150.0, aqi=150.0, source="aqicn")
        records += air_day(start, pm25=30.0, aqi=3.0, source="openweathermap")
        views = self.views(records, "batch_daily", "batch_ranking")

        daily = {row["source"]: row for row in views["batch_daily"]}
        self.assertEqual(daily["open-meteo"]["pm25_avg"], 20.0)
        self.assertIsNone(daily["aqicn"]["pm25_avg"])
        self.assertEqual(daily["aqicn"]["us_aqi_avg"], 150.0)
        self.assertIsNone(daily["openweathermap"]["us_aqi_avg"])
        self.assertEqual(
            {row["source"] for row in views["batch_ranking"]}, {"open-meteo", "openweathermap"}
        )

    def test_events_ahead_of_kafka_time_are_dropped(self):
        start = local_midnight(2025, 1, 1)
        records = air_day(start, pm25=20.0, kafka_time=start - timedelta(hours=7))
        records += air_day(start, pm25=10.0, city="Da Nang", kafka_time=start + timedelta(days=9))
        daily = self.views(records, "batch_daily")["batch_daily"]
        self.assertEqual([row["station_id"] for row in daily], ["da nang"])

    def test_temperature_anomaly_needs_two_full_months(self):
        records = weather_days(local_midnight(2024, 3, 1), 25, 20.0)
        records += weather_days(local_midnight(2025, 3, 1), 25, 24.0)
        records += weather_days(local_midnight(2025, 4, 1), 25, 28.0)
        records += weather_days(local_midnight(2026, 3, 1), 3, 40.0)
        views = self.views(records, "batch_monthly")
        monthly = {row["period"]: row for row in views["batch_monthly"]}

        self.assertAlmostEqual(monthly["2024-03"]["temp_anomaly"], -2.0)
        self.assertAlmostEqual(monthly["2025-03"]["temp_anomaly"], 2.0)
        self.assertIsNone(monthly["2025-04"]["temp_anomaly"])
        self.assertIsNone(monthly["2026-03"]["temp_anomaly"])

    def test_ranking_orders_provinces_and_skips_poor_coverage(self):
        records = []
        for day in range(1, 5):
            start = local_midnight(2025, 1, day)
            records += air_day(start, pm25=10.0 * day)
            records += air_day(start, pm25=40.0, city="Bac Ninh")
            records += air_day(start, pm25=40.0, city="Bac Giang")
        records += air_day(local_midnight(2025, 1, 1), pm25=99.0, city="Ca Mau")
        ranking = self.views(records, "batch_ranking")["batch_ranking"]
        rows = {row["station_id"]: row for row in ranking if row["period"] == "2025"}

        self.assertEqual(
            {name: row["rank"] for name, row in rows.items()},
            {"bac ninh": 1, "bac giang": 1, "hanoi": 3},
        )
        self.assertEqual((rows["hanoi"]["days"], rows["hanoi"]["days_over_who"]), (4, 3))
        self.assertAlmostEqual(rows["hanoi"]["pm25_avg"], 25.0)

    def test_patterns_compare_wind_at_the_same_hour_of_the_same_month(self):
        records = []
        for day in range(1, 3):
            for hour in range(24):
                time = local_midnight(2025, 1, day) + timedelta(hours=hour)
                night, windy = hour < 12, day == 2
                pm25 = (50.0 if night else 20.0) - (10.0 if windy else 0.0)
                records.append(envelope("air_quality", time, pm25=pm25))
                records.append(
                    envelope(
                        "weather",
                        time,
                        temperature_c=20.0,
                        wind_speed_mps=5.0 if windy else 0.5,
                        precipitation_mm=0.0,
                    )
                )
        patterns = self.views(records, "batch_patterns")["batch_patterns"]
        found = {
            (row["dimension"], row["bucket"]): (
                row["pm25_avg"], row["pm25_deviation"], row["hours"]
            )
            for row in patterns
            if row["region"] == "all"
        }

        self.assertEqual(found["wind", "<1 m/s"], (35.0, 5.0, 24))
        self.assertEqual(found["wind", ">=5 m/s"], (25.0, -5.0, 24))
        self.assertEqual(found["rain", "<0.1 mm/h"], (30.0, 0.0, 48))
        self.assertEqual(found["season", "Dec-Feb"], (30.0, None, 48))
        self.assertEqual(found["hour", "00:00"], (45.0, 15.0, 2))


if __name__ == "__main__":
    unittest.main()
