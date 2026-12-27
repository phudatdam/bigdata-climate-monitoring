import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from Ingestion.utils.locations import OPEN_METEO_LOCATIONS
from Ingestion.utils.partitioning import station_key
from processing.streaming.alerts_flow import build_alert_windows
from processing.streaming.streaming_flow import build_feature_frame, canonical_city


START = datetime(2026, 12, 27, 0, 0, tzinfo=timezone.utc)
KAFKA_SCHEMA = "topic string, value string, timestamp timestamp"


def message(minutes, aqi, source="aqicn", city="Hanoi", kafka_minutes=None):
    event_time = START + timedelta(minutes=minutes)
    kafka_time = START + timedelta(minutes=minutes if kafka_minutes is None else kafka_minutes)
    value = {"source": source, "city": city, "event_time": event_time.isoformat(), "aqi": aqi}
    return {
        "topic": "air_quality.raw.stream",
        "value": json.dumps(value),
        "timestamp": kafka_time.isoformat(),
    }


class AlertsFlowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("climate-alerts-flow-tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def run_batches(self, *batches):
        """Feed each list of messages as one micro-batch; return the rows emitted per batch."""
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        source_dir = Path(workspace.name) / "source"
        source_dir.mkdir()
        emitted = []
        query = (
            build_alert_windows(
                build_feature_frame(
                    self.spark.readStream.schema(KAFKA_SCHEMA).json(source_dir.as_posix())
                )
            )
            .writeStream.outputMode("update")
            .foreachBatch(lambda frame, _: emitted.append(frame.collect()))
            .option("checkpointLocation", (Path(workspace.name) / "checkpoint").as_posix())
            .start()
        )
        try:
            results = []
            for index, batch in enumerate(batches):
                seen = len(emitted)
                staged = Path(workspace.name) / f"{index}.json"
                staged.write_text("\n".join(map(json.dumps, batch)), encoding="utf-8")
                staged.rename(source_dir / staged.name)
                query.processAllAvailable()
                rows = [row for frame in emitted[seen:] for row in frame]
                results.append({row["_id"]: row for row in rows})
            return results
        finally:
            query.stop()

    def test_window_alert_is_resolved_when_the_mean_falls_back(self):
        first, second = self.run_batches([message(0, 180.0)], [message(60, 10.0)])
        window_id = "hanoi|aqicn|2026-12-27T00:00:00Z"
        self.assertEqual((first[window_id]["status"], first[window_id]["aqi_avg"]), ("active", 180.0))
        self.assertEqual((second[window_id]["status"], second[window_id]["aqi_avg"]), ("resolved", 95.0))
        self.assertEqual(second[window_id]["n"], 2)
        self.assertEqual(second[window_id]["window_end"] - second[window_id]["timestamp"], timedelta(hours=3))

    def test_resent_late_future_and_foreign_scale_records_do_not_distort_windows(self):
        first, second, third = self.run_batches(
            [
                message(0, 150.0),
                message(0, 150.0),
                message(0, 5.0, source="openweathermap"),
                # Stamped a day ahead of its arrival: must not advance the watermark.
                message(24 * 60, 400.0, kafka_minutes=0),
            ],
            [message(0, 150.0), message(30, 130.0), message(6 * 60, 120.0)],
            [message(5, 500.0, kafka_minutes=6 * 60)],
        )
        window_id = "hanoi|aqicn|2026-12-27T00:00:00Z"
        self.assertEqual(first[window_id]["n"], 1)
        self.assertEqual({row["source"] for row in first.values()}, {"aqicn"})
        self.assertEqual(max(first), window_id)
        self.assertEqual((second[window_id]["n"], second[window_id]["aqi_avg"]), (2, 140.0))
        # Watermark is now 04:00, so a record for 00:05 is too late to change a closed window.
        self.assertEqual(third, {})

    def test_kafka_key_matches_the_spark_station_id(self):
        for location in OPEN_METEO_LOCATIONS:
            city = canonical_city(location["city"], location["latitude"], location["longitude"])
            self.assertEqual(station_key(location), city.strip().lower())


if __name__ == "__main__":
    unittest.main()
