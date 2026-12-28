"""Windowed AQI alerts: Kafka -> event-time sliding window -> MongoDB ``realtime_alerts``.

A window is written as ``active`` while its mean US AQI is above the threshold. If later records pull
the mean back down, the same document is switched to ``resolved`` instead of staying as a false alert.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.streaming.streaming_flow import (
    DEFAULT_KAFKA_BOOTSTRAP_SERVERS,
    DEFAULT_MONGODB_DATABASE,
    DEFAULT_MONGODB_URI,
    DEFAULT_TOPICS,
    SPARK_PACKAGES,
    build_feature_frame,
)


ROOT_DIR = Path(__file__).resolve().parents[2]
LOGGER = logging.getLogger("climate_alert_processor")

DEFAULT_ALERTS_COLLECTION = "realtime_alerts"
DEFAULT_CHECKPOINT_DIR = str(ROOT_DIR / "checkpoint" / "alerts_stream")
DEFAULT_AQI_THRESHOLD = 100.0
WINDOW_DURATION = "3 hours"
WINDOW_SLIDE = "1 hour"
WATERMARK_DELAY = "2 hours"
# OpenWeatherMap reports a 1-5 index in the same field, which is not comparable with US AQI.
NON_US_AQI_SOURCES = ("openweathermap",)


def build_alert_windows(observations: DataFrame, threshold: float = DEFAULT_AQI_THRESHOLD) -> DataFrame:
    """Average US AQI per station, source and sliding event-time window, with an alert status."""
    usable = observations.filter(
        F.col("_valid_record")
        & F.col("us_aqi").isNotNull()
        & ~F.col("source").isin(*NON_US_AQI_SOURCES)
        # One record stamped far in the future would push the watermark past all real data.
        & (
            F.col("kafka_timestamp").isNull()
            | (F.col("timestamp") <= F.col("kafka_timestamp") + F.expr("INTERVAL 1 HOUR"))
        )
    )
    return (
        usable.select("_id", "station_id", "source", "timestamp", "us_aqi")
        .withWatermark("timestamp", WATERMARK_DELAY)
        # A record re-sent by a collector must not be averaged or counted twice.
        .dropDuplicates(["_id", "timestamp"])
        .groupBy(F.window("timestamp", WINDOW_DURATION, WINDOW_SLIDE), "station_id", "source")
        .agg(F.avg("us_aqi").alias("aqi_avg"), F.count("*").alias("n"))
        .select(
            F.concat_ws(
                "|",
                "station_id",
                "source",
                F.date_format("window.start", "yyyy-MM-dd'T'HH:mm:ss'Z'"),
            ).alias("_id"),
            "station_id",
            "source",
            # Same name as in the other collections, so the (station_id, timestamp) index applies.
            F.col("window.start").alias("timestamp"),
            F.col("window.end").alias("window_end"),
            "aqi_avg",
            "n",
            F.lit(float(threshold)).alias("threshold"),
            F.when(F.col("aqi_avg") > threshold, "active").otherwise("resolved").alias("status"),
        )
    )


def write_alert_batch(batch: DataFrame, batch_id: int) -> None:
    batch = batch.withColumn("updated_at", F.current_timestamp()).persist()
    try:
        counts = {row["status"]: row["count"] for row in batch.groupBy("status").count().collect()}
        # An active window is inserted or replaced. A resolved one only updates an alert that already
        # exists, so windows that were never above the threshold are not stored.
        for status, operation, upsert in (("active", "replace", "true"), ("resolved", "update", "false")):
            if not counts.get(status):
                continue
            (
                batch.filter(F.col("status") == status)
                .write.format("mongodb")
                .mode("append")
                .option("connection.uri", os.getenv("MONGODB_URI", DEFAULT_MONGODB_URI))
                .option("database", os.getenv("MONGODB_DATABASE", DEFAULT_MONGODB_DATABASE))
                .option("collection", os.getenv("MONGODB_ALERTS_COLLECTION", DEFAULT_ALERTS_COLLECTION))
                .option("operationType", operation)
                .option("idFieldList", "_id")
                .option("upsertDocument", upsert)
                .save()
            )
        LOGGER.info(
            "Alert micro-batch %s: %s windows above threshold, %s windows at or below it",
            batch_id,
            counts.get("active", 0),
            counts.get("resolved", 0),
        )
    finally:
        batch.unpersist()


def main() -> None:
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_KAFKA_BOOTSTRAP_SERVERS)
    topics = os.getenv("KAFKA_TOPICS", DEFAULT_TOPICS)
    checkpoint_dir = os.getenv("SPARK_ALERTS_CHECKPOINT_DIR", DEFAULT_CHECKPOINT_DIR)
    threshold = float(os.getenv("ALERT_AQI_THRESHOLD", DEFAULT_AQI_THRESHOLD))
    spark = (
        SparkSession.builder.appName("ClimateAlertStream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", SPARK_PACKAGES)
        # Every shuffle partition is a state store to commit per batch; the default of 200 is far too
        # many here. The value is fixed in the checkpoint when the query first starts.
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "3"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    LOGGER.info(
        "Starting AQI alerts: brokers=%s topics=%s threshold=%s checkpoint=%s",
        bootstrap_servers,
        topics,
        threshold,
        checkpoint_dir,
    )
    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topics)
        # Earliest: the first run rebuilds its windows from everything Kafka still retains.
        .option("startingOffsets", os.getenv("KAFKA_STARTING_OFFSETS", "earliest"))
        .option("failOnDataLoss", "false")
        .load()
    )
    query = (
        build_alert_windows(build_feature_frame(kafka_stream), threshold)
        .writeStream.foreachBatch(write_alert_batch)
        .outputMode("update")
        .option("checkpointLocation", checkpoint_dir)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
