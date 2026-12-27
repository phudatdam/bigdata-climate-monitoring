"""Ghi nguyen message tho tu Kafka xuong HDFS (master dataset, chi ghi them)."""
from __future__ import annotations

import logging
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.streaming.streaming_flow import SPARK_PACKAGES

LOGGER = logging.getLogger("raw_to_hdfs")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

HDFS = "hdfs://namenode:8020/climate"


def to_raw_rows(kafka_stream: DataFrame) -> DataFrame:
    """Giu nguyen value; ten cot trung voi file export de dung lai code batch."""
    return kafka_stream.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").cast("long").alias("kafka_partition"),
        F.col("offset").cast("long").alias("kafka_offset"),
        F.unix_millis("timestamp").alias("kafka_timestamp_ms"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("value"),
        F.year("timestamp").alias("ingest_year"),
        F.month("timestamp").alias("ingest_month"),
    )


def main() -> None:
    spark = (
        SparkSession.builder.appName("ClimateRawToHdfs")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.hadoop.dfs.replication", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
        .option("subscribe", os.environ["KAFKA_TOPICS"])
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 200000)
        .option("failOnDataLoss", "false")
        .load()
    )
    rows = to_raw_rows(stream).coalesce(1)
    writer = (
        rows.writeStream.format("parquet")
        .option("path", f"{HDFS}/raw")
        .option("checkpointLocation", f"{HDFS}/checkpoints/raw_to_hdfs")
        .partitionBy("kafka_topic", "ingest_year", "ingest_month")
    )
    trigger = os.getenv("RAW_TRIGGER", "1 minute")
    writer = writer.trigger(availableNow=True) if trigger == "once" else writer.trigger(processingTime=trigger)
    query = writer.start()
    LOGGER.info("Starting Kafka-to-HDFS, trigger=%s", trigger)
    seen = -1
    while not query.awaitTermination(10):
        progress = query.lastProgress
        if progress and progress["batchId"] != seen and progress["numInputRows"]:
            seen = progress["batchId"]
            LOGGER.info("batch %s: %s message -> HDFS", seen, progress["numInputRows"])
    progress = query.lastProgress
    LOGGER.info("Done. Last batch rows: %s", progress["numInputRows"] if progress else 0)


if __name__ == "__main__":
    main()
