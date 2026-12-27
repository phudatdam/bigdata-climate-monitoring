"""Spark job: data-quality metrics over the raw and curated layers, stored in MongoDB for the web."""
from __future__ import annotations

import argparse
import os
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.streaming.streaming_flow import MONGO_CONNECTOR_PACKAGE

HDFS = "hdfs://namenode:8020/climate"
# dataset -> the column that must be present for a row to count
DATASETS = {"weather": "temp_c", "air_quality": "pm2_5"}


def coverage_cells(curated: DataFrame) -> DataFrame:
    """Percent of expected hours present per station, dataset and UTC month (Open-Meteo only)."""
    hourly = curated.filter(F.col("source") == "open-meteo")
    frames = [
        hourly.filter(F.col(column).isNotNull())
        .select("station_id", F.lit(name).alias("dataset"), F.date_trunc("hour", "timestamp").alias("hour"))
        for name, column in DATASETS.items()
    ]
    bounds = hourly.agg(F.max("timestamp").alias("last")).first()
    month = F.date_trunc("month", "hour")
    month_end = F.to_timestamp(F.date_add(F.last_day("month_start"), 1))
    # The newest month is judged only up to the newest reading.
    seconds = F.least(month_end.cast("long"), F.lit(int(bounds["last"].timestamp()) + 3600)) - F.col("month_start").cast("long")
    return (
        frames[0].unionByName(frames[1]).distinct()
        .groupBy("station_id", "dataset", month.alias("month_start")).count()
        .select(
            "station_id", "dataset", F.date_format("month_start", "yyyy-MM").alias("month"),
            F.round(F.least(F.lit(100.0), F.col("count") * 3600 * 100 / seconds), 1).alias("pct"),
        )
    )


def quality_counts(curated: DataFrame) -> dict:
    air = F.col("pm2_5").isNotNull()
    row = curated.agg(
        F.count("*").alias("curated_rows"),
        F.countDistinct("station_id").alias("stations"),
        F.min("timestamp").alias("first"),
        F.max("timestamp").alias("last"),
        F.sum(F.when(air & (F.col("pm2_5") > 500), 1).otherwise(0)).alias("pm25_over_500"),
        F.sum(F.when((F.col("temp_c") < -10) | (F.col("temp_c") > 50), 1).otherwise(0)).alias("temp_out_of_range"),
    ).first()
    return row.asDict()


def save(frame: DataFrame, collection: str) -> None:
    (
        frame.write.format("mongodb").mode("overwrite")
        .option("connection.uri", os.getenv("MONGODB_URI", "mongodb://mongodb:27017"))
        .option("database", os.getenv("MONGODB_DATABASE", "climate_db"))
        .option("collection", collection)
        .save()
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", default=f"{HDFS}/raw")
    parser.add_argument("--exports", default=f"{HDFS}/raw_exports/*.jsonl")
    parser.add_argument("--curated", default=f"{HDFS}/curated")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName("ClimateQualityReport")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", MONGO_CONNECTOR_PACKAGE)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    curated = spark.read.parquet(args.curated)
    summary = quality_counts(curated)
    # One export line or one raw Parquet row is one Kafka message.
    summary["raw_rows"] = spark.read.text(args.exports).count() + spark.read.parquet(args.raw).count()
    summary["generated_at"] = datetime.now(timezone.utc).replace(tzinfo=None)
    save(spark.createDataFrame([summary]), "batch_quality_summary")
    save(coverage_cells(curated), "batch_quality_cells")
    print(summary)


if __name__ == "__main__":
    main()
