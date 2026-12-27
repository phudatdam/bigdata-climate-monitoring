"""Doc du lieu tho tren HDFS -> lam sach, khu trung, tinh dac trung -> Parquet curated."""
from __future__ import annotations

import argparse
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.batch.historical_flow import EXPORT_SCHEMA, add_historical_window_features
from processing.streaming.streaming_flow import build_feature_frame

HDFS = "hdfs://namenode:8020/climate"
COLUMNS = ["kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp_ms", "value"]


def path_exists(spark: SparkSession, path: str) -> bool:
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = jvm_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return bool(fs.globStatus(jvm_path))


def read_raw(spark: SparkSession, raw: str, exports: str) -> DataFrame:
    frames = []
    if path_exists(spark, raw):
        frames.append(spark.read.parquet(raw).select(*COLUMNS))
    if path_exists(spark, exports):
        frames.append(
            spark.read.schema(EXPORT_SCHEMA).json(exports)
            .withColumn("value", F.to_json("value"))
            .select(*COLUMNS)
        )
    if not frames:
        raise SystemExit(f"Khong co du lieu o {raw} hoac {exports}")
    result = frames[0]
    for frame in frames[1:]:
        result = result.unionByName(frame)
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", default=f"{HDFS}/raw")
    parser.add_argument("--exports", default=f"{HDFS}/raw_exports/*.jsonl")
    parser.add_argument("--output", default=f"{HDFS}/curated")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("ClimateRawToCurated")
        .master(os.getenv("SPARK_MASTER", "local[4]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.hadoop.dfs.replication", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    started = time.perf_counter()

    # Buoc 1: parse, loc, khu trung MOT lan roi ghi tam xuong HDFS.
    # Nho vay buoc 2 khong phai doc lai JSON va goi UDF Python nhieu lan.
    staging = f"{args.output}_staging"
    raw = read_raw(spark, args.raw, args.exports)
    (
        build_feature_frame(raw)
        .filter("_valid_record")
        .drop("_valid_record")
        .dropDuplicates(["_id"])
        .write.mode("overwrite")
        .parquet(staging)
    )
    print(f"Buoc 1/2 xong (khu trung): {time.perf_counter() - started:.1f} giay", flush=True)

    # Buoc 2: tinh dac trung cua so va ghi curated
    (
        add_historical_window_features(spark.read.parquet(staging))
        .withColumn("year", F.year("timestamp"))
        .withColumn("month", F.month("timestamp"))
        .repartition("year", "month")
        .write.mode("overwrite")
        .partitionBy("year", "month")
        .parquet(args.output)
    )
    elapsed = time.perf_counter() - started
    curated = spark.read.parquet(args.output)
    raw_count = raw.count()
    print(f"Raw: {raw_count} dong | Curated (da khu trung): {curated.count()} dong "
          f"| {elapsed:.1f} giay")
    curated.groupBy("source").agg(
        F.count("*").alias("records"),
        F.countDistinct("station_id").alias("stations"),
        F.min("timestamp").alias("from"),
        F.max("timestamp").alias("to"),
    ).show(truncate=False)


if __name__ == "__main__":
    main()
