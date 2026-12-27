"""Doc du lieu tho tren HDFS -> lam sach, khu trung, tinh dac trung -> Parquet curated."""
from __future__ import annotations

import argparse
import os
import time

from pyspark.sql import DataFrame, Observation, SparkSession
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


def delete_path(spark: SparkSession, path: str) -> None:
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    jvm_path.getFileSystem(spark._jsc.hadoopConfiguration()).delete(jvm_path, True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", default=f"{HDFS}/raw")
    parser.add_argument("--exports", default=f"{HDFS}/raw_exports/*.jsonl")
    parser.add_argument("--output", default=f"{HDFS}/curated")
    parser.add_argument("--resume", action="store_true", help="chay tiep tu cho bi dut")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("ClimateRawToCurated")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.files.maxPartitionBytes", "64m")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.dfs.replication", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    started = time.perf_counter()

    def log(message: str) -> None:
        print(f"[{time.perf_counter() - started:7.1f}s] {message}", flush=True)

    staging = f"{args.output}_staging"
    if not args.resume:
        delete_path(spark, args.output)
        delete_path(spark, staging)

    # Buoc 1: chi parse va loc (khong shuffle), chia theo nam de buoc 2 xu ly tung phan nho.
    if path_exists(spark, f"{staging}/_SUCCESS"):
        log("Buoc 1: da co san, bo qua")
    else:
        raw_count = Observation("raw")
        raw = read_raw(spark, args.raw, args.exports).observe(raw_count, F.count(F.lit(1)).alias("rows"))
        (
            build_feature_frame(raw)
            .filter("_valid_record")
            .drop("_valid_record")
            .withColumn("year", F.year("timestamp"))
            .write.option("partitionOverwriteMode", "static")  # de co _SUCCESS cho --resume
            .mode("overwrite")
            .partitionBy("year")
            .parquet(staging)
        )
        log(f"Buoc 1 xong: doc {raw_count.get['rows']} dong tho")

    # Buoc 2: moi nam mot job: khu trung, tinh dac trung cua so, ghi curated.
    parsed = spark.read.parquet(staging)
    years = sorted(row.year for row in parsed.select("year").distinct().collect())
    for year in years:
        if path_exists(spark, f"{args.output}/year={year}"):
            log(f"Nam {year}: da co, bo qua")
            continue
        # Lay them 2 ngay cuoi nam truoc vi cua so dac trung nhin lui toi da 12 gio.
        context = (F.col("year") == year - 1) & (F.col("timestamp") >= F.lit(f"{year - 1}-12-30").cast("timestamp"))
        chunk = parsed.filter((F.col("year") == year) | context).drop("year").dropDuplicates(["_id"])
        (
            add_historical_window_features(chunk)
            .filter(F.year("timestamp") == year)
            .withColumn("year", F.year("timestamp"))
            .withColumn("month", F.month("timestamp"))
            .repartition(12, "month")
            .write.mode("overwrite")
            .partitionBy("year", "month")
            .parquet(args.output)
        )
        log(f"Nam {year}: xong")

    curated = spark.read.parquet(args.output)
    log(f"Curated (da khu trung): {curated.count()} dong")
    curated.groupBy("source").agg(
        F.count("*").alias("records"),
        F.countDistinct("station_id").alias("stations"),
        F.min("timestamp").alias("from"),
        F.max("timestamp").alias("to"),
    ).show(truncate=False)


if __name__ == "__main__":
    main()
