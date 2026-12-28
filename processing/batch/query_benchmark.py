"""Time one question (mean PM2.5 per station in one year) on JSON, Parquet and pruned Parquet."""
from __future__ import annotations

import argparse
import os
import statistics
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from processing.batch.historical_flow import EXPORT_SCHEMA

HDFS = "hdfs://namenode:8020/climate"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--exports", default=f"{HDFS}/raw_exports/*.jsonl")
    parser.add_argument("--curated", default=f"{HDFS}/curated")
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName("ClimateQueryBenchmark")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    start, end = f"{args.year}-01-01", f"{args.year + 1}-01-01"

    def in_year(column):
        return (column >= F.lit(start).cast("timestamp")) & (column < F.lit(end).cast("timestamp"))

    def json_query():
        rows = spark.read.schema(EXPORT_SCHEMA).json(args.exports)
        return (rows.filter(in_year(F.col("value.event_time").cast("timestamp")))
                .groupBy("value.city").agg(F.avg("value.pm25")))

    def parquet_query(prune: bool):
        rows = spark.read.parquet(args.curated)
        if prune:  # filter on the partition column: other years are never opened
            rows = rows.filter(F.col("year") == args.year)
        return rows.filter(in_year(F.col("timestamp"))).groupBy("station_id").agg(F.avg("pm2_5"))

    cases = [
        ("JSON tho, doc toan bo", json_query),
        ("Parquet, khong loc phan vung", lambda: parquet_query(False)),
        ("Parquet, loc phan vung year", lambda: parquet_query(True)),
    ]
    results = []
    for name, query in cases:
        times = []
        for _ in range(args.repeats):
            started = time.perf_counter()
            groups = len(query().collect())
            times.append(time.perf_counter() - started)
        results.append((name, statistics.median(times), groups))
        print(f"{name}: " + ", ".join(f"{t:.1f}s" for t in times), flush=True)
    print("\nTrung vi:")
    for name, median, groups in results:
        print(f"  {name:32s} {median:8.1f} s  ({groups} tram)")


if __name__ == "__main__":
    main()
