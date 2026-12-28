"""Run the production stream transformations against disposable benchmark topics.

Started and killed by ``run_streaming_benchmark``. Only the Kafka source differs from production: topics
are named ``<prefix>.weather.raw.stream`` / ``<prefix>.air_quality.raw.stream`` and mapped back, so the
live topics and ``climate_db`` are never touched. The parsing, windowing and MongoDB writes are the
functions used by ``streaming_flow`` and ``alerts_flow``.
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.streaming import streaming_flow
from processing.streaming.alerts_flow import build_alert_windows, write_alert_batch
from processing.streaming.streaming_flow import (
    SPARK_PACKAGES,
    build_feature_frame,
    write_observation_batch,
)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", required=True)
    parser.add_argument("--topic-prefix", required=True)
    parser.add_argument("--work-dir", required=True)
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=0)
    parser.add_argument("--alerts", action="store_true")
    parser.add_argument("--jvm-city-lookup", action="store_true")
    args = parser.parse_args()
    if os.getenv("MONGODB_DATABASE", "climate_db") == "climate_db":
        raise SystemExit("Refusing to write benchmark data into climate_db")

    work_dir = Path(args.work_dir)
    spark = (
        SparkSession.builder.master(args.master)
        .appName("ClimateStreamBenchmark")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.sql.shuffle.partitions", "3")
        # The harness reads every batch's offset range from the checkpoint afterwards.
        .config("spark.sql.streaming.minBatchesToRetain", "100000")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    if args.jvm_city_lookup:
        # Windows has no PySpark worker daemon, so the city UDF starts new Python processes in every
        # micro-batch. The synthetic cities are all in the alias table, so a map gives the same result.
        def city_lookup(city, _latitude, _longitude):
            # A new map per query: Spark's map expression is not safe to share between query threads.
            pairs = streaming_flow.CITY_ALIASES.items()
            return F.create_map(*[F.lit(text) for pair in pairs for text in pair])[F.lower(F.trim(F.col(city)))]

        streaming_flow.canonical_city_udf = city_lookup

    log_lock = threading.Lock()

    def timed(name: str, write):
        """Log wall-clock start and finish of every micro-batch write."""

        def log(event: str, batch_id: int) -> None:
            line = json.dumps({"query": name, "event": event, "batch_id": batch_id, "ms": time.time() * 1000})
            with log_lock, (work_dir / "batches.jsonl").open("a", encoding="utf-8") as handle:
                handle.write(line + "\n")

        def run(batch: DataFrame, batch_id: int) -> None:
            log("start", batch_id)
            write(batch, batch_id)
            log("finish", batch_id)

        return run

    def source() -> DataFrame:
        reader = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", ",".join(
                f"{args.topic_prefix}.{topic}" for topic in ("weather.raw.stream", "air_quality.raw.stream")
            ))
            .option("startingOffsets", "earliest")
        )
        if args.max_offsets_per_trigger:
            reader = reader.option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        return reader.load().withColumn("topic", F.expr(f"substring(topic, {len(args.topic_prefix) + 2})"))

    def start(name: str, frame: DataFrame, mode: str, write) -> None:
        (
            frame.writeStream.queryName(name)
            .foreachBatch(timed(name, write))
            .outputMode(mode)
            .option("checkpointLocation", (work_dir / "checkpoint" / name).as_posix())
            .start()
        )

    start("observations", build_feature_frame(source()), "append", write_observation_batch)
    if args.alerts:
        start("alerts", build_alert_windows(build_feature_frame(source())), "update", write_alert_batch)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
