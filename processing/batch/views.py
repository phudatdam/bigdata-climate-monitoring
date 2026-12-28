"""Recompute the batch views (Lambda batch layer) from the full history with Spark.

Every view is grouped by ``source``: model output, station readings and different AQI
scales are never averaged together.

Views written to MongoDB, each one replaced as a whole on every run:
  batch_daily     one document per province, source and Vietnamese calendar day
  batch_monthly   monthly means, days above the WHO guideline, temperature anomaly
  batch_ranking   provinces ranked by PM2.5, per year and over all years
  batch_patterns  PM2.5 by hour of day, season, wind and rain
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType
from pyspark.sql.window import Window

from processing.streaming.streaming_flow import (
    DEFAULT_MONGODB_DATABASE,
    DEFAULT_MONGODB_URI,
    MONGO_CONNECTOR_PACKAGE,
    build_feature_frame,
)


LOGGER = logging.getLogger("climate_batch_views")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

DEFAULT_INPUT = "/workspace/exports/*.jsonl"
LOCAL_TIMEZONE = "Asia/Ho_Chi_Minh"

WHO_PM25_24H = 15.0  # WHO 2021 24-hour guideline, µg/m³
MIN_DAY_HOURS = 18  # 75% of a day; below this a daily mean is not comparable
MIN_MONTH_DAYS = 20  # a month needs this many valid days to enter the temperature baseline
MIN_RANKING_COVERAGE = 0.75  # share of the best-covered province's days needed to be ranked
MAX_FUTURE_SECONDS = 3600  # same tolerance as the alerts flow

# AQICN publishes a PM2.5 *index*, not a concentration; OpenWeatherMap uses a 1-5 AQI scale.
SOURCES_WITHOUT_PM25_CONCENTRATION = ["aqicn"]
SOURCES_WITHOUT_US_AQI = ["openweathermap"]

# "value" stays a JSON string so that build_feature_frame parses it only once.
EXPORT_ENVELOPE_SCHEMA = StructType(
    [
        StructField("kafka_topic", StringType()),
        StructField("kafka_timestamp_ms", LongType()),
        StructField("value", StringType()),
    ]
)


def read_exports(spark: SparkSession, paths: list[str]) -> DataFrame:
    """Kafka JSONL exports -> valid observations, one row per ``_id``."""
    rows = spark.read.schema(EXPORT_ENVELOPE_SCHEMA).json(paths)
    return build_feature_frame(rows).filter("_valid_record").dropDuplicates(["_id"])


def build_hourly(observations: DataFrame) -> DataFrame:
    """One row per province, source and local hour, with weather and air quality side by side.

    Averaging inside the hour first keeps a day with extra intra-hour stream readings from
    being weighted differently than a day of plain hourly history.
    """
    local_time = F.from_utc_timestamp("timestamp", LOCAL_TIMEZONE)
    source = F.lower("source")
    not_from_future = F.coalesce(
        F.col("event_to_kafka_seconds") >= -MAX_FUTURE_SECONDS, F.lit(True)
    )
    return (
        observations.filter(not_from_future)
        .withColumn(
            "pm2_5", F.when(~source.isin(SOURCES_WITHOUT_PM25_CONCENTRATION), F.col("pm2_5"))
        )
        .withColumn("us_aqi", F.when(~source.isin(SOURCES_WITHOUT_US_AQI), F.col("us_aqi")))
        .groupBy(
            "station_id",
            "source",
            F.to_date(local_time).alias("date"),
            F.hour(local_time).alias("hour"),
        )
        .agg(
            F.max("city").alias("city"),
            F.max("region").alias("region"),
            F.avg("temp_c").alias("temp_c"),
            F.avg("humidity").alias("humidity"),
            F.avg("wind_speed").alias("wind_speed"),
            F.avg("precipitation").alias("precipitation"),
            F.avg("pm2_5").alias("pm2_5"),
            F.avg("us_aqi").alias("us_aqi"),
            F.count("*").alias("records"),
        )
    )


def build_daily(hourly: DataFrame) -> DataFrame:
    return (
        hourly.groupBy("station_id", "source", "date")
        .agg(
            F.max("city").alias("city"),
            F.max("region").alias("region"),
            F.avg("temp_c").alias("temp_avg"),
            F.min("temp_c").alias("temp_min"),
            F.max("temp_c").alias("temp_max"),
            F.avg("humidity").alias("humidity_avg"),
            F.avg("wind_speed").alias("wind_speed_avg"),
            F.sum("precipitation").alias("precipitation_sum"),
            F.avg("pm2_5").alias("pm25_avg"),
            F.max("pm2_5").alias("pm25_max"),
            F.avg("us_aqi").alias("us_aqi_avg"),
            F.count("temp_c").alias("temp_hours"),
            F.count("pm2_5").alias("pm25_hours"),
            F.sum("records").alias("records"),
        )
        # Null when the day has too few hours for a fair 24-hour mean. Rounding keeps a mean of
        # exactly 15 from counting as above because of floating-point summation.
        .withColumn(
            "pm25_over_who",
            F.when(
                F.col("pm25_hours") >= MIN_DAY_HOURS,
                F.round("pm25_avg", 6) > WHO_PM25_24H,
            ),
        )
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
    )


def valid_daily_value(value: str, hours: str) -> F.Column:
    return F.when(F.col(hours) >= MIN_DAY_HOURS, F.col(value))


def build_monthly(daily: DataFrame) -> DataFrame:
    """Monthly means of complete days, and the anomaly against the same month of all years."""
    same_calendar_month = Window.partitionBy("station_id", "source", "month")
    baseline_temp = F.when(F.col("temp_days") >= MIN_MONTH_DAYS, F.col("temp_avg"))
    return (
        daily.groupBy("station_id", "source", "year", "month")
        .agg(
            F.max("city").alias("city"),
            F.max("region").alias("region"),
            F.avg(valid_daily_value("temp_avg", "temp_hours")).alias("temp_avg"),
            F.max("temp_max").alias("temp_max"),
            F.sum("precipitation_sum").alias("precipitation_sum"),
            F.avg(valid_daily_value("pm25_avg", "pm25_hours")).alias("pm25_avg"),
            F.count(valid_daily_value("temp_avg", "temp_hours")).alias("temp_days"),
            F.count("pm25_over_who").alias("pm25_days"),
            F.count_if("pm25_over_who").alias("pm25_days_over_who"),
        )
        .withColumn("temp_baseline", F.avg(baseline_temp).over(same_calendar_month))
        .withColumn("temp_baseline_years", F.count(baseline_temp).over(same_calendar_month))
        # With a single year the anomaly would be zero by construction, so leave it null.
        .withColumn(
            "temp_anomaly",
            F.when(F.col("temp_baseline_years") >= 2, baseline_temp - F.col("temp_baseline")),
        )
    )


def build_ranking(daily: DataFrame) -> DataFrame:
    """Rank provinces by mean PM2.5 within each source, for every year and for all years.

    Neighbouring provinces can fall into one grid cell of the air quality model and then carry
    identical values. They share a rank instead of being ordered arbitrarily.
    """
    period = Window.partitionBy("source", "period")
    return (
        daily.filter(F.col("pm25_over_who").isNotNull())
        .withColumn(
            "period", F.explode(F.array(F.col("year").cast("string"), F.lit("all")))
        )
        .groupBy("source", "period", "station_id")
        .agg(
            F.max("city").alias("city"),
            F.max("region").alias("region"),
            F.avg("pm25_avg").alias("pm25_avg"),
            F.max("pm25_avg").alias("pm25_worst_day"),
            F.count("*").alias("days"),
            F.count_if("pm25_over_who").alias("days_over_who"),
        )
        .withColumn("days_over_who_pct", 100.0 * F.col("days_over_who") / F.col("days"))
        # A province with only winter data must not be compared with a full year elsewhere.
        .withColumn("_max_days", F.max("days").over(period))
        .filter(F.col("days") >= MIN_RANKING_COVERAGE * F.col("_max_days"))
        .drop("_max_days")
        .withColumn(
            "rank", F.rank().over(period.orderBy(F.desc(F.round("pm25_avg", 4))))
        )
    )


def _bucket(dimension: str, order: F.Column, label: F.Column, deviation: F.Column) -> F.Column:
    return F.named_struct(
        F.lit("dimension"), F.lit(dimension),
        F.lit("order"), order.cast("int"),
        F.lit("bucket"), label.cast("string"),
        F.lit("deviation"), deviation.cast("double"),
    )


def _range_bucket(
    dimension: str, value: str, bounds: list[float], unit: str, deviation: F.Column
) -> F.Column:
    """Bucket ``value`` into <b0, b0-b1, ..., >=bn; null values get a null order."""
    column = F.col(value)
    order = F.when(column < bounds[0], 0)
    label = F.when(column < bounds[0], f"<{bounds[0]:g} {unit}")
    for index in range(1, len(bounds)):
        low, high = bounds[index - 1], bounds[index]
        order = order.when(column < high, index)
        label = label.when(column < high, f"{low:g}-{high:g} {unit}")
    order = order.when(column >= bounds[-1], len(bounds))
    label = label.when(column >= bounds[-1], f">={bounds[-1]:g} {unit}")
    return _bucket(dimension, order, label, deviation)


def build_patterns(hourly: DataFrame) -> DataFrame:
    """PM2.5 by hour, season, wind and rain, for each region and for the whole country.

    Wind and rain follow the season and the time of day, so the plain mean of a bucket mixes
    those effects. ``pm25_deviation`` removes them: it is the mean difference from what the same
    province has in the same month (hour buckets), or in the same month and at the same hour
    (wind and rain buckets). It is still an association, not proof of a cause.
    """
    month_start = F.trunc("date", "month")
    same_month = Window.partitionBy("station_id", "source", month_start)
    same_month_and_hour = Window.partitionBy("station_id", "source", month_start, "hour")
    from_month = F.col("pm2_5") - F.col("_month_avg")
    from_month_and_hour = F.col("pm2_5") - F.col("_month_hour_avg")
    season_order = F.floor((F.month("date") % 12) / 3)
    season_label = F.element_at(
        F.array(*[F.lit(name) for name in ("Dec-Feb", "Mar-May", "Jun-Aug", "Sep-Nov")]),
        (season_order + 1).cast("int"),
    )
    hour_label = F.format_string("%02d:00", F.col("hour"))
    buckets = F.array(
        _bucket("hour", F.col("hour"), hour_label, from_month),
        _bucket("season", season_order, season_label, F.lit(None)),
        _range_bucket("wind", "wind_speed", [1.0, 2.0, 3.0, 5.0], "m/s", from_month_and_hour),
        _range_bucket("rain", "precipitation", [0.1, 0.5, 2.5], "mm/h", from_month_and_hour),
    )
    return (
        hourly.filter(F.col("pm2_5").isNotNull())
        .withColumn("_month_avg", F.avg("pm2_5").over(same_month))
        .withColumn("_month_hour_avg", F.avg("pm2_5").over(same_month_and_hour))
        .select(
            "source",
            "pm2_5",
            F.explode(F.array(F.col("region"), F.lit("all"))).alias("region"),
            buckets.alias("_buckets"),
        )
        .withColumn("_bucket", F.explode("_buckets"))
        .select("source", "region", "pm2_5", "_bucket.*")
        .filter(F.col("order").isNotNull())
        .groupBy("source", "region", "dimension", "order", "bucket")
        .agg(
            F.avg("pm2_5").alias("pm25_avg"),
            F.avg("deviation").alias("pm25_deviation"),
            F.count("*").alias("hours"),
        )
    )


def with_id(view: DataFrame, *parts: str) -> DataFrame:
    return view.withColumn("_id", F.concat_ws("|", *[F.col(part) for part in parts]))


def build_views(hourly: DataFrame, daily: DataFrame) -> dict[str, DataFrame]:
    """Collection name -> view, each with a deterministic ``_id``."""
    monthly = build_monthly(daily).withColumn(
        "period", F.format_string("%04d-%02d", F.col("year"), F.col("month"))
    )
    return {
        "batch_daily": with_id(
            daily.withColumn("date", F.col("date").cast("string")),
            "station_id", "source", "date",
        ),
        "batch_monthly": with_id(monthly, "station_id", "source", "period"),
        "batch_ranking": with_id(build_ranking(daily), "source", "period", "station_id"),
        "batch_patterns": with_id(
            build_patterns(hourly), "source", "region", "dimension", "order"
        ),
    }


def write_view(view: DataFrame, collection: str) -> None:
    """Replace the collection: a batch view is always a full recomputation."""
    (
        view.write.format("mongodb")
        .mode("overwrite")
        .option("connection.uri", os.getenv("MONGODB_URI", DEFAULT_MONGODB_URI))
        .option("database", os.getenv("MONGODB_DATABASE", DEFAULT_MONGODB_DATABASE))
        .option("collection", collection)
        .save()
    )


def show_summary(views: dict[str, DataFrame]) -> None:
    print("\nTop 10 provinces by PM2.5 (all years)")
    (
        views["batch_ranking"]
        .filter("period = 'all' AND rank <= 10")
        .orderBy("source", "rank")
        .select(
            "source", "rank", "city",
            F.round("pm25_avg", 1).alias("pm25_avg"),
            "days", "days_over_who",
            F.round("days_over_who_pct", 1).alias("over_who_%"),
        )
        .show(40, truncate=False)
    )
    print("PM2.5 by hour, season, wind and rain (whole country)")
    (
        views["batch_patterns"]
        .filter("region = 'all'")
        .orderBy("source", "dimension", "order")
        .select(
            "source", "dimension", "bucket",
            F.round("pm25_avg", 1).alias("pm25_avg"),
            F.round("pm25_deviation", 1).alias("deviation"),
            "hours",
        )
        .show(100, truncate=False)
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Recompute the MongoDB batch views.")
    source = parser.add_mutually_exclusive_group()
    source.add_argument(
        "--input",
        nargs="+",
        default=[DEFAULT_INPUT],
        help=f"Kafka JSONL exports (paths or globs). Default: {DEFAULT_INPUT}",
    )
    source.add_argument(
        "--curated",
        help="Read curated Parquet instead, e.g. hdfs://namenode:8020/climate/curated",
    )
    parser.add_argument("--dry-run", action="store_true", help="Compute without writing MongoDB.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("ClimateBatchViews")
        .master(os.getenv("SPARK_MASTER", "local[4]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "8"))
        .config("spark.jars.packages", MONGO_CONNECTOR_PACKAGE)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    started = time.perf_counter()
    try:
        observations = (
            spark.read.parquet(args.curated) if args.curated else read_exports(spark, args.input)
        )
        hourly = build_hourly(observations).persist()
        records = hourly.agg(F.sum("records")).first()[0]
        if not records:
            raise SystemExit("No valid observations in the input; the batch views were not changed")

        daily = build_daily(hourly).persist()
        views = {name: view.persist() for name, view in build_views(hourly, daily).items()}
        counts = {name: view.count() for name, view in views.items()}
        computed = time.perf_counter()
        show_summary(views)
        if not args.dry_run:
            for name, view in views.items():
                write_view(view, name)
        LOGGER.info(
            "batch_views_metrics %s",
            json.dumps(
                {
                    "input": args.curated or args.input,
                    "observations": records,
                    "documents": counts,
                    "compute_seconds": round(computed - started, 1),
                    "total_seconds": round(time.perf_counter() - started, 1),
                    "dry_run": args.dry_run,
                },
                sort_keys=True,
            ),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
