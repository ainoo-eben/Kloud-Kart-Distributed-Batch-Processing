"""Detection queries for the clock behind each timestamp.

The new platform's event_ts is an instant in UTC. The old platform's event_ts,
the orders' order_ts and the promotion calendar are wall-clock readings with
no zone. This tests which clock they follow, three independent ways:

  1. purchase event time against order_ts, by event platform and channel,
     leaving out the app orders shifted by one hour (F-05);
  2. the traffic surge at each promotion start: events in the 15 minutes after
     a moment against the 15 minutes before, at the calendar's start time and
     at offsets of up to two hours either side;
  3. hourly events of both platforms around the move on 14 July 2025.

New-platform times are compared as UTC wall-clock readings (session zone UTC).
Events are counted after removing duplicate copies (F-03).

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/time_zones.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402

OFFSETS_HOURS = [-2, -1, 0, 1, 2]
SURGE_MINUTES = 15


def read_events(spark: SparkSession, dataset: str) -> DataFrame:
    """Events of both platforms, one row per event (cached)."""
    columns = ["event_id", "event_type", "product_id", "order_id"]
    return (
        raw_sources.clickstream_legacy(spark, dataset)
        .select(*columns, F.col("event_ts").alias("ts"), F.lit("old").alias("platform"))
        .unionByName(
            raw_sources.clickstream_platform(spark, dataset).select(
                *columns, F.col("event_ts").cast("timestamp_ntz").alias("ts"), F.lit("new").alias("platform")
            )
        )
        .dropDuplicates(["event_id"])
        .cache()
    )


def print_purchase_gaps(spark: SparkSession, dataset: str, events: DataFrame) -> None:
    print("\n=== 1. purchase event time against order_ts, by platform and channel")
    lines = cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
    orders = lines.groupBy("order_id").agg(
        F.first("order_ts").alias("order_ts"), F.first("channel").alias("channel")
    )
    purchases = (
        events.filter("event_type = 'purchase'")
        .groupBy("platform", "order_id")
        .agg(F.min("ts").alias("purchase_ts"))
    )
    gaps = purchases.join(orders, "order_id").withColumn(
        "gap_s", F.expr("timestampdiff(SECOND, purchase_ts, order_ts)")
    )
    shifted = F.col("gap_s").between(3600, 3660) & (F.col("channel") == "app")
    (
        gaps.groupBy("platform", "channel", shifted.alias("app_one_hour_shift"))
        .agg(
            F.count(F.lit(1)).alias("orders"),
            F.min("gap_s").alias("min_gap_s"),
            F.max("gap_s").alias("max_gap_s"),
        )
        .orderBy(F.desc("platform"), "channel", "app_one_hour_shift")
        .show(truncate=False)
    )


def surge_by_offset(spark: SparkSession, dataset: str, events: DataFrame) -> DataFrame:
    """Events after / before each promotion start moved by each offset, per platform."""
    categories = raw_sources.products(spark, dataset).select("product_id", "category")
    per_minute = (
        events.filter("product_id IS NOT NULL")
        .join(F.broadcast(categories), "product_id")
        .groupBy("platform", "category", F.date_trunc("minute", "ts").alias("minute"))
        .count()
    )
    offsets = spark.createDataFrame([(offset_hours,) for offset_hours in OFFSETS_HOURS], "offset_h int")
    moments = (
        raw_sources.promotions(spark, dataset)
        .select("promo_code", F.col("category").alias("promo_category"), "starts_at_local")
        .crossJoin(offsets)
        .withColumn("moment", F.col("starts_at_local") + F.make_interval(hours=F.col("offset_h")))
    )
    window = F.expr(f"INTERVAL {SURGE_MINUTES} MINUTES")
    return (
        per_minute.join(
            F.broadcast(moments),
            ((F.col("category") == F.col("promo_category")) | (F.col("promo_category") == "ALL"))
            & (F.col("minute") >= F.col("moment") - window)
            & (F.col("minute") < F.col("moment") + window),
        )
        .groupBy("platform", "promo_code", "offset_h")
        .agg(
            F.sum(F.when(F.col("minute") >= F.col("moment"), F.col("count"))).alias("after"),
            F.sum(F.when(F.col("minute") < F.col("moment"), F.col("count"))).alias("before"),
        )
        .withColumn("surge", F.col("after") / F.col("before"))
    )


def print_promotion_start_surge(spark: SparkSession, dataset: str, events: DataFrame) -> None:
    print("=== 2. surge at promotion starts: events in the 15 minutes after / 15 minutes before")
    near = surge_by_offset(spark, dataset, events)
    best = near.groupBy("platform", "promo_code").agg(
        F.max_by("offset_h", "surge").alias("offset_with_biggest_surge")
    )
    (
        near.groupBy("platform", "offset_h")
        .agg(
            F.count(F.lit(1)).alias("promotions"),
            F.round(F.percentile_approx("surge", 0.5), 2).alias("median_surge"),
            F.round(F.min("surge"), 2).alias("min_surge"),
        )
        .join(
            best.groupBy("platform", F.col("offset_with_biggest_surge").alias("offset_h")).agg(
                F.count(F.lit(1)).alias("promotions_where_biggest")
            ),
            ["platform", "offset_h"],
            "left",
        )
        .na.fill(0, ["promotions_where_biggest"])
        .orderBy(F.desc("platform"), "offset_h")
        .show(truncate=False)
    )


def print_events_around_move(events: DataFrame) -> None:
    print("=== 3. events per hour around the platform move, by platform")
    (
        events.filter("ts >= '2025-07-13 12:00:00' AND ts < '2025-07-14 12:00:00'")
        .groupBy(F.date_trunc("hour", "ts").alias("hour"))
        .pivot("platform", ["old", "new"])
        .count()
        .na.fill(0)
        .orderBy("hour")
        .show(30, truncate=False)
    )
    (
        events.groupBy("platform")
        .agg(F.min("ts").alias("first_event"), F.max("ts").alias("last_event"))
        .orderBy(F.desc("platform"))
        .show(truncate=False)
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_time_zones")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    events = read_events(spark, dataset)
    print_purchase_gaps(spark, dataset, events)
    print_promotion_start_surge(spark, dataset, events)
    print_events_around_move(events)
    spark.stop()


if __name__ == "__main__":
    main()
