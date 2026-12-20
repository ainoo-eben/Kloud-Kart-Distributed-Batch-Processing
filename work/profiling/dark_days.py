"""Detection queries for periods with no shopper events or no orders.

The time zone check found no events from either platform between 00:35 on
12 July and 23:16 on 13 July 2025. This checks whether orders stopped too, and
whether any other period is dark:

  1. events and orders per hour, 11 to 15 July 2025, orders by channel;
  2. events and orders per day, July 2025;
  3. every gap of more than one hour between consecutive events, and between
     consecutive orders, across the whole history.

Order times are true times: app orders shifted by one hour (F-05) are moved
back by taking the purchase event time where it exists. Events and order
lines are counted after removing duplicate copies (F-02, F-03).

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/dark_days.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402


def gaps(times, label: str):
    """Gaps of more than one hour between consecutive distinct timestamps."""
    in_order = Window.orderBy("ts")
    return (
        times.select("ts")
        .distinct()
        .withColumn("previous", F.lag("ts").over(in_order))
        .withColumn("gap_hours", F.round(F.expr("timestampdiff(SECOND, previous, ts)") / 3600, 1))
        .filter("gap_hours > 1")
        .select(
            F.lit(label).alias("source"),
            F.col("previous").alias("last_before_gap"),
            F.col("ts").alias("first_after_gap"),
            "gap_hours",
        )
    )


def load_events(spark: SparkSession, dataset: str) -> DataFrame:
    columns = ["event_id", "event_type", "order_id"]
    return (
        raw_sources.clickstream_legacy(spark, dataset)
        .select(*columns, F.col("event_ts").alias("ts"))
        .unionByName(
            raw_sources.clickstream_platform(spark, dataset).select(
                *columns, F.col("event_ts").cast("timestamp_ntz").alias("ts")
            )
        )
        .dropDuplicates(["event_id"])
        .cache()
    )


def load_orders(spark: SparkSession, dataset: str, events: DataFrame) -> DataFrame:
    purchase_ts = (
        events.filter("event_type = 'purchase'").groupBy("order_id").agg(F.min("ts").alias("purchase_ts"))
    )
    lines = cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
    return (
        lines.groupBy("order_id")
        .agg(F.first("order_ts").alias("order_ts"), F.first("channel").alias("channel"))
        .join(purchase_ts, "order_id", "left")
        .withColumn("ts", F.coalesce("purchase_ts", "order_ts"))
        .cache()
    )


def print_hourly_counts(spark: SparkSession, events: DataFrame, orders: DataFrame) -> None:
    print("\n=== 1. events and orders per hour, 11 to 15 July 2025")
    hour = F.date_trunc("hour", "ts").alias("hour")
    in_range = "ts >= '2025-07-11 00:00:00' AND ts < '2025-07-16 00:00:00'"
    hourly_events = events.filter(in_range).groupBy(hour).agg(F.count(F.lit(1)).alias("events"))
    hourly_orders = orders.filter(in_range).groupBy(hour).pivot("channel", ["app", "web", "whatsapp"]).count()
    all_hours = spark.sql(
        "SELECT explode(sequence(timestamp_ntz'2025-07-11 00:00:00', "
        "timestamp_ntz'2025-07-15 23:00:00', interval 1 hour)) AS hour"
    )
    (
        all_hours.join(hourly_events, "hour", "left")
        .join(hourly_orders, "hour", "left")
        .na.fill(0)
        .orderBy("hour")
        .show(120, truncate=False)
    )


def print_daily_counts(events: DataFrame, orders: DataFrame) -> None:
    print("=== 2. events and orders per day, July 2025")
    day = F.to_date("ts").alias("day")
    july = "ts >= '2025-07-01 00:00:00' AND ts < '2025-08-01 00:00:00'"
    (
        events.filter(july)
        .groupBy(day)
        .agg(F.count(F.lit(1)).alias("events"))
        .join(orders.filter(july).groupBy(day).agg(F.count(F.lit(1)).alias("orders")), "day", "full")
        .na.fill(0)
        .orderBy("day")
        .show(31, truncate=False)
    )


def print_gaps(events: DataFrame, orders: DataFrame) -> None:
    print("=== 3. gaps of more than one hour, whole history")
    (
        gaps(events, "events")
        .unionByName(gaps(orders, "orders"))
        .orderBy("source", "last_before_gap")
        .show(50, truncate=False)
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_dark_days")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    events = load_events(spark, dataset)
    orders = load_orders(spark, dataset, events)
    print(
        f"\norders without a purchase event (kept at order_ts): "
        f"{orders.filter('purchase_ts IS NULL').count()}"
    )

    print_hourly_counts(spark, events, orders)
    print_daily_counts(events, orders)
    print_gaps(events, orders)
    spark.stop()


if __name__ == "__main__":
    main()
