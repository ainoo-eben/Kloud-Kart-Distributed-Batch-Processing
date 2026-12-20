"""Detection queries for shifted order times.

Every order is recorded twice, independently: the order system's order_ts and
the storefront's purchase event, which carries the order_id. This compares the
two clocks for every order (duplicate copies removed):

  1. the gap order_ts - purchase event time, grouped into bands;
  2. the orders whose gap is about one hour, by channel and order month;
  3. per promotion, the lines and revenue in its window counted by order_ts
     against the same count by the purchase event time;
  4. the lines dated one day before their export, by channel and gap.

The new platform's event_ts is an instant in UTC; it is compared as a UTC
wall-clock reading, the same form as order_ts. Revenue is the analyst's
definition over lines that are not cancelled.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/order_time_shift.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402
from promotion_windows import lines_in_promotion_windows  # noqa: E402

ONE_HOUR_BAND = "3,600 to 3,660 s (1 h)"


def gap_band():
    """Band for the gap order_ts - purchase event time, in seconds."""
    return (
        F.when(F.col("gap_s").isNull(), "no purchase event")
        .when(F.col("gap_s") < 0, "order before event")
        .when(F.col("gap_s") <= 60, "0 to 60 s")
        .when(F.col("gap_s").between(3600, 3660), ONE_HOUR_BAND)
        .otherwise("other")
    )


def purchase_times(spark: SparkSession, dataset: str):
    """Earliest purchase event per order_id, from both platforms, as UTC wall-clock time."""
    legacy = (
        raw_sources.clickstream_legacy(spark, dataset)
        .filter(F.col("event_type") == "purchase")
        .select("order_id", F.col("event_ts").alias("purchase_ts"), F.lit("old").alias("event_platform"))
    )
    platform = (
        raw_sources.clickstream_platform(spark, dataset)
        .filter(F.col("event_type") == "purchase")
        .select(
            "order_id",
            F.col("event_ts").cast("timestamp_ntz").alias("purchase_ts"),
            F.lit("new").alias("event_platform"),
        )
    )
    return (
        legacy.unionByName(platform)
        .groupBy("order_id")
        .agg(F.min("purchase_ts").alias("purchase_ts"), F.first("event_platform").alias("event_platform"))
    )


def read_order_lines(spark: SparkSession, dataset: str) -> DataFrame:
    """Latest order lines with their purchase event time and the gap between the two clocks."""
    lines = cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
    lines = (
        lines.join(purchase_times(spark, dataset), "order_id", "left")
        .withColumn("gap_s", F.expr("timestampdiff(SECOND, purchase_ts, order_ts)"))
        .withColumn("gap_band", gap_band())
        .cache()
    )
    return lines


def print_gap_bands(orders: DataFrame) -> None:
    print("\n=== 1. orders by gap between order_ts and the purchase event")
    (
        orders.groupBy("gap_band")
        .agg(
            F.count(F.lit(1)).alias("orders"),
            F.min("gap_s").alias("min_gap_s"),
            F.max("gap_s").alias("max_gap_s"),
        )
        .orderBy("gap_band")
        .show(truncate=False)
    )


def print_one_hour_gaps(orders: DataFrame) -> None:
    print("=== 2a. one-hour gaps by channel")
    shifted = F.col("gap_band") == ONE_HOUR_BAND
    (
        orders.groupBy("channel")
        .agg(
            F.count(F.lit(1)).alias("orders"),
            F.sum(shifted.cast("int")).alias("one_hour_gap"),
            F.min(F.when(shifted, F.col("order_ts"))).alias("first_shifted_order_ts"),
            F.max(F.when(shifted, F.col("order_ts"))).alias("last_shifted_order_ts"),
        )
        .orderBy("channel")
        .show(truncate=False)
    )

    print("=== 2b. app orders by month: share with a one-hour gap")
    (
        orders.filter(F.col("channel") == "app")
        .groupBy(F.date_format("order_ts", "yyyy-MM").alias("order_month"))
        .agg(F.count(F.lit(1)).alias("orders"), F.sum(shifted.cast("int")).alias("one_hour_gap"))
        .withColumn("one_hour_gap_pct", F.round(F.col("one_hour_gap") / F.col("orders") * 100, 1))
        .orderBy("order_month")
        .show(30, truncate=False)
    )


def print_promotion_clock_comparison(spark: SparkSession, dataset: str, lines: DataFrame) -> None:
    print("=== 3. promotions: lines and revenue in the window, by order_ts vs by purchase event time")
    products = raw_sources.products(spark, dataset)
    promotions = raw_sources.promotions(spark, dataset)
    sold = lines.filter(F.col("status") != "cancelled").withColumn("revenue_ghs", cleaning.line_revenue_ghs())

    def by_clock(frame, label):
        return (
            lines_in_promotion_windows(frame, products, promotions)
            .groupBy("promotion_code", "starts_at_local")
            .agg(
                F.count(F.lit(1)).alias(f"lines_{label}"),
                F.round(F.sum("revenue_ghs"), 2).alias(f"revenue_{label}"),
            )
        )

    by_order_clock = by_clock(sold, "order_ts")
    by_event_clock = by_clock(
        sold.filter(F.col("purchase_ts").isNotNull()).withColumn("order_ts", F.col("purchase_ts")), "event_ts"
    )
    comparison = (
        by_order_clock.join(by_event_clock, ["promotion_code", "starts_at_local"], "full")
        .na.fill(0)
        .withColumn(
            "revenue_diff_pct", F.round((F.col("revenue_order_ts") / F.col("revenue_event_ts") - 1) * 100, 1)
        )
    )
    (
        comparison.filter("lines_order_ts != lines_event_ts")
        .orderBy("starts_at_local")
        .show(80, truncate=False)
    )
    print(
        "promotions where the two clocks give the same line count: "
        f"{comparison.filter('lines_order_ts = lines_event_ts').count()} of {comparison.count()}"
    )


def print_lines_dated_day_before_export(lines: DataFrame) -> None:
    print("\n=== 4. lines dated 1 day before their export (the odd row of pending_status.py)")
    (
        lines.filter(F.datediff("export_date", F.to_date("order_ts")) == 1)
        .groupBy(
            "channel",
            "gap_band",
            F.datediff("export_date", F.to_date("purchase_ts")).alias("purchase_days_before_export"),
        )
        .agg(
            F.count(F.lit(1)).alias("lines"),
            F.min(F.date_format("order_ts", "HH:mm:ss")).alias("earliest_time_of_day"),
            F.max(F.date_format("order_ts", "HH:mm:ss")).alias("latest_time_of_day"),
        )
        .orderBy("channel", "gap_band")
        .show(truncate=False)
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_order_time_shift")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    lines = read_order_lines(spark, dataset)
    orders = lines.groupBy("order_id").agg(
        *[
            F.first(column).alias(column)
            for column in ("order_ts", "channel", "gap_s", "gap_band", "event_platform")
        ]
    )

    print_gap_bands(orders)
    print_one_hour_gaps(orders)
    print_promotion_clock_comparison(spark, dataset, lines)
    print_lines_dated_day_before_export(lines)
    spark.stop()


if __name__ == "__main__":
    main()
