"""Detection queries for skew: key values that hold far more rows than the rest.

When Spark groups or joins on a key, all rows with one value go to one task;
a value with far more rows than the others makes that task run long while the
rest wait. This measures, for each key the pipeline will group or join on:

  1. rows per key value: distinct values, median, 99th percentile and
     maximum, the largest value's share of all rows, and max / median;
  2. the products with the most events and the most revenue.

Events and order lines are counted after removing duplicate copies (F-02,
F-03). Revenue is the analyst's definition over lines that are not cancelled.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/skew.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402


def key_skew(frame, key, source: str, label: str):
    """One summary row of rows per value of key (nulls left out)."""
    per_value = (
        frame.filter(key.isNotNull()).groupBy(key.alias("value")).agg(F.count(F.lit(1)).alias("value_rows"))
    )
    return per_value.agg(
        F.sum("value_rows").alias("rows"),
        F.count(F.lit(1)).alias("distinct_values"),
        F.percentile_approx("value_rows", 0.5).alias("median"),
        F.percentile_approx("value_rows", 0.99).alias("p99"),
        F.max("value_rows").alias("max"),
        F.max_by(F.col("value").cast("string"), "value_rows").alias("largest_value"),
    ).select(
        F.lit(source).alias("source"),
        F.lit(label).alias("key"),
        "rows",
        "distinct_values",
        "median",
        "p99",
        "max",
        "largest_value",
        F.round(F.col("max") / F.col("rows") * 100, 3).alias("largest_share_pct"),
        F.round(F.col("max") / F.col("median"), 1).alias("max_over_median"),
    )


def read_events_and_lines(spark: SparkSession, dataset: str) -> tuple[DataFrame, DataFrame]:
    """Events and order lines with their customer, one row each (both cached)."""
    columns = ["event_id", "session_id", "customer_id", "product_id", "event_type"]
    events = (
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
    v1 = raw_sources.orders_v1(spark, dataset).select("order_id", F.col("customer_id").alias("customer"))
    v2 = raw_sources.orders_v2(spark, dataset).select(
        "order_id", F.regexp_extract("customer_id", r"^C(\d{7})$", 1).cast("long").alias("customer")
    )
    lines = (
        cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
        .join(v1.unionByName(v2).dropDuplicates(["order_id"]), "order_id", "left")
        .cache()
    )
    return events, lines


def print_key_skew(events: DataFrame, lines: DataFrame) -> None:
    print("\n=== 1. rows per key value")
    summaries = [
        key_skew(events, F.col("product_id"), "events", "product_id"),
        key_skew(events, F.col("session_id"), "events", "session_id"),
        key_skew(events, F.col("customer_id"), "events", "customer_id, anonymous 0 included"),
        key_skew(events.filter("customer_id > 0"), F.col("customer_id"), "events", "customer_id, logged in"),
        key_skew(events, F.date_trunc("minute", "ts"), "events", "minute"),
        key_skew(lines, F.col("product_id"), "order lines", "product_id"),
        key_skew(lines, F.col("customer"), "order lines", "customer"),
        key_skew(lines, F.col("order_id"), "order lines", "order_id"),
    ]
    result = summaries[0]
    for summary in summaries[1:]:
        result = result.unionByName(summary)
    result.show(truncate=False)


def print_top_products(spark: SparkSession, dataset: str, events: DataFrame, lines: DataFrame) -> None:
    print("=== 2. products with the most events and the most revenue")
    products = raw_sources.products(spark, dataset).select("product_id", "product_name", "category")
    total_events = events.filter("product_id IS NOT NULL").count()
    sold = lines.filter("status != 'cancelled'").withColumn("revenue", cleaning.line_revenue_ghs())
    total_revenue = sold.agg(F.sum("revenue")).first()[0]
    by_events = (
        events.filter("product_id IS NOT NULL")
        .groupBy("product_id")
        .agg(F.count(F.lit(1)).alias("events"))
        .withColumn("events_pct", F.round(F.col("events") / F.lit(total_events) * 100, 3))
    )
    by_revenue = (
        sold.groupBy("product_id")
        .agg(F.round(F.sum("revenue"), 2).alias("revenue"))
        .withColumn("revenue_pct", F.round(F.col("revenue") / F.lit(total_revenue) * 100, 3))
    )
    ranked = (
        by_events.join(by_revenue, "product_id", "full")
        .join(products, "product_id", "left")
        .select("product_id", "product_name", "category", "events", "events_pct", "revenue", "revenue_pct")
    )
    print("by events:")
    ranked.orderBy(F.desc("events"), "product_id").show(10, truncate=False)
    print("by revenue:")
    ranked.orderBy(F.desc("revenue"), "product_id").show(10, truncate=False)


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_skew").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    events, lines = read_events_and_lines(spark, dataset)
    print_key_skew(events, lines)
    print_top_products(spark, dataset, events, lines)
    spark.stop()


if __name__ == "__main__":
    main()
