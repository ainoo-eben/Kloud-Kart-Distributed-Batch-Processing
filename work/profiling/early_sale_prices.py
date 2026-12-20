"""Promotion prices shown outside the promotion's window.

FS2603A (25% off Fashion, 18:00 to 20:00) showed its price from at least
17:50. The promotion table counts only the window, so sales at the promotion
price just before the start (or after the end) are not counted as the
promotion's. This measures, for every promotion:

  1. how many shopper events in its category show its promotion price in the
     two hours before its start and after its end, by how many minutes
     early or late (purchases, cart adds, views);
  2. who sees it: by platform and device;
  3. what it would add: retail orders and revenue bought at the promotion
     price outside the window, against the window's own, and whether the
     line recorded a discount.

The promotion price is the list price times (1 - discount); an event shows it
when its price is within half a pesewa. Curated tables only.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/early_sale_prices.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import lake_tables  # noqa: E402  (jobs/ is not a package; added to the path above)
import promotion_performance as pp  # noqa: E402

MARGIN_MINUTES = 120
MINUTE_BUCKETS = [
    (-120, -60),
    (-60, -30),
    (-30, -15),
    (-15, -10),
    (-10, -5),
    (-5, 0),
    (0, 5),
    (5, 10),
    (10, 15),
    (15, 30),
    (30, 60),
    (60, 120),
]


def read_promotions(spark: SparkSession, tables: lake_tables.Tables) -> DataFrame:
    promotions = spark.table(tables.promotions).select(
        "promo_code", F.col("category").alias("promo_category"), "discount_pct", "starts_at", "ends_at"
    )
    margin = F.expr(f"INTERVAL {MARGIN_MINUTES} MINUTES")
    # Each promotion once per calendar date it reaches, so rows meet it by an equi-join on the date.
    promotions = promotions.withColumn(
        "match_date",
        F.explode(F.sequence(F.to_date(F.col("starts_at") - margin), F.to_date(F.col("ends_at") + margin))),
    )
    return promotions


def window_columns() -> tuple[Column, Column, Column, Column]:
    """The near-the-window filter, minutes from the window, side of the window and promotion price."""
    near = (
        (F.col("ts") >= F.col("starts_at") - F.expr(f"INTERVAL {MARGIN_MINUTES} MINUTES"))
        & (F.col("ts") < F.col("ends_at") + F.expr(f"INTERVAL {MARGIN_MINUTES} MINUTES"))
        & ((F.col("promo_category") == "ALL") | (F.col("promo_category") == F.col("category")))
    )
    # Minutes before the start (negative), or after the end (positive); 0 inside the window.
    minutes = (
        F.when(
            F.col("ts") < F.col("starts_at"), (F.unix_timestamp("ts") - F.unix_timestamp("starts_at")) / 60
        )
        .when(F.col("ts") >= F.col("ends_at"), (F.unix_timestamp("ts") - F.unix_timestamp("ends_at")) / 60)
        .otherwise(F.lit(0.0))
    )
    side = (
        F.when(F.col("ts") < F.col("starts_at"), "before")
        .when(F.col("ts") >= F.col("ends_at"), "after")
        .otherwise("inside")
    )
    promo_price = F.col("list_price_ghs") * (1 - F.col("discount_pct") / 100)
    return near, minutes, side, promo_price


def read_events_near_windows(
    spark: SparkSession,
    tables: lake_tables.Tables,
    promotions: DataFrame,
    products: DataFrame,
    columns: tuple[Column, Column, Column, Column],
) -> DataFrame:
    near, minutes, side, promo_price = columns
    events = (
        spark.table(tables.events)
        .filter(F.col("event_type").isin("view", "add_to_cart", "purchase"))
        .select(
            "event_type",
            "product_id",
            "category",
            "platform",
            "device",
            "price_ghs",
            F.col("event_ts").alias("ts"),
        )
        .withColumn("match_date", F.to_date("ts"))
        .join(F.broadcast(promotions), "match_date")
        .filter(near)
        .join(F.broadcast(products), "product_id")
        .withColumn("at_promo_price", F.abs(F.col("price_ghs") - promo_price) < 0.005)
        .withColumn("side", side)
        .withColumn("minutes", minutes)
        .cache()
    )
    return events


def print_share_by_side(dataset: str, events: DataFrame) -> None:
    print(
        f"dataset {dataset}: shopper events in each promotion's category, from "
        f"{MARGIN_MINUTES} minutes before its start to {MARGIN_MINUTES} after its end"
    )
    print("\n=== 1. share of events showing the promotion price, by side of the window")
    (
        events.groupBy("side", "event_type")
        .agg(
            F.count(F.lit(1)).alias("events"),
            F.sum(F.col("at_promo_price").cast("long")).alias("at_promo_price"),
        )
        .withColumn("share", F.round(F.col("at_promo_price") / F.col("events") * 100, 2))
        .orderBy("side", "event_type")
        .show(truncate=False)
    )


def print_by_minutes_from_window(events: DataFrame) -> DataFrame:
    """Prints section 1b and returns the events outside the window."""
    print("=== 1b. events at the promotion price outside the window, by minutes from it")
    bucket = F.coalesce(
        *[
            F.when((F.col("minutes") >= lo) & (F.col("minutes") < hi), F.lit(f"{lo:+} to {hi:+} min"))
            for lo, hi in MINUTE_BUCKETS
        ]
    )
    order = F.coalesce(
        *[F.when((F.col("minutes") >= lo) & (F.col("minutes") < hi), F.lit(lo)) for lo, hi in MINUTE_BUCKETS]
    )
    outside = events.filter(F.col("side") != "inside")
    (
        outside.groupBy(bucket.alias("minutes from the window"), order.alias("bucket_start"))
        .agg(
            F.count(F.lit(1)).alias("events"),
            F.sum(F.col("at_promo_price").cast("long")).alias("at_promo_price"),
        )
        .withColumn("share", F.round(F.col("at_promo_price") / F.col("events") * 100, 2))
        .orderBy("bucket_start")
        .drop("bucket_start")
        .show(truncate=False)
    )
    return outside


def print_reach_per_promotion(outside: DataFrame) -> None:
    print(
        "=== 1c. per promotion: the earliest event at its price before the start, "
        "and the latest after the end"
    )
    reach = (
        outside.filter("at_promo_price")
        .groupBy("promo_code", "side")
        .agg(
            F.count(F.lit(1)).alias("events"),
            F.when(F.first("side") == "before", -F.min("minutes"))
            .otherwise(F.max("minutes"))
            .alias("minutes_from_window"),
        )
    )
    (
        reach.groupBy("side")
        .agg(
            F.count(F.lit(1)).alias("promotions"),
            F.round(F.min("minutes_from_window"), 1).alias("fewest_minutes"),
            F.round(F.percentile("minutes_from_window", 0.5), 1).alias("median_minutes"),
            F.round(F.max("minutes_from_window"), 1).alias("most_minutes"),
        )
        .orderBy("side")
        .show(truncate=False)
    )
    (
        reach.orderBy("side", "promo_code")
        .withColumn("minutes_from_window", F.round("minutes_from_window", 1))
        .show(200, truncate=False)
    )


def print_by_platform_and_device(outside: DataFrame) -> None:
    print("=== 2. events at the promotion price outside the window, by platform and device")
    (
        outside.filter("at_promo_price")
        .groupBy("side", "platform", "device")
        .count()
        .orderBy("side", "platform", "device")
        .show(truncate=False)
    )
    print("for comparison, all events outside the window, by platform and device")
    (
        outside.groupBy("side", "platform", "device")
        .count()
        .orderBy("side", "platform", "device")
        .show(truncate=False)
    )


def read_retail_lines_near_windows(
    spark: SparkSession,
    tables: lake_tables.Tables,
    promotions: DataFrame,
    products: DataFrame,
    columns: tuple[Column, Column, Column, Column],
) -> DataFrame:
    near, minutes, side, promo_price = columns
    inputs = pp.prepare(
        spark,
        spark.table(tables.events),
        spark.table(tables.hourly_shopper_counts),
        spark.table(tables.order_lines),
    )
    seen = (
        spark.table(tables.events)
        .filter(F.col("event_type") == "purchase")
        .groupBy("order_id", "product_id")
        .agg(F.min("price_ghs").alias("seen_price_ghs"))
    )
    lines = (
        inputs.lines.filter(~F.col("large_buyer"))
        .drop("promo_code")
        .withColumnRenamed("order_ts", "ts")
        .withColumn("match_date", F.to_date("ts"))
        .join(F.broadcast(promotions), "match_date")
        .filter(near)
        .join(F.broadcast(products), "product_id")
        .join(seen, ["order_id", "product_id"], "left")
        .withColumn("side", side)
        .withColumn("minutes", minutes)
        .withColumn("at_promo_price", F.abs(F.col("seen_price_ghs") - promo_price) < 0.005)
    )
    return lines


def per_promotion_side(lines: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Orders, revenue and promotion-price lines per promotion and side, and the window's own."""
    per_side = lines.groupBy("promo_code", "side").agg(
        F.countDistinct(
            F.when(F.col("at_promo_price") | (F.col("side") == "inside"), F.col("order_id"))
        ).alias("orders"),
        F.sum(F.when(F.col("at_promo_price") | (F.col("side") == "inside"), F.col("revenue"))).alias(
            "revenue"
        ),
        F.sum((F.col("at_promo_price") & (F.col("discount_ghs") > 0)).cast("int")).alias(
            "promo_price_lines_with_discount"
        ),
        F.sum(F.col("at_promo_price").cast("int")).alias("promo_price_lines"),
    )
    inside = per_side.filter("side = 'inside'").select(
        "promo_code", F.col("orders").alias("window_orders"), F.col("revenue").alias("window_revenue")
    )
    return per_side, inside


def print_outside_window_totals(per_side: DataFrame, inside: DataFrame) -> None:
    out = (
        per_side.filter("side != 'inside'")
        .join(inside, "promo_code")
        .groupBy("side")
        .agg(
            F.count(F.when(F.col("promo_price_lines") > 0, 1)).alias("promotions"),
            F.sum("orders").alias("orders"),
            F.sum("window_orders").alias("window_orders"),
            F.round(F.sum("revenue"), 2).alias("revenue"),
            F.round(F.sum("window_revenue"), 2).alias("window_revenue"),
            F.sum("promo_price_lines").alias("promo_price_lines"),
            F.sum("promo_price_lines_with_discount").alias("with_discount_recorded"),
        )
    )
    out.withColumn("orders_share_pct", F.round(F.col("orders") / F.col("window_orders") * 100, 3)).withColumn(
        "revenue_share_pct", F.round(F.col("revenue") / F.col("window_revenue") * 100, 3)
    ).show(truncate=False)


def print_largest_outside_shares(per_side: DataFrame, inside: DataFrame) -> None:
    print("largest share of a promotion's window revenue bought at its price outside the window:")
    (
        per_side.filter("side != 'inside'")
        .join(inside, "promo_code")
        .withColumn("revenue_share_pct", F.round(F.col("revenue") / F.col("window_revenue") * 100, 2))
        .filter("promo_price_lines > 0")
        .orderBy(F.desc("revenue_share_pct"))
        .select(
            "promo_code",
            "side",
            "orders",
            "promo_price_lines",
            "promo_price_lines_with_discount",
            "revenue_share_pct",
        )
        .show(10, truncate=False)
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName(f"profile_early_sale_prices {dataset}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    tables = lake_tables.for_dataset(dataset)

    promotions = read_promotions(spark, tables)
    products = spark.table(tables.products).select("product_id", "list_price_ghs")
    columns = window_columns()
    events = read_events_near_windows(spark, tables, promotions, products, columns)

    print_share_by_side(dataset, events)
    outside = print_by_minutes_from_window(events)
    print_reach_per_promotion(outside)
    print_by_platform_and_device(outside)

    print("=== 3. retail lines bought at the promotion price outside the window")
    lines = read_retail_lines_near_windows(spark, tables, promotions, products, columns)
    per_side, inside = per_promotion_side(lines)
    print_outside_window_totals(per_side, inside)
    print_largest_outside_shares(per_side, inside)
    spark.stop()


if __name__ == "__main__":
    main()
