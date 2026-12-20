"""Detection queries for the unit of every price column.

Each price is compared with the catalogue's list price of the same product, as
the ratio price / list_price_ghs. A ratio near 1 means the price is in cedis,
near 100 means pesewas. The sources are read in their own units, unconverted:

  old-platform events   price_ghs
  new-platform events   price_pesewas
  order lines v1 / v2   unit_price_ghs (duplicate copies removed)

  1. ratio bands per source;
  2. missing and zero prices per source and event type;
  3. median ratio per source and month, to catch a unit switch in time;
  4. purchase events against their own order line (same order_id and
     product_id): does the event price, converted to cedis, equal the line's
     unit price, or its price after discount?
  5. the purchase events by that match and by promotion window, and the
     common patterns among those that match neither price.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/price_units.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402
from promotion_windows import lines_in_promotion_windows  # noqa: E402
from schemas import ORDERS_V1_LAST_EXPORT  # noqa: E402


def ratio_band():
    """Band for ratio = price / list price."""
    ratio = F.col("ratio")
    return (
        F.when(F.col("price").isNull(), "a. no price")
        .when(F.col("list_price_ghs").isNull(), "b. no list price")
        .when(F.col("price") == 0, "c. zero price")
        .when(ratio < 0.5, "d. below 0.5")
        .when(ratio < 0.95, "e. 0.5 to 0.95")
        .when(ratio <= 1.05, "f. 0.95 to 1.05 (cedis)")
        .when(ratio < 2, "g. 1.05 to 2")
        .when(ratio < 95, "h. 2 to 95")
        .when(ratio <= 105, "i. 95 to 105 (pesewas)")
        .otherwise("j. above 105")
    )


def priced_rows(spark: SparkSession, dataset: str):
    """Every price in its source's own unit, with event type, product and month."""
    legacy = raw_sources.clickstream_legacy(spark, dataset).select(
        F.lit("1 events old (price_ghs)").alias("source"),
        "event_id",
        "event_type",
        "product_id",
        "order_id",
        F.col("event_ts").alias("ts"),
        F.col("price_ghs").alias("price"),
    )
    platform = raw_sources.clickstream_platform(spark, dataset).select(
        F.lit("2 events new (price_pesewas)").alias("source"),
        "event_id",
        "event_type",
        "product_id",
        "order_id",
        F.col("event_ts").cast("timestamp_ntz").alias("ts"),
        F.col("price_pesewas").cast("double").alias("price"),
    )
    lines = cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
    orders = lines.select(
        F.when(F.col("export_date") <= F.lit(ORDERS_V1_LAST_EXPORT), "3 order lines v1 (unit_price_ghs)")
        .otherwise("4 order lines v2 (unit_price_ghs)")
        .alias("source"),
        F.lit(None).cast("string").alias("event_id"),
        F.lit("order line").alias("event_type"),
        "product_id",
        "order_id",
        F.col("order_ts").alias("ts"),
        F.col("unit_price_ghs").cast("double").alias("price"),
    )
    return legacy.unionByName(platform).unionByName(orders), lines


def same(column: str):
    """True where the purchase event's price in cedis equals column, to half a pesewa."""
    return F.abs(F.col("event_price_ghs") - F.col(column)) < 0.005


def read_priced_rows(spark: SparkSession, dataset: str) -> tuple[DataFrame, DataFrame]:
    """Priced rows with their ratio and band (cached), and the order lines."""
    list_prices = F.broadcast(
        raw_sources.products(spark, dataset).select("product_id", F.col("list_price_ghs").cast("double"))
    )
    rows, lines = priced_rows(spark, dataset)
    rows = (
        rows.join(list_prices, "product_id", "left")
        .withColumn("ratio", F.col("price") / F.col("list_price_ghs"))
        .withColumn("band", ratio_band())
        .cache()
    )
    return rows, lines


def print_ratio_bands(rows: DataFrame) -> None:
    print("\n=== 1. price / list price, by source")
    (
        rows.groupBy("source", "band")
        .agg(
            F.count(F.lit(1)).alias("rows"),
            F.round(F.min("ratio"), 4).alias("min_ratio"),
            F.round(F.max("ratio"), 4).alias("max_ratio"),
        )
        .orderBy("source", "band")
        .show(60, truncate=False)
    )

    print("=== 1b. below-list prices: exact ratios, by source")
    (
        rows.filter("ratio > 0 AND (ratio < 0.95 OR ratio BETWEEN 2 AND 95)")
        .withColumn(
            "ratio_to_list",
            F.round(F.when(F.col("ratio") > 2, F.col("ratio") / 100).otherwise(F.col("ratio")), 2),
        )
        .groupBy("source", "ratio_to_list")
        .agg(F.count(F.lit(1)).alias("rows"))
        .orderBy("source", "ratio_to_list")
        .show(40, truncate=False)
    )


def print_missing_prices(rows: DataFrame) -> None:
    print("=== 2. missing and zero prices, by source and event type")
    (
        rows.groupBy("source", "event_type")
        .agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.col("price").isNull().cast("int")).alias("no_price"),
            F.sum((F.col("price") == 0).cast("int")).alias("zero_price"),
            F.sum(F.col("product_id").isNull().cast("int")).alias("no_product"),
        )
        .orderBy("source", "event_type")
        .show(30, truncate=False)
    )


def print_monthly_median_ratio(rows: DataFrame) -> None:
    print("=== 3. median price / list price, by month and source (priced rows with a list price)")
    (
        rows.filter("ratio IS NOT NULL AND price > 0")
        .groupBy(F.date_format("ts", "yyyy-MM").alias("month"))
        .pivot("source")
        .agg(F.round(F.percentile_approx("ratio", 0.5), 3))
        .orderBy("month")
        .show(40, truncate=False)
    )


def print_purchases_against_lines(rows: DataFrame, lines: DataFrame) -> DataFrame:
    """Section 4; returns each purchase event joined to its order lines."""
    print("=== 4. purchase events against their order lines (same order_id and product_id)")
    # One row per distinct event (F-03 copies removed) and one row per
    # (order_id, product_id) on the order side, so the join cannot multiply rows.
    purchases = (
        rows.filter("event_type = 'purchase'")
        .dropDuplicates(["source", "event_id"])
        .withColumn(
            "event_price_ghs",
            F.when(F.col("source").startswith("2"), F.col("price") / 100).otherwise(F.col("price")),
        )
    )
    products_ordered = lines.groupBy("order_id", "product_id").agg(
        F.count(F.lit(1)).alias("order_lines"),
        F.max(F.col("unit_price_ghs").cast("double")).alias("unit_price_ghs"),
        (F.sum(cleaning.line_revenue_ghs()) / F.sum("quantity")).cast("double").alias("net_unit_price_ghs"),
    )
    matched = purchases.join(products_ordered, ["order_id", "product_id"], "left")
    (
        matched.groupBy("source")
        .agg(
            F.count(F.lit(1)).alias("purchase_events"),
            F.sum(F.col("order_lines").isNull().cast("int")).alias("no_order_line"),
            F.sum((F.col("order_lines") > 1).cast("int")).alias("product_on_2plus_lines"),
            F.sum(same("unit_price_ghs").cast("int")).alias("equals_unit_price"),
            F.sum((~same("unit_price_ghs") & same("net_unit_price_ghs")).cast("int")).alias(
                "equals_price_after_discount"
            ),
            F.sum((~same("unit_price_ghs") & ~same("net_unit_price_ghs")).cast("int")).alias(
                "equals_neither"
            ),
        )
        .orderBy("source")
        .show(truncate=False)
    )
    return matched


def match_promotion_windows(spark: SparkSession, dataset: str, matched: DataFrame) -> DataFrame:
    """Adds the price match and the promotion window to each purchase event (cached)."""
    # Section 5 places each purchase in a promotion window by its event time,
    # which F-05 shows is the true moment of the purchase.
    promotions = raw_sources.promotions(spark, dataset)
    in_windows = (
        lines_in_promotion_windows(
            matched.select("source", "event_id", "product_id", F.col("ts").alias("order_ts")),
            raw_sources.products(spark, dataset),
            promotions,
        )
        .join(
            promotions.select(F.col("promo_code").alias("promotion_code"), "discount_pct"), "promotion_code"
        )
        .groupBy("source", "event_id")
        .agg(F.max("discount_pct").alias("promo_discount_pct"))
    )
    matched = (
        matched.join(in_windows, ["source", "event_id"], "left")
        .withColumn(
            "price_match",
            F.when(same("unit_price_ghs"), "1 full price")
            .when(same("net_unit_price_ghs"), "2 price after discount")
            .otherwise("3 neither"),
        )
        .withColumn("in_promotion_window", F.col("promo_discount_pct").isNotNull())
        .cache()
    )
    return matched


def print_price_match_patterns(matched: DataFrame) -> None:
    print("=== 5a. purchase events by price match and by promotion window (event time)")
    (
        matched.groupBy("source", "price_match", "in_promotion_window")
        .agg(F.count(F.lit(1)).alias("purchase_events"))
        .orderBy("source", "price_match", "in_promotion_window")
        .show(truncate=False)
    )

    print("=== 5b. purchase events matching neither price: most common patterns")
    (
        matched.filter("price_match = '3 neither'")
        .groupBy(
            "source",
            (F.col("order_lines") > 1).alias("product_on_2plus_lines"),
            "promo_discount_pct",
            F.round(F.col("event_price_ghs") / F.col("unit_price_ghs"), 2).alias("event_to_full_price"),
            F.round(F.col("net_unit_price_ghs") / F.col("unit_price_ghs"), 2).alias("net_to_full_price"),
        )
        .agg(F.count(F.lit(1)).alias("purchase_events"))
        .orderBy(F.desc("purchase_events"))
        .show(30, truncate=False)
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_price_units")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    rows, lines = read_priced_rows(spark, dataset)
    print_ratio_bands(rows)
    print_missing_prices(rows)
    print_monthly_median_ratio(rows)
    matched = print_purchases_against_lines(rows, lines)
    matched = match_promotion_windows(spark, dataset, matched)
    print_price_match_patterns(matched)
    spark.stop()


if __name__ == "__main__":
    main()
