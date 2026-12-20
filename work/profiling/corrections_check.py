"""Detection queries for Finance's correction list and for missing discounts.

Finance's list says promotion discounts were not recorded on app orders. This
checks the list itself, then measures the problem it describes across every
order line, independently of the list:

  1. the list: rows, repeated (order_id, line_no), reasons, discount range;
  2. each correction against the order lines (duplicate copies removed):
     found, order missing, or line missing; and Finance's discount against the
     discount the promotion implies; the corrected lines by status, and those
     outside every promotion window;
  3. every line inside a promotion window, classed by what the shopper saw
     (the purchase event's price) and what the order line recorded, by
     channel and by whether Finance corrected it;
  4. the lines with a missing discount, by order month and channel;
  5. promo_code presence per class, to test whether a missing discount means
     the customer did not enter a code;
  6. per promotion, revenue as recorded, the discounts Finance corrects, and
     every missing discount.

A line is placed in a promotion window by its purchase event time, which F-05
shows is the true moment. Only products on one line of their order are
classed, because the purchase event is per product, not per line. Revenue is
the analyst's definition over lines that are not cancelled.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/corrections_check.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402
from promotion_windows import lines_in_promotion_windows  # noqa: E402

LINE_KEY = ["order_id", "line_no"]


def purchases_per_product(spark: SparkSession, dataset: str):
    """Per (order_id, product_id): purchase time and the price the shopper saw, in cedis."""
    legacy = (
        raw_sources.clickstream_legacy(spark, dataset)
        .filter("event_type = 'purchase'")
        .select(
            "event_id",
            "order_id",
            "product_id",
            F.col("event_ts").alias("purchase_ts"),
            F.col("price_ghs").alias("seen_price_ghs"),
        )
    )
    platform = (
        raw_sources.clickstream_platform(spark, dataset)
        .filter("event_type = 'purchase'")
        .select(
            "event_id",
            "order_id",
            "product_id",
            F.col("event_ts").cast("timestamp_ntz").alias("purchase_ts"),
            (F.col("price_pesewas") / 100).alias("seen_price_ghs"),
        )
    )
    return (
        legacy.unionByName(platform)
        .dropDuplicates(["event_id"])
        .groupBy("order_id", "product_id")
        .agg(F.min("purchase_ts").alias("purchase_ts"), F.min("seen_price_ghs").alias("seen_price_ghs"))
    )


def print_correction_list(corrections: DataFrame) -> None:
    print("\n=== 1. the correction list")
    (
        corrections.agg(
            F.count(F.lit(1)).alias("rows"),
            F.countDistinct(*LINE_KEY).alias("distinct_lines"),
            F.countDistinct("order_id").alias("distinct_orders"),
            F.min("correct_discount_ghs").alias("min_discount"),
            F.max("correct_discount_ghs").alias("max_discount"),
            F.sum("correct_discount_ghs").alias("total_discount_ghs"),
            F.min("raised_on").alias("first_raised"),
            F.max("raised_on").alias("last_raised"),
        ).show(truncate=False)
    )
    print("lines listed more than once:")
    (
        corrections.groupBy(*LINE_KEY)
        .agg(
            F.count(F.lit(1)).alias("copies"),
            F.countDistinct("correct_discount_ghs").alias("distinct_discounts"),
            F.countDistinct("reason").alias("distinct_reasons"),
        )
        .filter("copies > 1")
        .groupBy("copies", "distinct_discounts", "distinct_reasons")
        .count()
        .show(truncate=False)
    )
    corrections.groupBy("reason").count().orderBy("reason").show(truncate=False)


def order_lines_with_purchases(spark: SparkSession, dataset: str) -> DataFrame:
    """Order lines with how many lines carry their product, and the purchase event's time and price."""
    lines = cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
    lines_per_product = lines.groupBy("order_id", "product_id").agg(F.count(F.lit(1)).alias("product_lines"))
    lines = lines.join(lines_per_product, ["order_id", "product_id"]).join(
        purchases_per_product(spark, dataset), ["order_id", "product_id"], "left"
    )
    return lines


def promotion_per_line(spark: SparkSession, dataset: str, lines: DataFrame) -> DataFrame:
    """Per line inside a promotion window: the largest discount and its promotion."""
    promotions = raw_sources.promotions(spark, dataset)
    windows = (
        lines_in_promotion_windows(
            lines.select(*LINE_KEY, "product_id", F.col("purchase_ts").alias("order_ts")),
            raw_sources.products(spark, dataset),
            promotions,
        )
        .join(
            promotions.select(F.col("promo_code").alias("promotion_code"), "discount_pct"), "promotion_code"
        )
        .groupBy(*LINE_KEY)
        .agg(
            F.max("discount_pct").alias("discount_pct"),
            F.max_by("promotion_code", "discount_pct").alias("promotion_code"),
        )
    )
    return windows


def classify_lines(lines: DataFrame, windows: DataFrame, corrections: DataFrame) -> DataFrame:
    list_amount = F.col("quantity") * F.col("unit_price_ghs")
    promo_price = F.col("unit_price_ghs") * (1 - F.col("discount_pct") / 100)
    # Section 1 shows the repeated rows are identical, so one copy per line is kept.
    corrected = corrections.select(*LINE_KEY, "correct_discount_ghs", "reason").dropDuplicates()
    lines = (
        lines.join(windows, LINE_KEY, "left")
        .join(corrected, LINE_KEY, "left")
        .withColumn(
            "implied_discount_ghs",
            F.round(list_amount * F.col("discount_pct") / 100, 2).cast("decimal(12,2)"),
        )
        .withColumn(
            "line_class",
            F.when(F.col("discount_pct").isNull(), "0 outside promotion windows")
            .when(F.col("product_lines") > 1, "1 product on 2+ lines, not classed")
            .when(F.col("discount_ghs") > 0, "2 discount recorded")
            .when(
                F.abs(F.col("seen_price_ghs") - promo_price) < 0.005,
                "3 MISSING: saw promotion price, no discount",
            )
            .otherwise("4 no discount, saw full price"),
        )
        .withColumn("finance_corrected", F.col("correct_discount_ghs").isNotNull())
        .cache()
    )
    return lines


def print_corrections_against_lines(corrections: DataFrame, lines: DataFrame) -> None:
    print("=== 2. corrections against the order lines")
    orders_present = lines.select("order_id").distinct().withColumn("order_found", F.lit(True))
    (
        corrections.join(orders_present, "order_id", "left")
        .join(
            lines.select(*LINE_KEY, "line_class", "channel", "discount_ghs", "implied_discount_ghs"),
            LINE_KEY,
            "left",
        )
        .withColumn(
            "match",
            F.when(F.col("order_found").isNull(), "order not in exports")
            .when(F.col("line_class").isNull(), "order found, line not")
            .otherwise("line found"),
        )
        .groupBy("reason", "match", "line_class", "channel")
        .agg(
            F.count(F.lit(1)).alias("corrections"),
            F.sum((F.col("discount_ghs") == 0).cast("int")).alias("recorded_discount_zero"),
            F.sum((F.col("correct_discount_ghs") == F.col("implied_discount_ghs")).cast("int")).alias(
                "finance_equals_implied"
            ),
            F.sum("correct_discount_ghs").alias("finance_discount_ghs"),
        )
        .orderBy("reason", "match", "line_class", "channel")
        .show(truncate=False)
    )


def print_corrected_lines(lines: DataFrame) -> None:
    print("=== 2b. corrected lines found in the exports (one per line), by status")
    found = lines.filter("finance_corrected")
    (
        found.groupBy("status")
        .agg(F.count(F.lit(1)).alias("lines"), F.sum("correct_discount_ghs").alias("finance_discount_ghs"))
        .orderBy("status")
        .show(truncate=False)
    )

    print("=== 2c. corrected lines outside every promotion window (by purchase event time)")
    (
        found.filter("discount_pct IS NULL")
        .select(*LINE_KEY, "channel", "purchase_ts", "order_ts", "correct_discount_ghs")
        .orderBy("purchase_ts")
        .show(truncate=False)
    )


def print_lines_by_class(lines: DataFrame) -> None:
    print("=== 3. lines by class, channel and Finance correction")
    (
        lines.groupBy("line_class", "channel", "finance_corrected")
        .agg(F.count(F.lit(1)).alias("lines"), F.sum("implied_discount_ghs").alias("implied_discount_ghs"))
        .orderBy("line_class", "channel", "finance_corrected")
        .show(40, truncate=False)
    )


def print_missing_by_month(lines: DataFrame, missing: Column) -> None:
    print("=== 4. lines with a missing discount, by order month and channel")
    (
        lines.filter(missing)
        .groupBy(F.date_format("purchase_ts", "yyyy-MM").alias("month"))
        .pivot("channel", ["app", "web", "whatsapp"])
        .agg(F.count(F.lit(1)))
        .join(
            lines.filter(missing & F.col("finance_corrected"))
            .groupBy(F.date_format("purchase_ts", "yyyy-MM").alias("month"))
            .agg(F.count(F.lit(1)).alias("finance_corrected")),
            "month",
            "left",
        )
        .orderBy("month")
        .show(40, truncate=False)
    )


def print_promo_code_presence(lines: DataFrame) -> None:
    print("=== 5. promo_code present, by line class")
    (
        lines.filter(F.col("line_class") != "0 outside promotion windows")
        .groupBy("line_class")
        .agg(
            F.count(F.lit(1)).alias("lines"),
            F.sum(F.col("promo_code").isNotNull().cast("int")).alias("with_promo_code"),
        )
        .withColumn("with_promo_code_pct", F.round(F.col("with_promo_code") / F.col("lines") * 100, 1))
        .orderBy("line_class")
        .show(truncate=False)
    )


def print_promotion_revenue(lines: DataFrame, missing: Column) -> None:
    print("=== 6. promotions: revenue as recorded, Finance's corrections, and every missing discount")
    sold = lines.filter("status != 'cancelled' AND promotion_code IS NOT NULL")
    missing_discount = F.when(missing, F.col("implied_discount_ghs")).otherwise(0)
    finance_extra = F.coalesce(F.col("correct_discount_ghs") - F.col("discount_ghs"), F.lit(0))
    (
        sold.groupBy("promotion_code")
        .agg(
            F.min("purchase_ts").alias("first_purchase"),
            F.round(F.sum(cleaning.line_revenue_ghs()), 2).alias("revenue_recorded"),
            F.sum(finance_extra).alias("finance_corrects_ghs"),
            F.sum(missing_discount).alias("all_missing_ghs"),
        )
        .withColumn(
            "finance_pct", F.round(F.col("finance_corrects_ghs") / F.col("revenue_recorded") * 100, 2)
        )
        .withColumn("all_missing_pct", F.round(F.col("all_missing_ghs") / F.col("revenue_recorded") * 100, 2))
        .filter("all_missing_ghs > 0 OR finance_corrects_ghs > 0")
        .orderBy("first_purchase")
        .show(80, truncate=False)
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_corrections")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    corrections = raw_sources.corrections(spark, dataset).cache()
    print_correction_list(corrections)

    lines = order_lines_with_purchases(spark, dataset)
    windows = promotion_per_line(spark, dataset, lines)
    lines = classify_lines(lines, windows, corrections)

    print_corrections_against_lines(corrections, lines)
    print_corrected_lines(lines)
    print_lines_by_class(lines)
    missing = F.col("line_class").startswith("3")
    print_missing_by_month(lines, missing)
    print_promo_code_presence(lines)
    print_promotion_revenue(lines, missing)
    spark.stop()


if __name__ == "__main__":
    main()
