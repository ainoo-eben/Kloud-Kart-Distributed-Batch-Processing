"""Detection queries for returned and cancelled lines, inside and outside promotions.

Whether returned lines count as revenue is a definition to decide. It matters
most if promotion buyers return or cancel more than other buyers, because
then counting them flatters promotions. Every status is shown separately:

  1. all lines by status: lines and revenue;
  2. inside and outside promotion windows, by buyer (retail or the largest
     buyer of F-09) and status, with returned and cancelled rates;
  3. the same rates per category, inside and outside promotion windows, so a
     category's own return rate is not mistaken for a promotion effect;
  4. per promotion: revenue by status, and its returned and cancelled rates
     beside its category's rates outside promotions.

Rates are shares of final-status revenue (delivered, returned, cancelled):
pending lines have no outcome yet (F-04) and are shown on their own. A line
is inside a promotion when its true time (the purchase event time, which
corrects F-05) falls in the window and its product matches the promotion's
category. Duplicate copies are removed (F-02, F-03); Finance's corrections
(F-06) are not applied. Revenue is the analyst's line revenue.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/returns.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402
from promotion_windows import lines_in_promotion_windows  # noqa: E402

LARGEST_BUYER = 100001  # F-09
STATUSES = ["delivered", "returned", "cancelled", "pending"]


def revenue_by_status():
    """Revenue per status as columns, plus returned and cancelled rates of final-status revenue."""
    return [
        F.round(F.sum(F.when(F.col("status") == status, F.col("revenue"))), 2).alias(status)
        for status in STATUSES
    ]


def with_rates(frame):
    final = (
        F.coalesce(F.col("delivered"), F.lit(0))
        + F.coalesce(F.col("returned"), F.lit(0))
        + F.coalesce(F.col("cancelled"), F.lit(0))
    )
    return frame.withColumn("returned_pct", F.round(F.col("returned") / final * 100, 2)).withColumn(
        "cancelled_pct", F.round(F.col("cancelled") / final * 100, 2)
    )


def purchase_times(spark: SparkSession, dataset: str) -> DataFrame:
    # F-07: the purchase event carries the same customer as the order, as a number.
    return (
        raw_sources.clickstream_legacy(spark, dataset)
        .select("event_id", "event_type", "order_id", "customer_id", "event_ts")
        .unionByName(
            raw_sources.clickstream_platform(spark, dataset).select(
                "event_id",
                "event_type",
                "order_id",
                "customer_id",
                F.col("event_ts").cast("timestamp_ntz").alias("event_ts"),
            )
        )
        .filter("event_type = 'purchase'")
        .dropDuplicates(["event_id"])
        .groupBy("order_id")
        .agg(F.min("event_ts").alias("true_ts"), F.max("customer_id").alias("customer"))
    )


def load_lines(spark: SparkSession, dataset: str, purchases: DataFrame) -> DataFrame:
    products = raw_sources.products(spark, dataset)
    promotions = raw_sources.promotions(spark, dataset)
    lines = (
        cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
        .join(purchases, "order_id", "left")
        .join(F.broadcast(products.select("product_id", "category")), "product_id", "left")
        .withColumn("revenue", cleaning.line_revenue_ghs())
        .withColumn(
            "buyer",
            F.when(F.col("customer") == LARGEST_BUYER, f"customer {LARGEST_BUYER}").otherwise("retail"),
        )
    )
    in_window = (
        lines_in_promotion_windows(
            lines.select("order_id", "line_no", "product_id", F.col("true_ts").alias("order_ts")),
            products,
            promotions,
        )
        .groupBy("order_id", "line_no")
        .agg(F.min("promotion_code").alias("promotion_code"))
    )
    return (
        lines.join(in_window, ["order_id", "line_no"], "left")
        .withColumn("in_promotion", F.col("promotion_code").isNotNull())
        .cache()
    )


def print_lines_by_status(lines: DataFrame) -> None:
    print("\n=== 1. all lines by status")
    total = lines.agg(F.sum("revenue")).first()[0]
    (
        lines.groupBy("status")
        .agg(F.count(F.lit(1)).alias("lines"), F.round(F.sum("revenue"), 2).alias("revenue"))
        .withColumn("revenue_pct", F.round(F.col("revenue") / F.lit(total) * 100, 2))
        .orderBy("status")
        .show(truncate=False)
    )


def print_status_by_buyer(lines: DataFrame) -> None:
    print("=== 2. revenue by status, inside and outside promotion windows, by buyer")
    with_rates(
        lines.groupBy("buyer", "in_promotion").agg(F.count(F.lit(1)).alias("lines"), *revenue_by_status())
    ).orderBy("buyer", "in_promotion").show(truncate=False)


def print_rates_by_category(lines: DataFrame) -> DataFrame:
    print("=== 3. returned and cancelled rates by category, inside and outside promotion windows")
    by_category = with_rates(lines.groupBy("category", "in_promotion").agg(*revenue_by_status()))
    (
        by_category.groupBy("category")
        .pivot("in_promotion", [False, True])
        .agg(F.first("returned_pct").alias("returned_pct"), F.first("cancelled_pct").alias("cancelled_pct"))
        .withColumnsRenamed(
            {
                "false_returned_pct": "returned_pct_outside",
                "true_returned_pct": "returned_pct_inside",
                "false_cancelled_pct": "cancelled_pct_outside",
                "true_cancelled_pct": "cancelled_pct_inside",
            }
        )
        .orderBy("category")
        .show(truncate=False)
    )
    return by_category


def print_promotion_rates(lines: DataFrame, by_category: DataFrame) -> None:
    print("=== 4. promotions: revenue by status, against the category's rates outside promotions")
    outside = by_category.filter("NOT in_promotion").select(
        F.col("category").alias("product_category"),
        F.col("returned_pct").alias("category_returned_pct_outside"),
        F.col("cancelled_pct").alias("category_cancelled_pct_outside"),
    )
    per_promotion = with_rates(
        lines.filter("in_promotion")
        .groupBy("promotion_code", "category")
        .agg(*revenue_by_status())
        .na.fill(0, STATUSES)
    )
    show_promotion_rates(per_promotion, outside)


def show_promotion_rates(per_promotion: DataFrame, outside: DataFrame) -> None:
    (
        per_promotion.join(outside, per_promotion.category == outside.product_category, "left")
        .groupBy("promotion_code")
        .agg(
            *[F.round(F.sum(status), 2).alias(status) for status in STATUSES],
            F.round(
                F.sum("returned") / (F.sum("delivered") + F.sum("returned") + F.sum("cancelled")) * 100, 2
            ).alias("returned_pct"),
            F.round(
                F.sum("cancelled") / (F.sum("delivered") + F.sum("returned") + F.sum("cancelled")) * 100, 2
            ).alias("cancelled_pct"),
            # expected rates if the promotion's lines returned and cancelled at their
            # categories' rates outside promotions, weighted by final-status revenue
            F.round(
                F.sum(
                    F.col("category_returned_pct_outside")
                    * (F.col("delivered") + F.col("returned") + F.col("cancelled"))
                )
                / F.sum(F.col("delivered") + F.col("returned") + F.col("cancelled")),
                2,
            ).alias("expected_returned_pct"),
            F.round(
                F.sum(
                    F.col("category_cancelled_pct_outside")
                    * (F.col("delivered") + F.col("returned") + F.col("cancelled"))
                )
                / F.sum(F.col("delivered") + F.col("returned") + F.col("cancelled")),
                2,
            ).alias("expected_cancelled_pct"),
        )
        .orderBy("promotion_code")
        .show(80, truncate=False)
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_returns")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    lines = load_lines(spark, dataset, purchase_times(spark, dataset))
    print(f"\nlines without a purchase event: {lines.filter('true_ts IS NULL').count()}")

    print_lines_by_status(lines)
    print_status_by_buyer(lines)
    by_category = print_rates_by_category(lines)
    print_promotion_rates(lines, by_category)
    spark.stop()


if __name__ == "__main__":
    main()
