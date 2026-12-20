"""Detection queries for large quantities, large lines and free items.

  1. order lines by quantity band, with their share of lines and revenue;
  2. customers by units bought: how concentrated large quantities are;
  3. the largest lines by revenue;
  4. per promotion: the share of revenue from its largest line, and from
     lines of more than BULK_QUANTITY units;
  5. free (zero-price) lines: products, channel, and whether the order holds
     paid lines too;
  6. lines whose discount is larger than their list amount (negative revenue);
  7. the largest buyer against everyone else: share of revenue, orders per
     hour inside and outside promotion windows, activity per month, and
     events per purchase.

Order lines are counted after removing duplicate copies (F-02). Lines are
placed in promotion windows by their true time: the purchase event time,
which corrects the app shift of F-05. Revenue is the analyst's definition;
sections 1 to 4 leave out cancelled lines.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/quantities.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402
from promotion_windows import lines_in_promotion_windows  # noqa: E402

BULK_QUANTITY = 10
LARGEST_BUYER = 100001  # found by section 2


def customer_numbers(spark: SparkSession, dataset: str):
    """customer number per order, from both export variants (F-07)."""
    v1 = raw_sources.orders_v1(spark, dataset).select("order_id", F.col("customer_id").alias("customer"))
    v2 = raw_sources.orders_v2(spark, dataset).select(
        "order_id", F.regexp_extract("customer_id", r"^C(\d{7})$", 1).cast("long").alias("customer")
    )
    return v1.unionByName(v2).dropDuplicates(["order_id"])


def read_lines(spark: SparkSession, dataset: str) -> tuple[DataFrame, DataFrame]:
    """Order lines with true time, customer, product and revenue; and the products."""
    purchases = (
        raw_sources.clickstream_legacy(spark, dataset)
        .select("event_type", "order_id", "event_ts")
        .unionByName(
            raw_sources.clickstream_platform(spark, dataset).select(
                "event_type", "order_id", F.col("event_ts").cast("timestamp_ntz").alias("event_ts")
            )
        )
        .filter("event_type = 'purchase'")
        .groupBy("order_id")
        .agg(F.min("event_ts").alias("true_ts"))
    )
    products = raw_sources.products(spark, dataset)
    lines = (
        cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
        .join(purchases, "order_id", "left")
        .join(customer_numbers(spark, dataset), "order_id", "left")
        .join(F.broadcast(products.select("product_id", "product_name", "category")), "product_id", "left")
        .withColumn("revenue", cleaning.line_revenue_ghs())
        .cache()
    )
    return lines, products


def print_quantity_bands(sold: DataFrame, total_revenue: float) -> None:
    print("\n=== 1. order lines by quantity (cancelled lines left out)")
    quantity = F.col("quantity")
    band = (
        F.when(quantity <= 0, "0 zero or negative")
        .when(quantity <= 3, F.concat(F.lit("1 "), quantity.cast("string")))
        .when(quantity <= 5, "2 4 to 5")
        .when(quantity <= 10, "3 6 to 10")
        .when(quantity <= 20, "4 11 to 20")
        .when(quantity <= 50, "5 21 to 50")
        .otherwise("6 more than 50")
    )
    (
        sold.groupBy(band.alias("quantity"))
        .agg(
            F.count(F.lit(1)).alias("lines"),
            F.min("quantity").alias("min_qty"),
            F.max("quantity").alias("max_qty"),
            F.round(F.sum("revenue"), 2).alias("revenue_ghs"),
            F.round(F.sum("revenue") / F.lit(total_revenue) * 100, 2).alias("revenue_pct"),
        )
        .orderBy("quantity")
        .show(truncate=False)
    )


def print_customers_by_units(sold: DataFrame) -> None:
    print("=== 2. customers by units bought (cancelled lines left out)")
    quantity = F.col("quantity")
    per_customer = sold.groupBy("customer").agg(
        F.sum("quantity").alias("units"),
        F.countDistinct("order_id").alias("orders"),
        F.sum((quantity > BULK_QUANTITY).cast("int")).alias("bulk_lines"),
        F.round(F.sum("revenue"), 2).alias("revenue_ghs"),
    )
    customers_with_bulk = per_customer.filter("bulk_lines > 0")
    print(
        f"customers: {per_customer.count()}, with at least one line of more than "
        f"{BULK_QUANTITY} units: {customers_with_bulk.count()}"
    )
    per_customer.orderBy(F.desc("units"), "customer").show(15, truncate=False)


def print_largest_lines(sold: DataFrame) -> None:
    print("=== 3. the 15 largest lines by revenue (cancelled lines left out)")
    (
        sold.orderBy(F.desc("revenue"), "order_id", "line_no")
        .select(
            "order_id",
            "line_no",
            "customer",
            "product_name",
            "category",
            "quantity",
            "unit_price_ghs",
            "discount_ghs",
            F.round("revenue", 2).alias("revenue"),
            "channel",
            "status",
            "true_ts",
        )
        .show(15, truncate=False)
    )


def print_promotion_concentration(
    spark: SparkSession, dataset: str, sold: DataFrame, products: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Section 4; returns the promotions and the lines in their windows for section 7."""
    print(
        f"=== 4. promotions: revenue from the largest line and from lines of more than {BULK_QUANTITY} units"
    )
    quantity = F.col("quantity")
    promotions = raw_sources.promotions(spark, dataset)
    in_window = lines_in_promotion_windows(
        sold.drop("category").withColumn("order_ts", F.col("true_ts")), products, promotions
    )
    (
        in_window.groupBy("promotion_code")
        .agg(
            F.min("starts_at_local").alias("starts"),
            F.round(F.sum("revenue"), 2).alias("revenue"),
            F.round(F.max("revenue"), 2).alias("largest_line"),
            F.max_by("product_name", "revenue").alias("largest_line_product"),
            F.max_by("quantity", "revenue").alias("largest_line_qty"),
            F.round(F.sum(F.when(quantity > BULK_QUANTITY, F.col("revenue"))), 2).alias("bulk_revenue"),
        )
        .na.fill(0, ["bulk_revenue"])
        .withColumn("largest_line_pct", F.round(F.col("largest_line") / F.col("revenue") * 100, 1))
        .withColumn("bulk_pct", F.round(F.col("bulk_revenue") / F.col("revenue") * 100, 1))
        .orderBy(F.desc("largest_line_pct"), "promotion_code")
        .show(80, truncate=False)
    )
    return promotions, in_window


def print_free_lines(lines: DataFrame) -> None:
    print("=== 5. free lines (unit price 0), all statuses")
    free = lines.filter("unit_price_ghs = 0")
    paid_in_order = (
        lines.filter("unit_price_ghs > 0")
        .select("order_id")
        .distinct()
        .withColumn("order_has_paid_lines", F.lit(True))
    )
    free = free.join(paid_in_order, "order_id", "left").na.fill(False, ["order_has_paid_lines"])
    (
        free.groupBy("order_has_paid_lines", "channel")
        .agg(
            F.count(F.lit(1)).alias("lines"),
            F.sum("quantity").alias("units"),
            F.sum((F.col("discount_ghs") > 0).cast("int")).alias("with_discount"),
            F.countDistinct("product_id").alias("products"),
        )
        .orderBy("order_has_paid_lines", "channel")
        .show(truncate=False)
    )
    (
        free.groupBy("product_id", "product_name", "category")
        .agg(F.count(F.lit(1)).alias("free_lines"))
        .join(
            lines.filter("unit_price_ghs > 0")
            .groupBy("product_id")
            .agg(F.count(F.lit(1)).alias("paid_lines")),
            "product_id",
            "left",
        )
        .orderBy(F.desc("free_lines"), "product_id")
        .show(15, truncate=False)
    )


def print_negative_revenue_lines(lines: DataFrame) -> None:
    print("=== 6. lines whose discount is larger than their list amount (all statuses)")
    (
        lines.filter(F.col("discount_ghs") > F.col("quantity") * F.col("unit_price_ghs"))
        .groupBy("status")
        .agg(F.count(F.lit(1)).alias("lines"), F.round(F.sum("revenue"), 2).alias("revenue"))
        .show(truncate=False)
    )


def print_largest_buyer_share(sold: DataFrame, in_window: DataFrame, account: Column) -> None:
    print(f"=== 7a. customer {LARGEST_BUYER}: share of revenue (cancelled lines left out)")
    lines_in_any = in_window.select("order_id", "line_no").distinct().withColumn("in_promotion", F.lit(True))
    shares = (
        sold.join(lines_in_any, ["order_id", "line_no"], "left")
        .na.fill(False, ["in_promotion"])
        .groupBy(account.alias("account"))
        .agg(
            F.round(F.sum("revenue"), 2).alias("revenue_all"),
            F.round(F.sum(F.when(F.col("in_promotion"), F.col("revenue"))), 2).alias("revenue_in_promotions"),
        )
    )
    totals = shares.agg(F.sum("revenue_all").alias("t_all"), F.sum("revenue_in_promotions").alias("t_promo"))
    (
        shares.crossJoin(totals)
        .withColumn("share_all_pct", F.round(F.col("revenue_all") / F.col("t_all") * 100, 1))
        .withColumn(
            "share_in_promotions_pct", F.round(F.col("revenue_in_promotions") / F.col("t_promo") * 100, 1)
        )
        .drop("t_all", "t_promo")
        .orderBy("account")
        .show(truncate=False)
    )


def print_orders_per_hour(promotions: DataFrame, lines: DataFrame, sold: DataFrame, account: Column) -> None:
    print("=== 7b. orders per hour inside and outside promotion windows (any category)")
    window_minutes = (
        promotions.select(
            F.explode(
                F.sequence(
                    "starts_at_local",
                    F.col("ends_at_local") - F.expr("INTERVAL 1 MINUTE"),
                    F.expr("INTERVAL 1 MINUTE"),
                )
            ).alias("minute")
        )
        .distinct()
        .withColumn("in_window", F.lit(True))
    )
    hours_in = window_minutes.count() / 60
    first_ts, last_ts = lines.agg(F.min("true_ts"), F.max("true_ts")).first()
    hours_all = (last_ts - first_ts).total_seconds() / 3600
    print(f"hours inside promotion windows: {hours_in:.0f} of {hours_all:.0f}")
    orders = (
        sold.groupBy("order_id")
        .agg(F.first("customer").alias("customer"), F.first("true_ts").alias("true_ts"))
        .withColumn("minute", F.date_trunc("minute", "true_ts"))
        .join(F.broadcast(window_minutes), "minute", "left")
        .na.fill(False, ["in_window"])
    )
    (
        orders.groupBy(account.alias("account"))
        .agg(
            F.sum(F.col("in_window").cast("int")).alias("orders_inside"),
            F.sum((~F.col("in_window")).cast("int")).alias("orders_outside"),
        )
        .withColumn("per_hour_inside", F.round(F.col("orders_inside") / F.lit(hours_in), 2))
        .withColumn("per_hour_outside", F.round(F.col("orders_outside") / F.lit(hours_all - hours_in), 2))
        .withColumn("inside_vs_outside", F.round(F.col("per_hour_inside") / F.col("per_hour_outside"), 2))
        .orderBy("account")
        .show(truncate=False)
    )


def print_largest_buyer_months(sold: DataFrame) -> None:
    print(f"=== 7c. customer {LARGEST_BUYER}: orders and units per month (cancelled lines left out)")
    (
        sold.filter(F.col("customer") == LARGEST_BUYER)
        .groupBy(F.date_format("true_ts", "yyyy-MM").alias("month"))
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units"),
            F.round(F.avg("quantity"), 1).alias("avg_qty_per_line"),
        )
        .orderBy("month")
        .show(30, truncate=False)
    )


def shopper_events(spark: SparkSession, dataset: str) -> DataFrame:
    """Events of logged-in customers from both platforms, one row per event."""
    return (
        raw_sources.clickstream_legacy(spark, dataset)
        .select(
            "event_id",
            "session_id",
            "customer_id",
            F.when(F.col("event_type") == "page_view", "view")
            .when(F.col("event_type") == "cart_add", "add_to_cart")
            .otherwise(F.col("event_type"))
            .alias("event_type"),
        )
        .unionByName(
            raw_sources.clickstream_platform(spark, dataset).select(
                "event_id", "session_id", "customer_id", "event_type"
            )
        )
        .filter("customer_id > 0")
        .dropDuplicates(["event_id"])
        .withColumn("customer", F.col("customer_id"))
    )


def print_events_per_purchase(spark: SparkSession, dataset: str, account: Column) -> None:
    print(f"=== 7d. shopper behaviour: events per purchase, customer {LARGEST_BUYER} against everyone else")
    behaviour = shopper_events(spark, dataset)
    (
        behaviour.groupBy(account.alias("account"))
        .agg(
            F.countDistinct("customer").alias("customers"),
            F.countDistinct("session_id").alias("sessions"),
            *[
                F.sum((F.col("event_type") == event_type).cast("int")).alias(event_type)
                for event_type in ("view", "add_to_cart", "search", "wishlist", "purchase")
            ],
        )
        .withColumn("views_per_purchase", F.round(F.col("view") / F.col("purchase"), 2))
        .withColumn("cart_adds_per_purchase", F.round(F.col("add_to_cart") / F.col("purchase"), 2))
        .withColumn(
            "events_per_session",
            F.round(
                (
                    F.col("view")
                    + F.col("add_to_cart")
                    + F.col("search")
                    + F.col("wishlist")
                    + F.col("purchase")
                )
                / F.col("sessions"),
                1,
            ),
        )
        .orderBy("account")
        .show(truncate=False)
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_quantities")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    lines, products = read_lines(spark, dataset)
    sold = lines.filter("status != 'cancelled'")
    total_revenue = sold.agg(F.sum("revenue")).first()[0]

    print_quantity_bands(sold, total_revenue)
    print_customers_by_units(sold)
    print_largest_lines(sold)
    promotions, in_window = print_promotion_concentration(spark, dataset, sold, products)
    print_free_lines(lines)
    print_negative_revenue_lines(lines)

    account = F.when(F.col("customer") == LARGEST_BUYER, f"customer {LARGEST_BUYER}").otherwise(
        "everyone else"
    )

    print_largest_buyer_share(sold, in_window, account)
    print_orders_per_hour(promotions, lines, sold, account)
    print_largest_buyer_months(sold)
    print_events_per_purchase(spark, dataset, account)
    spark.stop()


if __name__ == "__main__":
    main()
