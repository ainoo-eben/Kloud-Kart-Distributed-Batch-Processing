"""Why some promotions' revenue lift is far larger than their order lift.

FS2608B (Appliances) has retail orders 36 times its comparison days' mean but
retail revenue 148 times: revenue per order is about four times higher in the
window. This decomposes every promotion's retail revenue, in its window and
on its comparison days (the table's own days, per day), into:

    revenue = orders x lines per order x units per line x price per unit - discount

and adds the share of revenue from the promotion's hero product. It checks:

  1. the ratio of revenue lift to order lift against the hero product's list
     price: if shoppers buy the hero product, an expensive hero lifts revenue
     far more than orders;
  2. the price paid per unit against the catalogue's list price, in the window
     and on comparison days, so a price glitch cannot be the cause (free gifts,
     priced 0, are counted apart: "Looked wrong, is not wrong" in
     data_findings.md);
  3. the order lift against the purchase-event lift: the clickstream is a
     separate source from the order exports, so the two should agree if the
     window's orders are real.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/large_lifts.py <dataset>
"""

import statistics
import sys
from pathlib import Path

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import lake_tables  # noqa: E402  (jobs/ is not a package; added to the path above)
import promotion_performance as pp  # noqa: E402

DETAIL = 6  # promotions shown in full, by largest ratio of revenue lift to order lift


def window_and_comparison_hours(promotions: DataFrame, per_day: DataFrame) -> tuple[DataFrame, DataFrame]:
    # The hours of each promotion's window (offset 0) and of its usable comparison days.
    days = per_day.filter((F.col("offset_days") == 0) | ~F.col("blocked")).select(
        F.col("window_id").alias("promo_code"), "offset_days"
    )
    hours = (
        pp.window_hours(promotions)
        .select(
            "promo_code",
            F.col("category").alias("promo_category"),
            "hero_product_id",
            "starts_at",
            F.explode(F.sequence(F.lit(0), F.col("hours") - 1)).alias("hour_offset"),
        )
        .join(days, "promo_code")
        .select(
            "promo_code",
            "promo_category",
            "hero_product_id",
            (F.col("offset_days") == 0).alias("in_window"),
            F.expr("timestampadd(HOUR, offset_days * 24 + hour_offset, starts_at)").alias("hour"),
        )
    )
    comparison_days = days.groupBy("promo_code").agg((F.count(F.lit(1)) - 1).alias("comparison_days"))
    return hours, comparison_days


def summarise_lines(
    inputs: pp.Inputs, hours: DataFrame, comparison_days: DataFrame, products: DataFrame
) -> list[Row]:
    # An order line's own promo_code (the code the shopper entered) is not the promotion's.
    lines = (
        inputs.lines.filter(~F.col("large_buyer"))
        .drop("promo_code")
        .withColumn("hour", F.date_trunc("hour", "order_ts"))
        .join(F.broadcast(hours), "hour")
        .filter((F.col("promo_category") == "ALL") | (F.col("promo_category") == F.col("category")))
        .join(F.broadcast(products), "product_id")
    )
    hero = F.col("product_id") == F.col("hero_product_id")
    return (
        lines.groupBy("promo_code", "in_window")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.count(F.lit(1)).alias("lines"),
            F.sum("quantity").alias("units"),
            F.sum(F.col("quantity") * F.col("unit_price_ghs")).alias("list_amount"),
            F.sum("discount_ghs").alias("discount"),
            F.sum("revenue").alias("revenue"),
            F.sum(F.when(hero, F.col("revenue")).otherwise(0)).alias("hero_revenue"),
            F.sum((F.col("unit_price_ghs") == 0).cast("int")).alias("free_gifts"),
            F.sum(
                ((F.col("unit_price_ghs") != F.col("list_price_ghs")) & (F.col("unit_price_ghs") != 0)).cast(
                    "int"
                )
            ).alias("off_list_price"),
        )
        .join(comparison_days, "promo_code")
        .collect()
    )


def decompose(sides: dict, table: dict, hero_price: dict) -> list[dict]:
    def per_day_value(row, field: str, days_count: int) -> float:
        return float(row[field] or 0) / days_count if days_count else 0.0

    results = []
    for code, by_side in sides.items():
        window, base = by_side.get(True), by_side.get(False)
        if window is None or base is None or not base.comparison_days:
            continue
        comparison_day_count = base.comparison_days
        orders_lift = window.orders / per_day_value(base, "orders", comparison_day_count) - 1
        revenue_lift = float(window.revenue) / per_day_value(base, "revenue", comparison_day_count) - 1
        results.append(
            {
                "code": code,
                "category": table[code].category,
                "hero_price": hero_price[code][1],
                "orders_lift": orders_lift,
                "revenue_lift": revenue_lift,
                "ratio": (1 + revenue_lift) / (1 + orders_lift),
                "purchases_lift": table[code].purchases_lift,
                "window": window,
                "base": base,
                "comparison_days": comparison_day_count,
                "table_orders_lift": table[code].retail_orders_lift,
                "table_revenue_lift": table[code].retail_revenue_lift,
            }
        )
    return results


def print_agreement(dataset: str, results: list[dict]) -> None:
    print(f"dataset {dataset}: {len(results)} promotions decomposed (retail lines)")
    agree = sum(
        abs(result["orders_lift"] - result["table_orders_lift"]) < 1e-9
        and abs(result["revenue_lift"] - result["table_revenue_lift"]) < 1e-9
        for result in results
    )
    print(f"lifts recomputed here equal the table's for {agree} of {len(results)} promotions")


def print_ratio_by_hero_price(results: list[dict]) -> None:
    print("\n=== 1. revenue lift against order lift, by the hero product's list price")
    print(f"{'hero list price (GHS)':<24} {'promotions':>10} {'median (1+revenue lift)/(1+order lift)':>40}")
    for low, high in ((0, 500), (500, 2000), (2000, 5000), (5000, 10_000)):
        group = [
            result["ratio"]
            for result in results
            if result["hero_price"] is not None and low <= float(result["hero_price"]) < high
        ]
        if group:
            print(f"{f'{low:,} to {high:,}':<24} {len(group):>10} {statistics.median(group):>40.2f}")
    no_hero = [result["ratio"] for result in results if result["hero_price"] is None]
    if no_hero:
        print(f"{'no hero product':<24} {len(no_hero):>10} {statistics.median(no_hero):>40.2f}")


def print_largest_ratios(results: list[dict]) -> None:
    print(f"\n=== 2. the {DETAIL} largest ratios, window against the mean comparison day")
    print(
        f"{'promotion':<10} {'side':<8} {'orders':>9} {'lines/order':>12} {'units/line':>11} "
        f"{'price/unit':>11} {'discount':>9} {'revenue':>14} {'hero share':>11} {'free gifts':>11} "
        f"{'other off list price':>21}"
    )
    for result in sorted(results, key=lambda result: -result["ratio"])[:DETAIL]:
        for label, row, divisor in (
            ("window", result["window"], 1),
            ("per day", result["base"], result["comparison_days"]),
        ):
            orders = row.orders / divisor
            print(
                f"{result['code']:<10} {label:<8} {orders:>9.1f} {row.lines / row.orders:>12.2f} "
                f"{row.units / row.lines:>11.2f} {float(row.list_amount) / row.units:>11.2f} "
                f"{float(row.discount) / float(row.list_amount):>8.1%} "
                f"{float(row.revenue) / divisor:>14,.2f} "
                f"{float(row.hero_revenue) / float(row.revenue):>10.1%} "
                f"{row.free_gifts:>11} {row.off_list_price:>21}"
            )
        print(
            f"{'':<10} lifts: orders {result['orders_lift']:+.0%}, revenue {result['revenue_lift']:+.0%}, "
            f"purchase events {result['purchases_lift']:+.0%}; hero list price {result['hero_price']} GHS"
        )


def print_off_list_price(sides: dict) -> None:
    print("\n=== 3. lines priced off the catalogue's list price, all promotions")
    every = [side_row for by_side in sides.values() for side_row in by_side.values()]
    total = sum(side_row.lines for side_row in every)
    print(
        f"of {total:,} retail lines in windows and on comparison days: "
        f"{sum(side_row.free_gifts for side_row in every):,} free gifts (price 0), "
        f"{sum(side_row.off_list_price for side_row in every):,} at any other price than the list price"
    )


def print_order_against_purchase_lift(results: list[dict]) -> None:
    print("\n=== 4. order lift against purchase-event lift (separate sources)")
    gaps = [
        (result["code"], (1 + result["orders_lift"]) / (1 + result["purchases_lift"]))
        for result in results
        if result["purchases_lift"] is not None
    ]
    ratios = [gap for _, gap in gaps]
    print(
        f"(1 + order lift) / (1 + purchase-event lift): median {statistics.median(ratios):.2f}, "
        f"range {min(ratios):.2f} to {max(ratios):.2f}, over {len(ratios)} promotions"
    )
    # A purchase event is one product bought, so purchase events grow with orders times lines
    # per order; with the change in lines per order taken out, the two sources should agree.
    adjusted = []
    for result in results:
        if result["purchases_lift"] is None:
            continue
        window_row, base_row = result["window"], result["base"]
        basket = (window_row.lines / window_row.orders) / (base_row.lines / base_row.orders)
        adjusted.append((1 + result["orders_lift"]) * basket / (1 + result["purchases_lift"]))
    print(
        f"the same, times the change in lines per order: median {statistics.median(adjusted):.3f}, "
        f"range {min(adjusted):.3f} to {max(adjusted):.3f}"
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName(f"profile_large_lifts {dataset}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    tables = lake_tables.for_dataset(dataset)

    promotions = spark.table(tables.promotions)
    products = spark.table(tables.products).select("product_id", "list_price_ghs")
    inputs = pp.prepare(
        spark,
        spark.table(tables.events),
        spark.table(tables.hourly_shopper_counts),
        spark.table(tables.order_lines),
    )
    per_day = pp.daily_values(pp.promotion_windows(promotions), inputs, pp.promotion_hours(promotions))
    hours, comparison_days = window_and_comparison_hours(promotions, per_day)
    summary = summarise_lines(inputs, hours, comparison_days, products)
    table = {
        promotion.promo_code: promotion for promotion in spark.table(tables.promotion_performance).collect()
    }
    hero_price = {
        promotion.promo_code: (promotion.hero_product_id, promotion.list_price_ghs)
        for promotion in promotions.join(
            products.withColumnRenamed("product_id", "hero_product_id"), "hero_product_id", "left"
        ).collect()
    }
    spark.stop()

    sides = {}
    for summary_row in summary:
        sides.setdefault(summary_row.promo_code, {})[summary_row.in_window] = summary_row
    results = decompose(sides, table, hero_price)

    print_agreement(dataset, results)
    print_ratio_by_hero_price(results)
    print_largest_ratios(results)
    print_off_list_price(sides)
    print_order_against_purchase_lift(results)


if __name__ == "__main__":
    main()
