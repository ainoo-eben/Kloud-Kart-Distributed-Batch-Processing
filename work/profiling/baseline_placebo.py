"""Placebo test for the definition of "comparable ordinary days".

A promotion's lift is its window divided by the same window on comparable
ordinary days. To choose how to pick those days, each candidate definition
is applied to placebo windows: the same hours and category as a real
promotion, moved by whole weeks to times with no promotion. Nothing happened
in a placebo window, so a good definition reports a lift close to 0 with
little spread.

Definitions compared, all on the same clock hours and category, leaving out
any day whose hours overlap a promotion window, 12 and 13 July 2025 (F-08),
and days outside the two years:
  A        the same weekday in the 4 weeks before (mean)
  B        the same weekday in the 4 weeks before and the 4 after (mean)
  B median as B, with the median instead of the mean
  C        every day within 14 days either side (mean)

Measures, each per category and hour:
  orders              orders with a line in the category, all buyers
  revenue_all_retail  line revenue of every status, without the largest buyer (F-09)
  revenue_dlv_retail  delivered line revenue only, without the largest buyer
  revenue_all_total   line revenue of every status, all buyers

Times are true times (purchase event, F-05); duplicate copies are removed
(F-02). Spark reduces the history to sales per category and hour; the test
itself runs on that small table in plain Python.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/baseline_placebo.py <dataset>
"""

import statistics
import sys
from collections import defaultdict
from collections.abc import Callable
from datetime import date, datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402

LARGEST_BUYER = 100001  # F-09
HISTORY_START = datetime(2024, 10, 1)
HISTORY_END = datetime(2026, 10, 1)
DARK_DAYS = {date(2025, 7, 12), date(2025, 7, 13)}  # F-08
PLACEBO_WEEKS = [weeks for weeks in range(-10, 11) if abs(weeks) >= 5]
MEASURES = ["orders", "revenue_all_retail", "revenue_dlv_retail", "revenue_all_total"]
METHODS = ["A", "B", "B median", "C"]
MIN_DAYS = 2


def hourly_sales(spark: SparkSession, dataset: str):
    """{(category, hour): {measure: value}} for the whole history."""
    purchases = (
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
    categories = raw_sources.products(spark, dataset).select("product_id", "category")
    lines = (
        cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
        .join(purchases, "order_id")
        .join(F.broadcast(categories), "product_id")
        .withColumn("revenue", cleaning.line_revenue_ghs().cast("double"))
        .withColumn("retail", F.col("customer") != LARGEST_BUYER)
    )
    rows = (
        lines.groupBy("category", F.date_trunc("hour", "true_ts").alias("hour"))
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum(F.when(F.col("retail"), F.col("revenue")).otherwise(0)).alias("revenue_all_retail"),
            F.sum(
                F.when(F.col("retail") & (F.col("status") == "delivered"), F.col("revenue")).otherwise(0)
            ).alias("revenue_dlv_retail"),
            F.sum("revenue").alias("revenue_all_total"),
        )
        .collect()
    )
    return {
        (row["category"], row["hour"]): {measure: float(row[measure]) for measure in MEASURES} for row in rows
    }


def window_hours(start, hours):
    return [start + timedelta(hours=offset) for offset in range(hours)]


def summary(rows, method, measure):
    values = sorted(
        row["lifts"][method][measure] for row in rows if row["lifts"][method][measure] is not None
    )
    absolute = sorted(abs(lift) for lift in values)
    return (
        len(values),
        statistics.mean(values) * 100,
        statistics.median(values) * 100,
        statistics.mean(absolute) * 100,
        absolute[int(0.9 * (len(absolute) - 1))] * 100,
        sum(absolute_lift <= 0.10 for absolute_lift in absolute) / len(absolute) * 100,
    )


def promotion_hours(promotions: list) -> set:
    promo_hours = set()
    for _, _, start, end in promotions:
        hour = start
        while hour < end:
            promo_hours.add(hour)
            hour += timedelta(hours=1)
    return promo_hours


def lift_measures(sales: dict, all_categories: list, promo_hours: set) -> tuple[Callable, Callable]:
    """The window check and the lift calculation, bound to the hourly sales and the promotion hours."""

    def usable(start, hours):
        window = window_hours(start, hours)
        return (
            window[0] >= HISTORY_START
            and window[-1] < HISTORY_END
            and not any(hour in promo_hours or hour.date() in DARK_DAYS for hour in window)
        )

    def value(category, start, hours):
        cats = all_categories if category == "ALL" else [category]
        totals = dict.fromkeys(MEASURES, 0.0)
        for hour in window_hours(start, hours):
            for cat in cats:
                for measure, amount in sales.get((cat, hour), {}).items():
                    totals[measure] += amount
        return totals

    def baseline(method, category, start, hours):
        if method == "A":
            offsets = [-7 * j for j in range(1, 5)]
        elif method in ("B", "B median"):
            offsets = [7 * j for j in range(-4, 5) if j]
        else:
            offsets = [offset for offset in range(-14, 15) if offset]
        days = [start + timedelta(days=offset) for offset in offsets]
        values = [value(category, day, hours) for day in days if usable(day, hours)]
        if len(values) < MIN_DAYS:
            return None
        pick = statistics.median if method == "B median" else statistics.mean
        return {measure: pick([day_totals[measure] for day_totals in values]) for measure in MEASURES}

    def lifts(category, start, hours):
        actual = value(category, start, hours)
        result = {}
        for method in METHODS:
            base = baseline(method, category, start, hours)
            if base is None:
                return None
            result[method] = {
                measure: (actual[measure] / base[measure] - 1) if base[measure] else None
                for measure in MEASURES
            }
        return result

    return usable, lifts


def placebo_windows(promotions: list, usable: Callable, lifts: Callable) -> list:
    placebos = []
    for code, category, start, end in promotions:
        hours = int((end - start) / timedelta(hours=1))
        for weeks in PLACEBO_WEEKS:
            moved = start + timedelta(weeks=weeks)
            if usable(moved, hours):
                result = lifts(category, moved, hours)
                if result:
                    last_day = (moved.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
                    placebos.append(
                        {
                            "code": code,
                            "start": moved,
                            "late_month": moved.day > last_day.day - 5,
                            "lifts": result,
                        }
                    )
    print(
        f"placebo windows: {len(placebos)} from {len(promotions)} promotions "
        f"(moved by 5 to 10 weeks either way, all methods with at least {MIN_DAYS} comparison days)"
    )
    return placebos


def print_placebo_lifts(placebos: list) -> None:
    header = (
        f"{'measure':<20} {'method':<9} {'n':>5} {'mean %':>8} {'median %':>9} "
        f"{'mean |x| %':>11} {'p90 |x| %':>10} {'within 10%':>11}"
    )
    print("\n=== 1. placebo lift by definition (0 is perfect; p90 |x| is the margin of error)")
    print(header)
    for measure in MEASURES:
        for method in METHODS:
            count, mean, median, mean_abs, p90, within = summary(placebos, method, measure)
            print(
                f"{measure:<20} {method:<9} {count:>5} {mean:>8.2f} {median:>9.2f} {mean_abs:>11.2f} "
                f"{p90:>10.2f} {within:>10.1f}%"
            )


def print_late_month_bias(placebos: list) -> None:
    print("\n=== 2. placebo bias in the last 5 days of a month against the rest (F-04)")
    print(
        f"{'measure':<20} {'method':<9} {'late n':>7} {'late mean %':>12} {'other n':>8} {'other mean %':>13}"
    )
    for measure in ["revenue_all_retail", "revenue_dlv_retail"]:
        for method in METHODS:
            late = summary([placebo for placebo in placebos if placebo["late_month"]], method, measure)
            other = summary([placebo for placebo in placebos if not placebo["late_month"]], method, measure)
            print(f"{measure:<20} {method:<9} {late[0]:>7} {late[1]:>12.2f} {other[0]:>8} {other[1]:>13.2f}")


def print_real_promotions(promotions: list, lifts: Callable) -> None:
    print("\n=== 3. real promotions: lift in revenue_all_retail under each definition")
    print(
        f"{'promotion':<11} {'start':<17} "
        + " ".join(f"{method:>9}" for method in METHODS)
        + "   largest gap"
    )
    by_promotion = defaultdict(dict)
    for code, category, start, end in sorted(promotions, key=lambda promotion: promotion[2]):
        hours = int((end - start) / timedelta(hours=1))
        result = lifts(category, start, hours)
        if result is None:
            print(f"{code:<11} {start:%Y-%m-%d %H:%M}  too few comparison days")
            continue
        values = [result[method]["revenue_all_retail"] * 100 for method in METHODS]
        by_promotion[code] = values
        print(
            f"{code:<11} {start:%Y-%m-%d %H:%M} "
            + " ".join(f"{lift:>9.1f}" for lift in values)
            + f"   {max(values) - min(values):>8.1f}"
        )
    signs = sum(
        1 for promotion_lifts in by_promotion.values() if min(promotion_lifts) < 0 < max(promotion_lifts)
    )
    print(
        f"\npromotions where the definitions disagree on the sign of the lift: {signs} of {len(by_promotion)}"
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_baseline_placebo")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    sales = hourly_sales(spark, dataset)
    all_categories = sorted({category for category, _ in sales})
    promotions = [
        (row["promo_code"], row["category"], row["starts_at_local"], row["ends_at_local"])
        for row in raw_sources.promotions(spark, dataset).collect()
    ]
    spark.stop()

    off_hour = [
        promotion[0]
        for promotion in promotions
        if promotion[2].minute or promotion[2].second or (promotion[3] - promotion[2]) % timedelta(hours=1)
    ]
    print(f"\nhourly rows: {len(sales):,}; categories: {', '.join(all_categories)}")
    print(f"promotions not on whole hours: {len(off_hour)} {off_hour}")

    promo_hours = promotion_hours(promotions)
    usable, lifts = lift_measures(sales, all_categories, promo_hours)
    placebos = placebo_windows(promotions, usable, lifts)
    print_placebo_lifts(placebos)
    print_late_month_bias(placebos)
    print_real_promotions(promotions, lifts)


if __name__ == "__main__":
    main()
