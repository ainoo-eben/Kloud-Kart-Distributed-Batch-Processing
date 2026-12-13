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
    spark-submit /home/jovyan/work/profiling/baseline_placebo.py <dataset>
"""

import statistics
import sys
from collections import defaultdict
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
PLACEBO_WEEKS = [w for w in range(-10, 11) if abs(w) >= 5]
MEASURES = ["orders", "revenue_all_retail", "revenue_dlv_retail", "revenue_all_total"]
METHODS = ["A", "B", "B median", "C"]
MIN_DAYS = 2


def hourly_sales(spark: SparkSession, dataset: str):
    """{(category, hour): {measure: value}} for the whole history."""
    purchases = (raw_sources.clickstream_legacy(spark, dataset)
                 .select("event_id", "event_type", "order_id", "customer_id", "event_ts")
                 .unionByName(raw_sources.clickstream_platform(spark, dataset)
                              .select("event_id", "event_type", "order_id", "customer_id",
                                      F.col("event_ts").cast("timestamp_ntz").alias("event_ts")))
                 .filter("event_type = 'purchase'").dropDuplicates(["event_id"])
                 .groupBy("order_id")
                 .agg(F.min("event_ts").alias("true_ts"), F.max("customer_id").alias("customer")))
    categories = raw_sources.products(spark, dataset).select("product_id", "category")
    lines = (cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
             .join(purchases, "order_id")
             .join(F.broadcast(categories), "product_id")
             .withColumn("revenue", cleaning.line_revenue_ghs().cast("double"))
             .withColumn("retail", F.col("customer") != LARGEST_BUYER))
    rows = (lines.groupBy("category", F.date_trunc("hour", "true_ts").alias("hour"))
            .agg(F.countDistinct("order_id").alias("orders"),
                 F.sum(F.when(F.col("retail"), F.col("revenue")).otherwise(0)).alias("revenue_all_retail"),
                 F.sum(F.when(F.col("retail") & (F.col("status") == "delivered"), F.col("revenue"))
                       .otherwise(0)).alias("revenue_dlv_retail"),
                 F.sum("revenue").alias("revenue_all_total"))
            .collect())
    return {(r["category"], r["hour"]): {m: float(r[m]) for m in MEASURES} for r in rows}


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (SparkSession.builder.appName("profile_baseline_placebo")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    sales = hourly_sales(spark, dataset)
    all_categories = sorted({category for category, _ in sales})
    promotions = [(r["promo_code"], r["category"], r["starts_at_local"], r["ends_at_local"])
                  for r in raw_sources.promotions(spark, dataset).collect()]
    spark.stop()

    off_hour = [p[0] for p in promotions
                if p[2].minute or p[2].second or (p[3] - p[2]) % timedelta(hours=1)]
    print(f"\nhourly rows: {len(sales):,}; categories: {', '.join(all_categories)}")
    print(f"promotions not on whole hours: {len(off_hour)} {off_hour}")

    promo_hours = set()
    for _, _, start, end in promotions:
        hour = start
        while hour < end:
            promo_hours.add(hour)
            hour += timedelta(hours=1)

    def window_hours(start, hours):
        return [start + timedelta(hours=h) for h in range(hours)]

    def usable(start, hours):
        window = window_hours(start, hours)
        return (window[0] >= HISTORY_START and window[-1] < HISTORY_END
                and not any(h in promo_hours or h.date() in DARK_DAYS for h in window))

    def value(category, start, hours):
        cats = all_categories if category == "ALL" else [category]
        totals = dict.fromkeys(MEASURES, 0.0)
        for hour in window_hours(start, hours):
            for cat in cats:
                for m, v in sales.get((cat, hour), {}).items():
                    totals[m] += v
        return totals

    def baseline(method, category, start, hours):
        if method == "A":
            offsets = [-7 * j for j in range(1, 5)]
        elif method in ("B", "B median"):
            offsets = [7 * j for j in range(-4, 5) if j]
        else:
            offsets = [d for d in range(-14, 15) if d]
        days = [start + timedelta(days=d) for d in offsets]
        values = [value(category, d, hours) for d in days if usable(d, hours)]
        if len(values) < MIN_DAYS:
            return None
        pick = statistics.median if method == "B median" else statistics.mean
        return {m: pick([v[m] for v in values]) for m in MEASURES}

    def lifts(category, start, hours):
        actual = value(category, start, hours)
        result = {}
        for method in METHODS:
            base = baseline(method, category, start, hours)
            if base is None:
                return None
            result[method] = {m: (actual[m] / base[m] - 1) if base[m] else None for m in MEASURES}
        return result

    placebos = []
    for code, category, start, end in promotions:
        hours = int((end - start) / timedelta(hours=1))
        for weeks in PLACEBO_WEEKS:
            moved = start + timedelta(weeks=weeks)
            if usable(moved, hours):
                result = lifts(category, moved, hours)
                if result:
                    last_day = (moved.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
                    placebos.append({"code": code, "start": moved, "late_month": moved.day > last_day.day - 5,
                                     "lifts": result})
    print(f"placebo windows: {len(placebos)} from {len(promotions)} promotions "
          f"(moved by 5 to 10 weeks either way, all methods with at least {MIN_DAYS} comparison days)")

    def summary(rows, method, measure):
        values = sorted(r["lifts"][method][measure] for r in rows if r["lifts"][method][measure] is not None)
        absolute = sorted(abs(v) for v in values)
        return (len(values), statistics.mean(values) * 100, statistics.median(values) * 100,
                statistics.mean(absolute) * 100, absolute[int(0.9 * (len(absolute) - 1))] * 100,
                sum(a <= 0.10 for a in absolute) / len(absolute) * 100)

    header = (f"{'measure':<20} {'method':<9} {'n':>5} {'mean %':>8} {'median %':>9} "
              f"{'mean |x| %':>11} {'p90 |x| %':>10} {'within 10%':>11}")
    print("\n=== 1. placebo lift by definition (0 is perfect; p90 |x| is the margin of error)")
    print(header)
    for measure in MEASURES:
        for method in METHODS:
            n, mean, median, mean_abs, p90, within = summary(placebos, method, measure)
            print(f"{measure:<20} {method:<9} {n:>5} {mean:>8.2f} {median:>9.2f} {mean_abs:>11.2f} "
                  f"{p90:>10.2f} {within:>10.1f}%")

    print("\n=== 2. placebo bias in the last 5 days of a month against the rest (F-04)")
    print(f"{'measure':<20} {'method':<9} {'late n':>7} {'late mean %':>12} {'other n':>8} {'other mean %':>13}")
    for measure in ["revenue_all_retail", "revenue_dlv_retail"]:
        for method in METHODS:
            late = summary([p for p in placebos if p["late_month"]], method, measure)
            other = summary([p for p in placebos if not p["late_month"]], method, measure)
            print(f"{measure:<20} {method:<9} {late[0]:>7} {late[1]:>12.2f} {other[0]:>8} {other[1]:>13.2f}")

    print("\n=== 3. real promotions: lift in revenue_all_retail under each definition")
    print(f"{'promotion':<11} {'start':<17} " + " ".join(f"{m:>9}" for m in METHODS) + "   largest gap")
    by_promotion = defaultdict(dict)
    for code, category, start, end in sorted(promotions, key=lambda p: p[2]):
        hours = int((end - start) / timedelta(hours=1))
        result = lifts(category, start, hours)
        if result is None:
            print(f"{code:<11} {start:%Y-%m-%d %H:%M}  too few comparison days")
            continue
        values = [result[m]["revenue_all_retail"] * 100 for m in METHODS]
        by_promotion[code] = values
        print(f"{code:<11} {start:%Y-%m-%d %H:%M} " + " ".join(f"{v:>9.1f}" for v in values)
              + f"   {max(values) - min(values):>8.1f}")
    signs = sum(1 for v in by_promotion.values() if min(v) < 0 < max(v))
    print(f"\npromotions where the definitions disagree on the sign of the lift: {signs} of {len(by_promotion)}")


if __name__ == "__main__":
    main()
