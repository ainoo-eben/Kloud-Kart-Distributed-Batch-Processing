"""Do shoppers buy less in the days after a promotion? (ADR-003 assumption)

The baseline is the mean of comparable days 14 before and 14 after a
promotion. If shoppers stock up during a sale and buy less afterwards, the
days after lower the baseline and the lift is overstated.

Sales grow over the history, so the days after a window are higher than the
days before even when nothing happened. The placebo windows (each promotion's
hours and category moved 5 to 10 weeks, no promotion in them) measure that
natural change, so the promotions are compared with them, not with zero:

  1. after against before: per window, the mean of the usable days after
     divided by the mean of the usable days before, minus one. If there is a
     dip, promotions sit below the placebo windows. A sign test counts the
     promotions below the placebo median (about half, if there is no dip).
  2. day by day: each of the 7 days after, against the mean of the days
     before, for promotions and for placebo windows. A stock-up dip shows in
     the first days.
  3. what it would change: each promotion's lift with the days before only
     (the fallback ADR-003 names) against the lift it has now, and its verdict
     under each, each with its own placebo margin.

Uses the promotion table's own code (promotion_performance.py) on the curated
tables, so the days, scopes and measures are exactly the table's.

Run inside the spark container:
    spark-submit /home/jovyan/work/profiling/after_promotion_dip.py <dataset>
"""

import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import lake_tables  # noqa: E402  (jobs/ is not a package; added to the path above)
import promotion_performance as pp  # noqa: E402

MEASURES = ["retail_revenue_ghs", "retail_orders", "views"]
MIN_DAYS_EACH_SIDE = 3
PROFILE_DAYS = 7


def sign_test(below: int, n: int) -> float:
    """Two-sided p-value of `below` of `n` under a fair coin."""
    tail = sum(math.comb(n, k) for k in range(0, min(below, n - below) + 1)) / 2 ** n
    return min(1.0, 2 * tail)


def p90(values: list[float]) -> float:
    ordered = sorted(abs(v) for v in values)
    return ordered[int(pp.MARGIN_QUANTILE * (len(ordered) - 1))]


def verdict(lift: float, margin: float) -> str:
    return "higher" if lift > margin else "lower" if lift < -margin else "not distinguishable"


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (SparkSession.builder.appName(f"profile_after_promotion_dip {dataset}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    tables = lake_tables.for_dataset(dataset)

    promotions = spark.table(tables.promotions)
    inputs = pp.prepare(spark, spark.table(tables.events), spark.table(tables.hourly_shopper_counts),
                        spark.table(tables.order_lines))
    windows = pp.promotion_windows(promotions).unionByName(pp.placebo_windows(promotions))
    rows = pp.daily_values(windows, inputs, pp.promotion_hours(promotions)).collect()
    spark.stop()

    days = defaultdict(dict)        # window -> offset -> row
    kind = {}
    for r in rows:
        days[r.window_id][r.offset_days] = r
        kind[r.window_id] = r.kind

    def usable(window: str, side: int) -> dict[int, object]:
        return {o: r for o, r in days[window].items() if o * side > 0 and not r.blocked}

    def mean(values) -> float | None:
        values = [float(v) for v in values]
        return statistics.mean(values) if values else None

    windows_used = {}
    for window, by_offset in days.items():
        before, after = usable(window, -1), usable(window, +1)
        if len(before) < MIN_DAYS_EACH_SIDE or len(after) < MIN_DAYS_EACH_SIDE:
            continue
        if kind[window] == "placebo" and by_offset[0].blocked:
            continue
        windows_used[window] = (before, after)
    promos = [w for w in windows_used if kind[w] == "promotion"]
    placebos = [w for w in windows_used if kind[w] == "placebo"]
    print(f"dataset {dataset}: windows with at least {MIN_DAYS_EACH_SIDE} usable days on each "
          f"side: {len(promos)} promotions, {len(placebos)} placebo windows")

    print("\n=== 1. after against before: mean of the days after / mean of the days before - 1")
    print(f"{'measure':<20} {'promotions median':>18} {'placebo median':>15} "
          f"{'difference':>11} {'promotions below placebo median':>32} {'sign test p':>12}")
    for m in MEASURES:
        def change(window: str) -> float | None:
            before, after = windows_used[window]
            b, a = mean(r[m] for r in before.values()), mean(r[m] for r in after.values())
            return a / b - 1 if b else None
        promo_changes = [c for c in map(change, promos) if c is not None]
        placebo_changes = [c for c in map(change, placebos) if c is not None]
        placebo_median = statistics.median(placebo_changes)
        below = sum(c < placebo_median for c in promo_changes)
        print(f"{m:<20} {statistics.median(promo_changes):>17.1%} {placebo_median:>14.1%} "
              f"{statistics.median(promo_changes) - placebo_median:>+10.1%} "
              f"{below:>20} of {len(promo_changes):<9} {sign_test(below, len(promo_changes)):>12.3f}")

    print(f"\n=== 2. day by day: each day after / mean of the days before - 1 (median over windows)")
    print(f"{'measure':<20} {'day':>4} {'promotions':>11} {'placebo':>9} {'difference':>11}")
    for m in MEASURES:
        for offset in range(1, PROFILE_DAYS + 1):
            def day_change(window: str) -> float | None:
                before, after = windows_used[window]
                b = mean(r[m] for r in before.values())
                return float(after[offset][m]) / b - 1 if b and offset in after else None
            p = [c for c in map(day_change, promos) if c is not None]
            q = [c for c in map(day_change, placebos) if c is not None]
            if p and q:
                print(f"{m:<20} {offset:>+4} {statistics.median(p):>10.1%} "
                      f"{statistics.median(q):>8.1%} {statistics.median(p) - statistics.median(q):>+10.1%}")

    print("\n=== 3. what a before-only baseline would change (each with its own placebo margin)")
    for m in MEASURES:
        def lifts(window: str) -> tuple[float | None, float | None]:
            before, after = windows_used[window]
            actual = float(days[window][0][m])
            both = mean(r[m] for r in [*before.values(), *after.values()])
            only_before = mean(r[m] for r in before.values())
            return (actual / both - 1 if both else None,
                    actual / only_before - 1 if only_before else None)
        placebo_lifts = [lifts(w) for w in placebos]
        margin_both = p90([a for a, _ in placebo_lifts if a is not None])
        margin_before = p90([b for _, b in placebo_lifts if b is not None])
        promo_lifts = {w: lifts(w) for w in promos}
        changed = sorted(w for w, (a, b) in promo_lifts.items() if a is not None and b is not None
                         and verdict(a, margin_both) != verdict(b, margin_before))
        ratios = [(1 + b) / (1 + a) - 1 for a, b in promo_lifts.values()
                  if a is not None and b is not None]
        print(f"{m}: margin ±{margin_both:.1%} with both sides, ±{margin_before:.1%} with days "
              f"before only; the before-only lift's ratio to the current one, median "
              f"{statistics.median(ratios):+.1%} (range {min(ratios):+.1%} to {max(ratios):+.1%}); "
              f"verdicts that change: {len(changed)} of {len(promo_lifts)}"
              + (f" ({', '.join(changed)})" if changed else ""))


if __name__ == "__main__":
    main()
