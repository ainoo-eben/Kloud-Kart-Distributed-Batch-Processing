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
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/after_promotion_dip.py <dataset>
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


def sign_test(below: int, total: int) -> float:
    """Two-sided p-value of `below` of `total` under a fair coin."""
    tail = sum(math.comb(total, count) for count in range(0, min(below, total - below) + 1)) / 2**total
    return min(1.0, 2 * tail)


def p90(values: list[float]) -> float:
    ordered = sorted(abs(value) for value in values)
    return ordered[int(pp.MARGIN_QUANTILE * (len(ordered) - 1))]


def verdict(lift: float, margin: float) -> str:
    return "higher" if lift > margin else "lower" if lift < -margin else "not distinguishable"


def mean(values) -> float | None:
    values = [float(value) for value in values]
    return statistics.mean(values) if values else None


def usable(days: dict, window: str, side: int) -> dict[int, object]:
    return {offset: row for offset, row in days[window].items() if offset * side > 0 and not row.blocked}


def change(windows_used: dict, window: str, measure: str) -> float | None:
    before, after = windows_used[window]
    before_mean = mean(row[measure] for row in before.values())
    after_mean = mean(row[measure] for row in after.values())
    return after_mean / before_mean - 1 if before_mean else None


def day_change(windows_used: dict, window: str, measure: str, offset: int) -> float | None:
    before, after = windows_used[window]
    before_mean = mean(row[measure] for row in before.values())
    return float(after[offset][measure]) / before_mean - 1 if before_mean and offset in after else None


def lifts(days: dict, windows_used: dict, window: str, measure: str) -> tuple[float | None, float | None]:
    before, after = windows_used[window]
    actual = float(days[window][0][measure])
    both = mean(row[measure] for row in [*before.values(), *after.values()])
    only_before = mean(row[measure] for row in before.values())
    return (actual / both - 1 if both else None, actual / only_before - 1 if only_before else None)


def group_by_window(rows: list) -> tuple[dict, dict]:
    days = defaultdict(dict)  # window -> offset -> row
    kind = {}
    for row in rows:
        days[row.window_id][row.offset_days] = row
        kind[row.window_id] = row.kind
    return days, kind


def select_windows(days: dict, kind: dict) -> dict:
    """Windows with enough usable days on each side, mapped to their (before, after) days."""
    windows_used = {}
    for window, by_offset in days.items():
        before, after = usable(days, window, -1), usable(days, window, +1)
        if len(before) < MIN_DAYS_EACH_SIDE or len(after) < MIN_DAYS_EACH_SIDE:
            continue
        if kind[window] == "placebo" and by_offset[0].blocked:
            continue
        windows_used[window] = (before, after)
    return windows_used


def print_after_against_before(windows_used: dict, promos: list[str], placebos: list[str]) -> None:
    print("\n=== 1. after against before: mean of the days after / mean of the days before - 1")
    print(
        f"{'measure':<20} {'promotions median':>18} {'placebo median':>15} "
        f"{'difference':>11} {'promotions below placebo median':>32} {'sign test p':>12}"
    )

    for measure in MEASURES:
        promo_changes = [
            value
            for value in (change(windows_used, window, measure) for window in promos)
            if value is not None
        ]
        placebo_changes = [
            value
            for value in (change(windows_used, window, measure) for window in placebos)
            if value is not None
        ]
        placebo_median = statistics.median(placebo_changes)
        below = sum(value < placebo_median for value in promo_changes)
        print(
            f"{measure:<20} {statistics.median(promo_changes):>17.1%} {placebo_median:>14.1%} "
            f"{statistics.median(promo_changes) - placebo_median:>+10.1%} "
            f"{below:>20} of {len(promo_changes):<9} {sign_test(below, len(promo_changes)):>12.3f}"
        )


def print_day_by_day_change(windows_used: dict, promos: list[str], placebos: list[str]) -> None:
    print("\n=== 2. day by day: each day after / mean of the days before - 1 (median over windows)")
    print(f"{'measure':<20} {'day':>4} {'promotions':>11} {'placebo':>9} {'difference':>11}")

    for measure in MEASURES:
        for offset in range(1, PROFILE_DAYS + 1):
            promotion_changes = [
                value
                for value in (day_change(windows_used, window, measure, offset) for window in promos)
                if value is not None
            ]
            placebo_changes = [
                value
                for value in (day_change(windows_used, window, measure, offset) for window in placebos)
                if value is not None
            ]
            if promotion_changes and placebo_changes:
                print(
                    f"{measure:<20} {offset:>+4} {statistics.median(promotion_changes):>10.1%} "
                    f"{statistics.median(placebo_changes):>8.1%} "
                    f"{statistics.median(promotion_changes) - statistics.median(placebo_changes):>+10.1%}"
                )


def print_before_only_baseline(
    days: dict, windows_used: dict, promos: list[str], placebos: list[str]
) -> None:
    print("\n=== 3. what a before-only baseline would change (each with its own placebo margin)")

    for measure in MEASURES:
        placebo_lifts = [lifts(days, windows_used, window, measure) for window in placebos]
        margin_both = p90([lift_both for lift_both, _ in placebo_lifts if lift_both is not None])
        margin_before = p90([lift_before for _, lift_before in placebo_lifts if lift_before is not None])
        promo_lifts = {window: lifts(days, windows_used, window, measure) for window in promos}
        changed = sorted(
            window
            for window, (lift_both, lift_before) in promo_lifts.items()
            if lift_both is not None
            and lift_before is not None
            and verdict(lift_both, margin_both) != verdict(lift_before, margin_before)
        )
        ratios = [
            (1 + lift_before) / (1 + lift_both) - 1
            for lift_both, lift_before in promo_lifts.values()
            if lift_both is not None and lift_before is not None
        ]
        print(
            f"{measure}: margin ±{margin_both:.1%} with both sides, ±{margin_before:.1%} with days "
            f"before only; the before-only lift's ratio to the current one, median "
            f"{statistics.median(ratios):+.1%} (range {min(ratios):+.1%} to {max(ratios):+.1%}); "
            f"verdicts that change: {len(changed)} of {len(promo_lifts)}"
            + (f" ({', '.join(changed)})" if changed else "")
        )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName(f"profile_after_promotion_dip {dataset}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    tables = lake_tables.for_dataset(dataset)

    promotions = spark.table(tables.promotions)
    inputs = pp.prepare(
        spark,
        spark.table(tables.events),
        spark.table(tables.hourly_shopper_counts),
        spark.table(tables.order_lines),
    )
    windows = pp.promotion_windows(promotions).unionByName(pp.placebo_windows(promotions))
    rows = pp.daily_values(windows, inputs, pp.promotion_hours(promotions)).collect()
    spark.stop()

    days, kind = group_by_window(rows)
    windows_used = select_windows(days, kind)
    promos = [window for window in windows_used if kind[window] == "promotion"]
    placebos = [window for window in windows_used if kind[window] == "placebo"]
    print(
        f"dataset {dataset}: windows with at least {MIN_DAYS_EACH_SIDE} usable days on each "
        f"side: {len(promos)} promotions, {len(placebos)} placebo windows"
    )

    print_after_against_before(windows_used, promos, placebos)
    print_day_by_day_change(windows_used, promos, placebos)
    print_before_only_baseline(days, windows_used, promos, placebos)


if __name__ == "__main__":
    main()
