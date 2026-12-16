"""Show that the quality trend alerts catch export faults, and stay quiet on clean months.

    spark-submit --driver-memory 3g /home/jovyan/work/checks/quality_trends_check.py <dataset>

Reads the dataset's real daily counts once, then plants one fault at a time in
a copy of those counts (never in the exports or the tables) and checks that
work/ops/quality_trends.py raises exactly the expected new alert and nothing
else. Faults are planted in months that hold no known finding.

It also checks that, with no finding to explain them, the rules on their own
find exactly the problems Phase 2's profiling found by hand (F-02, F-03, F-08).

Read-only. Exits 1 if any check fails.
"""

import copy
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ops"))
import quality_trends as qt  # noqa: E402  (ops/ is not a package; added to the path above)

failures: list[str] = []


def check(passed: bool, label: str) -> None:
    print(f"  [{'PASS' if passed else 'FAIL'}] {label}")
    if not passed:
        failures.append(label)


def found(alerts: list[qt.Alert]) -> set[tuple[str, str, str]]:
    return {(alert.month, alert.rule, alert.source) for alert in alerts}


def new_alerts(counts: qt.Counts, only: str | None = None) -> set[tuple[str, str, str]]:
    return found(alert for alert in qt.judge(counts, only) if alert.explained_by is None)


def lose_a_day(counts: qt.Counts) -> None:
    counts.daily[date(2026, 5, 14)]["events"] = 0


def export_orders_twice(counts: qt.Counts) -> None:
    month = [day for day in counts.daily if f"{day:%Y-%m}" == "2026-06"]
    counts.copies[("2026-06", "order lines")] = sum(counts.daily[day]["order lines"] for day in month)


def lose_half_the_orders(counts: qt.Counts) -> None:
    for day, rows in counts.daily.items():
        if f"{day:%Y-%m}" == "2026-04":
            rows["order lines"] //= 2


def double_events_with_new_ids(counts: qt.Counts) -> None:
    """Copies the deduplication cannot see: every event of the month twice, under new ids."""
    for day, rows in counts.daily.items():
        if f"{day:%Y-%m}" == "2026-08":
            rows["events"] *= 2


FAULTS = [
    ("an export day of events missing (14 May 2026)", lose_a_day, {("2026-05", "thin day", "events")}),
    (
        "June 2026's order lines exported twice",
        export_orders_twice,
        {("2026-06", "repeated copies", "order lines")},
    ),
    (
        "half of April 2026's order lines missing",
        lose_half_the_orders,
        {("2026-04", "volume drop", "order lines"), ("2026-04", "orders per event", "both")},
    ),
    (
        "August 2026's events delivered twice under new ids",
        double_events_with_new_ids,
        {("2026-08", "orders per event", "both")},
    ),
]


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__.strip().splitlines()[2].strip())
    spark = (
        SparkSession.builder.appName(f"quality_trends_check {sys.argv[1]}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    real = qt.read_counts(spark, sys.argv[1])
    spark.stop()

    print("the real history")
    check(new_alerts(real) == set(), "no new alert on the history as it is")
    check(
        found(qt.judge(real)) == set(qt.EXPLAINED),
        "with no finding to explain them, the rules find exactly F-02, F-03 and F-08",
    )

    for label, plant, expected in FAULTS:
        print(f"fault: {label}")
        counts = copy.deepcopy(real)
        plant(counts)
        raised = new_alerts(counts)
        check(raised == expected, f"new alerts {sorted(raised)} (expected {sorted(expected)})")

    print("one month judged on its own")
    counts = copy.deepcopy(real)
    lose_a_day(counts)
    check(
        new_alerts(counts, "2026-05") == {("2026-05", "thin day", "events")},
        "2026-05 alone: the missing day is a new alert",
    )
    check(new_alerts(counts, "2026-06") == set(), "2026-06 alone: no alert from May's fault")
    check(
        new_alerts(real, "2026-02") == set()
        and found(qt.judge(real, "2026-02")) == {("2026-02", "repeated copies", "events")},
        "2026-02 alone: F-03 is raised and explained, so nothing new",
    )

    print(f"\n{'ALL CHECKS PASSED' if not failures else f'{len(failures)} CHECK(S) FAILED'}")
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
