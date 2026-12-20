"""Warn when a month's data looks unlike the months before it.

    spark-submit --driver-memory 3g /home/jovyan/work/ops/quality_trends.py <dataset> [YYYY-MM]

Reads the curated events, the curated order lines and the quarantine, and judges
every full month of the history, or only the month given (the months before it
are still read, as its comparison). Four rules, each for a way an export can go
wrong that the reconciliation does not catch, because the rows it does receive
all balance:

- thin day: a day with fewer than 25% of the month's median day of events or
  order lines (an export day missing or cut short);
- repeated copies: more than 1% of a month's rows of a source quarantined as
  repeated copies (an export delivered twice);
- volume drop: a month's median day of events or order lines below 70% of the
  median of the three months before it (a source shrinking; drops only, because
  December's seasonal rise is real);
- orders per event: order lines per thousand events more than 20% away from the
  median of the three months before it (one source missing or doubled against
  the other).

An alert that a finding in data_findings.md already explains is listed with the
finding's id. Any other alert is new: the command exits with code 3, so a
scheduler can hold the month's numbers until a person has looked. Below the
alerts it prints how close the months without an alert came to each
threshold, so each threshold can be judged against real margins.

Read-only: it changes nothing. Exit codes: 0 nothing new, 3 a new alert.
"""

import re
import statistics
import sys
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import lake_tables  # noqa: E402  (jobs/ is not a package; added to the path above)
import pipeline_run  # noqa: E402

NEW_ALERT_EXIT_CODE = 3

THIN_DAY_SHARE = 0.25
COPIES_SHARE = 0.01
DROP_SHARE = 0.70
RATIO_CHANGE = 0.20
TRAILING_MONTHS = 3

# Alerts the history already explains, by (month, rule, source).
EXPLAINED = {
    ("2025-07", "thin day", "events"): "F-08",
    ("2025-07", "thin day", "order lines"): "F-08",
    ("2025-11", "repeated copies", "order lines"): "F-02",
    ("2026-02", "repeated copies", "events"): "F-03",
}

SOURCES = ("events", "order lines")
QUARANTINE_SOURCE = {"events": "events", "order_lines": "order lines"}


@dataclass(frozen=True)
class Alert:
    month: str
    rule: str
    source: str
    detail: str

    @property
    def explained_by(self) -> str | None:
        return EXPLAINED.get((self.month, self.rule, self.source))


@dataclass
class Counts:
    """Rows per day for each source, and repeated copies per (month, source)."""

    daily: dict[date, dict[str, int]]
    copies: dict[tuple[str, str], int]


def read_counts(spark: SparkSession, dataset: str) -> Counts:
    tables = lake_tables.for_dataset(dataset)
    daily: dict[date, dict[str, int]] = defaultdict(lambda: dict.fromkeys(SOURCES, 0))
    for table, column, source in (
        (tables.events, "event_ts", "events"),
        (tables.order_lines, "order_ts", "order lines"),
    ):
        for row in spark.sql(
            f"SELECT DATE({column}) AS day, COUNT(*) AS n FROM {table} GROUP BY 1"
        ).collect():
            daily[row.day][source] = row.n
    copies = {
        (f"{row.row_month:%Y-%m}", QUARANTINE_SOURCE[row.source]): row.n
        for row in spark.sql(f"""
                  SELECT source, row_month, COUNT(*) AS n FROM {tables.quarantine}
                  WHERE source IN ('events', 'order_lines') GROUP BY 1, 2""").collect()
    }
    return Counts(dict(daily), copies)


def months_covered(daily: dict[date, dict[str, int]]) -> list[str]:
    """Every month whose first and last day both lie inside the history: the first and
    last months, which the history covers only in part, are not judged."""
    first, last = min(daily), max(daily)
    months, day = [], date(first.year, first.month, 1)
    while day <= last:
        following = pipeline_run.next_month(day)
        if day >= first and following - timedelta(days=1) <= last:
            months.append(f"{day:%Y-%m}")
        day = following
    return months


def days_of(month: str) -> list[date]:
    year, number = (int(part) for part in month.split("-"))
    day, days = date(year, number, 1), []
    while day.month == number:
        days.append(day)
        day += timedelta(days=1)
    return days


@dataclass
class MonthStats:
    """Each full month's days and totals, the figures every rule is computed from."""

    months: list[str]
    per_day: dict[str, list[dict[str, int]]]
    median_day: dict[str, dict[str, float]]
    total: dict[str, dict[str, int]]
    ratio: dict[str, float]  # order lines per 1,000 events

    def trailing(self, month: str) -> list[str]:
        """The months before `month` it is compared with; empty if there are too few."""
        index = self.months.index(month)
        earlier = self.months[max(0, index - TRAILING_MONTHS) : index]
        return earlier if len(earlier) == TRAILING_MONTHS else []

    def copies_share(self, counts: Counts, month: str, source: str) -> float:
        copies = counts.copies.get((month, source), 0)
        return copies / (copies + self.total[month][source]) if copies else 0.0

    def usual_median_day(self, month: str, source: str) -> float:
        return statistics.median(self.median_day[earlier][source] for earlier in self.trailing(month))

    def usual_ratio(self, month: str) -> float:
        return statistics.median(self.ratio[earlier] for earlier in self.trailing(month))


def month_stats(counts: Counts) -> MonthStats:
    months = months_covered(counts.daily)
    empty = dict.fromkeys(SOURCES, 0)
    per_day = {month: [counts.daily.get(day, empty) for day in days_of(month)] for month in months}
    median_day = {
        month: {source: statistics.median(day[source] for day in per_day[month]) for source in SOURCES}
        for month in months
    }
    total = {
        month: {source: sum(day[source] for day in per_day[month]) for source in SOURCES} for month in months
    }
    ratio = {
        month: 1000 * total[month]["order lines"] / total[month]["events"] if total[month]["events"] else 0.0
        for month in months
    }
    return MonthStats(months, per_day, median_day, total, ratio)


def judge(counts: Counts, only: str | None = None) -> list[Alert]:
    """Every alert in the judged months (all full months, or only `only`)."""
    stats = month_stats(counts)
    alerts = []
    for month in stats.months:
        if only is None or month == only:
            alerts += month_alerts(counts, stats, month)
    return alerts


def month_alerts(counts: Counts, stats: MonthStats, month: str) -> list[Alert]:
    alerts = []
    for source in SOURCES:
        median = stats.median_day[month][source]
        thin = [
            (calendar_day, day[source])
            for calendar_day, day in zip(days_of(month), stats.per_day[month], strict=True)
            if day[source] < THIN_DAY_SHARE * median
        ]
        if thin:
            listed = ", ".join(f"{calendar_day:%d %b} ({rows:,})" for calendar_day, rows in thin)
            alerts.append(Alert(month, "thin day", source, f"{listed} against a median day of {median:,.0f}"))
        share = stats.copies_share(counts, month, source)
        if share > COPIES_SHARE:
            copies = counts.copies[(month, source)]
            detail = f"{copies:,} rows quarantined as copies, {share:.1%} of the month"
            alerts.append(Alert(month, "repeated copies", source, detail))
    if not stats.trailing(month):
        return alerts
    for source in SOURCES:
        usual = stats.usual_median_day(month, source)
        if stats.median_day[month][source] < DROP_SHARE * usual:
            detail = (
                f"median day {stats.median_day[month][source]:,.0f} against "
                f"{usual:,.0f} in the {TRAILING_MONTHS} months before"
            )
            alerts.append(Alert(month, "volume drop", source, detail))
    usual = stats.usual_ratio(month)
    if abs(stats.ratio[month] - usual) > RATIO_CHANGE * usual:
        detail = (
            f"{stats.ratio[month]:.1f} order lines per 1,000 events against "
            f"{usual:.1f} in the {TRAILING_MONTHS} months before"
        )
        alerts.append(Alert(month, "orders per event", "both", detail))
    return alerts


def margins(counts: Counts, judged: list[str], alerts: list[Alert]) -> list[str]:
    """For each rule, the judged month and source without that alert that came closest to it."""
    stats = month_stats(counts)
    alerted = {(alert.month, alert.rule, alert.source) for alert in alerts}
    pairs = [(month, source) for month in judged for source in SOURCES]

    def quiet(rule: str) -> list[tuple[str, str]]:
        return [(month, source) for month, source in pairs if (month, rule, source) not in alerted]

    def smallest_day(pair: tuple[str, str]) -> float:
        month, source = pair
        return min(day[source] for day in stats.per_day[month]) / stats.median_day[month][source]

    lines = []
    if thin := quiet("thin day"):
        month, source = min(thin, key=smallest_day)
        lines.append(
            f"thin day: smallest day {smallest_day((month, source)):.0%} of its month's median "
            f"({month}, {source}); alert under {THIN_DAY_SHARE:.0%}"
        )
    if copied := quiet("repeated copies"):
        month, source = max(copied, key=lambda pair: stats.copies_share(counts, *pair))
        lines.append(
            f"repeated copies: largest share {stats.copies_share(counts, month, source):.3%} "
            f"({month}, {source}, {counts.copies.get((month, source), 0):,} rows); "
            f"alert over {COPIES_SHARE:.0%}"
        )
    compared = [(month, source) for month, source in quiet("volume drop") if stats.trailing(month)]
    if compared:
        month, source = min(
            compared, key=lambda pair: stats.median_day[pair[0]][pair[1]] / stats.usual_median_day(*pair)
        )
        level = stats.median_day[month][source] / stats.usual_median_day(month, source)
        lines.append(
            f"volume drop: lowest median day {level:.0%} of the {TRAILING_MONTHS} months before "
            f"({month}, {source}); alert under {DROP_SHARE:.0%}"
        )
    ratios = [stats.ratio[month] for month in judged]
    lines.append(f"orders per event: {min(ratios):.1f} to {max(ratios):.1f} order lines per 1,000 events")
    return lines


def report(alerts: list[Alert], judged: list[str], closest: list[str]) -> list[Alert]:
    """Print the alerts and the margins, and return the new alerts."""
    print(f"months judged: {len(judged)} ({judged[0]} to {judged[-1]})")
    new = [alert for alert in alerts if alert.explained_by is None]
    for alert in alerts:
        label = f"explained by {alert.explained_by}" if alert.explained_by else "NEW"
        print(f"  {alert.month} | {alert.rule} | {alert.source}: {alert.detail}  [{label}]")
    print(f"alerts: {len(alerts)}, explained: {len(alerts) - len(new)}, new: {len(new)}")
    print("closest to each threshold, among months without that alert:")
    for line in closest:
        print(f"  {line}")
    return new


def main() -> None:
    if len(sys.argv) not in (2, 3):
        raise SystemExit(__doc__.strip().splitlines()[2].strip())
    dataset, only = sys.argv[1], sys.argv[2] if len(sys.argv) == 3 else None
    if only is not None and not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", only):
        raise SystemExit(f"month must be YYYY-MM, got {only!r}")
    spark = (
        SparkSession.builder.appName(f"quality_trends {dataset}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    counts = read_counts(spark, dataset)
    spark.stop()
    months = months_covered(counts.daily)
    if only is not None and only not in months:
        raise SystemExit(f"{only} is not a full month of the history ({months[0]} to {months[-1]})")
    judged = [only] if only else months
    alerts = judge(counts, only)
    new = report(alerts, judged, margins(counts, judged, alerts))
    sys.exit(NEW_ALERT_EXIT_CODE if new else 0)


if __name__ == "__main__":
    main()
