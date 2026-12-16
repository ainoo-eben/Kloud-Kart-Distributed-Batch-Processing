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
scheduler can hold the month's numbers until a person has looked.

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
    for table, column, source in ((tables.events, "event_ts", "events"),
                                  (tables.order_lines, "order_ts", "order lines")):
        for row in spark.sql(f"SELECT DATE({column}) AS day, COUNT(*) AS n FROM {table} GROUP BY 1").collect():
            daily[row.day][source] = row.n
    copies = {(f"{row.row_month:%Y-%m}", QUARANTINE_SOURCE[row.source]): row.n
              for row in spark.sql(f"""
                  SELECT source, row_month, COUNT(*) AS n FROM {tables.quarantine}
                  WHERE source IN ('events', 'order_lines') GROUP BY 1, 2""").collect()}
    return Counts(dict(daily), copies)


def months_covered(daily: dict[date, dict[str, int]]) -> list[str]:
    """Every month whose first and last day both lie inside the history: the first and
    last months, which the history covers only in part, are not judged."""
    first, last = min(daily), max(daily)
    months, day = [], date(first.year, first.month, 1)
    while day <= last:
        following = date(day.year + day.month // 12, day.month % 12 + 1, 1)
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


def judge(counts: Counts, only: str | None = None) -> list[Alert]:
    """Every alert in the judged months (all full months, or only `only`)."""
    months = months_covered(counts.daily)
    empty = dict.fromkeys(SOURCES, 0)
    per_day = {m: [counts.daily.get(d, empty) for d in days_of(m)] for m in months}
    median_day = {m: {s: statistics.median(day[s] for day in per_day[m]) for s in SOURCES}
                  for m in months}
    total = {m: {s: sum(day[s] for day in per_day[m]) for s in SOURCES} for m in months}
    ratio = {m: 1000 * total[m]["order lines"] / total[m]["events"] if total[m]["events"] else 0.0
             for m in months}

    alerts = []
    for index, month in enumerate(months):
        if only is not None and month != only:
            continue
        for source in SOURCES:
            floor = THIN_DAY_SHARE * median_day[month][source]
            thin = [d for d, day in zip(days_of(month), per_day[month]) if day[source] < floor]
            if thin:
                listed = ", ".join(f"{d:%d %b} ({counts.daily.get(d, empty)[source]:,})" for d in thin)
                alerts.append(Alert(month, "thin day", source,
                                    f"{listed} against a median day of {median_day[month][source]:,.0f}"))
            copies = counts.copies.get((month, source), 0)
            share = copies / (copies + total[month][source]) if copies else 0.0
            if share > COPIES_SHARE:
                alerts.append(Alert(month, "repeated copies", source,
                                    f"{copies:,} rows quarantined as copies, {share:.1%} of the month"))
        trailing = months[max(0, index - TRAILING_MONTHS):index]
        if len(trailing) < TRAILING_MONTHS:
            continue
        for source in SOURCES:
            usual = statistics.median(median_day[m][source] for m in trailing)
            if median_day[month][source] < DROP_SHARE * usual:
                alerts.append(Alert(month, "volume drop", source,
                                    f"median day {median_day[month][source]:,.0f} against "
                                    f"{usual:,.0f} in the {TRAILING_MONTHS} months before"))
        usual = statistics.median(ratio[m] for m in trailing)
        if abs(ratio[month] - usual) > RATIO_CHANGE * usual:
            alerts.append(Alert(month, "orders per event", "both",
                                f"{ratio[month]:.1f} order lines per 1,000 events against "
                                f"{usual:.1f} in the {TRAILING_MONTHS} months before"))
    return alerts


def report(alerts: list[Alert], judged: list[str]) -> list[Alert]:
    """Print the alerts and return the new ones."""
    print(f"months judged: {len(judged)} ({judged[0]} to {judged[-1]})")
    new = [a for a in alerts if a.explained_by is None]
    for alert in alerts:
        label = f"explained by {alert.explained_by}" if alert.explained_by else "NEW"
        print(f"  {alert.month} | {alert.rule} | {alert.source}: {alert.detail}  [{label}]")
    print(f"alerts: {len(alerts)}, explained: {len(alerts) - len(new)}, new: {len(new)}")
    return new


def main() -> None:
    if len(sys.argv) not in (2, 3):
        raise SystemExit(__doc__.strip().splitlines()[2].strip())
    dataset, only = sys.argv[1], sys.argv[2] if len(sys.argv) == 3 else None
    if only is not None and not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", only):
        raise SystemExit(f"month must be YYYY-MM, got {only!r}")
    spark = (SparkSession.builder.appName(f"quality_trends {dataset}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    counts = read_counts(spark, dataset)
    spark.stop()
    months = months_covered(counts.daily)
    if only is not None and only not in months:
        raise SystemExit(f"{only} is not a full month of the history ({months[0]} to {months[-1]})")
    new = report(judge(counts, only), [only] if only else months)
    sys.exit(NEW_ALERT_EXIT_CODE if new else 0)


if __name__ == "__main__":
    main()
