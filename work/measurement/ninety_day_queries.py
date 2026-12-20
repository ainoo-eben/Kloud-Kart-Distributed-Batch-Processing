"""Adwoa's kind of question since the requirements changed: the last 90 days, by day and by category.

    spark-submit --driver-memory 3g /home/jovyan/work/measurement/ninety_day_queries.py <dataset>

Run through measure_spark.sh, so each query's time and the data it read come
from Spark's event log (stages.txt). Measured before and after the
category layout change (ADR-001). The 90 days end at the last event in the table.
Each query runs three times:

  1. every category, by day: views, cart adds and purchases (curated events);
  2. one category, by day and device: views and purchases (curated events);
  3. one category on one day: its events by hour (curated events);
  4. every category, by day: orders and revenue net of discount (order lines).

Only reads; writes nothing.
"""

import sys
from datetime import timedelta
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import lake_tables  # noqa: E402  (jobs/ is not a package; added to the path above)
import pipeline_run  # noqa: E402

DAYS = 90
# The one-day query reads a day a month before the last event: a full day well
# inside the 90 days (the last day of the export may be partial).
SAMPLE_DAY_BEFORE_LAST_DAYS = 30
CATEGORY = "Fashion"
REPEATS = 3


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    tables = lake_tables.for_dataset(sys.argv[1])
    spark = (
        SparkSession.builder.appName("ninety day queries")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    stage = pipeline_run.Stage()
    last = spark.table(tables.events).agg(F.max("event_ts")).first()[0]
    since = last - timedelta(days=DAYS)
    one_day = (last - timedelta(days=SAMPLE_DAY_BEFORE_LAST_DAYS)).date()
    print(f"{DAYS} days: {since} to {last}; one day: {one_day}", flush=True)
    stage.done("last event found")

    events = spark.table(tables.events).filter(F.col("event_ts") >= F.lit(since))
    lines = spark.table(tables.order_lines).filter(F.col("order_ts") >= F.lit(since))
    day = F.to_date("event_ts").alias("day")
    queries = {
        "every category by day": lambda: events.groupBy(day, "category").agg(
            *[
                F.sum((F.col("event_type") == event_type).cast("long")).alias(event_type)
                for event_type in ("view", "add_to_cart", "purchase")
            ]
        ),
        "one category by day and device": lambda: (
            events.filter(F.col("category") == CATEGORY)
            .groupBy(day, "device")
            .agg(
                F.sum((F.col("event_type") == "view").cast("long")).alias("views"),
                F.sum((F.col("event_type") == "purchase").cast("long")).alias("purchases"),
            )
        ),
        "one category on one day": lambda: (
            events.filter((F.col("category") == CATEGORY) & (F.to_date("event_ts") == F.lit(one_day)))
            .groupBy(F.hour("event_ts").alias("hour"), "event_type")
            .count()
        ),
        "orders, every category by day": lambda: lines.groupBy(
            F.to_date("order_ts").alias("day"), "category"
        ).agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).alias("revenue_ghs"),
        ),
    }
    for name, query in queries.items():
        for run in range(1, REPEATS + 1):
            rows = len(query().collect())
            stage.done(f"{name}, run {run}")
        print(f"{name}: {rows:,} result rows", flush=True)


if __name__ == "__main__":
    main()
