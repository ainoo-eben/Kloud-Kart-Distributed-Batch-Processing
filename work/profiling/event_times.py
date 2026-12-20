"""Detection queries for event and order times at the edges of the history.

The first and last events fall just outside two whole years (2024-09-30 23:19
and 2026-10-01 00:25). This checks whether such times are real:

  1. the time range of each source: events per platform, orders (true time),
     and the time each order export ran;
  2. events outside [WINDOW_START, WINDOW_END), by platform, side and type,
     and whether their session also has events inside the window;
  3. how late events arrive: event date against the first arrival folder;
  4. order lines dated after the export that delivered them.

The window is the two years the order exports cover; section 1 shows it.
Order times are true times: app orders shifted by one hour (F-05) take their
purchase event time. Duplicate copies are removed (F-02, F-03).

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/event_times.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402

WINDOW_START = "2024-10-01 00:00:00"
WINDOW_END = "2026-10-01 00:00:00"


def events_with_arrival(spark: SparkSession, dataset: str) -> tuple[DataFrame, DataFrame]:
    """The new platform's events, and both platforms' events with duplicate copies removed."""
    columns = ["event_id", "session_id", "event_type", "order_id"]
    legacy = raw_sources.clickstream_legacy(spark, dataset).select(
        *columns,
        F.col("event_ts").alias("ts"),
        F.lit("old").alias("platform"),
        F.make_date("year", "month", F.lit(1)).alias("arrival_month"),
        F.lit(None).cast("date").alias("arrival_day"),
    )
    platform = raw_sources.clickstream_platform(spark, dataset).select(
        *columns,
        F.col("event_ts").cast("timestamp_ntz").alias("ts"),
        F.lit("new").alias("platform"),
        F.trunc("ingest_date", "month").alias("arrival_month"),
        F.col("ingest_date").alias("arrival_day"),
    )
    events = legacy.unionByName(platform).dropDuplicates(["event_id"]).cache()
    return platform, events


def lines_with_true_time(spark: SparkSession, dataset: str, events: DataFrame) -> DataFrame:
    lines = cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
    purchase_ts = (
        events.filter("event_type = 'purchase'").groupBy("order_id").agg(F.min("ts").alias("purchase_ts"))
    )
    lines = lines.join(purchase_ts, "order_id", "left").withColumn(
        "true_ts", F.coalesce("purchase_ts", "order_ts")
    )
    return lines


def print_time_ranges(events: DataFrame, lines: DataFrame) -> None:
    print("\n=== 1. time range of each source")
    (
        events.groupBy(F.concat(F.lit("events, "), F.col("platform"), F.lit(" platform")).alias("source"))
        .agg(F.min("ts").alias("first"), F.max("ts").alias("last"))
        .unionByName(
            lines.agg(F.min("true_ts").alias("first"), F.max("true_ts").alias("last")).withColumn(
                "source", F.lit("orders, true time")
            )
        )
        .unionByName(
            lines.agg(F.min("exported_at").alias("first"), F.max("exported_at").alias("last")).withColumn(
                "source", F.lit("order exports ran")
            )
        )
        .select("source", "first", "last")
        .show(truncate=False)
    )


def print_events_outside_window(events: DataFrame) -> DataFrame:
    """Prints section 2 and returns the events with their "outside" column."""
    print(f"=== 2. events outside [{WINDOW_START}, {WINDOW_END})")
    outside = F.when(F.col("ts") < F.lit(WINDOW_START).cast("timestamp_ntz"), "before").when(
        F.col("ts") >= F.lit(WINDOW_END).cast("timestamp_ntz"), "after"
    )
    events = events.withColumn("outside", outside)
    sessions_inside = (
        events.filter("outside IS NULL")
        .select("session_id")
        .distinct()
        .withColumn("session_has_events_inside", F.lit(True))
    )
    edge = (
        events.filter("outside IS NOT NULL")
        .join(sessions_inside, "session_id", "left")
        .na.fill(False, ["session_has_events_inside"])
    )
    (
        edge.groupBy("platform", "outside", "event_type", "session_has_events_inside")
        .agg(
            F.count(F.lit(1)).alias("events"),
            F.countDistinct("session_id").alias("sessions"),
            F.min("ts").alias("first"),
            F.max("ts").alias("last"),
            F.min("arrival_month").alias("arrival_month"),
        )
        .orderBy("platform", "outside", "event_type", "session_has_events_inside")
        .show(truncate=False)
    )
    return events


def print_new_platform_arrival_lag(platform: DataFrame) -> None:
    print("=== 3a. new platform: days between event date and first arrival folder")
    # An event delivered twice (F-03) counts at its first arrival, not at the
    # copy deduplication happened to keep.
    first_arrival = platform.groupBy("event_id").agg(
        F.min("ts").alias("ts"), F.min("arrival_day").alias("arrival_day")
    )
    lag_days = F.datediff("arrival_day", F.to_date("ts"))
    (
        first_arrival.groupBy(
            F.when(lag_days < 0, "arrived before it happened")
            .when(lag_days <= 7, F.concat(lag_days.cast("string"), F.lit(" days")))
            .otherwise("more than 7 days")
            .alias("arrival_lag")
        )
        .agg(
            F.count(F.lit(1)).alias("events"),
            F.min(lag_days).alias("min_days"),
            F.max(lag_days).alias("max_days"),
        )
        .orderBy("min_days")
        .show(truncate=False)
    )


def print_old_platform_arrival_lag(events: DataFrame) -> None:
    print("=== 3b. old platform: months between event month and arrival folder")
    lag_months = F.months_between("arrival_month", F.trunc("ts", "month")).cast("int")
    (
        events.filter("platform = 'old'")
        .groupBy(lag_months.alias("arrival_lag_months"))
        .agg(F.count(F.lit(1)).alias("events"), F.min("ts").alias("first"), F.max("ts").alias("last"))
        .orderBy("arrival_lag_months")
        .show(truncate=False)
    )


def print_lines_after_export(lines: DataFrame) -> None:
    print("=== 4. order lines dated after the export that delivered them")
    (
        lines.groupBy(
            (F.col("order_ts") > F.col("exported_at")).alias("order_ts_after_export"),
            (F.col("true_ts") > F.col("exported_at")).alias("true_ts_after_export"),
        )
        .count()
        .orderBy("order_ts_after_export", "true_ts_after_export")
        .show(truncate=False)
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_event_times")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    platform, events = events_with_arrival(spark, dataset)
    lines = lines_with_true_time(spark, dataset, events)

    print_time_ranges(events, lines)
    events = print_events_outside_window(events)
    print_new_platform_arrival_lag(platform)
    print_old_platform_arrival_lag(events)
    print_lines_after_export(lines)
    spark.stop()


if __name__ == "__main__":
    main()
