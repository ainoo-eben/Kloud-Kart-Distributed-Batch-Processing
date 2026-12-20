"""Detection queries for duplicated events and duplicated order lines.

Events: an event_id seen more than once is a duplicate. For each platform it
reports how many ids repeat, how many extra rows they add, whether the copies
are identical in every exported column, and which arrival folders and event
days the copies come from.

Order lines: (order_id, line_no) seen more than once is a duplicate. It reports
how many repeat, which exports the copies come from, and which columns differ
between copies.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/duplicates.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import raw_sources  # noqa: E402

LINEAGE_COLUMNS = {
    "source_file",
    "year",
    "month",
    "arrival_month",
    "ingest_date",
    "export_date",
    "exported_at",
}


def show(frame: DataFrame, rows: int = 20) -> None:
    frame.show(rows, truncate=False)


def profile_events(name: str, events: DataFrame, arrival_column: str) -> None:
    exported = [column for column in events.columns if column not in LINEAGE_COLUMNS]
    per_id = events.groupBy("event_id").agg(
        F.count(F.lit(1)).alias("copies"),
        F.count_distinct(
            *[F.coalesce(F.col(column).cast("string"), F.lit("<null>")) for column in exported]
        ).alias("distinct_versions"),
    )
    totals = per_id.agg(
        F.sum("copies").alias("rows"),
        F.count(F.lit(1)).alias("distinct_event_ids"),
        F.sum(F.when(F.col("copies") > 1, 1).otherwise(0)).alias("repeated_ids"),
        F.sum(F.col("copies") - 1).alias("extra_rows"),
        F.max("copies").alias("max_copies"),
        F.sum(F.when(F.col("distinct_versions") > 1, 1).otherwise(0)).alias("ids_with_differing_copies"),
    )
    print(f"\n=== {name}: duplicated event_id")
    show(totals)
    repeated = per_id.filter("copies > 1").select("event_id")
    copies = events.join(repeated, "event_id")
    print(f"{name}: where the copies are, by arrival folder and event day")
    show(
        copies.groupBy(arrival_column, F.to_date("event_ts").alias("event_day"))
        .count()
        .orderBy(arrival_column, "event_day"),
        40,
    )


def profile_order_lines(lines: DataFrame) -> None:
    key = ["order_id", "line_no"]
    compared = [column for column in lines.columns if column not in LINEAGE_COLUMNS and column not in key]
    per_key = lines.groupBy(*key).agg(F.count(F.lit(1)).alias("copies"))
    print("\n=== order lines: duplicated (order_id, line_no)")
    show(
        per_key.agg(
            F.sum("copies").alias("rows"),
            F.count(F.lit(1)).alias("distinct_lines"),
            F.sum(F.when(F.col("copies") > 1, 1).otherwise(0)).alias("repeated_lines"),
            F.sum(F.col("copies") - 1).alias("extra_rows"),
            F.max("copies").alias("max_copies"),
        )
    )
    copies = lines.join(per_key.filter("copies > 1").select(*key), key)
    print("order lines: exports the copies come from, by month of order_ts")
    show(
        copies.groupBy("export_date", F.date_format("order_ts", "yyyy-MM").alias("order_month"))
        .count()
        .orderBy("export_date", "order_month")
    )
    print_differing_columns(copies, key, compared)
    print_status_transitions(copies, key)


def print_differing_columns(copies: DataFrame, key: list[str], compared: list[str]) -> None:
    print("order lines: columns whose value differs between copies of the same line")
    differing = copies.groupBy(*key).agg(
        *[
            F.count_distinct(F.coalesce(F.col(column).cast("string"), F.lit("<null>"))).alias(column)
            for column in compared
        ]
    )
    show(
        differing.agg(
            *[F.sum(F.when(F.col(column) > 1, 1).otherwise(0)).alias(column) for column in compared]
        )
    )


def print_status_transitions(copies: DataFrame, key: list[str]) -> None:
    print("order lines: status in the earlier export -> status in the later export, per repeated line")
    ranked = copies.select(*key, "export_date", "status")
    earlier = ranked.groupBy(*key).agg(F.min("export_date").alias("export_date"))
    later = ranked.groupBy(*key).agg(F.max("export_date").alias("export_date"))
    transitions = (
        ranked.join(earlier, key + ["export_date"])
        .withColumnRenamed("status", "earlier_status")
        .drop("export_date")
        .join(
            ranked.join(later, key + ["export_date"])
            .withColumnRenamed("status", "later_status")
            .drop("export_date"),
            key,
        )
    )
    show(
        transitions.groupBy("earlier_status", "later_status")
        .count()
        .orderBy("earlier_status", "later_status")
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_duplicates")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    legacy = raw_sources.clickstream_legacy(spark, dataset).withColumn(
        "arrival_month", F.format_string("%d-%02d", "year", "month")
    )
    profile_events("old platform", legacy, "arrival_month")
    profile_events("new platform", raw_sources.clickstream_platform(spark, dataset), "ingest_date")

    common = [
        "order_id",
        "line_no",
        "product_id",
        "quantity",
        "unit_price_ghs",
        "discount_ghs",
        "promo_code",
        "order_ts",
        "channel",
        "city",
        "status",
        "exported_at",
        "export_date",
    ]
    lines = (
        raw_sources.orders_v1(spark, dataset)
        .select(*common)
        .unionByName(raw_sources.orders_v2(spark, dataset).select(*common))
    )
    profile_order_lines(lines)
    spark.stop()


if __name__ == "__main__":
    main()
