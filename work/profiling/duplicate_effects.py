"""Measure what the duplicates would do to promotion numbers if left in.

Order lines: for each promotion starting in November 2025 (the re-exported
month), revenue inside its window computed from every exported row, against
the same revenue keeping only the latest export of each (order_id, line_no).
Revenue uses the analyst's definition: quantity x unit price - discount, over
lines that are not cancelled, in the promotion's category unless it is "ALL".

Events: for 9 to 13 February 2026 (the re-delivered days), events per day with
every row, against distinct event_id.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/duplicate_effects.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402
from promotion_windows import lines_in_promotion_windows  # noqa: E402


def print_promotion_revenue_effect(
    spark: SparkSession, dataset: str, lines: DataFrame, deduplicated: DataFrame
) -> None:
    products = raw_sources.products(spark, dataset)
    promos = raw_sources.promotions(spark, dataset).filter(
        F.date_format("starts_at_local", "yyyy-MM") == "2025-11"
    )

    def promo_revenue(frame, label):
        in_window = lines_in_promotion_windows(frame, products, promos).filter(F.col("status") != "cancelled")
        return in_window.groupBy(F.col("promotion_code").alias("promo_code")).agg(
            F.count(F.lit(1)).alias(f"lines_{label}"),
            F.round(F.sum(cleaning.line_revenue_ghs()), 2).alias(f"revenue_{label}"),
        )

    print("\n=== November 2025 promotions: revenue in the window, all rows vs deduplicated")
    effect = (
        promo_revenue(lines, "all_rows")
        .join(promo_revenue(deduplicated, "deduplicated"), "promo_code")
        .withColumn(
            "inflation_pct", F.round((F.col("revenue_all_rows") / F.col("revenue_deduplicated") - 1) * 100, 1)
        )
        .orderBy("promo_code")
    )
    effect.show(truncate=False)


def print_lines_by_export(lines: DataFrame) -> None:
    print("=== November 2025 order lines by export (all rows)")
    (
        lines.filter(F.date_format("order_ts", "yyyy-MM") == "2025-11")
        .groupBy("export_date")
        .count()
        .orderBy("export_date")
        .show(truncate=False)
    )


def print_event_inflation(spark: SparkSession, dataset: str) -> None:
    print("=== 9 to 13 February 2026: events per day, all rows vs distinct event_id")
    events = raw_sources.clickstream_platform(spark, dataset).filter(
        F.col("ingest_date").between("2026-02-09", "2026-02-17")
    )
    (
        events.filter(F.to_date("event_ts").between("2026-02-09", "2026-02-13"))
        .groupBy(F.to_date("event_ts").alias("event_day"))
        .agg(
            F.count(F.lit(1)).alias("events_all_rows"), F.count_distinct("event_id").alias("events_distinct")
        )
        .withColumn(
            "inflation_pct", F.round((F.col("events_all_rows") / F.col("events_distinct") - 1) * 100, 1)
        )
        .orderBy("event_day")
        .show(truncate=False)
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_duplicate_effects")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    lines = cleaning.combined_order_lines(spark, dataset)
    deduplicated = cleaning.latest_order_lines(lines)

    print_promotion_revenue_effect(spark, dataset, lines, deduplicated)
    print_lines_by_export(lines)
    print_event_inflation(spark, dataset)
    spark.stop()


if __name__ == "__main__":
    main()
