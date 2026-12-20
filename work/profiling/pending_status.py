"""Detection queries for order lines still "pending" in their latest export.

Works on order lines after removing duplicate copies (latest export kept). It
reports:
  1. the status mix of all lines;
  2. pending lines by how many days before their export the order was placed
     (if pending means "not finished when exported", it should only appear
     close to the export date);
  3. pending lines and revenue by order month;
  4. for each promotion with pending lines in its window, the share of its
     revenue that is pending.
Revenue is the analyst's definition (quantity x unit price - discount).

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/pending_status.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402
from promotion_windows import lines_in_promotion_windows  # noqa: E402


def share(part: str, whole: str):
    return F.round(F.col(part) / F.col(whole) * 100, 1)


def print_status_mix(lines: DataFrame) -> None:
    print("\n=== 1. status of every order line (latest export kept)")
    (
        lines.groupBy("status")
        .agg(F.count(F.lit(1)).alias("lines"), F.round(F.sum("revenue_ghs"), 2).alias("revenue_ghs"))
        .orderBy("status")
        .show(truncate=False)
    )


def print_pending_by_export_lag(lines: DataFrame) -> None:
    print("=== 2. lines by days between order date and export date")
    (
        lines.groupBy("days_before_export")
        .agg(F.count(F.lit(1)).alias("lines"), F.sum("is_pending").alias("pending_lines"))
        .withColumn("pending_pct", share("pending_lines", "lines"))
        .filter("pending_lines > 0 OR days_before_export <= 10")
        .orderBy("days_before_export")
        .show(40, truncate=False)
    )


def print_pending_by_month(lines: DataFrame) -> None:
    print("=== 3. pending lines and revenue by order month")
    (
        lines.groupBy(F.date_format("order_ts", "yyyy-MM").alias("order_month"), "export_date")
        .agg(
            F.count(F.lit(1)).alias("lines"),
            F.sum("is_pending").alias("pending_lines"),
            F.round(F.sum("revenue_ghs"), 2).alias("revenue_ghs"),
            F.round(F.sum(F.when(F.col("is_pending") == 1, F.col("revenue_ghs"))), 2).alias(
                "pending_revenue_ghs"
            ),
        )
        .withColumn("pending_revenue_pct", share("pending_revenue_ghs", "revenue_ghs"))
        .orderBy("order_month", "export_date")
        .show(40, truncate=False)
    )


def print_pending_promotions(spark: SparkSession, dataset: str, lines: DataFrame) -> None:
    print("=== 4. promotions with pending lines in their window (cancelled lines excluded)")
    in_window = lines_in_promotion_windows(
        lines, raw_sources.products(spark, dataset), raw_sources.promotions(spark, dataset)
    )
    (
        in_window.filter(F.col("status") != "cancelled")
        .groupBy("promotion_code", "starts_at_local")
        .agg(
            F.count(F.lit(1)).alias("lines"),
            F.sum("is_pending").alias("pending_lines"),
            F.round(F.sum("revenue_ghs"), 2).alias("revenue_ghs"),
            F.round(F.sum(F.when(F.col("is_pending") == 1, F.col("revenue_ghs"))), 2).alias(
                "pending_revenue_ghs"
            ),
        )
        .filter("pending_lines > 0")
        .withColumn("pending_revenue_pct", share("pending_revenue_ghs", "revenue_ghs"))
        .orderBy("starts_at_local")
        .show(80, truncate=False)
    )


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_pending_status")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    lines = (
        cleaning.latest_order_lines(cleaning.combined_order_lines(spark, dataset))
        .withColumn("revenue_ghs", cleaning.line_revenue_ghs())
        .withColumn("is_pending", (F.col("status") == "pending").cast("int"))
        .withColumn("days_before_export", F.datediff("export_date", F.to_date("order_ts")))
        .cache()
    )

    print_status_mix(lines)
    print_pending_by_export_lag(lines)
    print_pending_by_month(lines)
    print_pending_promotions(spark, dataset, lines)
    spark.stop()


if __name__ == "__main__":
    main()
