"""Measure what the duplicates would do to promotion numbers if left in.

Order lines: for each promotion starting in November 2025 (the re-exported
month), revenue inside its window computed from every exported row, against
the same revenue keeping only the latest export of each (order_id, line_no).
Revenue uses the analyst's definition: quantity x unit price - discount, over
lines that are not cancelled, in the promotion's category unless it is "ALL".

Events: for 9 to 13 February 2026 (the re-delivered days), events per day with
every row, against distinct event_id.

Run inside the spark container:
    spark-submit /home/jovyan/work/profiling/duplicate_effects.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import raw_sources  # noqa: E402

COMMON = ["order_id", "line_no", "product_id", "quantity", "unit_price_ghs", "discount_ghs",
          "order_ts", "status", "export_date"]


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (SparkSession.builder.appName("profile_duplicate_effects")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    lines = (raw_sources.orders_v1(spark, dataset).select(*COMMON)
             .unionByName(raw_sources.orders_v2(spark, dataset).select(*COMMON)))
    latest_first = Window.partitionBy("order_id", "line_no").orderBy(F.col("export_date").desc())
    deduplicated = (lines.withColumn("copy_rank", F.row_number().over(latest_first))
                    .filter("copy_rank = 1").drop("copy_rank"))

    categories = raw_sources.products(spark, dataset).select("product_id", "category")
    promos = (raw_sources.promotions(spark, dataset)
              .filter(F.date_format("starts_at_local", "yyyy-MM") == "2025-11")
              .select("promo_code", F.col("category").alias("promo_category"),
                      "starts_at_local", "ends_at_local"))

    def promo_revenue(frame, label):
        in_window = (frame.join(categories, "product_id", "left")
                     .join(promos, (F.col("order_ts") >= F.col("starts_at_local"))
                           & (F.col("order_ts") < F.col("ends_at_local")))
                     .filter(F.col("status") != "cancelled")
                     .filter((F.col("promo_category") == "ALL")
                             | (F.col("category") == F.col("promo_category"))))
        return in_window.groupBy("promo_code").agg(
            F.count(F.lit(1)).alias(f"lines_{label}"),
            F.round(F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")), 2)
            .alias(f"revenue_{label}"))

    print("\n=== November 2025 promotions: revenue in the window, all rows vs deduplicated")
    effect = (promo_revenue(lines, "all_rows").join(promo_revenue(deduplicated, "deduplicated"), "promo_code")
              .withColumn("inflation_pct", F.round(
                  (F.col("revenue_all_rows") / F.col("revenue_deduplicated") - 1) * 100, 1))
              .orderBy("promo_code"))
    effect.show(truncate=False)

    print("=== November 2025 order lines by export (all rows)")
    (lines.filter(F.date_format("order_ts", "yyyy-MM") == "2025-11")
     .groupBy("export_date").count().orderBy("export_date").show(truncate=False))

    print("=== 9 to 13 February 2026: events per day, all rows vs distinct event_id")
    events = raw_sources.clickstream_platform(spark, dataset).filter(
        F.col("ingest_date").between("2026-02-09", "2026-02-17"))
    (events.filter(F.to_date("event_ts").between("2026-02-09", "2026-02-13"))
     .groupBy(F.to_date("event_ts").alias("event_day"))
     .agg(F.count(F.lit(1)).alias("events_all_rows"),
          F.count_distinct("event_id").alias("events_distinct"))
     .withColumn("inflation_pct", F.round(
         (F.col("events_all_rows") / F.col("events_distinct") - 1) * 100, 1))
     .orderBy("event_day").show(truncate=False))
    spark.stop()


if __name__ == "__main__":
    main()
