"""Summarise the promotion table for the memo to Nana.

    spark-submit --driver-memory 3g /home/jovyan/work/ops/promotion_summary.py <dataset>

Reads marts.promotion_performance and prints, for flash sales and Black
Fridays separately, how many promotions there are, each verdict, and the
promotion window's retail revenue as a multiple of its comparable ordinary
days (lift + 1): median, smallest and largest. Then the promotions Finance's
corrections changed.

Read-only: it changes nothing. The memo's figures come from its output.
"""

import sys
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import lake_tables  # noqa: E402  (jobs/ is not a package; added to the path above)

BLACK_FRIDAY = "Black Friday%"


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__.strip().splitlines()[2].strip())
    table = lake_tables.for_dataset(sys.argv[1]).promotion_performance
    spark = (
        SparkSession.builder.appName(f"promotion_summary {sys.argv[1]}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    kind = f"CASE WHEN promo_name LIKE '{BLACK_FRIDAY}' THEN 'Black Friday' ELSE 'flash sale' END"

    print(f"=== {table}: verdicts")
    spark.sql(f"""
        SELECT {kind} AS kind, retail_orders_verdict, retail_revenue_verdict, COUNT(*) AS promotions
        FROM {table} GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""").show(truncate=False)

    print("=== retail revenue in the window, as a multiple of comparable ordinary days")
    spark.sql(f"""
        SELECT {kind} AS kind, COUNT(*) AS promotions,
               ROUND(PERCENTILE(retail_revenue_lift + 1, 0.5), 1) AS median_multiple,
               ROUND(MIN(retail_revenue_lift + 1), 1) AS smallest_multiple,
               ROUND(MAX(retail_revenue_lift + 1), 1) AS largest_multiple,
               ROUND(MAX(retail_revenue_margin), 3) AS margin_of_error
        FROM {table} GROUP BY 1 ORDER BY 1""").show(truncate=False)

    print("=== promotions changed by Finance's corrections")
    spark.sql(f"""
        SELECT promo_code, promo_name, starts_at, lines_corrected_by_finance,
               retail_revenue_before_corrections_ghs, retail_revenue_ghs,
               ROUND(retail_revenue_lift + 1, 1) AS multiple_after, retail_revenue_verdict
        FROM {table} WHERE lines_corrected_by_finance > 0""").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
