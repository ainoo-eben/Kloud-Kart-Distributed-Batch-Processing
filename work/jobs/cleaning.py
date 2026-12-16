"""Cleaning rules proven in the data (see data_findings.md).

Each function applies one rule and names the finding that justifies it.
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

import raw_sources

# Columns both order-export variants share with the same type. customer_id is
# left out until its two encodings (number and text) are reconciled.
ORDER_COLUMNS = [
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
    "source_file",
]


def combined_order_lines(spark: SparkSession, dataset: str) -> DataFrame:
    """Every exported order line from both variants, before any cleaning."""
    return (
        raw_sources.orders_v1(spark, dataset)
        .select(*ORDER_COLUMNS)
        .unionByName(raw_sources.orders_v2(spark, dataset).select(*ORDER_COLUMNS))
    )


def latest_order_lines(lines: DataFrame) -> DataFrame:
    """Keep one copy of each (order_id, line_no): the one from the latest export.

    Finding F-02: a re-exported line differs from its earlier copy only by a
    status that moved from pending to final, so the latest copy is the most
    complete.
    """
    latest_first = Window.partitionBy("order_id", "line_no").orderBy(F.col("export_date").desc())
    return (
        lines.withColumn("copy_rank", F.row_number().over(latest_first))
        .filter("copy_rank = 1")
        .drop("copy_rank")
    )


def line_revenue_ghs():
    """The analyst's line revenue: quantity x unit price - discount."""
    return F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")
