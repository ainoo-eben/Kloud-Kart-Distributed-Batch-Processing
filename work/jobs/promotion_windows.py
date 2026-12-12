"""Match order lines to promotion windows, as the analyst's script does.

Used to measure what a data problem does to promotion numbers. A line belongs
to a promotion when its order_ts falls in [starts_at_local, ends_at_local) and
its product is in the promotion's category, or the category is "ALL". This is
the analyst's definition, kept for comparison; it is not yet the curated one.

The calendar's promo_code is returned as promotion_code, so it cannot be
confused with the promo_code an order line carries.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def lines_in_promotion_windows(lines: DataFrame, products: DataFrame, promotions: DataFrame) -> DataFrame:
    categories = products.select("product_id", "category")
    promos = promotions.select(F.col("promo_code").alias("promotion_code"),
                               F.col("category").alias("promo_category"),
                               "starts_at_local", "ends_at_local")
    return (lines.join(categories, "product_id", "left")
            .join(promos, (F.col("order_ts") >= F.col("starts_at_local"))
                  & (F.col("order_ts") < F.col("ends_at_local")))
            .filter((F.col("promo_category") == "ALL")
                    | (F.col("category") == F.col("promo_category"))))
