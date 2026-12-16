"""Curate the product catalogue and the promotion calendar (ADR-001).

Both are small and every other table depends on them, so a bad row stops the
run instead of going to quarantine: a promotion dropped silently would vanish
from the promotion table, and a product dropped silently would send all its
events and order lines to quarantine. The check lists every offending row, so
one run shows everything a person must fix.

The calendar's times are written as local wall-clock times; the time zones
check showed they are UTC, so they become UTC instants with no change of value.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from pipeline_run import StopRun, plural

PRODUCT_COLUMNS = [
    "product_id",
    "product_name",
    "category",
    "subcategory",
    "brand",
    "list_price_ghs",
    "launched_on",
]
PROMOTION_COLUMNS = [
    "promo_code",
    "promo_name",
    "category",
    "hero_product_id",
    "discount_pct",
    "starts_at",
    "ends_at",
]
ALL_CATEGORIES = "ALL"  # a promotion on every category


def _with_copies(rows: DataFrame, key: str) -> DataFrame:
    """Adds `copies`: how many rows share this row's key."""
    return rows.withColumn("copies", F.count(F.lit(1)).over(Window.partitionBy(key)))


def _stop_on_problems(rows: DataFrame, rules: dict[str, Column], key: str, name: str) -> None:
    """Stop listing every row that breaks a rule; rules map a problem to its condition."""
    problems = []
    for problem, condition in rules.items():
        for row in rows.filter(condition).select(key).distinct().orderBy(key).collect():
            problems.append(f"{row[0]}: {problem}")
    if problems:
        raise StopRun(f"{plural(len(problems), 'problem')} in the {name}: " + "; ".join(problems[:20]))


def curated_products(raw: DataFrame) -> DataFrame:
    _stop_on_problems(
        _with_copies(raw, "product_id"),
        {
            "missing product_id": F.col("product_id").isNull(),
            "product_id listed more than once": F.col("product_id").isNotNull() & (F.col("copies") > 1),
            "missing category": F.col("category").isNull(),
            "missing or negative list price": F.col("list_price_ghs").isNull()
            | (F.col("list_price_ghs") < 0),
        },
        "product_id",
        "product catalogue",
    )
    return raw.select(*PRODUCT_COLUMNS)


def curated_promotions(raw: DataFrame, products: DataFrame) -> DataFrame:
    promotions = raw.withColumn("starts_at", F.col("starts_at_local").cast("timestamp")).withColumn(
        "ends_at", F.col("ends_at_local").cast("timestamp")
    )
    categories = [row.category for row in products.select("category").distinct().collect()]
    product_ids = products.select(F.col("product_id").alias("known_product")).distinct()
    checked = _with_copies(promotions, "promo_code").join(
        F.broadcast(product_ids), F.col("hero_product_id") == F.col("known_product"), "left"
    )
    _stop_on_problems(
        checked,
        {
            "missing promo_code": F.col("promo_code").isNull(),
            "promo_code listed more than once": F.col("promo_code").isNotNull() & (F.col("copies") > 1),
            "missing start or end": F.col("starts_at").isNull() | F.col("ends_at").isNull(),
            "ends before it starts": F.col("ends_at") <= F.col("starts_at"),
            # The promotion table compares windows hour by hour (ADR-003).
            "starts or ends off the hour": (F.date_trunc("hour", "starts_at") != F.col("starts_at"))
            | (F.date_trunc("hour", "ends_at") != F.col("ends_at")),
            "discount not between 1 and 99%": F.col("discount_pct").isNull()
            | ~F.col("discount_pct").between(1, 99),
            "category not in the catalogue": F.col("category").isNull()
            | ~F.col("category").isin(categories + [ALL_CATEGORIES]),
            "hero product not in the catalogue": F.col("hero_product_id").isNotNull()
            & F.col("known_product").isNull(),
        },
        "promo_code",
        "promotion calendar",
    )
    return promotions.select(*PROMOTION_COLUMNS)
