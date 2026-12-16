"""Apply Finance's correction list to curated order lines, and record each row's outcome (ADR-002).

- Each listed line is corrected once, by one MERGE that sets discount_ghs to
  Finance's amount and correction_reason to Finance's reason; the exported
  discount stays in exported_discount_ghs.
- Every row of the list gets one outcome: applied; repeated row, same values;
  line not in exports (its order is exported, the line is not); or order not
  in exports. The list therefore reconciles row for row. Lines are looked
  up among the curated lines, so a quarantined line counts as not exported.
- A line listed twice with different amounts or reasons stops the run:
  choosing one would be a guess.
- Two flags keep Finance's open questions visible, by the line's true order
  time (F-05): bought outside every promotion window, and an amount that
  differs from the discount the promotion implies (quantity x unit price x
  the promotion's percentage). Both are applied as listed: Finance owns the
  amounts.
"""

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline_run import StopRun, plural

LINE_KEY = ["order_id", "line_no"]


def checked_list(corrections: DataFrame) -> DataFrame:
    """Finance's list with a copy number per line; stops if a line's copies disagree."""
    conflicting = (
        corrections.groupBy(*LINE_KEY)
        .agg(F.countDistinct("correct_discount_ghs", "reason").alias("versions"))
        .filter("versions > 1")
        .collect()
    )
    if conflicting:
        sample = [f"{row.order_id} line {row.line_no}" for row in conflicting[:5]]
        raise StopRun(
            f"{plural(len(conflicting), 'line')} listed twice with different "
            f"amounts or reasons (ADR-002), e.g. {sample}"
        )
    first = Window.partitionBy(*LINE_KEY).orderBy("raised_on")
    return corrections.withColumn("list_copy", F.row_number().over(first))


def merge(spark: SparkSession, target: str, listed: DataFrame, run_id: str, scope_sql: str) -> None:
    """One MERGE: correct the listed lines in scope on target (a branch identifier)."""
    listed.filter("list_copy = 1").createOrReplaceTempView("finance_corrections_to_apply")
    spark.sql(f"""
        MERGE INTO {target} order_line
        USING finance_corrections_to_apply correction
        ON order_line.order_id = correction.order_id AND order_line.line_no = correction.line_no
           AND {scope_sql}
        WHEN MATCHED THEN UPDATE SET order_line.discount_ghs = correction.correct_discount_ghs,
                                     order_line.correction_reason = correction.reason,
                                     order_line.run_id = '{run_id}'
    """)


def _implied_discounts(lines: DataFrame, promotions: DataFrame) -> DataFrame:
    """The promotion covering each line at its true time, and the discount it implies."""
    windows = promotions.select(
        F.col("promo_code").alias("promotion_code"),
        F.col("category").alias("promo_category"),
        "discount_pct",
        "starts_at",
        "ends_at",
    )
    in_window = (
        (F.col("order_ts") >= F.col("starts_at"))
        & (F.col("order_ts") < F.col("ends_at"))
        & ((F.col("promo_category") == "ALL") | (F.col("promo_category") == F.col("category")))
    )
    return (
        lines.join(windows, in_window)
        .groupBy(*LINE_KEY)
        .agg(
            F.max("discount_pct").alias("discount_pct"),
            F.max_by("promotion_code", "discount_pct").alias("promotion_code"),
            F.first("quantity").alias("quantity"),
            F.first("unit_price_ghs").alias("unit_price_ghs"),
        )
        .select(
            *LINE_KEY,
            "promotion_code",
            F.round(F.col("quantity") * F.col("unit_price_ghs") * F.col("discount_pct") / 100, 2)
            .cast("decimal(12,2)")
            .alias("implied_discount_ghs"),
        )
    )


def outcomes(listed: DataFrame, curated_lines: DataFrame, promotions: DataFrame) -> DataFrame:
    """Every list row with its outcome and flags, judged against all curated lines."""
    lines = curated_lines.select(*LINE_KEY, "order_ts", "category", "quantity", "unit_price_ghs")
    found_lines = lines.select(*LINE_KEY).withColumn("line_found", F.lit(True))
    found_orders = lines.select("order_id").distinct().withColumn("order_found", F.lit(True))
    applied = F.col("outcome") == "applied"
    return (
        listed.join(found_lines, LINE_KEY, "left")
        .join(found_orders, "order_id", "left")
        .join(
            _implied_discounts(lines.join(listed.select(*LINE_KEY).distinct(), LINE_KEY), promotions),
            LINE_KEY,
            "left",
        )
        .withColumn("outcome", _outcome())
        .select(
            *LINE_KEY,
            "correct_discount_ghs",
            "reason",
            "raised_on",
            "outcome",
            "promotion_code",
            "implied_discount_ghs",
            (applied & F.col("promotion_code").isNull()).alias("bought_outside_promotion_window"),
            (
                applied
                & F.col("implied_discount_ghs").isNotNull()
                & (F.col("implied_discount_ghs") != F.col("correct_discount_ghs"))
            ).alias("differs_from_implied_discount"),
        )
    )


def _outcome() -> Column:
    return (
        F.when(F.col("list_copy") > 1, "repeated row, same values")
        .when(F.col("line_found").isNotNull(), "applied")
        .when(F.col("order_found").isNotNull(), "line not in exports")
        .otherwise("order not in exports")
    )
