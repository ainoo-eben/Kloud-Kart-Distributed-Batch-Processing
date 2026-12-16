"""Show what Finance's corrections changed, read by time travel from the tagged versions.

    spark-submit --driver-memory 3g /home/jovyan/work/ops/correction_time_travel.py <dataset>

A full rebuild tags the order lines `before_corrections` and
`after_corrections` (ADR-002). This reads the table as it was at each tag,
not the current one, and prints:

1. the two tags: snapshot and commit time;
2. the whole table at each tag: lines, discounts, and revenue of lines not
   cancelled;
3. revenue not cancelled, at each tag, for every promotion whose revenue
   differs between them (a line is in a promotion's window as in the
   promotion table: its order time inside the window, its product in the
   promotion's category);
4. the lines whose discount differs between the tags, checked against the
   current table, where each corrected line keeps its exported discount.

Read-only: it changes nothing.
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import lake_tables  # noqa: E402  (jobs/ is not a package; added to the path above)
from promotion_windows import lines_in_promotion_windows  # noqa: E402

TAGS = ("before_corrections", "after_corrections")
LINE_KEY = ["order_id", "line_no"]
REVENUE = "quantity * unit_price_ghs - discount_ghs"


def at_tag(spark: SparkSession, table: str, tag: str) -> DataFrame:
    return spark.sql(f"SELECT * FROM {table} VERSION AS OF '{tag}'")


def show_tags(spark: SparkSession, table: str) -> None:
    print(f"=== 1. tags on {table}")
    spark.sql(f"""
        SELECT ref.name AS tag, ref.snapshot_id, snap.committed_at
        FROM {table}.refs AS ref JOIN {table}.snapshots AS snap ON ref.snapshot_id = snap.snapshot_id
        WHERE ref.type = 'TAG' ORDER BY snap.committed_at""").show(truncate=False)


def show_totals(versions: dict[str, DataFrame]) -> None:
    print("=== 2. the whole table at each tag")
    rows = [
        version.agg(
            F.lit(tag).alias("tag"),
            F.count(F.lit(1)).alias("lines"),
            F.sum("discount_ghs").alias("discount_ghs"),
            F.sum(F.when(F.col("status") != "cancelled", F.expr(REVENUE))).alias("revenue_not_cancelled_ghs"),
        )
        for tag, version in versions.items()
    ]
    rows[0].unionByName(rows[1]).show(truncate=False)


def show_promotions(versions: dict[str, DataFrame], products: DataFrame, promotions: DataFrame) -> None:
    print("=== 3. promotions whose revenue (not cancelled) differs between the tags")
    windows = promotions.select(
        "promo_code",
        "category",
        F.col("starts_at").alias("starts_at_local"),
        F.col("ends_at").alias("ends_at_local"),
    )
    revenue = {}
    for tag, version in versions.items():
        sold = version.filter("status != 'cancelled'").select(
            *LINE_KEY, "product_id", "order_ts", F.expr(REVENUE).alias("revenue")
        )
        revenue[tag] = (
            lines_in_promotion_windows(sold, products, windows)
            .groupBy("promotion_code")
            .agg(F.sum("revenue").alias(f"{tag}_ghs"))
        )
    before, after = (f"{tag}_ghs" for tag in TAGS)
    (
        revenue[TAGS[0]]
        .join(revenue[TAGS[1]], "promotion_code", "full")
        .filter(f"{before} != {after}")
        .withColumn("change_ghs", F.col(after) - F.col(before))
        .withColumn("change_pct", F.round(F.col("change_ghs") / F.col(before) * 100, 1))
        .orderBy("promotion_code")
        .show(truncate=False)
    )


def show_changed_lines(versions: dict[str, DataFrame], current: DataFrame) -> None:
    print("=== 4. lines whose discount differs between the tags")
    before, after = (
        versions[tag].select(*LINE_KEY, F.col("discount_ghs").alias(f"{tag}_discount"), "status")
        for tag in TAGS
    )
    changed = before.drop("status").join(after, LINE_KEY).filter(f"{TAGS[0]}_discount != {TAGS[1]}_discount")
    changed.agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum(F.col(f"{TAGS[1]}_discount") - F.col(f"{TAGS[0]}_discount")).alias("added_discount_ghs"),
        F.sum((F.col("status") == "cancelled").cast("int")).alias("of_them_cancelled"),
    ).show(truncate=False)
    changed_keys = changed.select(*LINE_KEY)
    kept = current.filter("discount_ghs != exported_discount_ghs").select(*LINE_KEY)
    same = changed_keys.exceptAll(kept).isEmpty() and kept.exceptAll(changed_keys).isEmpty()
    print(f"the same lines as the current table's corrected lines (discount unlike the exported one): {same}")


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__.strip().splitlines()[2].strip())
    tables = lake_tables.for_dataset(sys.argv[1])
    spark = (
        SparkSession.builder.appName(f"correction_time_travel {sys.argv[1]}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    show_tags(spark, tables.order_lines)
    versions = {tag: at_tag(spark, tables.order_lines, tag) for tag in TAGS}
    show_totals(versions)
    show_promotions(versions, spark.table(tables.products), spark.table(tables.promotions))
    show_changed_lines(versions, spark.table(tables.order_lines))
    spark.stop()


if __name__ == "__main__":
    main()
