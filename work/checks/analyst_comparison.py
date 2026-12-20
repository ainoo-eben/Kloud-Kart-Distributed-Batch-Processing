"""Compare the promotion table with the analyst's report, and explain every difference.

    spark-submit --driver-memory 3g /home/jovyan/work/checks/analyst_comparison.py \
        <dataset> <analyst report csv>

The analyst's script (analyst_promo_report.py) runs only on
small data, so the comparison uses a dataset it survives (dev, scale 0.02) and
the report it wrote there. For every promotion and measure it builds a bridge
from her number to the table's, one rule at a time:

  0. her report, as the script wrote it;
  1. her rules recomputed here from the raw exports: must equal step 0 for
     every promotion, which shows both read the same data the same way;
  2.. each finding corrected in turn (the order is fixed; each step's change
     is what that finding moves, given the steps before it);
  last: must equal the table for every promotion, so nothing is unexplained.

Her rules: a promotion's window is [start, end), on its category unless it
is "ALL"; events are counted by their raw names `page_view`, `cart_add` and
`purchase`, every delivered copy; orders and revenue come from every exported
copy of a line at its recorded time, cancelled lines left out, revenue =
quantity x unit price - exported discount, all customers.

Prints one block per measure: totals over all promotions per step, how many
promotions each step changes, the largest change, and the two checks.
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampNTZType

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402  (jobs/ is not a package; added to the path above)
import lake_tables  # noqa: E402
import promotion_performance  # noqa: E402
import raw_sources  # noqa: E402

REPORT_SCHEMA = StructType(
    [
        StructField("promo_code", StringType()),
        StructField("category", StringType()),
        StructField("starts_at", TimestampNTZType()),
        StructField("views", LongType()),
        StructField("cart_adds", LongType()),
        StructField("purchases", LongType()),
        StructField("orders", LongType()),
        StructField("revenue_ghs", DoubleType()),
        StructField("view_to_buy", DoubleType()),
    ]
)
HER_EVENT_NAMES = {"views": "page_view", "cart_adds": "cart_add", "purchases": "purchase"}
TABLE_EVENT_NAMES = promotion_performance.EVENT_MEASURES
MONEY_TOLERANCE = 0.01  # her revenue is a rounded float sum; the table's an exact decimal
failures: list[str] = []


def check(condition: bool, message: str) -> None:
    print(f"  {'ok  ' if condition else 'FAIL'} {message}", flush=True)
    if not condition:
        failures.append(message)


def event_counts(
    events: DataFrame, promotions: DataFrame, names: dict[str, str], type_column: str
) -> DataFrame:
    inside = promotion_performance.in_windows(events, "event_ts", promotions)
    return inside.groupBy("promo_code").agg(
        *[F.sum((F.col(type_column) == name).cast("long")).alias(measure) for measure, name in names.items()]
    )


def line_totals(lines: DataFrame, promotions: DataFrame, discount: str, every_status: bool) -> DataFrame:
    if not every_status:
        lines = lines.filter(F.col("status") != "cancelled")
    inside = promotion_performance.in_windows(lines, "order_ts", promotions)
    return inside.groupBy("promo_code").agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col(discount)).alias("revenue_ghs"),
    )


def report_bridge(
    name: str, steps: list[tuple[str, dict[str, float]]], codes: list[str], money: bool
) -> None:
    """Totals per step, promotions changed by each step, and the largest change."""
    show = (lambda value: f"{value:,.2f}") if money else (lambda value: f"{value:,.0f}")
    tolerance = MONEY_TOLERANCE if money else 0
    print(f"\n=== {name}")
    print(f"  {'step':<62} {'total':>18} {'promotions changed':>19}  largest change")
    previous = None
    for label, values in steps:
        total = sum(values.get(code, 0) for code in codes)
        if previous is None:
            print(f"  {label:<62} {show(total):>18}")
        else:
            changes = {code: values.get(code, 0) - previous.get(code, 0) for code in codes}
            moved = [code for code, change in changes.items() if abs(change) > tolerance]
            top = max(changes, key=lambda code: abs(changes[code]))
            largest = f"{top} {'+' if changes[top] >= 0 else ''}{show(changes[top])}" if moved else ""
            print(f"  {label:<62} {show(total):>18} {len(moved):>19}  {largest}")
        previous = values


def as_dict(frame: DataFrame, column: str) -> dict[str, float]:
    return {row.promo_code: float(row[column] or 0) for row in frame.select("promo_code", column).collect()}


def same(
    name: str, left: dict[str, float], right: dict[str, float], codes: list[str], tolerance: float, what: str
) -> None:
    gaps = {code: abs(left.get(code, 0) - right.get(code, 0)) for code in codes}
    off = [code for code, gap in gaps.items() if gap > tolerance]
    check(
        not off,
        f"{name}: {what} for all {len(codes)} promotions"
        + (f" (largest gap {max(gaps.values()):,.4f})" if tolerance else "")
        + (f"; differ: {', '.join(sorted(off)[:10])}" if off else ""),
    )


def raw_events_with_category(spark: SparkSession, dataset: str, products: DataFrame) -> DataFrame:
    """Both platforms, every delivered copy, her event names, times as UTC."""
    return (
        raw_sources.clickstream_legacy(spark, dataset)
        .select("event_id", "event_type", "product_id", F.col("event_ts").cast("timestamp").alias("event_ts"))
        .unionByName(
            raw_sources.clickstream_platform(spark, dataset).select(
                "event_id", "event_type", "product_id", "event_ts"
            )
        )
        .join(F.broadcast(products), "product_id", "left")
    )


def compare_events(
    spark: SparkSession,
    dataset: str,
    tables: lake_tables.Tables,
    report: DataFrame,
    table: DataFrame,
    promotions: DataFrame,
    products: DataFrame,
    codes: list[str],
) -> None:
    raw_events = raw_events_with_category(spark, dataset, products)
    curated_events = spark.table(tables.events)
    event_steps = [
        ("0. the analyst's report", report),
        (
            "1. her rules, recomputed from the raw exports",
            event_counts(raw_events, promotions, HER_EVENT_NAMES, "event_type"),
        ),
        (
            "2. one copy of each event (F-03: repeated delivery)",
            event_counts(raw_events.dropDuplicates(["event_id"]), promotions, HER_EVENT_NAMES, "event_type"),
        ),
        (
            "3. the new platform's names counted too (F-01) = the table",
            event_counts(curated_events, promotions, TABLE_EVENT_NAMES, "event_type"),
        ),
    ]
    for measure in HER_EVENT_NAMES:
        steps = [(label, as_dict(frame, measure)) for label, frame in event_steps]
        report_bridge(measure, steps, codes, money=False)
        same(measure, steps[0][1], steps[1][1], codes, 0, "her report = her rules recomputed")
        same(measure, steps[-1][1], as_dict(table, measure), codes, 0, "last step = the table")


def line_bridge_steps(
    spark: SparkSession,
    dataset: str,
    tables: lake_tables.Tables,
    report: DataFrame,
    promotions: DataFrame,
    products: DataFrame,
) -> list[tuple[str, DataFrame]]:
    """Orders and revenue, from her report to the table, one finding corrected per step."""
    raw_lines = cleaning.combined_order_lines(spark, dataset).join(F.broadcast(products), "product_id")
    curated = spark.table(tables.order_lines)
    large = promotion_performance.large_buyers(curated)
    retail = curated.join(F.broadcast(large), "customer_id", "left_anti")
    return [
        ("0. the analyst's report", report),
        (
            "1. her rules, recomputed from the raw exports",
            line_totals(raw_lines, promotions, "discount_ghs", every_status=False),
        ),
        (
            "2. one copy of each line, the latest export (F-02)",
            line_totals(
                cleaning.latest_order_lines(raw_lines), promotions, "discount_ghs", every_status=False
            ),
        ),
        (
            "3. true order time, the purchase event (F-05)",
            line_totals(curated, promotions, "exported_discount_ghs", every_status=False),
        ),
        (
            "4. Finance's corrections applied (F-06)",
            line_totals(curated, promotions, "discount_ghs", every_status=False),
        ),
        (
            "5. cancelled lines counted, every status (ADR-003) = table total",
            line_totals(curated, promotions, "discount_ghs", every_status=True),
        ),
        (
            "6. large buyers left out (F-09) = table retail, the verdict",
            line_totals(retail, promotions, "discount_ghs", every_status=True),
        ),
    ]


def compare_lines(
    spark: SparkSession,
    dataset: str,
    tables: lake_tables.Tables,
    report: DataFrame,
    table: DataFrame,
    promotions: DataFrame,
    products: DataFrame,
    codes: list[str],
) -> None:
    line_steps = line_bridge_steps(spark, dataset, tables, report, promotions, products)
    for measure, money, total_column, retail_column in (
        ("orders", False, "total_orders", "retail_orders"),
        ("revenue_ghs", True, "total_revenue_ghs", "retail_revenue_ghs"),
    ):
        steps = [(label, as_dict(frame, measure)) for label, frame in line_steps]
        report_bridge(measure, steps, codes, money)
        tolerance = MONEY_TOLERANCE if money else 0
        same(measure, steps[0][1], steps[1][1], codes, tolerance, "her report = her rules recomputed")
        same(
            measure,
            steps[5][1],
            as_dict(table, total_column),
            codes,
            tolerance,
            f"step 5 = the table's {total_column}",
        )
        same(
            measure,
            steps[6][1],
            as_dict(table, retail_column),
            codes,
            tolerance,
            f"step 6 = the table's {retail_column}",
        )


def main() -> None:
    dataset, report_path = sys.argv[1], sys.argv[2]
    spark = (
        SparkSession.builder.appName(f"analyst_comparison {dataset}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    tables = lake_tables.for_dataset(dataset)

    report = spark.read.schema(REPORT_SCHEMA).option("header", True).csv(report_path)
    table = spark.table(tables.promotion_performance)
    promotions = spark.table(tables.promotions)
    products = spark.table(tables.products).select("product_id", "category")
    codes = sorted(row.promo_code for row in promotions.select("promo_code").collect())
    print(
        f"dataset {dataset}: {len(codes)} promotions; analyst report {report_path} "
        f"({report.count()} rows); table {tables.promotion_performance}"
    )
    compare_events(spark, dataset, tables, report, table, promotions, products, codes)
    compare_lines(spark, dataset, tables, report, table, promotions, products, codes)

    spark.stop()
    if failures:
        print(f"\n{len(failures)} check(s) FAILED")
        raise SystemExit(1)
    print("\nall checks passed: every difference from the analyst's report is explained")


if __name__ == "__main__":
    main()
