"""Build lake.marts.promotion_performance, always in full (ADR-003).

    spark-submit --driver-memory 3g /home/jovyan/work/jobs/build_promotion_performance.py <dataset>

Needs the curated products, promotions, events, hourly shopper counts and
order lines (run_pipeline.py builds them, then this). It stops if the hourly
counts miss a month the events have (a table built before the counts existed:
run a full rebuild). One row per promotion; how each column is measured is
in promotion_performance.py.

It is rebuilt in full even after a one-month run: a promotion's comparison
days reach 14 days into the next month, and the margin of error is measured
across the whole history, so one month's change can move any row.

Steps (ADR-002): replace the table on this run's branch; reconcile (one row
per promotion; every row's retail revenue by status adds up to its retail
revenue, and retail plus the large buyers' revenue to the total); publish by
fast-forwarding `main`; record the counts in audit.reconciliation.
"""

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import audit_branch
import lake_tables
import pipeline_run
import promotion_performance
from pipeline_run import Count, StopRun

SOURCE = "promotion_performance"
# Its largest shuffle is about 240 MiB, so Spark's default of 200 shuffle
# partitions left most tasks empty; 8 is two per core (runtime_report.md,
# tuning step 6). Set for this job only: the events job shuffles 10 GB.
SHUFFLE_PARTITIONS = 8
MUST_BE_ZERO = {
    "unexplained",
    "rows whose retail revenue by status does not add up",
    "rows whose retail and large-buyer revenue do not add up to the total",
}


def main() -> None:
    spark, run = pipeline_run.start("build_promotion_performance", __doc__, monthly=False)
    pipeline_run.run_or_stop(spark, run, run_job)


def run_job(spark: SparkSession, run: pipeline_run.Run) -> None:
    """The whole job in an open session; run_pipeline.py calls it too."""
    pipeline_run.announce("build_promotion_performance", run)
    stage = pipeline_run.Stage()
    tables = run.tables
    for table, built_by in (
        (tables.products, "build_reference.py"),
        (tables.events, "build_events.py"),
        (tables.order_lines, "build_order_lines.py"),
    ):
        pipeline_run.require(spark, table, built_by)
    lake_tables.ensure_tables(spark, tables)
    missing = months_without_counts(spark, tables)
    if missing:
        raise StopRun(
            f"{tables.hourly_shopper_counts} has no counts for {plural_months(missing)} "
            f"that {tables.events} holds: run a full rebuild"
        )
    audit_branch.start(spark, [tables.promotion_performance], run.branch)
    stage.done("table ready, branch created")

    promotions = spark.table(tables.promotions).cache()
    default_partitions = spark.conf.get("spark.sql.shuffle.partitions")
    spark.conf.set("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)
    try:
        result = promotion_performance.build(
            spark,
            spark.table(tables.products),
            promotions,
            spark.table(tables.events),
            spark.table(tables.hourly_shopper_counts),
            spark.table(tables.order_lines),
        )
        stage.done("rules and margins of error measured")
        (
            result.table.withColumn("run_id", F.lit(run.run_id))
            .writeTo(audit_branch.branch_of(tables.promotion_performance, run.branch))
            .overwrite(F.lit(True))
        )
    except PySparkException as error:
        raise pipeline_run.stop_from(error) from error
    finally:
        spark.conf.set("spark.sql.shuffle.partitions", default_partitions)
    stage.done("written to the branch")

    counts = reconcile(spark, run, promotions.count(), result)
    pipeline_run.show(counts)
    stage.done("reconciled from the branch")
    failed = [count for count in counts if count.stage in MUST_BE_ZERO and count.rows != 0]
    if failed:
        pipeline_run.record(spark, run, counts, outcome="not published")
        raise StopRun("; ".join(f"{count.source} {count.stage}: {count.rows:,}" for count in failed))

    audit_branch.publish(spark, [tables.promotion_performance], run.branch)
    pipeline_run.record(spark, run, counts, outcome="published")
    stage.done("published and recorded")
    print("published", flush=True)


def months_without_counts(spark: SparkSession, tables: lake_tables.Tables) -> list[str]:
    """Months that have events but no hourly counts, from the tables' metadata (no data read)."""

    def months(table: str, field: str) -> set[str]:
        return {
            row.month
            for row in spark.sql(
                f"SELECT date_format(add_months(DATE'1970-01-01', partition.{field}), 'yyyy-MM') AS month "
                f"FROM {table}.partitions WHERE record_count > 0"
            ).collect()
        }

    return sorted(
        months(tables.events, "event_ts_month") - months(tables.hourly_shopper_counts, "hour_month")
    )


def plural_months(months: list[str]) -> str:
    return f"{len(months)} month{'s' if len(months) != 1 else ''} ({', '.join(months)})"


def reconcile(
    spark: SparkSession, run: pipeline_run.Run, promotions: int, result: promotion_performance.Result
) -> list[Count]:
    rows = spark.read.option("branch", run.branch).table(run.tables.promotion_performance)
    by_status = sum(F.col(f"retail_{status}_revenue_ghs") for status in promotion_performance.STATUSES)
    checks = rows.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum((by_status != F.col("retail_revenue_ghs")).cast("int")).alias("status"),
        F.sum(
            (
                F.col("retail_revenue_ghs") + F.col("large_buyer_revenue_ghs") != F.col("total_revenue_ghs")
            ).cast("int")
        ).alias("buyers"),
        F.sum(F.col("few_comparison_days").cast("int")).alias("few_days"),
        F.sum(F.col("one_line_over_10pct").cast("int")).alias("one_line"),
        *[
            F.sum((F.col(f"{measure}_verdict") == "higher than ordinary days").cast("int")).alias(measure)
            for measure in ("retail_orders", "retail_revenue")
        ],
    ).first()
    first, last = result.first_and_last_day
    margins = ", ".join(
        f"{measure} " + (f"±{margin:.1%}" if margin is not None else "not measurable")
        for measure, margin in result.margins.items()
    )
    return [
        Count(SOURCE, "promotions read", promotions),
        Count(SOURCE, "rows written", checks.rows),
        Count(SOURCE, "unexplained", promotions - checks.rows),
        Count(SOURCE, "rows whose retail revenue by status does not add up", checks.status or 0),
        Count(
            SOURCE, "rows whose retail and large-buyer revenue do not add up to the total", checks.buyers or 0
        ),
        Count(
            SOURCE, "days of history", (last - first).days + 1, f"{first.isoformat()} to {last.isoformat()}"
        ),
        Count(
            SOURCE,
            "days with almost no orders, left out of baselines",
            len(result.days_left_out),
            ", ".join(day.isoformat() for day in result.days_left_out) or None,
        ),
        Count(SOURCE, "large buyers", result.large_buyers),
        Count(SOURCE, "placebo windows measured", result.placebo_windows, margins),
        Count(SOURCE, "promotions with fewer than 7 comparison days", checks.few_days or 0),
        Count(SOURCE, "promotions where one line is over 10% of revenue", checks.one_line or 0),
        Count(SOURCE, "promotions with retail orders higher than ordinary days", checks.retail_orders or 0),
        Count(SOURCE, "promotions with retail revenue higher than ordinary days", checks.retail_revenue or 0),
    ]


if __name__ == "__main__":
    main()
