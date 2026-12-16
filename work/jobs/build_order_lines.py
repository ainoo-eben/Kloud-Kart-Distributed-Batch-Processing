"""Build lake.curated.order_lines with Finance's corrections: the full history, or one month.

    spark-submit --driver-memory 3g /home/jovyan/work/jobs/build_order_lines.py <dataset> [YYYY-MM]

Needs lake.curated.events (build_events.py) for each order's true time, and
lake.curated.products and lake.curated.promotions (build_reference.py).

Steps (ADR-001, ADR-002), all on this run's branch:
  1. Replace the scope's order lines in one commit, with the exported
     discounts. On a full rebuild, tag that snapshot `before_corrections`.
  2. Apply Finance's list to the scope's lines with one MERGE. On a full
     rebuild, tag the result `after_corrections`. (A month reprocess leaves
     both tags on the full rebuild they were made by; the exported discount
     column always holds the before value.)
  3. Replace the scope's quarantine rows, and the whole finance_corrections
     table, which records every list row's outcome against all curated lines.
  4. Reconcile: lines read = curated + quarantined; list rows = the sum of the
     outcomes; every applied line in scope carries Finance's amount and reason.
  5. Publish by fast-forwarding `main` on all three tables, then record the
     counts in audit.reconciliation. Otherwise stop and leave the branch.

Rerunning a scope replaces it with the same rows, so the job is safe to rerun.
Run one build at a time: the hadoop catalog is not safe for concurrent writers.
"""

from datetime import date, timedelta

from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import audit_branch
import corrections
import lake_tables
import order_lines
import pipeline_run
import raw_sources
from pipeline_run import Count, Run, StopRun

SOURCE = "order_lines"
LIST_SOURCE = "finance_corrections"
# Counts that must be zero before the run publishes.
MUST_BE_ZERO = {
    "unexplained",
    "applied lines without Finance's amount",
    "applied lines without Finance's reason",
}


def main() -> None:
    spark, run = pipeline_run.start("build_order_lines", __doc__)
    pipeline_run.run_or_stop(spark, run, run_job)


def run_job(spark: SparkSession, run: pipeline_run.Run) -> None:
    """The whole job in an open session; run_pipeline.py calls it too."""
    pipeline_run.announce("build_order_lines", run)
    stage = pipeline_run.Stage()
    tables = run.tables
    written = [tables.order_lines, tables.quarantine, tables.finance_corrections]
    pipeline_run.require(spark, tables.products, "build_reference.py")
    pipeline_run.require(spark, tables.events, "build_events.py")
    lake_tables.ensure_tables(spark, tables)
    audit_branch.start(spark, written, run.branch)
    stage.done("tables ready, branch created")

    try:
        listed = corrections.checked_list(raw_sources.corrections(spark, run.dataset)).cache()
        read = build(spark, run, listed, stage)
    except PySparkException as error:
        raise pipeline_run.stop_from(error) from error

    counts = reconcile(spark, run, listed, read)
    pipeline_run.show(counts)
    stage.done("reconciled from the branch")
    must_be_zero = [count for count in counts if count.stage in MUST_BE_ZERO and count.rows != 0]
    if must_be_zero:
        pipeline_run.record(spark, run, counts, outcome="not published")
        raise StopRun("; ".join(f"{count.source} {count.stage}: {count.rows:,}" for count in must_be_zero))

    audit_branch.publish(spark, written, run.branch)
    pipeline_run.record(spark, run, counts, outcome="published")
    stage.done("published and recorded")
    print("published", flush=True)


def on_branch(spark: SparkSession, table: str, branch: str) -> DataFrame:
    return spark.read.option("branch", branch).table(table)


def tag_branch_head(spark: SparkSession, table: str, branch: str, tag: str) -> None:
    snapshot = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = '{branch}'").first()[0]
    spark.sql(f"ALTER TABLE {table} CREATE OR REPLACE TAG {tag} AS OF VERSION {snapshot}")


def merge_scope_sql(month: str | None) -> str:
    if month is None:
        return "TRUE"
    start, end = pipeline_run.month_bounds(month)
    return (
        f"order_line.order_ts >= TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}' "
        f"AND order_line.order_ts < TIMESTAMP '{end:%Y-%m-%d %H:%M:%S}'"
    )


def build(spark: SparkSession, run: Run, listed: DataFrame, stage: pipeline_run.Stage) -> DataFrame:
    """Write the run's tables on its branch; return the lines read in scope, for reconcile()."""
    tables = run.tables
    result = order_lines.build_order_lines(
        spark, run.dataset, tables.events, spark.table(tables.products), run.month
    )
    lines_branch = audit_branch.branch_of(tables.order_lines, run.branch)

    (
        result.curated.withColumn("run_id", F.lit(run.run_id))
        .writeTo(lines_branch)
        .overwrite(pipeline_run.time_in_month("order_ts", run.month))
    )
    if run.month is None:
        tag_branch_head(spark, tables.order_lines, run.branch, "before_corrections")
    stage.done("curated order lines written to the branch")

    corrections.merge(spark, lines_branch, listed, run.run_id, merge_scope_sql(run.month))
    if run.month is None:
        tag_branch_head(spark, tables.order_lines, run.branch, "after_corrections")
    stage.done("Finance's corrections merged on the branch")

    (
        result.quarantine.withColumn("run_id", F.lit(run.run_id))
        .writeTo(audit_branch.branch_of(tables.quarantine, run.branch))
        .overwrite(pipeline_run.quarantine_scope(SOURCE, run.month))
    )
    stage.done("quarantine written to the branch")

    all_lines = on_branch(spark, tables.order_lines, run.branch)
    (
        corrections.outcomes(listed, all_lines, spark.table(tables.promotions))
        .withColumn("run_id", F.lit(run.run_id))
        .writeTo(audit_branch.branch_of(tables.finance_corrections, run.branch))
        .overwrite(F.lit(True))
    )
    stage.done("correction outcomes written to the branch")
    return result.read


def days_without_orders(lines: DataFrame, month: str | None) -> list[date]:
    """Days between the first and last order with no order line, within the scope."""
    days = lines.select(F.to_date("order_ts").alias("day"))
    first, last = days.agg(F.min("day"), F.max("day")).first()
    every_day = {first + timedelta(days=offset) for offset in range((last - first).days + 1)}
    missing = sorted(every_day - {row.day for row in days.distinct().collect()})
    if month is None:
        return missing
    start = pipeline_run.month_start(month)
    return [day for day in missing if (day.year, day.month) == (start.year, start.month)]


def reconcile(spark: SparkSession, run: Run, listed: DataFrame, read: DataFrame) -> list[Count]:
    """Counts for the run's scope, from what the branch now holds."""
    tables = run.tables
    lines = on_branch(spark, tables.order_lines, run.branch)
    in_scope = lines.filter(pipeline_run.time_in_month("order_ts", run.month))

    totals = read.agg(
        F.count(F.lit(1)).alias("read"),
        F.sum((F.col("order_ts_source") == "recorded").cast("int")).alias("without_purchase"),
        F.sum(F.col("shifted_an_hour").cast("int")).alias("shifted"),
    ).first()
    counts = [Count(SOURCE, "rows read", totals.read), Count(SOURCE, "curated", in_scope.count())]
    for row in (
        on_branch(spark, tables.quarantine, run.branch)
        .filter(pipeline_run.quarantine_scope(SOURCE, run.month))
        .groupBy("reason")
        .count()
        .orderBy("reason")
        .collect()
    ):
        counts.append(Count(SOURCE, f"quarantined: {row.reason}", row["count"]))
    counts.append(Count(SOURCE, "unexplained", totals.read - sum(count.rows for count in counts[1:])))
    counts.append(
        Count(SOURCE, "lines read with no purchase event (recorded time kept)", totals.without_purchase or 0)
    )
    counts.append(Count(SOURCE, "lines read recorded an hour after purchase (F-05)", totals.shifted or 0))
    missing_days = days_without_orders(lines, run.month)
    counts.append(
        Count(
            SOURCE,
            "days without orders",
            len(missing_days),
            ", ".join(day.isoformat() for day in missing_days[:10]) or None,
        )
    )

    outcomes = on_branch(spark, tables.finance_corrections, run.branch)
    list_rows = listed.count()
    counts.append(Count(LIST_SOURCE, "list rows", list_rows))
    by_outcome = outcomes.groupBy("outcome").count().orderBy("outcome").collect()
    for row in by_outcome:
        counts.append(Count(LIST_SOURCE, f"outcome: {row.outcome}", row["count"]))
    counts.append(Count(LIST_SOURCE, "unexplained", list_rows - sum(row["count"] for row in by_outcome)))
    flags = outcomes.agg(
        F.sum(F.col("bought_outside_promotion_window").cast("int")).alias("outside"),
        F.sum(F.col("differs_from_implied_discount").cast("int")).alias("differs"),
    ).first()
    counts.append(Count(LIST_SOURCE, "flag: bought outside every promotion window", flags.outside or 0))
    counts.append(Count(LIST_SOURCE, "flag: differs from the implied promotion discount", flags.differs or 0))
    applied = outcomes.filter("outcome = 'applied'").join(
        in_scope.select(*corrections.LINE_KEY, "discount_ghs", "correction_reason"), corrections.LINE_KEY
    )
    counts.append(
        Count(
            LIST_SOURCE,
            "applied lines without Finance's amount",
            applied.filter(F.col("discount_ghs") != F.col("correct_discount_ghs")).count(),
        )
    )
    counts.append(
        Count(
            LIST_SOURCE,
            "applied lines without Finance's reason",
            applied.filter(~F.col("correction_reason").eqNullSafe(F.col("reason"))).count(),
        )
    )
    return counts


if __name__ == "__main__":
    main()
