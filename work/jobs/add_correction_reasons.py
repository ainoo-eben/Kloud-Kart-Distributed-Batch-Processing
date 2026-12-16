"""Fill correction_reason on order lines corrected before the column existed (ADR-001, Phase 8).

    spark-submit --driver-memory 3g /home/jovyan/work/jobs/add_correction_reasons.py <dataset>

A one-off job, run once after lake_tables.ensure_tables has added the column.
From then on, build_order_lines.py sets the reason in the same MERGE that sets
Finance's amount.

  1. On this run's branch, one MERGE sets correction_reason from Finance's
     reason for every line whose published outcome is 'applied'. order_lines
     uses merge-on-read, so the MERGE writes small delete files and the 1,884
     changed rows; no existing data file is rewritten.
  2. Reconcile: every applied line carries Finance's amount and reason, and no
     line that was not corrected has a reason.
  3. Publish by fast-forwarding `main`, then record the counts in
     audit.reconciliation. Otherwise stop and leave the branch.

Rerunning it sets the same reasons again, so it is safe to rerun.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import audit_branch
import lake_tables
import pipeline_run
from corrections import LINE_KEY
from pipeline_run import Count, StopRun

SOURCE = "finance_corrections"
MUST_BE_ZERO = {
    "applied lines without Finance's amount",
    "applied lines without Finance's reason",
    "lines with a reason but no applied correction",
}


def main() -> None:
    spark, run = pipeline_run.start("add_correction_reasons", __doc__, monthly=False)
    pipeline_run.run_or_stop(spark, run, run_job)


def run_job(spark: SparkSession, run: pipeline_run.Run) -> None:
    pipeline_run.announce("add_correction_reasons", run)
    stage = pipeline_run.Stage()
    tables = run.tables
    pipeline_run.require(spark, tables.finance_corrections, "build_order_lines.py")
    lake_tables.ensure_tables(spark, tables)
    audit_branch.start(spark, [tables.order_lines], run.branch)
    stage.done("tables ready, branch created")

    (
        spark.table(tables.finance_corrections)
        .filter("outcome = 'applied'")
        .select(*LINE_KEY, "reason")
        .createOrReplaceTempView("applied_corrections")
    )
    spark.sql(f"""
        MERGE INTO {audit_branch.branch_of(tables.order_lines, run.branch)} order_line
        USING applied_corrections correction
        ON order_line.order_id = correction.order_id AND order_line.line_no = correction.line_no
        WHEN MATCHED AND NOT order_line.correction_reason <=> correction.reason
          THEN UPDATE SET order_line.correction_reason = correction.reason
    """)
    stage.done("reasons merged on the branch")

    counts = reconcile(spark, run)
    pipeline_run.show(counts)
    stage.done("reconciled from the branch")
    must_be_zero = [count for count in counts if count.stage in MUST_BE_ZERO and count.rows != 0]
    if must_be_zero:
        pipeline_run.record(spark, run, counts, outcome="not published")
        raise StopRun("; ".join(f"{count.source} {count.stage}: {count.rows:,}" for count in must_be_zero))

    audit_branch.publish(spark, [tables.order_lines], run.branch)
    pipeline_run.record(spark, run, counts, outcome="published")
    stage.done("published and recorded")
    print("published", flush=True)


def reconcile(spark: SparkSession, run: pipeline_run.Run) -> list[Count]:
    tables = run.tables
    lines = spark.read.option("branch", run.branch).table(tables.order_lines)
    applied = spark.table(tables.finance_corrections).filter("outcome = 'applied'")
    joined = applied.join(lines.select(*LINE_KEY, "discount_ghs", "correction_reason"), LINE_KEY)
    with_reason = lines.filter(F.col("correction_reason").isNotNull())
    return [
        Count(SOURCE, "applied corrections", applied.count()),
        Count(SOURCE, "lines with a reason", with_reason.count()),
        Count(
            SOURCE,
            "applied lines without Finance's amount",
            joined.filter(F.col("discount_ghs") != F.col("correct_discount_ghs")).count(),
        ),
        Count(
            SOURCE,
            "applied lines without Finance's reason",
            joined.filter(~F.col("correction_reason").eqNullSafe(F.col("reason"))).count(),
        ),
        Count(
            SOURCE,
            "lines with a reason but no applied correction",
            with_reason.join(applied.select(*LINE_KEY), LINE_KEY, "left_anti").count(),
        ),
    ]


if __name__ == "__main__":
    main()
