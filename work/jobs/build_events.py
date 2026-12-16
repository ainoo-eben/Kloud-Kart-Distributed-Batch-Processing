"""Build lake.curated.events, its hourly shopper counts and its quarantine rows:
the full history, or one month.

    spark-submit --driver-memory 3g /home/jovyan/work/jobs/build_events.py <dataset> [YYYY-MM]

Needs lake.curated.products (build_reference.py) for each product's category.

Steps (ADR-001, ADR-002):
  1. Create the tables if they are missing.
  2. Create this run's branch on curated.events, curated.hourly_shopper_counts
     and audit.quarantine.
  3. On the branch, replace the run's scope in one commit per table: every
     month for a full rebuild, or exactly one month's partition. Each commit
     carries the run id as a snapshot property. The hourly shopper counts are
     counted from the curated events the branch now holds.
  4. Reconcile from what the branch holds: rows read = curated + quarantined,
     and the hourly counts add up to the curated views, cart adds and purchases.
  5. If nothing is unexplained and the counts add up, publish by
     fast-forwarding `main`; then record the counts in audit.reconciliation.
     Otherwise stop and leave the branch unpublished, as evidence.

Rerunning a scope replaces it with the same rows, so the job is safe to rerun.
Run one build at a time: the hadoop catalog is not safe for concurrent writers.
"""

from pyspark.errors import PySparkException
from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

import audit_branch
import events
import lake_tables
import pipeline_run
from pipeline_run import Count, StopRun

SOURCE = "events"
COUNTS_SOURCE = "hourly_shopper_counts"
MUST_BE_ZERO = {"unexplained", "events the hourly counts do not add up to"}
# Adaptive query execution merges small shuffle partitions up to this size. At
# the default 64 MiB it merged the count of 108M event ids into 15 partitions
# whose counts did not fit in memory and spilled 828 MiB to disk; 16 MiB keeps
# them in memory (runtime_report.md, tuning step 8). This job only.
ADVISORY_PARTITION_SIZE = ("spark.sql.adaptive.advisoryPartitionSizeInBytes", "16m")


def main() -> None:
    spark, run = pipeline_run.start("build_events", __doc__)
    pipeline_run.run_or_stop(spark, run, run_job)


def run_job(spark: SparkSession, run: pipeline_run.Run) -> None:
    """The whole job in an open session; run_pipeline.py calls it too."""
    pipeline_run.announce("build_events", run)
    stage = pipeline_run.Stage()
    tables = run.tables
    written = [tables.events, tables.hourly_shopper_counts, tables.quarantine]
    pipeline_run.require(spark, tables.products, "build_reference.py")
    lake_tables.ensure_tables(spark, tables)
    audit_branch.start(spark, written, run.branch)
    stage.done("tables ready, branch created")

    events_scope = pipeline_run.time_in_month("event_ts", run.month)
    quarantine_scope = pipeline_run.quarantine_scope(SOURCE, run.month)
    setting, value = ADVISORY_PARTITION_SIZE
    default_size = spark.conf.get(setting)
    spark.conf.set(setting, value)
    try:
        # Inside the try: build_events ranks the repeated copies straight away,
        # so a stop rule can fire here as well as in the writes.
        result = events.build_events(spark, run.dataset, spark.table(tables.products), run.month)
        (
            result.curated.withColumn("run_id", F.lit(run.run_id))
            .writeTo(audit_branch.branch_of(tables.events, run.branch))
            .overwrite(events_scope)
        )
        stage.done("curated events written to the branch")
        curated_on_branch = spark.read.option("branch", run.branch).table(tables.events).filter(events_scope)
        (
            events.hourly_shopper_counts(curated_on_branch)
            .withColumn("run_id", F.lit(run.run_id))
            .writeTo(audit_branch.branch_of(tables.hourly_shopper_counts, run.branch))
            .overwrite(pipeline_run.time_in_month("hour", run.month))
        )
        stage.done("hourly shopper counts written to the branch")
        (
            result.quarantine.withColumn("run_id", F.lit(run.run_id))
            .writeTo(audit_branch.branch_of(tables.quarantine, run.branch))
            .overwrite(quarantine_scope)
        )
        stage.done("quarantine written to the branch")
    except PySparkException as error:
        raise pipeline_run.stop_from(error) from error
    finally:
        spark.conf.set(setting, default_size)

    counts = reconcile(spark, run, result, events_scope, quarantine_scope)
    pipeline_run.show(counts)
    stage.done("reconciled from the branch")
    failed = [count for count in counts if count.stage in MUST_BE_ZERO and count.rows != 0]
    if failed:
        pipeline_run.record(spark, run, counts, outcome="not published")
        raise StopRun("; ".join(f"{count.source} {count.stage}: {count.rows:,}" for count in failed))

    audit_branch.publish(spark, written, run.branch)
    pipeline_run.record(spark, run, counts, outcome="published")
    stage.done("published and recorded")
    print("published", flush=True)


def reconcile(
    spark: SparkSession,
    run: pipeline_run.Run,
    result: events.EventsResult,
    events_scope: Column,
    quarantine_scope: Column,
) -> list[Count]:
    """Counts for the run's scope: rows read, and what the branch now holds."""

    def on_branch(table: str):
        return spark.read.option("branch", run.branch).table(table)

    read = result.read.count()
    counts = [
        Count(SOURCE, "rows read", read),
        Count(SOURCE, "curated", on_branch(run.tables.events).filter(events_scope).count()),
    ]
    for row in (
        on_branch(run.tables.quarantine)
        .filter(quarantine_scope)
        .groupBy("reason")
        .count()
        .orderBy("reason")
        .collect()
    ):
        counts.append(Count(SOURCE, f"quarantined: {row.reason}", row["count"]))
    counts.append(Count(SOURCE, "unexplained", read - sum(count.rows for count in counts[1:])))
    shopper = (
        on_branch(run.tables.events)
        .filter(events_scope)
        .filter(F.col("event_type").isin(*events.SHOPPER_MEASURES.values()))
        .count()
    )
    totals = (
        on_branch(run.tables.hourly_shopper_counts)
        .filter(pipeline_run.time_in_month("hour", run.month))
        .filter(F.col("scope") == "ALL")
        .agg(
            F.count(F.lit(1)).alias("hours"),
            F.sum(sum(F.col(measure) for measure in events.SHOPPER_MEASURES)).alias("events"),
        )
        .first()
    )
    counts += [
        Count(COUNTS_SOURCE, "curated views, cart adds and purchases", shopper),
        Count(COUNTS_SOURCE, "hours with any of them", totals.hours),
        Count(COUNTS_SOURCE, "events the hourly counts do not add up to", shopper - (totals.events or 0)),
    ]
    if run.month is None:
        counts.append(
            Count(
                SOURCE,
                "outside the month reprocess window",
                result.read.filter(events.outside_reprocess_window()).count(),
            )
        )
    return counts


if __name__ == "__main__":
    main()
