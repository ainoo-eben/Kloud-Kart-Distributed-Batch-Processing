"""Build lake.curated.events and its quarantine rows: the full history, or one month.

    spark-submit /home/jovyan/work/jobs/build_events.py <dataset> [YYYY-MM]

Needs lake.curated.products (build_reference.py) for each product's category.

Steps (ADR-001, ADR-002):
  1. Create the tables if they are missing.
  2. Create this run's branch on curated.events and audit.quarantine.
  3. On the branch, replace the run's scope in one commit per table: every
     month for a full rebuild, or exactly one month's partition. Each commit
     carries the run id as a snapshot property.
  4. Reconcile from what the branch holds: rows read = curated + quarantined.
  5. If nothing is unexplained, publish by fast-forwarding `main`; then record
     the counts in audit.reconciliation. Otherwise stop and leave the branch
     unpublished, as evidence.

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


def main() -> None:
    spark, run = pipeline_run.start("build_events", __doc__)
    pipeline_run.run_or_stop(spark, run, run_job)


def run_job(spark: SparkSession, run: pipeline_run.Run) -> None:
    """The whole job in an open session; run_pipeline.py calls it too."""
    pipeline_run.announce("build_events", run)
    stage = pipeline_run.Stage()
    tables = run.tables
    written = [tables.events, tables.quarantine]
    pipeline_run.require(spark, tables.products, "build_reference.py")
    lake_tables.ensure_tables(spark, tables)
    audit_branch.start(spark, written, run.branch)
    stage.done("tables ready, branch created")

    events_scope = pipeline_run.time_in_month("event_ts", run.month)
    quarantine_scope = pipeline_run.quarantine_scope(SOURCE, run.month)
    try:
        # Inside the try: build_events ranks the repeated copies straight away,
        # so a stop rule can fire here as well as in the writes.
        result = events.build_events(spark, run.dataset, spark.table(tables.products), run.month)
        (result.curated.withColumn("run_id", F.lit(run.run_id))
         .writeTo(audit_branch.branch_of(tables.events, run.branch))
         .overwrite(events_scope))
        stage.done("curated events written to the branch")
        (result.quarantine.withColumn("run_id", F.lit(run.run_id))
         .writeTo(audit_branch.branch_of(tables.quarantine, run.branch))
         .overwrite(quarantine_scope))
        stage.done("quarantine written to the branch")
    except PySparkException as error:
        raise pipeline_run.stop_from(error) from error

    counts = reconcile(spark, run, result, events_scope, quarantine_scope)
    pipeline_run.show(counts)
    stage.done("reconciled from the branch")
    unexplained = next(c.rows for c in counts if c.stage == "unexplained")
    if unexplained != 0:
        pipeline_run.record(spark, run, counts, outcome="not published")
        raise StopRun(f"{unexplained:,} rows unexplained")

    audit_branch.publish(spark, written, run.branch)
    pipeline_run.record(spark, run, counts, outcome="published")
    stage.done("published and recorded")
    print("published", flush=True)


def reconcile(spark: SparkSession, run: pipeline_run.Run, result: events.EventsResult,
              events_scope: Column, quarantine_scope: Column) -> list[Count]:
    """Counts for the run's scope: rows read, and what the branch now holds."""
    def on_branch(table: str):
        return spark.read.option("branch", run.branch).table(table)

    read = result.read.count()
    counts = [Count(SOURCE, "rows read", read),
              Count(SOURCE, "curated", on_branch(run.tables.events).filter(events_scope).count())]
    for row in (on_branch(run.tables.quarantine).filter(quarantine_scope)
                .groupBy("reason").count().orderBy("reason").collect()):
        counts.append(Count(SOURCE, f"quarantined: {row.reason}", row["count"]))
    counts.append(Count(SOURCE, "unexplained", read - sum(c.rows for c in counts[1:])))
    if run.month is None:
        counts.append(Count(SOURCE, "outside the month reprocess window",
                            result.read.filter(events.outside_reprocess_window()).count()))
    return counts


if __name__ == "__main__":
    main()
