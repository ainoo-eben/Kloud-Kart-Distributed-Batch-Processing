"""Build lake.curated.events and its quarantine rows: the full history, or one month.

    spark-submit /home/jovyan/work/jobs/build_events.py <dataset> [YYYY-MM]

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

import re
import sys
import time
from datetime import UTC, datetime
from uuid import uuid4

from pyspark.errors import PySparkException
from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

import audit_branch
import events
import lake_tables
import raw_sources


def new_run_id() -> str:
    return f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}_{uuid4().hex[:6]}"


def month_bounds(month: str) -> tuple[datetime, datetime]:
    start = events.month_start(month)
    following = events.next_month(start)
    return (datetime(start.year, start.month, 1, tzinfo=UTC),
            datetime(following.year, following.month, 1, tzinfo=UTC))


def scope_filters(month: str | None) -> tuple[Column, Column]:
    """The rows this run replaces, in curated.events and in audit.quarantine."""
    in_events = F.col("source") == "events"
    if month is None:
        return F.lit(True), in_events
    start, end = month_bounds(month)
    return ((F.col("event_ts") >= F.lit(start)) & (F.col("event_ts") < F.lit(end)),
            in_events & (F.col("row_month") == F.lit(start.date())))


class Stage:
    """Prints how long each step took. Not a measurement: Phase 7 uses the Spark UI."""

    def __init__(self) -> None:
        self.started = time.monotonic()

    def done(self, name: str) -> None:
        now = time.monotonic()
        print(f"  {name}: {now - self.started:,.0f} s", flush=True)
        self.started = now


def main() -> None:
    if len(sys.argv) not in (2, 3):
        raise SystemExit(__doc__)
    dataset = sys.argv[1]
    month = sys.argv[2] if len(sys.argv) == 3 else None
    if month is not None and not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
        raise SystemExit(f"month must be YYYY-MM, got {month!r}")
    scope = month or "full"
    run_id = new_run_id()
    branch = audit_branch.branch_name(run_id)
    tables = [lake_tables.EVENTS, lake_tables.QUARANTINE]

    spark = (SparkSession.builder.appName(f"build_events {dataset} {scope}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    print(f"run {run_id}: events, dataset {dataset}, scope {scope}, branch {branch}", flush=True)
    stage = Stage()

    lake_tables.ensure_tables(spark)
    audit_branch.start(spark, tables, branch)
    stage.done("tables ready, branch created")

    result = events.build_events(spark, dataset, raw_sources.products(spark, dataset), month)
    events_scope, quarantine_scope = scope_filters(month)
    try:
        (result.curated.withColumn("run_id", F.lit(run_id))
         .writeTo(audit_branch.branch_of(lake_tables.EVENTS, branch))
         .option("snapshot-property.run_id", run_id)
         .overwrite(events_scope))
        stage.done("curated events written to the branch")
        (result.quarantine.withColumn("run_id", F.lit(run_id))
         .writeTo(audit_branch.branch_of(lake_tables.QUARANTINE, branch))
         .option("snapshot-property.run_id", run_id)
         .overwrite(quarantine_scope))
        stage.done("quarantine written to the branch")
    except PySparkException as error:
        if events.STOP_PREFIX not in str(error):
            raise
        reason = str(error).split(events.STOP_PREFIX, 1)[1].splitlines()[0]
        print(f"\nSTOPPED, nothing published: {reason}\nbranch {branch} left for inspection")
        spark.stop()
        sys.exit(2)

    counts = reconcile(spark, result, branch, events_scope, quarantine_scope, month)
    stage.done("reconciled from the branch")
    unexplained = counts["unexplained"]
    if unexplained != 0:
        record(spark, run_id, dataset, scope, counts, note="not published")
        print(f"\nSTOPPED, nothing published: {unexplained:,} rows unexplained\n"
              f"branch {branch} left for inspection")
        spark.stop()
        sys.exit(2)

    audit_branch.publish(spark, tables, branch)
    record(spark, run_id, dataset, scope, counts, note="published")
    stage.done("published and recorded")
    spark.stop()
    print("\npublished")


def reconcile(spark: SparkSession, result: events.EventsResult, branch: str,
              events_scope: Column, quarantine_scope: Column, month: str | None) -> dict[str, int]:
    """Counts for the run's scope: rows read, and what the branch now holds."""
    on_branch = lambda table: spark.read.option("branch", branch).table(table)  # noqa: E731
    counts = {"rows read": result.read.count(),
              "curated": on_branch(lake_tables.EVENTS).filter(events_scope).count()}
    by_reason = (on_branch(lake_tables.QUARANTINE).filter(quarantine_scope)
                 .groupBy("reason").count().collect())
    for row in by_reason:
        counts[f"quarantined: {row.reason}"] = row["count"]
    counts["unexplained"] = counts["rows read"] - sum(
        count for stage, count in counts.items() if stage != "rows read")
    if month is None:
        counts["outside the month reprocess window"] = (
            result.read.filter(events.outside_reprocess_window()).count())
    for stage, count in counts.items():
        print(f"    {stage}: {count:,}")
    return counts


def record(spark: SparkSession, run_id: str, dataset: str, scope: str,
           counts: dict[str, int], note: str) -> None:
    recorded_at = datetime.now(UTC)
    rows = [(run_id, recorded_at, dataset, scope, "events", stage, count, note)
            for stage, count in counts.items()]
    (spark.createDataFrame(rows, spark.table(lake_tables.RECONCILIATION).schema)
     .writeTo(lake_tables.RECONCILIATION)
     .option("snapshot-property.run_id", run_id)
     .append())


if __name__ == "__main__":
    main()
