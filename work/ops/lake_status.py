"""Show whether the last pipeline run finished, from the tables' own history.

    spark-submit --driver-memory 3g /home/jovyan/work/ops/lake_status.py <dataset>

For every table: the run whose data `main` shows, when it was committed, and
any branch a run left behind (a run that stopped or was killed before
publishing leaves its `run_<run id>` branch). Then the latest runs in
audit.reconciliation, and a verdict.

Read-only: it changes nothing. Used by work/runbooks/recovery.md.
"""

import sys
from dataclasses import fields
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import audit_branch  # noqa: E402  (jobs/ is not a package; added to the path above)
import lake_tables  # noqa: E402

# The sources each command records as published, by scope (see run_pipeline.py).
REFERENCE = {"products", "promotions"}
EVENTS = {"events", "hourly_shopper_counts"}
ORDER_LINES = {"order_lines", "finance_corrections"}
PROMOTION_PERFORMANCE = {"promotion_performance"}
RECENT_RUNS = 5


def main_state(spark: SparkSession, table: str, main) -> str:
    """The run whose data `main` holds. Table maintenance compacts files in snapshots that
    carry no run id (operation 'replace'); they change no rows, so the run is the latest
    ancestor that has one."""
    text = f"run {main.run_id}, committed {main.committed_at:%Y-%m-%d %H:%M:%S} UTC"
    if main.run_id is not None:
        return text
    ancestry = [row.snapshot_id for row in spark.sql(f"CALL lake.system.ancestors_of('{table}')").collect()]
    latest = spark.sql(f"""
        SELECT summary['run_id'] AS run_id, committed_at FROM {table}.snapshots
        WHERE snapshot_id IN ({", ".join(map(str, ancestry))}) AND summary['run_id'] IS NOT NULL
        ORDER BY committed_at DESC LIMIT 1""").first()
    if latest is None:
        return text
    return (
        f"run {latest.run_id}, committed {latest.committed_at:%Y-%m-%d %H:%M:%S} UTC; "
        f"files compacted by table maintenance at {main.committed_at:%Y-%m-%d %H:%M:%S} UTC"
    )


def published_snapshot_ids(spark: SparkSession, table: str) -> set[int]:
    """Every snapshot in `main`'s history, which readers have seen or can see."""
    return {row.snapshot_id for row in spark.sql(f"CALL lake.system.ancestors_of('{table}')").collect()}


def branch_state(ref, published: set[int]) -> str:
    """Whether the run committed on its branch, or the branch still points where it was made.

    A table written by two steps of one run (the quarantine, by events and by order lines)
    can have a branch that still points at a snapshot already in `main`'s history, which the
    run's earlier step published. That snapshot carries the run's id, but this step committed
    nothing on the branch.
    """
    if ref.snapshot_id in published:
        owner = (
            f"run {ref.run_id}'s snapshot" if ref.run_id is not None else "a snapshot no pipeline run wrote"
        )
        when = f"{ref.committed_at:%Y-%m-%d %H:%M:%S} UTC"
        return f"no commit on it: it still points at a version main already has, {owner} of {when}"
    if ref.run_id is not None and audit_branch.branch_name(ref.run_id) == ref.name:
        return f"the run committed on it at {ref.committed_at:%Y-%m-%d %H:%M:%S} UTC"
    made_from = (
        f"run {ref.run_id}'s snapshot"
        if ref.run_id is not None
        else "a snapshot no pipeline run wrote, such as a new table's empty one,"
    )
    return f"no commit by this run (made from {made_from} of {ref.committed_at:%Y-%m-%d %H:%M:%S} UTC)"


def expected_sources(job: str | None, scope: str) -> set[str] | None:
    """What a finished run of this command publishes; None if the command was not recorded."""
    if job == "run_pipeline":
        return (REFERENCE if scope == "full" else set()) | EVENTS | ORDER_LINES | PROMOTION_PERFORMANCE
    return {
        "build_reference": REFERENCE,
        "build_events": EVENTS,
        "build_order_lines": ORDER_LINES,
        "build_promotion_performance": PROMOTION_PERFORMANCE,
    }.get(job)


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    dataset = sys.argv[1]
    tables = lake_tables.for_dataset(dataset)
    spark = (
        SparkSession.builder.appName(f"lake_status {dataset}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    print(f"dataset {dataset}\n\n=== tables: what `main` shows, and runs left behind")
    left_behind: dict[str, list[str]] = {}
    for field in fields(tables):
        table = getattr(tables, field.name)
        if not spark.catalog.tableExists(table):
            print(f"{table}: does not exist yet")
            continue
        refs = spark.sql(f"""
            SELECT ref.name, ref.type, ref.snapshot_id, snap.committed_at, snap.summary['run_id'] AS run_id
            FROM {table}.refs ref LEFT JOIN {table}.snapshots snap USING (snapshot_id)
            ORDER BY ref.type, ref.name""").collect()
        published = None
        for ref in refs:
            if ref.name == "main":
                print(f"{table}: main shows {main_state(spark, table, ref)}")
            elif ref.name.startswith("run_"):
                if published is None:
                    published = published_snapshot_ids(spark, table)
                state = branch_state(ref, published)
                print(f"{table}:   LEFT BEHIND: branch {ref.name}, {state}; not visible on main")
                left_behind.setdefault(ref.name, []).append(table)

    print(f"\n=== the {RECENT_RUNS} latest runs in {tables.reconciliation}")
    runs = []
    if spark.catalog.tableExists(tables.reconciliation):
        # The job column was added later; a log written before it has none.
        has_job = "job" in spark.table(tables.reconciliation).columns
        job = "max(job)" if has_job else "CAST(NULL AS STRING)"
        runs = spark.sql(f"""
            SELECT run_id, scope, {job} AS job, max(recorded_at) AS last_recorded,
                   collect_set(CASE WHEN note LIKE 'published%' THEN source END) AS published,
                   collect_set(CASE WHEN note LIKE 'not published%' THEN source END) AS refused
            FROM {tables.reconciliation} WHERE dataset = '{dataset}'
            GROUP BY run_id, scope ORDER BY last_recorded DESC LIMIT {RECENT_RUNS}""").collect()
    for run in runs:
        expected = expected_sources(run.job, run.scope)
        missing = sorted(expected - set(run.published)) if expected is not None else []
        state = (
            "published: " + ", ".join(sorted(run.published))
            if not missing
            else f"INCOMPLETE, no publish recorded for {missing}"
        )
        refused = f"; refused to publish {sorted(run.refused)}" if run.refused else ""
        print(
            f"{run.run_id}  {run.job or 'command not recorded':<20} scope {run.scope:<7}  "
            f"last recorded {run.last_recorded:%Y-%m-%d %H:%M:%S} UTC  {state}{refused}"
        )

    print("\n=== verdict")
    latest_expected = runs and expected_sources(runs[0].job, runs[0].scope)
    latest_incomplete = bool(latest_expected) and latest_expected - set(runs[0].published)
    if not left_behind and not latest_incomplete:
        print("OK: no run left anything behind, and the latest recorded run published every step.")
    for branch, on_tables in sorted(left_behind.items()):
        print(
            f"NOT FINISHED: run {branch.removeprefix('run_')} stopped or was killed before "
            f"publishing {', '.join(on_tables)}. Readers never saw its writes. "
            f"Follow 'Recover a failed run' in the runbook."
        )
    if latest_incomplete:
        print(
            f"NOT FINISHED: the latest recorded run {runs[0].run_id} published only "
            f"{sorted(runs[0].published)}. Follow 'Recover a failed run' in the runbook."
        )
    spark.stop()


if __name__ == "__main__":
    main()
