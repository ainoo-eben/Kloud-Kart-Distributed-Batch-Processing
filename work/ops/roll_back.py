"""Roll every table back to what a known-good run published.

    # look only, then roll back
    spark-submit --driver-memory 3g /home/jovyan/work/ops/roll_back.py <dataset> <run id>
    spark-submit --driver-memory 3g /home/jovyan/work/ops/roll_back.py <dataset> <run id> --apply

The tables depend on each other (order lines take their times from events,
quarantine holds rows from both), so they are rolled back together: each
table's `main` moves to the last snapshot that run published on it. A table
the run did not write (for example the reference tables, after a month run)
is left as it is; lake_status.py shows which run it holds. Nothing is
deleted: the later snapshots stay in each table's history, so a rollback can
itself be undone by rolling back to the later run.

Every table is checked before any is moved. The table-maintenance job keeps
each table's last three runs, so an older run's snapshots may be gone from a
table it wrote: then nothing is rolled back, because rolling back only the
other tables would leave them disagreeing.

audit.reconciliation is an append-only log and is never rolled back.
Refuses to run while any other Spark job is running.
"""

import sys
from dataclasses import fields
from datetime import UTC
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import lake_tables  # noqa: E402  (jobs/ is not a package; added to the path above)
from clean_up_run import run_started  # noqa: E402
from pipeline_run import other_spark_jobs  # noqa: E402


def main() -> None:
    if len(sys.argv) not in (3, 4) or (len(sys.argv) == 4 and sys.argv[3] != "--apply"):
        raise SystemExit(__doc__)
    dataset, run_id, apply = sys.argv[1], sys.argv[2], len(sys.argv) == 4
    if other_spark_jobs() > 0:
        raise SystemExit("another Spark job is running: wait for it to finish, then retry")
    spark = (
        SparkSession.builder.appName(f"roll_back {dataset} {run_id}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    print(f"dataset {dataset}: {'rolling back' if apply else 'looking only'} to run {run_id}")

    tables = lake_tables.for_dataset(dataset)
    started = run_started(run_id)
    moves = []
    for field in fields(tables):
        table = getattr(tables, field.name)
        if table == tables.reconciliation or not spark.catalog.tableExists(table):
            continue
        target = spark.sql(f"""
            SELECT hist.snapshot_id, hist.made_current_at
            FROM {table}.history hist JOIN {table}.snapshots snap USING (snapshot_id)
            WHERE hist.is_current_ancestor AND snap.summary['run_id'] = '{run_id}'
            ORDER BY hist.made_current_at DESC LIMIT 1""").first()
        current = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]
        if target is None:
            oldest = spark.sql(f"SELECT min(committed_at) FROM {table}.snapshots").first()[0]
            if oldest.replace(tzinfo=UTC) > started:
                spark.stop()
                raise SystemExit(
                    f"{table} keeps no snapshot from before this run started: its "
                    "snapshots were expired by table maintenance, so the run "
                    "cannot be restored. Nothing was rolled back."
                )
            print(f"{table}: not written by this run; left as it is")
            continue
        moves.append((table, target, current))
    if not moves:
        spark.stop()
        raise SystemExit(f"run {run_id} published nothing in {dataset}: check the run id with lake_status.py")
    for table, target, current in moves:
        if target.snapshot_id == current:
            print(f"{table}: already shows this run")
        elif apply:
            spark.sql(f"CALL lake.system.rollback_to_snapshot('{table}', {target.snapshot_id})")
            print(
                f"{table}: main moved back to snapshot {target.snapshot_id} "
                f"(published {target.made_current_at:%Y-%m-%d %H:%M:%S} UTC)"
            )
        else:
            print(
                f"{table}: main would move back to snapshot {target.snapshot_id} "
                f"(published {target.made_current_at:%Y-%m-%d %H:%M:%S} UTC)"
            )
    spark.stop()


if __name__ == "__main__":
    main()
