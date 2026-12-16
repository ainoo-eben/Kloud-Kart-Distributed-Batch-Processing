"""Prove that a change to the tables left the older months' data files alone (Phase 8).

    spark-submit --driver-memory 3g /home/jovyan/work/checks/history_untouched.py \
        record <dataset> <file.json>
    spark-submit --driver-memory 3g /home/jovyan/work/checks/history_untouched.py \
        compare <dataset> <file.json> <YYYY-MM> [<YYYY-MM> ...]

`record` saves, for each month-partitioned table, every data file per month and
the current snapshot. `compare`, run after the change, checks against it:

  - every month not named keeps every data file it had: nothing in it was
    rewritten (new files may be added, such as the rows a merge-on-read
    update writes);
  - every month named had all its data files replaced (it was reprocessed);
  - and it lists every snapshot committed since `record`, with its operation
    and the files it added and removed, so the table history shows the change
    was not a two-year rewrite.
"""

import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import lake_tables  # noqa: E402  (jobs/ is not a package; added to the path above)
import pipeline_run  # noqa: E402

# How each month-partitioned table names a partition's month in its files metadata.
PARTITION_MONTH = {
    "events": "date_format(add_months(DATE'1970-01-01', partition.event_ts_month), 'yyyy-MM')",
    "hourly_shopper_counts": "date_format(add_months(DATE'1970-01-01', partition.hour_month), 'yyyy-MM')",
    "order_lines": "date_format(add_months(DATE'1970-01-01', partition.order_ts_month), 'yyyy-MM')",
    "quarantine": "date_format(partition.row_month, 'yyyy-MM')",
}
USAGE = __doc__.split("\n\n")[1]
failures: list[str] = []


def check(condition: bool, message: str) -> None:
    print(f"  {'ok  ' if condition else 'FAIL'} {message}")
    if not condition:
        failures.append(message)


def record(spark: SparkSession, tables: lake_tables.Tables) -> dict:
    state = {}
    for name, month_expr in PARTITION_MONTH.items():
        table = getattr(tables, name)
        rows = (
            spark.table(f"{table}.data_files")
            .groupBy(F.expr(month_expr).alias("month"))
            .agg(F.collect_list("file_path").alias("paths"))
            .collect()
        )
        snapshot = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]
        state[name] = {"snapshot": snapshot, "files": {row.month: sorted(row.paths) for row in rows}}
        print(f"  {name}: {sum(len(row.paths) for row in rows):,} data files in {len(rows)} months")
    return state


def snapshots_since(spark: SparkSession, table: str, snapshot: int) -> list:
    """Every snapshot in `main`'s lineage after the recorded one, oldest first.

    The lineage, not the history log: a run publishes by fast-forwarding `main`
    to its branch, so the log holds only each run's last snapshot."""
    lineage = spark.sql(f"CALL lake.system.ancestors_of('{table}')").collect()
    ids = [row.snapshot_id for row in lineage]
    after = ids[: ids.index(snapshot)] if snapshot in ids else ids
    if not after:
        return []
    return spark.sql(f"""
        SELECT committed_at, operation,
               summary['added-data-files'] AS added_data, summary['deleted-data-files'] AS removed_data,
               summary['added-delete-files'] AS added_deletes, summary['run_id'] AS run_id
        FROM {table}.snapshots WHERE snapshot_id IN ({", ".join(map(str, after))})
        ORDER BY committed_at""").collect()


def compare(spark: SparkSession, tables: lake_tables.Tables, before: dict, months: list[str]) -> None:
    after = record(spark, tables)
    for name in PARTITION_MONTH:
        old, new = before[name]["files"], after[name]["files"]
        others = [month for month in old if month not in months]
        kept = [month for month in others if set(old[month]) <= set(new.get(month, []))]
        check(
            len(kept) == len(others),
            f"{name}: {len(kept)} of {len(others)} other months keep every data file they had",
        )
        for month in [old_month for old_month in old if old_month in months]:
            replaced = set(old[month]).isdisjoint(new.get(month, []))
            check(
                replaced,
                f"{name}: {month} reprocessed ({len(old[month])} files replaced by "
                f"{len(new.get(month, []))})",
            )
        print(f"  {name}: snapshots on main since the record")
        for snapshot in snapshots_since(spark, getattr(tables, name), before[name]["snapshot"]):
            print(
                f"      {snapshot.committed_at:%Y-%m-%d %H:%M:%S} {snapshot.operation:<9} data files "
                f"+{snapshot.added_data or 0} -{snapshot.removed_data or 0}, delete files "
                f"+{snapshot.added_deletes or 0}  run {snapshot.run_id}"
            )


def main() -> None:
    if (
        len(sys.argv) < 4
        or sys.argv[1] not in ("record", "compare")
        or (sys.argv[1] == "compare" and len(sys.argv) < 5)
    ):
        raise SystemExit(USAGE)
    mode, dataset, path = sys.argv[1], sys.argv[2], Path(sys.argv[3])
    tables = lake_tables.for_dataset(dataset)
    spark = pipeline_run.open_session(pipeline_run.Run(job="history_untouched", dataset=dataset, month=None))
    if mode == "record":
        print(f"dataset {dataset}: data files now")
        path.write_text(json.dumps(record(spark, tables), indent=1))
        print(f"recorded in {path}")
    else:
        print(f"dataset {dataset}: data files now, against {path}")
        compare(spark, tables, json.loads(path.read_text()), sys.argv[4:])
    spark.stop()
    if failures:
        print(f"\n{len(failures)} check(s) FAILED")
        sys.exit(1)
    if mode == "compare":
        print("\nall checks passed")


if __name__ == "__main__":
    main()
