"""Keep the lake's tables healthy: compact, expire old snapshots, remove orphan files.

    spark-submit --driver-memory 3g /home/jovyan/work/jobs/maintain_tables.py <dataset>            # look only
    spark-submit --driver-memory 3g /home/jovyan/work/jobs/maintain_tables.py <dataset> --apply    # maintain

Run it after a pipeline run has published, never during one: it refuses while
any other Spark job is running, because a pipeline run publishes by
fast-forwarding `main`, which fails if maintenance has committed meanwhile.
Without --apply it prints what it would do. For every table of the dataset:

  1. Compact a partition only where it pays: it holds delete files (left by a
     merge-on-read update), or more data files than its size needs at the
     128 MiB target. A partition written in an older partition layout is left
     as it is: it takes the current layout when it is next reprocessed
     (ADR-001, Phase 8). Compaction changes files, never rows.
  2. Expire snapshots older than the table's last 3 published runs, keeping
     every tagged snapshot (Finance's before_corrections and
     after_corrections) and every branch a failed run left for inspection.
     Files no kept snapshot refers to are deleted. A table can then be rolled
     back to either of its two previous runs (runbooks/recovery.md).
  3. Remove orphan files older than 24 hours: files under the table's folder
     that no snapshot refers to, such as those of a killed run. Younger ones
     are left to clean_up_run.py, which knows which run wrote them.

It prints the table's size on disk before and after.
"""

import math
import os
import sys
from dataclasses import fields
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession

import pipeline_run
from pipeline_run import other_spark_jobs

TARGET_FILE_BYTES = 128 * 1024 * 1024  # the tables' write.target-file-size-bytes
KEEP_RUNS = 3
ORPHAN_MIN_AGE = timedelta(hours=24)
# The column each month partition field is derived from by months().
MONTH_SOURCE = {"event_ts_month": "event_ts", "hour_month": "hour", "order_ts_month": "order_ts"}


def main() -> None:
    if len(sys.argv) not in (2, 3) or (len(sys.argv) == 3 and sys.argv[2] != "--apply"):
        raise SystemExit(__doc__)
    if other_spark_jobs() > 0:
        raise SystemExit("another Spark job is running: wait for it to finish, then retry")
    run = pipeline_run.Run(job="maintain_tables", dataset=sys.argv[1], month=None)
    spark = pipeline_run.open_session(run)
    maintain(spark, run, apply=len(sys.argv) == 3)
    spark.stop()


def maintain(spark: SparkSession, run: pipeline_run.Run, apply: bool) -> None:
    """Maintain every table of the run's dataset; checks/maintenance_check.py calls it too."""
    print(
        f"run {run.run_id}: maintain_tables, dataset {run.dataset}, "
        f"{'maintaining' if apply else 'looking only'}",
        flush=True,
    )
    stage = pipeline_run.Stage()
    tables = run.tables
    for field in fields(tables):
        table = getattr(tables, field.name)
        if not spark.catalog.tableExists(table):
            continue
        folder = table_folder(spark, table)
        size_before = folder_size(folder)
        print(f"\n{table}: {size_before / 2**20:,.0f} MiB on disk", flush=True)
        compact(spark, table, apply)
        expire(spark, table, apply)
        remove_orphans(spark, table, apply)
        if apply:
            print(f"  now {folder_size(folder) / 2**20:,.0f} MiB on disk")
        stage.done(f"{field.name} {'maintained' if apply else 'looked at'}")


def iceberg_table(spark: SparkSession, table: str):
    return spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)


def table_folder(spark: SparkSession, table: str) -> Path:
    return Path(iceberg_table(spark, table).location().removeprefix("file:"))


def folder_size(folder: Path) -> int:
    return sum(entry.stat().st_size for entry in folder.rglob("*") if entry.is_file())


# --- 1. compaction ----------------------------------------------------------


def compaction_plan(spark: SparkSession, table: str) -> tuple[list, int]:
    """The partitions to compact as (filter, files group, files needed), and how many
    partitions that would qualify were left because they are in an older layout."""
    spec = iceberg_table(spark, table).spec()
    spec_id, spec_fields = spec.specId(), [spec_field.name() for spec_field in spec.fields()]
    partition = "partition" if spec_fields else "NULL"
    groups = spark.sql(f"""
        SELECT spec_id, {partition} AS partition,
               count_if(content = 0) AS data_files, count_if(content > 0) AS delete_files,
               sum(CASE WHEN content = 0 THEN file_size_in_bytes ELSE 0 END) AS data_bytes
        FROM {table}.files GROUP BY spec_id, {partition}""").collect()
    chosen, older_layout = [], 0
    for group in groups:
        needed = max(1, math.ceil(group.data_bytes / TARGET_FILE_BYTES))
        if group.delete_files == 0 and group.data_files <= needed:
            continue
        if group.spec_id != spec_id:
            older_layout += 1
            continue
        values = group.partition.asDict() if group.partition is not None else {}
        chosen.append(
            (partition_filter({field_name: values[field_name] for field_name in spec_fields}), group, needed)
        )
    return chosen, older_layout


def compact(spark: SparkSession, table: str, apply: bool) -> None:
    chosen, older_layout = compaction_plan(spark, table)
    if older_layout:
        print(f"  compaction: {older_layout} partition(s) in an older layout left as they are")
    if not chosen:
        print("  compaction: nothing to do")
    for where, group, needed in chosen:
        reason = (
            f"{group.delete_files} delete file(s)"
            if group.delete_files
            else f"{group.data_files} data files where {needed} would do"
        )
        if not apply:
            print(f"  compaction: would rewrite [{where}]: {reason}")
            continue
        # A rewritten file normally keeps the sequence number of the snapshot the
        # rewrite started from. A delete file of that same snapshot then still
        # counts as live and is kept, so new numbers are used instead: safe,
        # because nothing else writes while maintenance runs.
        result = spark.sql(f"""
            CALL lake.system.rewrite_data_files(table => '{table}', where => "{where}",
                 options => map('rewrite-all', 'true', 'remove-dangling-deletes', 'true',
                                'use-starting-sequence-number', 'false',
                                'target-file-size-bytes', '{TARGET_FILE_BYTES}'))""").first()
        print(
            f"  compaction: rewrote [{where}]: {reason}; {result.rewritten_data_files_count} "
            f"data files into {result.added_data_files_count}, "
            f"{result.removed_delete_files_count} delete file(s) removed"
        )


def partition_filter(values: dict) -> str:
    """A filter on the table's columns that selects exactly one partition."""
    parts = []
    for name, value in values.items():
        if name in MONTH_SOURCE:
            column, start = MONTH_SOURCE[name], date(1970 + value // 12, value % 12 + 1, 1)
            end = date(start.year + start.month // 12, start.month % 12 + 1, 1)
            parts.append(f"{column} >= TIMESTAMP '{start}' AND {column} < TIMESTAMP '{end}'")
        elif value is None:
            parts.append(f"{name} IS NULL")
        elif isinstance(value, date):
            parts.append(f"{name} = DATE '{value}'")
        else:
            parts.append(f"{name} = '{value}'")
    return " AND ".join(parts) or "TRUE"


# --- 2. snapshot expiry -----------------------------------------------------


def expiry_cutoff(spark: SparkSession, table: str) -> datetime | None:
    """The commit time of the oldest snapshot of the table's last KEEP_RUNS runs.

    Runs are told apart by the run_id each snapshot carries; compaction's
    'replace' snapshots do not count as runs. None if there is nothing older."""
    ancestry = [
        ancestor.snapshot_id for ancestor in spark.sql(f"CALL lake.system.ancestors_of('{table}')").collect()
    ]
    snapshots = spark.sql(f"""
        SELECT committed_at, operation, summary['run_id'] AS run_id FROM {table}.snapshots
        WHERE snapshot_id IN ({", ".join(map(str, ancestry))})
        ORDER BY committed_at DESC""").collect()
    runs: list[str] = []
    for snapshot in snapshots:
        if snapshot.operation != "replace" and snapshot.run_id not in runs:
            runs.append(snapshot.run_id)
    if len(runs) <= KEEP_RUNS:
        return None
    kept = set(runs[:KEEP_RUNS])
    return min(snapshot.committed_at for snapshot in snapshots if snapshot.run_id in kept)


def expire(spark: SparkSession, table: str, apply: bool) -> None:
    cutoff = expiry_cutoff(spark, table)
    total = spark.sql(f"SELECT count(*) FROM {table}.snapshots").first()[0]
    if cutoff is None:
        print(f"  expiry: {total} snapshot(s), all from the last {KEEP_RUNS} runs: nothing to do")
        return
    older = spark.sql(f"""SELECT count(*) FROM {table}.snapshots
                          WHERE committed_at < TIMESTAMP '{cutoff}'""").first()[0]
    if not apply:
        print(
            f"  expiry: {older} of {total} snapshot(s) are older than the last {KEEP_RUNS} "
            f"runs ({cutoff:%Y-%m-%d %H:%M:%S} UTC); all but tagged or branch ones would go"
        )
        return
    result = spark.sql(f"""
        CALL lake.system.expire_snapshots(table => '{table}',
             older_than => TIMESTAMP '{cutoff}', retain_last => 1)""").first()
    left = spark.sql(f"SELECT count(*) FROM {table}.snapshots").first()[0]
    print(
        f"  expiry: {total - left} snapshot(s) expired, {left} kept; deleted "
        f"{result.deleted_data_files_count} data, "
        f"{result.deleted_position_delete_files_count} delete and "
        f"{result.deleted_manifest_files_count} manifest file(s)"
    )


# --- 3. orphan files --------------------------------------------------------


def remove_orphans(spark: SparkSession, table: str, apply: bool) -> None:
    before = datetime.now(UTC) - ORPHAN_MIN_AGE
    found = spark.sql(f"""
        CALL lake.system.remove_orphan_files(table => '{table}',
             older_than => TIMESTAMP '{before:%Y-%m-%d %H:%M:%S}',
             dry_run => {"false" if apply else "true"})""").collect()
    if not found:
        print("  orphan files: none older than 24 hours")
        return
    sizes = [
        os.path.getsize(path)
        for path in (orphan[0].removeprefix("file:") for orphan in found)
        if os.path.exists(path)
    ]
    print(
        f"  orphan files: {len(found)} {'deleted' if apply else 'would be deleted'}"
        + (f" ({sum(sizes) / 2**20:,.0f} MiB)" if sizes else "")
    )
    for row in found[:3]:
        print(f"    e.g. {row[0]}")


if __name__ == "__main__":
    main()
