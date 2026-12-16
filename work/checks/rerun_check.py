"""Check that the pipeline is safe to rerun and that a month reprocess touches only its month.

Phase 4 exit gate, on tables that have already been built in full:

  1. Rerun the full pipeline. Every table's contents must be identical before
     and after: per month, the row count and a hash summed over every column
     except run_id. The data files are new, which is expected.
  2. Reprocess one month. Contents must again be identical; in the
     month-partitioned tables (events, hourly shopper counts, order lines,
     quarantine) every other month must keep exactly the same data files,
     and the month itself must get new ones; the reference tables must keep the same snapshot. The
     finance_corrections and promotion_performance tables are rewritten whole
     by design (a list row's outcome, and a promotion's comparison days and
     margin of error, depend on every month), so only their contents are
     compared.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/checks/rerun_check.py <dataset> <YYYY-MM>
"""

import sys
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import lake_tables  # noqa: E402  (jobs/ is not a package; added to the path above)
import pipeline_run  # noqa: E402
import run_pipeline  # noqa: E402

failures: list[str] = []

# How each month-partitioned table names a partition in its files metadata.
PARTITION_MONTH = {
    "events": "date_format(add_months(DATE'1970-01-01', partition.event_ts_month), 'yyyy-MM')",
    "hourly_shopper_counts": "date_format(add_months(DATE'1970-01-01', partition.hour_month), 'yyyy-MM')",
    "order_lines": "date_format(add_months(DATE'1970-01-01', partition.order_ts_month), 'yyyy-MM')",
    "quarantine": "concat(partition.source, ' ', date_format(partition.row_month, 'yyyy-MM'))",
}
# How each table's rows are grouped for the content fingerprint.
ROW_GROUP = {
    "events": "date_format(event_ts, 'yyyy-MM')",
    "hourly_shopper_counts": "date_format(hour, 'yyyy-MM')",
    "order_lines": "date_format(order_ts, 'yyyy-MM')",
    "quarantine": "concat(source, ' ', date_format(row_month, 'yyyy-MM'))",
}


def check(condition: bool, message: str) -> None:
    print(f"  {'ok  ' if condition else 'FAIL'} {message}")
    if not condition:
        failures.append(message)


@dataclass
class TableState:
    fingerprint: dict[str, tuple[int, int]]  # group -> (rows, summed hash)
    files: dict[str, frozenset[str]]  # partition (or "all") -> data file paths
    snapshot: int


def fingerprint(frame: DataFrame, group: str) -> dict[str, tuple[int, int]]:
    columns = [column for column in frame.columns if column != "run_id"]
    row_hash = F.xxhash64(*columns).cast("decimal(38,0)")
    rows = (
        frame.groupBy(F.expr(group).alias("group_key"))
        .agg(F.count(F.lit(1)).alias("rows"), F.sum(row_hash).alias("hash"))
        .collect()
    )
    return {row.group_key: (row.rows, int(row.hash)) for row in rows}


def files(spark: SparkSession, table: str, month_expr: str | None) -> dict[str, frozenset[str]]:
    key = F.expr(month_expr) if month_expr else F.lit("all")
    grouped = (
        spark.table(f"{table}.files")
        .groupBy(key.alias("partition_key"))
        .agg(F.collect_set("file_path").alias("paths"))
        .collect()
    )
    return {row.partition_key: frozenset(row.paths) for row in grouped}


def state(spark: SparkSession, tables: lake_tables.Tables) -> dict[str, TableState]:
    result = {}
    for name in [
        "products",
        "promotions",
        "events",
        "hourly_shopper_counts",
        "order_lines",
        "finance_corrections",
        "quarantine",
        "promotion_performance",
    ]:
        table = getattr(tables, name)
        snapshot = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]
        result[name] = TableState(
            fingerprint=fingerprint(spark.table(table), ROW_GROUP.get(name, "'all'")),
            files=files(spark, table, PARTITION_MONTH.get(name)),
            snapshot=snapshot,
        )
    return result


def compare_contents(before: dict[str, TableState], after: dict[str, TableState]) -> None:
    for name, old in before.items():
        new = after[name]
        rows = sum(row_count for row_count, _ in new.fingerprint.values())
        check(
            old.fingerprint == new.fingerprint,
            f"{name}: same contents ({rows:,} rows in {len(new.fingerprint)} groups)",
        )


def in_month(key: str, month: str) -> bool:
    """Whether a partition key ("2026-03", or "events 2026-03" for quarantine) is the month."""
    return key.endswith(month)


def main() -> None:
    dataset, month = sys.argv[1], sys.argv[2]
    tables = lake_tables.for_dataset(dataset)
    # Recorded as run_pipeline: that is what the check runs.
    first = pipeline_run.Run(job="run_pipeline", dataset=dataset, month=None)
    spark = pipeline_run.open_session(first)

    print(f"dataset {dataset}: state before")
    before = state(spark, tables)

    print("\n=== 1. rerun the full pipeline")
    run_pipeline.run_all(spark, first)
    after_full = state(spark, tables)
    print("\nchecks")
    compare_contents(before, after_full)

    print(f"\n=== 2. reprocess {month}")
    run_pipeline.run_all(spark, pipeline_run.Run(job="run_pipeline", dataset=dataset, month=month))
    after_month = state(spark, tables)
    print("\nchecks")
    compare_contents(after_full, after_month)
    for name in PARTITION_MONTH:
        old, new = after_full[name].files, after_month[name].files
        check(set(old) == set(new), f"{name}: same partitions ({len(new)})")
        others = [key for key in old if not in_month(key, month)]
        unchanged = [key for key in others if old[key] == new.get(key)]
        check(
            len(unchanged) == len(others),
            f"{name}: other months keep the same data files ({len(unchanged)} of {len(others)})",
        )
        for key in [partition_key for partition_key in old if in_month(partition_key, month)]:
            check(
                old[key].isdisjoint(new.get(key, frozenset())),
                f"{name}: {key} rewritten ({len(old[key])} files replaced by "
                f"{len(new.get(key, frozenset()))})",
            )
    for name in ["products", "promotions"]:
        check(after_full[name].snapshot == after_month[name].snapshot, f"{name}: not touched (same snapshot)")

    spark.stop()
    if failures:
        print(f"\n{len(failures)} check(s) FAILED")
        sys.exit(1)
    print("\nall checks passed")


if __name__ == "__main__":
    main()
