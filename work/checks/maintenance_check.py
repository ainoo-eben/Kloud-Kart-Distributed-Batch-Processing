"""Check that table maintenance is safe: it changes files and history, never rows (Phase 9).

    spark-submit --driver-memory 3g /home/jovyan/work/checks/maintenance_check.py <dataset>

Runs jobs/maintain_tables.py with --apply on a dataset that has been built,
and checks:

  1. every table's contents are identical before and after (per month, the
     row count and a hash summed over every column except run_id, as in
     rerun_check.py), and the reconciliation log keeps every row;
  2. every tag and branch is still there, and Finance's before_corrections and
     after_corrections tags still read the same rows;
  3. each table still holds its last three runs, so it can be rolled back to
     either previous run;
  4. maintaining again would find nothing to compact and nothing to expire.
"""

import sys
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import maintain_tables  # noqa: E402  (jobs/ is not a package; added to the path above)
import pipeline_run  # noqa: E402
from rerun_check import check, compare_contents, failures, state  # noqa: E402

TAGS = ["before_corrections", "after_corrections"]


def refs(spark: SparkSession, tables) -> dict[str, set[str]]:
    return {
        name: {ref.name for ref in spark.sql(f"SELECT name FROM {getattr(tables, name)}.refs").collect()}
        for name in [
            "products",
            "promotions",
            "events",
            "hourly_shopper_counts",
            "order_lines",
            "finance_corrections",
            "quarantine",
            "reconciliation",
            "promotion_performance",
        ]
    }


def tag_fingerprints(spark: SparkSession, table: str) -> dict[str, tuple]:
    result = {}
    for tag in TAGS:
        row = spark.sql(f"""SELECT count(*) AS row_count, sum(discount_ghs) AS discount
                            FROM {table} VERSION AS OF '{tag}'""").first()
        result[tag] = (row.row_count, row.discount)
    return result


def main() -> None:
    dataset = sys.argv[1]
    run = pipeline_run.Run(job="maintain_tables", dataset=dataset, month=None)
    spark = pipeline_run.open_session(run)
    tables = run.tables

    print(f"dataset {dataset}: state before")
    before, refs_before = state(spark, tables), refs(spark, tables)
    tags_before = tag_fingerprints(spark, tables.order_lines)
    log_before = spark.table(tables.reconciliation).count()

    print("\n=== maintain")
    maintain_tables.maintain(spark, run, apply=True)

    print("\n=== checks")
    compare_contents(before, state(spark, tables))
    log_after = spark.table(tables.reconciliation).count()
    check(log_before == log_after, f"reconciliation: same rows ({log_after:,})")
    refs_after = refs(spark, tables)
    for name, names in refs_before.items():
        check(names == refs_after[name], f"{name}: same tags and branches ({', '.join(sorted(names))})")
    tags_after = tag_fingerprints(spark, tables.order_lines)
    for tag in TAGS:
        check(
            tags_before[tag] == tags_after[tag],
            f"order_lines tag {tag}: same rows and discount total {tags_after[tag]}",
        )
    for name in refs_before:
        table = getattr(tables, name)
        check(
            maintain_tables.expiry_cutoff(spark, table) is None,
            f"{name}: holds its last {maintain_tables.KEEP_RUNS} runs and nothing older",
        )
        chosen, _ = maintain_tables.compaction_plan(spark, table)
        check(not chosen, f"{name}: nothing left to compact")

    spark.stop()
    if failures:
        print(f"\n{len(failures)} check(s) FAILED")
        sys.exit(1)
    print("\nall checks passed")


if __name__ == "__main__":
    main()
