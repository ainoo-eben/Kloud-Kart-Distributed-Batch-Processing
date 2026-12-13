"""Check that the `lake` catalog supports the audit branch that ADR-002 relies on.

ADR-002 writes a run on a branch, tags it before and after Finance's corrections,
reconciles it, and only then moves `main` forward. This check proves each of
those steps on a throwaway table before the pipeline depends on them:

  1. a branch can be created from `main`;
  2. appends, a filtered overwrite (one month replaced) and a MERGE can all be
     written to the branch, and `main` does not change while they happen;
  3. tags can be placed on branch snapshots and read back;
  4. a snapshot property (the run id) is stored with a branch write;
  5. `fast_forward` moves `main` to the branch's latest snapshot;
  6. `fast_forward` refuses when `main` has moved on since the branch was made,
     so a publish can never silently discard another write.

It drops the table and its namespace at the end, whether the check passed or not.

Run inside the spark container:
    spark-submit /home/jovyan/work/checks/branch_publish_check.py
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

NAMESPACE = "lake.branch_check"
TABLE = f"{NAMESPACE}.sales"
BRANCH = "audit"
RUN_ID = "branch-check-run"
failures: list[str] = []


def check(condition: bool, message: str) -> None:
    print(f"  {'ok  ' if condition else 'FAIL'} {message}")
    if not condition:
        failures.append(message)


def rows(spark: SparkSession, ref: str = "") -> list[tuple]:
    """Rows of the table at a branch or tag, sorted, as plain tuples."""
    source = f"{TABLE} VERSION AS OF '{ref}'" if ref else TABLE
    return [
        tuple(r)
        for r in spark.sql(
            f"SELECT month, line_id, amount FROM {source} ORDER BY month, line_id"
        ).collect()
    ]


def ref_snapshot(spark: SparkSession, name: str) -> int:
    return spark.sql(
        f"SELECT snapshot_id FROM {TABLE}.refs WHERE name = '{name}'"
    ).first()[0]


def main() -> None:
    spark = SparkSession.builder.appName("branch_publish_check").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    try:
        run_checks(spark)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
        spark.sql(f"DROP NAMESPACE IF EXISTS {NAMESPACE}")
        print(f"\ncleaned up: {TABLE} and {NAMESPACE} dropped")
        spark.stop()
    if failures:
        print(f"\n{len(failures)} check(s) FAILED")
        sys.exit(1)
    print("\nall checks passed")


def run_checks(spark: SparkSession) -> None:
    print(f"Spark {spark.version}")

    print("\n1. table with two months on main, then a branch")
    spark.sql(
        f"CREATE TABLE {TABLE} (month STRING, line_id INT, amount DOUBLE) "
        "USING iceberg PARTITIONED BY (month)"
    )
    spark.sql(
        f"INSERT INTO {TABLE} VALUES "
        "('2025-01', 1, 10.0), ('2025-01', 2, 20.0), ('2025-02', 3, 30.0)"
    )
    main_before = rows(spark)
    main_snapshot = ref_snapshot(spark, "main")
    spark.sql(f"ALTER TABLE {TABLE} CREATE BRANCH {BRANCH}")
    check(ref_snapshot(spark, BRANCH) == main_snapshot,
          "branch starts at main's snapshot")

    print("\n2. writes go to the branch only")
    new_january = spark.createDataFrame(
        [("2025-01", 1, 11.0), ("2025-01", 2, 22.0)], "month STRING, line_id INT, amount DOUBLE"
    )
    (new_january.writeTo(f"{TABLE}.branch_{BRANCH}")
        .option("snapshot-property.run_id", RUN_ID)
        .overwrite(F.col("month") == "2025-01"))
    check(rows(spark, BRANCH) == [("2025-01", 1, 11.0), ("2025-01", 2, 22.0),
                                  ("2025-02", 3, 30.0)],
          "filtered overwrite replaced January on the branch and kept February")
    check(rows(spark) == main_before, "main unchanged after the overwrite")

    summary = spark.sql(
        f"SELECT summary FROM {TABLE}.snapshots WHERE snapshot_id = "
        f"{ref_snapshot(spark, BRANCH)}"
    ).first()[0]
    check(summary.get("run_id") == RUN_ID,
          f"run id stored as a snapshot property (found {summary.get('run_id')!r})")

    spark.sql(f"ALTER TABLE {TABLE} CREATE TAG before_corrections "
              f"AS OF VERSION {ref_snapshot(spark, BRANCH)}")

    spark.createDataFrame(
        [(2, 2.0), (99, 5.0)], "line_id INT, discount DOUBLE"
    ).createOrReplaceTempView("corrections")
    spark.sql(f"""
        MERGE INTO {TABLE}.branch_{BRANCH} t
        USING corrections c ON t.line_id = c.line_id
        WHEN MATCHED THEN UPDATE SET t.amount = t.amount - c.discount
    """)
    spark.sql(f"ALTER TABLE {TABLE} CREATE TAG after_corrections "
              f"AS OF VERSION {ref_snapshot(spark, BRANCH)}")
    after = [("2025-01", 1, 11.0), ("2025-01", 2, 20.0), ("2025-02", 3, 30.0)]
    check(rows(spark, BRANCH) == after, "MERGE corrected line 2 on the branch")
    check(rows(spark) == main_before, "main unchanged after the MERGE")

    print("\n3. tags read back")
    check(rows(spark, "before_corrections")[1] == ("2025-01", 2, 22.0),
          "before_corrections shows line 2 before the correction")
    check(rows(spark, "after_corrections")[1] == ("2025-01", 2, 20.0),
          "after_corrections shows line 2 after the correction")

    print("\n4. fast-forward publishes the branch")
    branch_snapshot = ref_snapshot(spark, BRANCH)
    spark.sql(f"CALL lake.system.fast_forward('{TABLE}', "
              f"'main', '{BRANCH}')")
    check(ref_snapshot(spark, "main") == branch_snapshot,
          "main now points at the branch's snapshot")
    check(rows(spark) == after, "main shows the corrected rows")

    print("\n5. fast-forward refuses when main has moved on")
    spark.sql(f"ALTER TABLE {TABLE} CREATE OR REPLACE BRANCH {BRANCH}")
    spark.sql(f"INSERT INTO {TABLE}.branch_{BRANCH} VALUES ('2025-03', 4, 40.0)")
    spark.sql(f"INSERT INTO {TABLE} VALUES ('2025-03', 5, 50.0)")
    main_moved = ref_snapshot(spark, "main")
    try:
        spark.sql(f"CALL lake.system.fast_forward('{TABLE}', "
                  f"'main', '{BRANCH}')")
        refused, reason = False, "no error"
    except Exception as error:  # the procedure raises through py4j
        refused, reason = True, str(error).splitlines()[0][:160]
    check(refused, f"fast-forward refused ({reason})")
    check(ref_snapshot(spark, "main") == main_moved, "main kept its own write")


if __name__ == "__main__":
    main()
