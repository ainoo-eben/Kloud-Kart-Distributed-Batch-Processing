"""Environment smoke test: Spark, the Iceberg runtime and the `lake` catalog.

Proves the chain Spark -> Iceberg -> warehouse volume works before any real
data touches it. It creates a throwaway table, writes two snapshots, reads
both back (time travel), then drops the table and its namespace.

Run inside the spark container:
    spark-submit /home/jovyan/work/checks/smoke_test.py
"""

from pyspark.sql import SparkSession

NAMESPACE = "lake.smoke_test"
TABLE = f"{NAMESPACE}.events"
EXPECTED_PARALLELISM = 4  # the spark container is pinned to 4 CPUs


def check(condition: bool, message: str) -> None:
    """Stop loudly with a clear message when a check fails."""
    if not condition:
        raise SystemExit(f"SMOKE TEST FAILED: {message}")
    print(f"  ok  {message}")


def main() -> None:
    spark = SparkSession.builder.appName("smoke_test").getOrCreate()
    try:
        print("1. Spark session")
        print(f"     version={spark.version} master={spark.sparkContext.master}")
        parallelism = spark.sparkContext.defaultParallelism
        check(
            parallelism == EXPECTED_PARALLELISM,
            f"default parallelism is {parallelism} (expected {EXPECTED_PARALLELISM})",
        )

        print("2. Iceberg table in the lake catalog")
        spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
        spark.sql(f"CREATE TABLE {TABLE} (event_id BIGINT, event_type STRING) USING iceberg")
        provider = (
            spark.sql(f"DESCRIBE TABLE EXTENDED {TABLE}")
            .filter("col_name = 'Provider'")
            .first()["data_type"]
        )
        check(provider == "iceberg", f"table provider is '{provider}'")

        print("3. Two writes create two snapshots")
        spark.sql(f"INSERT INTO {TABLE} VALUES (1, 'view'), (2, 'cart_add')")
        spark.sql(f"INSERT INTO {TABLE} VALUES (3, 'purchase')")
        snapshots = spark.sql(
            f"SELECT snapshot_id, committed_at, operation FROM {TABLE}.snapshots "
            "ORDER BY committed_at"
        ).collect()
        for snapshot in snapshots:
            print(f"     {snapshot.committed_at}  {snapshot.operation:<7} {snapshot.snapshot_id}")
        check(len(snapshots) == 2, f"{len(snapshots)} snapshots recorded (expected 2)")

        print("4. Time travel: each snapshot keeps its own state")
        first_snapshot_id = snapshots[0].snapshot_id
        rows_now = spark.table(TABLE).count()
        rows_then = spark.sql(
            f"SELECT * FROM {TABLE} VERSION AS OF {first_snapshot_id}"
        ).count()
        check(rows_now == 3, f"current version has {rows_now} rows (expected 3)")
        check(rows_then == 2, f"first snapshot has {rows_then} rows (expected 2)")
    finally:
        print("5. Clean up")
        spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
        spark.sql(f"DROP NAMESPACE IF EXISTS {NAMESPACE}")
        remaining = spark.sql("SHOW NAMESPACES IN lake").count()
        print(f"     namespaces left in lake: {remaining}")
        spark.stop()

    print("SMOKE TEST PASSED")


if __name__ == "__main__":
    main()
