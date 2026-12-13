"""Write-audit-publish on Iceberg branches (ADR-002).

A run writes only to its own branch, named after its run id, on every table it
changes. Readers of `main` see nothing until the run publishes by
fast-forwarding `main` to the branch, table by table. fast_forward refuses if
`main` has moved since the branch was made, so a stale run can never discard a
newer one (verified by work/checks/branch_publish_check.py).

Iceberg commits one table at a time, so publishing several tables is not one
atomic step. Each table's published snapshot carries the run id; the runbook
uses it to see whether a run published every table it wrote.
"""

from pyspark.sql import SparkSession


def branch_name(run_id: str) -> str:
    return "run_" + "".join(ch if ch.isalnum() else "_" for ch in run_id)


def branch_of(table: str, branch: str) -> str:
    """The identifier that reads or writes a table's branch."""
    return f"{table}.branch_{branch}"


def start(spark: SparkSession, tables: list[str], branch: str) -> None:
    """Create the run's branch on each table, at its current `main`."""
    for table in tables:
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH {branch}")


def publish(spark: SparkSession, tables: list[str], branch: str) -> None:
    """Move each table's `main` to the run's branch, then drop the branch."""
    for table in tables:
        spark.sql(f"CALL lake.system.fast_forward('{table}', 'main', '{branch}')")
    for table in tables:
        spark.sql(f"ALTER TABLE {table} DROP BRANCH {branch}")
