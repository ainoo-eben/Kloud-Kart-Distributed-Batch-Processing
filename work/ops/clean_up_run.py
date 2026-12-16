"""Clean up what a stopped or killed run left behind.

    # look only, then clean up
    spark-submit --driver-memory 3g /home/jovyan/work/ops/clean_up_run.py <dataset> <run id>
    spark-submit --driver-memory 3g /home/jovyan/work/ops/clean_up_run.py <dataset> <run id> --apply

A run that did not publish can leave two things:
  - its `run_<run id>` branch on each table it was writing (readers of `main`
    never see it; it is kept until a person has looked at it);
  - orphan files: data, manifest or metadata files it wrote that no snapshot
    or metadata entry refers to, because the run was killed before it could
    commit them.
Without --apply this only lists them. With --apply it drops the branches and
deletes the orphan files, then looks again to show nothing is left.

Orphan files are found by listing every file under the table's folder written
since the run started (the run ID begins with its start time) and keeping the
ones the table does not refer to. Iceberg's own `remove_orphan_files`
procedure is not used: it refuses to look at files less than 24 hours old,
because it cannot tell which job wrote them. This tool can, because it is
scoped to one run's time window and it refuses to run while any other Spark
job is running (a running job's files are not committed yet and would look
like orphans). Files a later run wrote are referenced by its snapshots, so
they are never selected.

Branch snapshots keep their files until routine snapshot expiry; they are not
orphans and are not deleted here.
"""

import sys
from dataclasses import fields
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import audit_branch  # noqa: E402  (jobs/ is not a package; added to the path above)
import lake_tables  # noqa: E402
from pipeline_run import other_spark_jobs  # noqa: E402

# The Hadoop catalog's pointer to the current metadata file: never listed in the metadata.
CATALOG_FILES = {"version-hint.text"}


def main() -> None:
    if len(sys.argv) not in (3, 4) or (len(sys.argv) == 4 and sys.argv[3] != "--apply"):
        raise SystemExit(__doc__)
    dataset, run_id, apply = sys.argv[1], sys.argv[2], len(sys.argv) == 4
    started = run_started(run_id)
    if other_spark_jobs() > 0:
        raise SystemExit("another Spark job is running: wait for it to finish, then retry")
    branch = audit_branch.branch_name(run_id)
    spark = (
        SparkSession.builder.appName(f"clean_up_run {dataset} {run_id}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    print(
        f"dataset {dataset}, run {run_id} (started {started:%Y-%m-%d %H:%M:%S} UTC): "
        f"{'cleaning up' if apply else 'looking only'}"
    )

    tables = lake_tables.for_dataset(dataset)
    for field in fields(tables):
        table = getattr(tables, field.name)
        if not spark.catalog.tableExists(table):
            continue
        has_branch = spark.sql(f"SELECT 1 FROM {table}.refs WHERE name = '{branch}'").count() > 0
        if has_branch:
            if apply:
                spark.sql(f"ALTER TABLE {table} DROP BRANCH {branch}")
                print(f"{table}: branch {branch} dropped")
            else:
                print(f"{table}: branch {branch} would be dropped")
        orphans = orphan_files(spark, table, started)
        for path in orphans:
            if apply:
                path.unlink(missing_ok=True)
            print(f"{table}: orphan file {'deleted' if apply else 'found'}: {path}")
        if apply and orphans:
            print(f"{table}: orphan files left after clean-up: {len(orphan_files(spark, table, started))}")
        if not has_branch and not orphans:
            print(f"{table}: nothing left by this run")
    spark.stop()


def run_started(run_id: str) -> datetime:
    """The start time a run ID begins with, e.g. 20261213T214740Z_ea415a."""
    try:
        return datetime.strptime(run_id.split("_")[0], "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
    except ValueError:
        raise SystemExit(f"{run_id} is not a run ID: expected e.g. 20261213T214740Z_ea415a") from None


def local_path(location: str) -> Path:
    """A location as Iceberg records it (file:/..., file:///... or /...) as a path here."""
    return Path("/" + location.removeprefix("file:").lstrip("/"))


def referenced_files(spark: SparkSession, table: str) -> set[Path]:
    """Every file the table's metadata refers to, in any snapshot of any branch."""
    queries = [
        f"SELECT file_path AS path FROM {table}.all_files",
        f"SELECT file_path AS path FROM {table}.all_delete_files",
        f"SELECT path FROM {table}.all_manifests",
        f"SELECT manifest_list AS path FROM {table}.snapshots",
        f"SELECT file AS path FROM {table}.metadata_log_entries",
    ]
    return {local_path(row.path) for query in queries for row in spark.sql(query).collect()}


def table_folder(spark: SparkSession, table: str) -> Path:
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
    return local_path(next(row.data_type for row in rows if row.col_name == "Location"))


def orphan_files(spark: SparkSession, table: str, since: datetime) -> list[Path]:
    """Files under the table's folder written since `since` that the table does not refer to.

    A `.name.crc` checksum file belongs to `name` and goes with it."""
    referenced = referenced_files(spark, table)
    orphans = []
    for path in table_folder(spark, table).rglob("*"):
        if not path.is_file():
            continue
        owner = path.with_name(path.name[1:-4]) if path.name.endswith(".crc") else path
        if owner.name in CATALOG_FILES:
            continue
        if datetime.fromtimestamp(path.stat().st_mtime, UTC) < since:
            continue
        if owner not in referenced:
            orphans.append(path)
    return sorted(orphans)


if __name__ == "__main__":
    main()
