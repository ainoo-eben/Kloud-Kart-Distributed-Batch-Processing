"""File-layout experiments on the curated events: file size and count, compression, partitioning.

    spark-submit --driver-memory 3g /home/jovyan/work/measurement/layout_experiments.py

Run through measure_spark.sh, so every step's time and the bytes it scanned
come from Spark's event log (stages.txt). Each variant copies
lake.curated.events into its own table, lake.layout.events_<variant>, changing
one setting from the curated table's layout (ADR-001), then runs two queries
three times each:

  - one month: the hourly shopper counts for 2026-02, what a month run counts;
  - all months: the same counts over the whole history, what a full rebuild counts.

The variant tables are experiments, dropped with their files when the run
ends; the curated table is only read.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import events  # noqa: E402  (jobs/ is not a package; added to the path above)
import pipeline_run  # noqa: E402

SOURCE = "lake.curated.events"
NAMESPACE = "lake.layout"
MONTH = "2026-02"
REPEATS = 3

# name -> (partitioning, table properties). The first row is the curated table's layout.
VARIANTS = {
    "current": ("PARTITIONED BY (months(event_ts))", {}),
    "small_files": ("PARTITIONED BY (months(event_ts))",
                    {"write.target-file-size-bytes": str(8 * 1024 * 1024)}),
    "snappy": ("PARTITIONED BY (months(event_ts))",
               {"write.parquet.compression-codec": "snappy"}),
    "gzip": ("PARTITIONED BY (months(event_ts))",
             {"write.parquet.compression-codec": "gzip"}),
    "by_day": ("PARTITIONED BY (days(event_ts))", {}),
    "unpartitioned": ("", {}),
}
CURRENT_PROPERTIES = {"format-version": "2", "write.parquet.compression-codec": "zstd",
                      "write.target-file-size-bytes": "134217728"}


def main() -> None:
    spark = (SparkSession.builder.appName("layout experiments")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    stage = pipeline_run.Stage()
    rows = []
    try:
        for name, (partitioning, changed) in VARIANTS.items():
            table = f"{NAMESPACE}.events_{name}"
            spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
            properties = ", ".join(f"'{k}' = '{v}'"
                                   for k, v in {**CURRENT_PROPERTIES, **changed}.items())
            spark.sql(f"CREATE TABLE {table} USING iceberg AS SELECT * FROM {SOURCE} LIMIT 0")
            if partitioning:
                spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD "
                          f"{partitioning.removeprefix('PARTITIONED BY (').removesuffix(')')}")
                spark.sql(f"ALTER TABLE {table} WRITE DISTRIBUTED BY PARTITION")
            spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({properties})")
            stage.done(f"{name}: table created")
            spark.table(SOURCE).writeTo(table).append()
            stage.done(f"{name}: written")

            files = spark.sql(f"SELECT count(*) AS files, sum(file_size_in_bytes) AS bytes "
                              f"FROM {table}.files").first()
            rows.append((name, files.files, files.bytes))
            for run in range(1, REPEATS + 1):
                month = spark.table(table).filter(pipeline_run.time_in_month("event_ts", MONTH))
                events.hourly_shopper_counts(month).collect()
                stage.done(f"{name}: one month, run {run}")
            for run in range(1, REPEATS + 1):
                events.hourly_shopper_counts(spark.table(table)).collect()
                stage.done(f"{name}: all months, run {run}")
    finally:
        for name in VARIANTS:
            spark.sql(f"DROP TABLE IF EXISTS {NAMESPACE}.events_{name} PURGE")

    print("variant\tdata files\tbytes on disk\taverage file MiB")
    for name, count, size in rows:
        print(f"{name}\t{count}\t{size}\t{size / count / 1048576:.1f}")


if __name__ == "__main__":
    main()
