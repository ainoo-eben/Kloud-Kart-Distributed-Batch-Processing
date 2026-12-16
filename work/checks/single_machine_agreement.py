"""Check that the single-machine (DuckDB) run produced the same rows as the Spark pipeline.

Compares measurement/single_machine_events.py's Parquet output with the
curated Iceberg tables of the same dataset, so the two engines' timings
compare the same work:

  - curated events: row count and a hash summed over every column except
    run_id (source_file included);
  - hourly shopper counts: the same, over every column except run_id;
  - quarantine rows from the events: count per reason.

Run inside the spark container, after both have run on the dataset:
    spark-submit --driver-memory 3g /home/jovyan/work/checks/single_machine_agreement.py <dataset>
Exit code 1 if anything differs.
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import lake_tables  # noqa: E402  (jobs/ is not a package; added to the path above)

SINGLE_MACHINE = Path("/home/jovyan/lake/single_machine")


def fingerprint(frame: DataFrame, columns: list[str]) -> tuple[int, int]:
    row = frame.agg(
        F.count(F.lit(1)).alias("rows"), F.sum(F.xxhash64(*columns).cast("decimal(38,0)")).alias("hash")
    ).first()
    return row["rows"], row["hash"]


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    dataset = sys.argv[1]
    tables = lake_tables.for_dataset(dataset)
    out = SINGLE_MACHINE / dataset
    spark = (
        SparkSession.builder.appName(f"single machine agreement {dataset}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    failures = []

    for name, table, path in [
        ("curated events", tables.events, out / "events"),
        ("hourly shopper counts", tables.hourly_shopper_counts, out / "hourly_shopper_counts.parquet"),
    ]:
        spark_rows = spark.table(table).drop("run_id")
        columns = spark_rows.columns
        # Cast DuckDB's columns to the Iceberg types, so equal values hash equally.
        duck_rows = spark.read.parquet(str(path)).select(
            *[F.col(column).cast(spark_rows.schema[column].dataType).alias(column) for column in columns]
        )
        spark_print, duck_print = fingerprint(spark_rows, columns), fingerprint(duck_rows, columns)
        same = spark_print == duck_print
        print(
            f"{name}: Spark {spark_print[0]:,} rows, DuckDB {duck_print[0]:,} rows, "
            f"contents {'the same' if same else 'DIFFERENT'}"
        )
        if not same:
            failures.append(name)

    spark_reasons = {
        row.reason: row["count"]
        for row in spark.table(tables.quarantine)
        .filter(F.col("source") == "events")
        .groupBy("reason")
        .count()
        .collect()
    }
    duck_reasons = {
        row.reason: row["count"]
        for row in spark.read.parquet(str(out / "quarantine.parquet")).groupBy("reason").count().collect()
    }
    for reason in sorted(spark_reasons.keys() | duck_reasons.keys()):
        spark_count, duck_count = spark_reasons.get(reason, 0), duck_reasons.get(reason, 0)
        print(
            f"quarantined, {reason}: Spark {spark_count:,}, DuckDB {duck_count:,}"
            f"{'' if spark_count == duck_count else '  DIFFERENT'}"
        )
        if spark_count != duck_count:
            failures.append(f"quarantine: {reason}")

    print("PASSED: same rows" if not failures else f"FAILED: {', '.join(failures)}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
