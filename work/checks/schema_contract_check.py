"""Check that each explicit schema in jobs/schemas.py reads its files faithfully.

For each Parquet variant, Spark's reading (with the explicit schema) is compared
with the files' own footer metadata, read with pyarrow:
  - total rows must match;
  - each column's null count must match (a column the schema names but the
    files lack would read as all nulls, without any error);
  - the earliest and latest timestamp must match to the microsecond (a wrong
    timestamp type would shift times silently).
The two CSV files are compared with a plain-text count of their rows and
non-empty values.

It then reads files with a deliberately wrong schema, to show which mistakes
Spark reports and which it hides.

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/checks/schema_contract_check.py <dataset>
"""

import csv
import sys
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import schemas  # noqa: E402  (jobs/ is not a package; added to the path above)

DATA_ROOT = Path("/home/jovyan/data")
TIMESTAMP_TEXT = "yyyy-MM-dd HH:mm:ss.SSSSSS"
failures: list[str] = []


def check(condition: bool, message: str) -> None:
    print(f"  {'ok  ' if condition else 'FAIL'} {message}")
    if not condition:
        failures.append(message)


def footer_facts(files: list[Path], timestamp_column: str | None) -> dict:
    """Rows, per-column null counts and timestamp range from Parquet footers."""
    rows, nulls, low, high = 0, {}, None, None
    for path in files:
        meta = pq.ParquetFile(path).metadata
        rows += meta.num_rows
        for group in range(meta.num_row_groups):
            row_group = meta.row_group(group)
            for i in range(row_group.num_columns):
                column = row_group.column(i)
                name = column.path_in_schema
                nulls[name] = nulls.get(name, 0) + column.statistics.null_count
                if name == timestamp_column and column.statistics.has_min_max:
                    lo, hi = column.statistics.min, column.statistics.max
                    low = lo if low is None else min(low, lo)
                    high = hi if high is None else max(high, hi)

    def as_text(ts):
        return ts.strftime("%Y-%m-%d %H:%M:%S.%f") if ts else None

    return {"rows": rows, "nulls": nulls, "min": as_text(low), "max": as_text(high)}


def spark_facts(frame: DataFrame, columns: list[str], timestamp_column: str | None) -> dict:
    aggregates = [F.count(F.lit(1)).alias("__rows")]
    aggregates += [F.sum(F.col(column).isNull().cast("long")).alias(column) for column in columns]
    if timestamp_column:
        aggregates += [
            F.date_format(F.min(timestamp_column), TIMESTAMP_TEXT).alias("__min"),
            F.date_format(F.max(timestamp_column), TIMESTAMP_TEXT).alias("__max"),
        ]
    row = frame.agg(*aggregates).first().asDict()
    return {
        "rows": row["__rows"],
        "nulls": {column: row[column] for column in columns},
        "min": row.get("__min"),
        "max": row.get("__max"),
    }


def check_parquet(spark, name, schema, base: Path, folders: list[Path], timestamp_column):
    print(f"\n{name}: {len(folders)} folder(s)")
    files = (
        sorted(file for folder in folders for file in folder.glob("*.parquet"))
        if folders != [base]
        else [base]
    )
    frame = (
        spark.read.schema(schema)
        .option("basePath", str(base.parent if base.is_file() else base))
        .parquet(*[str(folder) for folder in folders])
    )
    partition_columns = [
        field.name for field in schema.fields if field.name in {"year", "month", "ingest_date", "export_date"}
    ]
    data_columns = [field.name for field in schema.fields if field.name not in partition_columns]
    expected = footer_facts(files, timestamp_column)
    actual = spark_facts(frame, data_columns + partition_columns, timestamp_column)
    check(
        actual["rows"] == expected["rows"], f"rows: spark {actual['rows']:,} = footers {expected['rows']:,}"
    )
    for column in data_columns:
        footer_nulls = expected["nulls"].get(column)
        check(
            footer_nulls is not None and actual["nulls"][column] == footer_nulls,
            f"{column}: nulls spark {actual['nulls'][column]:,} = footers {footer_nulls}",
        )
    for column in partition_columns:
        check(actual["nulls"][column] == 0, f"{column} (partition): no nulls")
    if timestamp_column:
        check(
            actual["min"] == expected["min"], f"{timestamp_column} min: {actual['min']} = {expected['min']}"
        )
        check(
            actual["max"] == expected["max"], f"{timestamp_column} max: {actual['max']} = {expected['max']}"
        )
    return frame


def check_csv(spark, name, schema, path: Path, **options):
    print(f"\n{name}")
    with path.open(encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        raw = list(reader)
    frame = (
        spark.read.schema(schema)
        .option("header", True)
        .option("mode", "FAILFAST")
        .options(**options)
        .csv(str(path))
    )
    actual = spark_facts(frame, [field.name for field in schema.fields], None)
    check(actual["rows"] == len(raw), f"rows: spark {actual['rows']:,} = text {len(raw):,}")
    for field in schema.fields:
        empty_in_text = sum(1 for row in raw if not row[field.name])
        check(
            actual["nulls"][field.name] == empty_in_text,
            f"{field.name}: nulls spark {actual['nulls'][field.name]} = empty in text {empty_in_text}",
        )


def demonstrate_wrong_schemas(spark, clickstream: Path, orders: Path) -> None:
    print("\nWrong schema 1: new-platform files read with the old-platform schema")
    frame = spark.read.schema(schemas.CLICKSTREAM_LEGACY).parquet(
        str(next(clickstream.glob("ingest_date=*")))
    )
    rows = frame.count()
    null_prices = frame.filter(F.col("price_ghs").isNull()).count()
    print(f"  no error raised; price_ghs is null in {null_prices:,} of {rows:,} rows (silent)")
    print("\nWrong schema 2: text customer_id read as a number")
    try:
        spark.read.schema(schemas.ORDERS_V1).parquet(
            str(orders / f"export_date={schemas.ORDERS_V2_FIRST_EXPORT}")
        ).select("customer_id").collect()
        print("  no error raised (silent)")
    except Exception as error:  # Spark wraps the reader error; only its type and first line matter here
        print(f"  error raised (loud): {type(error).__name__}: {str(error).splitlines()[0][:150]}")


def main() -> None:
    dataset = DATA_ROOT / (sys.argv[1] if len(sys.argv) > 1 else "history")
    spark = (
        SparkSession.builder.appName("schema_contract_check")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    clickstream, orders = dataset / "clickstream", dataset / "orders"
    exports = sorted(orders.glob("export_date=*"))
    v1 = [export for export in exports if export.name.split("=")[1] <= schemas.ORDERS_V1_LAST_EXPORT]
    v2 = [export for export in exports if export.name.split("=")[1] >= schemas.ORDERS_V2_FIRST_EXPORT]
    check(len(v1) + len(v2) == len(exports), f"every order export is in exactly one variant ({len(exports)})")

    check_parquet(
        spark,
        "clickstream, old platform",
        schemas.CLICKSTREAM_LEGACY,
        clickstream,
        sorted(clickstream.glob("year=*/month=*")),
        "event_ts",
    )
    check_parquet(
        spark,
        "clickstream, new platform",
        schemas.CLICKSTREAM_PLATFORM,
        clickstream,
        sorted(clickstream.glob("ingest_date=*")),
        "event_ts",
    )
    check_parquet(spark, "orders v1 (customer_id number)", schemas.ORDERS_V1, orders, v1, "order_ts")
    check_parquet(spark, "orders v2 (customer_id text)", schemas.ORDERS_V2, orders, v2, "order_ts")
    products = dataset / "reference" / "products.parquet"
    check_parquet(spark, "products", schemas.PRODUCTS, products, [products], None)
    check_csv(
        spark,
        "promotions.csv",
        schemas.PROMOTIONS,
        dataset / "reference" / "promotions.csv",
        timestampNTZFormat=schemas.PROMOTIONS_TIMESTAMP_FORMAT,
    )
    check_csv(
        spark,
        "finance_corrections.csv",
        schemas.CORRECTIONS,
        dataset / "corrections" / "finance_corrections.csv",
        dateFormat="yyyy-MM-dd",
    )

    demonstrate_wrong_schemas(spark, clickstream, orders)
    spark.stop()
    print(f"\n{'SCHEMA CONTRACT CHECK PASSED' if not failures else f'{len(failures)} CHECK(S) FAILED'}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
