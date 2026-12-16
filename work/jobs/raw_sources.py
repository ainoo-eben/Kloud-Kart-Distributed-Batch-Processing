"""Read each raw export with its explicit schema (see schemas.py).

The only place that knows where each variant lives. Every function returns a
DataFrame exactly as exported (no cleaning), plus a source_file column so each
row can be traced back to the file it came from.

Before any read, each file's own columns are checked against its schema (the
column contract). Spark reads a Parquet column the file lacks as nulls, and a
CSV column by its position whatever its header says, both without an error:
a renamed or dropped column would otherwise give wrong numbers silently. A
missing column, a changed type or a changed CSV header stops the run, naming
the file and the column. A Parquet column the schema does not name is never
read, so it is listed and the run goes on.
"""

import csv

import os
from collections.abc import Callable
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructType,
    TimestampNTZType,
    TimestampType,
)

import schemas
from pipeline_run import StopRun

# Where the raw exports live. KK_DATA_ROOT points the jobs at test fixtures
# instead (work/checks/stop_rule_check.py); it is never set for real runs.
DATA_ROOT = Path(os.environ.get("KK_DATA_ROOT", "/home/jovyan/data"))

# Chooses which arrival folders to read, from the folder's path relative to
# the source's base, e.g. "year=2025/month=03" or "ingest_date=2025-08-01".
# None reads every folder.
FolderFilter = Callable[[str], bool] | None


def _folders(base: Path, pattern: str, keep: FolderFilter = None) -> list[Path]:
    """The export folders matching pattern that keep accepts.

    Stops if the source has no folders at all, which means a wrong path. A
    filter that accepts none of them is fine: e.g. a month after the old
    platform closed has no old-platform folders.
    """
    paths = sorted(base.glob(pattern))
    if not paths:
        raise SystemExit(f"no export folders matching {pattern} under {base}")
    return [path for path in paths if keep is None or keep(path.relative_to(base).as_posix())]


_ARROW_TYPES = {
    pa.int32(): IntegerType(),
    pa.int64(): LongType(),
    pa.float64(): DoubleType(),
    pa.string(): StringType(),
    pa.large_string(): StringType(),
    pa.date32(): DateType(),
    pa.bool_(): BooleanType(),
}


def _as_spark(arrow_type: pa.DataType, int96: bool = False) -> DataType | None:
    """The Spark type a Parquet column holds; None for a type no schema here uses.

    An INT96 timestamp (Spark's own default when it writes Parquet) carries no
    time zone flag, but Spark reads it as an instant."""
    if pa.types.is_timestamp(arrow_type):
        return TimestampType() if arrow_type.tz or int96 else TimestampNTZType()
    if pa.types.is_decimal(arrow_type):
        return DecimalType(arrow_type.precision, arrow_type.scale)
    return _ARROW_TYPES.get(arrow_type)


def _contract_problems(
    expected: dict[str, DataType], found: dict[str, pa.DataType], int96: set[str]
) -> list[str]:
    problems = [f"column {name} is missing" for name in expected if name not in found]
    problems += [
        f"column {name} is {found[name]}, expected {expected[name].simpleString()}"
        for name in expected
        if name in found and _as_spark(found[name], name in int96) != expected[name]
    ]
    return problems


def check_parquet_columns(schema: StructType, base: Path, paths: list[Path]) -> None:
    """Stop if any file read lacks a column of its schema or holds it as another type.

    Reads only each file's footer. Partition columns come from the folder
    names, not the files, so they are not looked for.
    """
    files = [
        parquet_file
        for path in paths
        for parquet_file in (sorted(path.rglob("*.parquet")) if path.is_dir() else [path])
    ]
    in_folders = {
        part.split("=")[0] for path in paths for part in path.relative_to(base).parts if "=" in part
    }
    expected = {field.name: field.dataType for field in schema.fields if field.name not in in_folders}
    broken: dict[str, list[str]] = {}
    new_columns: dict[str, int] = {}
    for file in files:
        footer = pq.read_metadata(file).schema
        found = {field.name: field.type for field in footer.to_arrow_schema()}
        int96 = {
            footer.column(i).name for i in range(len(footer)) if footer.column(i).physical_type == "INT96"
        }
        for problem in _contract_problems(expected, found, int96):
            broken.setdefault(problem, []).append(file.relative_to(base).as_posix())
        for name in found.keys() - expected.keys():
            new_columns[name] = new_columns.get(name, 0) + 1
    for name, count in sorted(new_columns.items()):
        print(
            f"    column contract, {base.name}: new column {name} in {count:,} file(s), not read", flush=True
        )
    if broken:
        raise StopRun(
            f"{base.name} exports break the column contract (schemas.py): "
            + "; ".join(
                f"{problem} in {len(where):,} file(s), first {where[0]}" for problem, where in broken.items()
            )
        )


def check_csv_header(schema: StructType, path: Path) -> None:
    """Stop unless the CSV's header names the schema's columns, in its order.

    The path is one file, or a folder of part files (as Spark writes a CSV)."""
    expected = [field.name for field in schema.fields]
    for file in sorted(path.glob("*.csv")) if path.is_dir() else [path]:
        with file.open(newline="", encoding="utf-8") as text:
            header = next(csv.reader(text), [])
        if header != expected:
            raise StopRun(
                f"{path.name} breaks the column contract (schemas.py): header is "
                f"{','.join(header)}, expected {','.join(expected)}"
            )


def _parquet(spark: SparkSession, schema, base: Path, paths: list[Path]) -> DataFrame:
    check_parquet_columns(schema, base, paths)
    if not paths:  # the filter accepted no folder: an empty read, same columns
        return spark.createDataFrame([], schema).withColumn("source_file", F.lit(None).cast("string"))
    return (
        spark.read.schema(schema)
        .option("basePath", str(base))
        .parquet(*[str(path) for path in paths])
        .withColumn("source_file", F.col("_metadata.file_path"))
    )


def clickstream_legacy(spark: SparkSession, dataset: str, keep: FolderFilter = None) -> DataFrame:
    base = DATA_ROOT / dataset / "clickstream"
    return _parquet(spark, schemas.CLICKSTREAM_LEGACY, base, _folders(base, "year=*/month=*", keep))


def clickstream_platform(spark: SparkSession, dataset: str, keep: FolderFilter = None) -> DataFrame:
    base = DATA_ROOT / dataset / "clickstream"
    return _parquet(spark, schemas.CLICKSTREAM_PLATFORM, base, _folders(base, "ingest_date=*", keep))


def _order_exports(dataset: str, keep: FolderFilter) -> list[Path]:
    """One order-export variant's folders.

    Stops if the variant has none, and if any export folder is claimed by
    neither variant: its lines would otherwise be skipped without a trace.
    """
    every = _folders(DATA_ROOT / dataset / "orders", "export_date=*")
    unclaimed = [
        folder.name
        for folder in every
        if schemas.ORDERS_V1_LAST_EXPORT < folder.name.split("=")[1] < schemas.ORDERS_V2_FIRST_EXPORT
    ]
    if unclaimed:
        raise StopRun(f"order exports in neither known format: {unclaimed}")
    paths = [folder for folder in every if keep(folder.name)]
    if not paths:
        raise SystemExit(f"no order exports of this variant in {dataset}")
    return paths


def orders_v1(spark: SparkSession, dataset: str) -> DataFrame:
    paths = _order_exports(dataset, lambda folder: folder.split("=")[1] <= schemas.ORDERS_V1_LAST_EXPORT)
    return _parquet(spark, schemas.ORDERS_V1, DATA_ROOT / dataset / "orders", paths)


def orders_v2(spark: SparkSession, dataset: str) -> DataFrame:
    paths = _order_exports(dataset, lambda folder: folder.split("=")[1] >= schemas.ORDERS_V2_FIRST_EXPORT)
    return _parquet(spark, schemas.ORDERS_V2, DATA_ROOT / dataset / "orders", paths)


def products(spark: SparkSession, dataset: str) -> DataFrame:
    path = DATA_ROOT / dataset / "reference" / "products.parquet"
    check_parquet_columns(schemas.PRODUCTS, path.parent, [path])
    return spark.read.schema(schemas.PRODUCTS).parquet(str(path))


def promotions(spark: SparkSession, dataset: str) -> DataFrame:
    path = DATA_ROOT / dataset / "reference" / "promotions.csv"
    check_csv_header(schemas.PROMOTIONS, path)
    return (
        spark.read.schema(schemas.PROMOTIONS)
        .option("header", True)
        .option("mode", "FAILFAST")
        .option("timestampNTZFormat", schemas.PROMOTIONS_TIMESTAMP_FORMAT)
        .csv(str(path))
    )


def corrections(spark: SparkSession, dataset: str) -> DataFrame:
    path = DATA_ROOT / dataset / "corrections" / "finance_corrections.csv"
    check_csv_header(schemas.CORRECTIONS, path)
    return (
        spark.read.schema(schemas.CORRECTIONS)
        .option("header", True)
        .option("mode", "FAILFAST")
        .option("dateFormat", "yyyy-MM-dd")
        .csv(str(path))
    )
