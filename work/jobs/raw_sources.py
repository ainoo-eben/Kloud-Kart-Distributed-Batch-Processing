"""Read each raw export with its explicit schema (see schemas.py).

The only place that knows where each variant lives. Every function returns a
DataFrame exactly as exported (no cleaning), plus a source_file column so each
row can be traced back to the file it came from.
"""

import os
from collections.abc import Callable
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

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
    return [p for p in paths if keep is None or keep(p.relative_to(base).as_posix())]


def _parquet(spark: SparkSession, schema, base: Path, paths: list[Path]) -> DataFrame:
    if not paths:  # the filter accepted no folder: an empty read, same columns
        return (spark.createDataFrame([], schema)
                .withColumn("source_file", F.lit(None).cast("string")))
    return (spark.read.schema(schema).option("basePath", str(base))
            .parquet(*[str(path) for path in paths])
            .withColumn("source_file", F.col("_metadata.file_path")))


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
    unclaimed = [p.name for p in every
                 if schemas.ORDERS_V1_LAST_EXPORT < p.name.split("=")[1]
                 < schemas.ORDERS_V2_FIRST_EXPORT]
    if unclaimed:
        raise StopRun(f"order exports in neither known format: {unclaimed}")
    paths = [p for p in every if keep(p.name)]
    if not paths:
        raise SystemExit(f"no order exports of this variant in {dataset}")
    return paths


def orders_v1(spark: SparkSession, dataset: str) -> DataFrame:
    paths = _order_exports(
        dataset, lambda folder: folder.split("=")[1] <= schemas.ORDERS_V1_LAST_EXPORT)
    return _parquet(spark, schemas.ORDERS_V1, DATA_ROOT / dataset / "orders", paths)


def orders_v2(spark: SparkSession, dataset: str) -> DataFrame:
    paths = _order_exports(
        dataset, lambda folder: folder.split("=")[1] >= schemas.ORDERS_V2_FIRST_EXPORT)
    return _parquet(spark, schemas.ORDERS_V2, DATA_ROOT / dataset / "orders", paths)


def products(spark: SparkSession, dataset: str) -> DataFrame:
    path = DATA_ROOT / dataset / "reference" / "products.parquet"
    return spark.read.schema(schemas.PRODUCTS).parquet(str(path))


def promotions(spark: SparkSession, dataset: str) -> DataFrame:
    path = DATA_ROOT / dataset / "reference" / "promotions.csv"
    return (spark.read.schema(schemas.PROMOTIONS).option("header", True)
            .option("mode", "FAILFAST")
            .option("timestampNTZFormat", schemas.PROMOTIONS_TIMESTAMP_FORMAT)
            .csv(str(path)))


def corrections(spark: SparkSession, dataset: str) -> DataFrame:
    path = DATA_ROOT / dataset / "corrections" / "finance_corrections.csv"
    return (spark.read.schema(schemas.CORRECTIONS).option("header", True)
            .option("mode", "FAILFAST").option("dateFormat", "yyyy-MM-dd")
            .csv(str(path)))
