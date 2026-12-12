"""Read each raw export with its explicit schema (see schemas.py).

The only place that knows where each variant lives. Every function returns a
DataFrame exactly as exported (no cleaning), plus a source_file column so each
row can be traced back to the file it came from.
"""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import schemas

DATA_ROOT = Path("/home/jovyan/data")


def _parquet(spark: SparkSession, schema, base: Path, paths: list[Path]) -> DataFrame:
    if not paths:
        raise SystemExit(f"no export folders found under {base}")
    return (spark.read.schema(schema).option("basePath", str(base))
            .parquet(*[str(path) for path in paths])
            .withColumn("source_file", F.col("_metadata.file_path")))


def clickstream_legacy(spark: SparkSession, dataset: str) -> DataFrame:
    base = DATA_ROOT / dataset / "clickstream"
    return _parquet(spark, schemas.CLICKSTREAM_LEGACY, base, sorted(base.glob("year=*/month=*")))


def clickstream_platform(spark: SparkSession, dataset: str) -> DataFrame:
    base = DATA_ROOT / dataset / "clickstream"
    return _parquet(spark, schemas.CLICKSTREAM_PLATFORM, base, sorted(base.glob("ingest_date=*")))


def _order_exports(dataset: str) -> list[Path]:
    return sorted((DATA_ROOT / dataset / "orders").glob("export_date=*"))


def orders_v1(spark: SparkSession, dataset: str) -> DataFrame:
    paths = [p for p in _order_exports(dataset)
             if p.name.split("=")[1] <= schemas.ORDERS_V1_LAST_EXPORT]
    return _parquet(spark, schemas.ORDERS_V1, DATA_ROOT / dataset / "orders", paths)


def orders_v2(spark: SparkSession, dataset: str) -> DataFrame:
    paths = [p for p in _order_exports(dataset)
             if p.name.split("=")[1] >= schemas.ORDERS_V2_FIRST_EXPORT]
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
