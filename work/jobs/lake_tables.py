"""The curated and audit tables in the `lake` catalog, created if missing (ADR-001).

The `history` dataset uses the namespaces `curated` and `audit`. Any other
dataset (dev, or a small-scale copy) gets its own, prefixed with its name, such
as `dev_curated`, so a test run never mixes with the real history.

Creating is idempotent: a table that exists is left as it is, so its history
and any evolved spec survive a rerun.
"""

from dataclasses import dataclass, fields

from pyspark.sql import SparkSession

MAIN_DATASET = "history"


@dataclass(frozen=True)
class Tables:
    """Full table names for one dataset."""
    products: str
    promotions: str
    events: str
    order_lines: str
    finance_corrections: str
    quarantine: str
    reconciliation: str


def for_dataset(dataset: str) -> Tables:
    prefix = "" if dataset == MAIN_DATASET else f"{dataset}_"
    return Tables(products=f"lake.{prefix}curated.products",
                  promotions=f"lake.{prefix}curated.promotions",
                  events=f"lake.{prefix}curated.events",
                  order_lines=f"lake.{prefix}curated.order_lines",
                  finance_corrections=f"lake.{prefix}curated.finance_corrections",
                  quarantine=f"lake.{prefix}audit.quarantine",
                  reconciliation=f"lake.{prefix}audit.reconciliation")

# ADR-001 starting file settings; Phase 7 measures alternatives.
FILE_PROPERTIES = """
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'write.target-file-size-bytes' = '134217728'
"""

_DEFINITIONS = {
    "products": """
        product_id INT NOT NULL,
        product_name STRING,
        category STRING NOT NULL,
        subcategory STRING,
        brand STRING,
        list_price_ghs DECIMAL(12, 2) NOT NULL,
        launched_on DATE,
        run_id STRING NOT NULL
    ) USING iceberg""",
    "promotions": """
        promo_code STRING NOT NULL,
        promo_name STRING,
        category STRING NOT NULL,
        hero_product_id INT,
        discount_pct INT NOT NULL,
        starts_at TIMESTAMP NOT NULL,
        ends_at TIMESTAMP NOT NULL,
        run_id STRING NOT NULL
    ) USING iceberg""",
    "events": """
        event_id STRING NOT NULL,
        event_ts TIMESTAMP NOT NULL,
        event_type STRING NOT NULL,
        source_event_type STRING NOT NULL,
        session_id STRING NOT NULL,
        customer_id BIGINT,
        product_id INT,
        category STRING,
        price_ghs DECIMAL(12, 2),
        device STRING,
        city STRING,
        referrer STRING,
        order_id STRING,
        app_version STRING,
        platform STRING NOT NULL,
        arrival_month DATE NOT NULL,
        arrival_day DATE,
        source_file STRING NOT NULL,
        run_id STRING NOT NULL
    ) USING iceberg
    PARTITIONED BY (months(event_ts))""",
    "order_lines": """
        order_id STRING NOT NULL,
        line_no INT NOT NULL,
        order_ts TIMESTAMP NOT NULL,
        recorded_order_ts TIMESTAMP NOT NULL,
        order_ts_source STRING NOT NULL,
        customer_id BIGINT NOT NULL,
        source_customer_id STRING NOT NULL,
        product_id INT NOT NULL,
        category STRING NOT NULL,
        quantity INT NOT NULL,
        unit_price_ghs DECIMAL(12, 2) NOT NULL,
        discount_ghs DECIMAL(12, 2) NOT NULL,
        exported_discount_ghs DECIMAL(12, 2) NOT NULL,
        promo_code STRING,
        channel STRING NOT NULL,
        city STRING,
        status STRING NOT NULL,
        exported_at TIMESTAMP NOT NULL,
        export_date DATE NOT NULL,
        source_file STRING NOT NULL,
        run_id STRING NOT NULL
    ) USING iceberg
    PARTITIONED BY (months(order_ts))""",
    "finance_corrections": """
        order_id STRING NOT NULL,
        line_no INT NOT NULL,
        correct_discount_ghs DECIMAL(12, 2) NOT NULL,
        reason STRING NOT NULL,
        raised_on DATE NOT NULL,
        outcome STRING NOT NULL,
        promotion_code STRING,
        implied_discount_ghs DECIMAL(12, 2),
        bought_outside_promotion_window BOOLEAN NOT NULL,
        differs_from_implied_discount BOOLEAN NOT NULL,
        run_id STRING NOT NULL
    ) USING iceberg""",
    "quarantine": """
        source STRING NOT NULL,
        row_month DATE NOT NULL,
        reason STRING NOT NULL,
        row_key STRING,
        source_file STRING NOT NULL,
        raw_row STRING NOT NULL,
        run_id STRING NOT NULL
    ) USING iceberg
    PARTITIONED BY (source, row_month)""",
    "reconciliation": """
        run_id STRING NOT NULL,
        recorded_at TIMESTAMP NOT NULL,
        dataset STRING NOT NULL,
        scope STRING NOT NULL,
        source STRING NOT NULL,
        stage STRING NOT NULL,
        row_count BIGINT NOT NULL,
        note STRING,
        job STRING
    ) USING iceberg""",
}

# Within each month, rows are written sorted by time (ADR-001), one month per
# write task so that each month's files are filled before a new one starts.
_WRITE_ORDER = {
    "events": "WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY event_ts, event_id",
    "order_lines": "WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY order_ts, order_id, line_no",
}


# Columns added after a table was first created, as (table, column, type). A
# table created earlier gets them by schema evolution: no data file is
# rewritten, and its older rows read the new column as empty.
_ADDED_COLUMNS = [
    ("reconciliation", "job", "STRING"),   # which command recorded the row (runbook)
]


def ensure_tables(spark: SparkSession, tables: Tables) -> None:
    for table in fields(tables):
        name, definition = getattr(tables, table.name), _DEFINITIONS[table.name]
        namespace = name.rsplit(".", 1)[0]
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        if spark.catalog.tableExists(name):
            for added_to, column, column_type in _ADDED_COLUMNS:
                if added_to == table.name and column not in spark.table(name).columns:
                    spark.sql(f"ALTER TABLE {name} ADD COLUMN {column} {column_type}")
            continue
        spark.sql(f"CREATE TABLE {name} ({definition} TBLPROPERTIES ({FILE_PROPERTIES})")
        if table.name in _WRITE_ORDER:
            spark.sql(f"ALTER TABLE {name} {_WRITE_ORDER[table.name]}")
