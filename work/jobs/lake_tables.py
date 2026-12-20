"""The curated and audit tables in the `lake` catalog, created if missing (ADR-001).

The `history` dataset uses the namespaces `curated`, `audit` and `marts`. Any
other dataset (dev, or a small-scale copy) gets its own, prefixed with its
name, such as `dev_curated`, so a test run never mixes with the real history.

Creating is idempotent: a table that exists is left as it is, so its history
and any evolved spec survive a rerun.
"""

from dataclasses import dataclass, fields
from pathlib import Path

from pyspark.sql import SparkSession

MAIN_DATASET = "history"


@dataclass(frozen=True)
class Tables:
    """Full table names for one dataset."""

    products: str
    promotions: str
    events: str
    hourly_shopper_counts: str
    order_lines: str
    finance_corrections: str
    quarantine: str
    reconciliation: str
    promotion_performance: str


def for_dataset(dataset: str) -> Tables:
    prefix = "" if dataset == MAIN_DATASET else f"{dataset}_"
    return Tables(
        products=f"lake.{prefix}curated.products",
        promotions=f"lake.{prefix}curated.promotions",
        events=f"lake.{prefix}curated.events",
        hourly_shopper_counts=f"lake.{prefix}curated.hourly_shopper_counts",
        order_lines=f"lake.{prefix}curated.order_lines",
        finance_corrections=f"lake.{prefix}curated.finance_corrections",
        quarantine=f"lake.{prefix}audit.quarantine",
        reconciliation=f"lake.{prefix}audit.reconciliation",
        promotion_performance=f"lake.{prefix}marts.promotion_performance",
    )


# ADR-001 starting file settings; the file-layout experiments measure alternatives.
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
    PARTITIONED BY (months(event_ts), category)""",
    # Views, cart adds and purchases per scope (a category, or ALL) and clock hour,
    # written with the events in the same run and partitioned the same way, so a
    # month run replaces one month (events.hourly_shopper_counts).
    "hourly_shopper_counts": """
        scope STRING NOT NULL,
        hour TIMESTAMP NOT NULL,
        views BIGINT NOT NULL,
        cart_adds BIGINT NOT NULL,
        purchases BIGINT NOT NULL,
        run_id STRING NOT NULL
    ) USING iceberg
    PARTITIONED BY (months(hour))""",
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
        run_id STRING NOT NULL,
        correction_reason STRING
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
    # One row per promotion (ADR-003); 74 rows, so neither partitioned nor sorted.
    "promotion_performance": """
        promo_code STRING NOT NULL,
        promo_name STRING,
        category STRING NOT NULL,
        discount_pct INT NOT NULL,
        starts_at TIMESTAMP NOT NULL,
        ends_at TIMESTAMP NOT NULL,
        comparison_days INT NOT NULL,
        few_comparison_days BOOLEAN NOT NULL,
        views BIGINT NOT NULL,
        views_baseline DOUBLE,
        views_lift DOUBLE,
        views_margin DOUBLE,
        cart_adds BIGINT NOT NULL,
        cart_adds_baseline DOUBLE,
        cart_adds_lift DOUBLE,
        cart_adds_margin DOUBLE,
        purchases BIGINT NOT NULL,
        purchases_baseline DOUBLE,
        purchases_lift DOUBLE,
        purchases_margin DOUBLE,
        retail_orders BIGINT NOT NULL,
        retail_orders_baseline DOUBLE,
        retail_orders_lift DOUBLE,
        retail_orders_margin DOUBLE,
        total_orders BIGINT NOT NULL,
        total_orders_baseline DOUBLE,
        total_orders_lift DOUBLE,
        total_orders_margin DOUBLE,
        retail_revenue_ghs DECIMAL(16, 2) NOT NULL,
        retail_revenue_baseline_ghs DECIMAL(16, 2),
        retail_revenue_lift DOUBLE,
        retail_revenue_margin DOUBLE,
        total_revenue_ghs DECIMAL(16, 2) NOT NULL,
        total_revenue_baseline_ghs DECIMAL(16, 2),
        total_revenue_lift DOUBLE,
        total_revenue_margin DOUBLE,
        view_to_purchase DOUBLE,
        retail_orders_verdict STRING NOT NULL,
        retail_revenue_verdict STRING NOT NULL,
        retail_delivered_revenue_ghs DECIMAL(16, 2) NOT NULL,
        retail_returned_revenue_ghs DECIMAL(16, 2) NOT NULL,
        retail_cancelled_revenue_ghs DECIMAL(16, 2) NOT NULL,
        retail_pending_revenue_ghs DECIMAL(16, 2) NOT NULL,
        retail_pending_expected_delivered_ghs DECIMAL(16, 2) NOT NULL,
        retail_returned_rate DOUBLE,
        retail_cancelled_rate DOUBLE,
        usual_returned_rate DOUBLE,
        usual_cancelled_rate DOUBLE,
        large_buyer_orders BIGINT NOT NULL,
        large_buyer_revenue_ghs DECIMAL(16, 2) NOT NULL,
        total_delivered_revenue_ghs DECIMAL(16, 2) NOT NULL,
        largest_line_share DOUBLE,
        one_line_over_10pct BOOLEAN NOT NULL,
        retail_revenue_before_corrections_ghs DECIMAL(16, 2) NOT NULL,
        lines_corrected_by_finance INT NOT NULL,
        retail_unrecorded_discount_ghs DECIMAL(16, 2) NOT NULL,
        run_id STRING NOT NULL
    ) USING iceberg""",
}

# Rows are grouped by partition before they are written, so a month's rows are
# not spread over every task's files (ADR-001). Rows are not sorted within a
# month: each file is a single row group, so a sort let no reader skip any
# data, and it was the slowest part of every write (runtime_report.md, tuning
# step 3). A month larger than the advisory size is split across several
# write tasks by adaptive query execution: one task per month left three of
# four cores idle in a month run (tuning step 7).
WRITE_DISTRIBUTION = "WRITE DISTRIBUTED BY PARTITION"
_DISTRIBUTED_BY_PARTITION = {"events", "order_lines"}

# Table properties beyond FILE_PROPERTIES; metadata only, set on existing
# tables too. Order lines record Finance's corrections as delete files plus
# the corrected rows (merge-on-read), so correcting a line never rewrites the
# data file that holds it (ADR-001).
_ADVISORY_SIZE = {"write.spark.advisory-partition-size-bytes": str(128 * 1024 * 1024)}
_TABLE_PROPERTIES = {
    "events": _ADVISORY_SIZE,
    "order_lines": {**_ADVISORY_SIZE, "write.merge.mode": "merge-on-read"},
}

# Partition fields added after a table was first created (partition evolution):
# files already written keep the layout they were written with, and
# new writes use the new one. Events gain category for Adwoa's questions by
# day and category (ADR-001).
_ADDED_PARTITION_FIELDS = [
    ("events", "category"),
]


# Columns added after a table was first created, as (table, column, type). A
# table created earlier gets them by schema evolution: no data file is
# rewritten, and its older rows read the new column as empty.
_ADDED_COLUMNS = [
    ("reconciliation", "job", "STRING"),  # which command recorded the row (runbook)
    ("order_lines", "correction_reason", "STRING"),  # Finance's reason, on corrected lines
]


def local_path(location: str) -> Path:
    """A location as Iceberg records it (file:/..., file:///... or /...) as a path here."""
    return Path("/" + location.removeprefix("file:").lstrip("/"))


def table_folder(spark: SparkSession, table: str) -> Path:
    """The folder that holds the table's data and metadata files."""
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
    return local_path(next(row.data_type for row in rows if row.col_name == "Location"))


def ensure_tables(spark: SparkSession, tables: Tables) -> None:
    for table in fields(tables):
        name, definition = getattr(tables, table.name), _DEFINITIONS[table.name]
        namespace = name.rsplit(".", 1)[0]
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        if spark.catalog.tableExists(name):
            for added_to, column, column_type in _ADDED_COLUMNS:
                if added_to == table.name and column not in spark.table(name).columns:
                    spark.sql(f"ALTER TABLE {name} ADD COLUMN {column} {column_type}")
            for added_to, field in _ADDED_PARTITION_FIELDS:
                if added_to == table.name and field not in _partition_fields(spark, name):
                    spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD {field}")
            if table.name in _DISTRIBUTED_BY_PARTITION and _has_sort_order(spark, name):
                # Created with the earlier sort: drop it. Metadata only; no file is rewritten.
                spark.sql(f"ALTER TABLE {name} {WRITE_DISTRIBUTION}")
            _set_properties(spark, name, _TABLE_PROPERTIES.get(table.name, {}))
            continue
        spark.sql(f"CREATE TABLE {name} ({definition} TBLPROPERTIES ({FILE_PROPERTIES})")
        if table.name in _DISTRIBUTED_BY_PARTITION:
            spark.sql(f"ALTER TABLE {name} {WRITE_DISTRIBUTION}")
        _set_properties(spark, name, _TABLE_PROPERTIES.get(table.name, {}))


def _has_sort_order(spark: SparkSession, name: str) -> bool:
    return any(row.key == "sort-order" for row in spark.sql(f"SHOW TBLPROPERTIES {name}").collect())


def _partition_fields(spark: SparkSession, name: str) -> list[str]:
    """The partition fields of every spec the table has had, as its partitions table names them."""
    return spark.table(f"{name}.partitions").schema["partition"].dataType.fieldNames()


def _set_properties(spark: SparkSession, name: str, properties: dict[str, str]) -> None:
    """Metadata only; no file is rewritten. Skips the ones already set."""
    current = {row.key: row.value for row in spark.sql(f"SHOW TBLPROPERTIES {name}").collect()}
    changed = {key: value for key, value in properties.items() if current.get(key) != value}
    if changed:
        listed = ", ".join(f"'{key}' = '{value}'" for key, value in changed.items())
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ({listed})")
