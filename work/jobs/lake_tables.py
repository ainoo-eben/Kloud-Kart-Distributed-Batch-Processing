"""The curated and audit tables in the `lake` catalog, created if missing (ADR-001).

Creating is idempotent: a table that exists is left as it is, so its history
and any evolved spec survive a rerun.
"""

from pyspark.sql import SparkSession

EVENTS = "lake.curated.events"
QUARANTINE = "lake.audit.quarantine"
RECONCILIATION = "lake.audit.reconciliation"

# ADR-001 starting file settings; Phase 7 measures alternatives.
FILE_PROPERTIES = """
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'write.target-file-size-bytes' = '134217728'
"""

_DEFINITIONS = {
    EVENTS: """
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
    QUARANTINE: """
        source STRING NOT NULL,
        row_month DATE NOT NULL,
        reason STRING NOT NULL,
        row_key STRING,
        source_file STRING NOT NULL,
        raw_row STRING NOT NULL,
        run_id STRING NOT NULL
    ) USING iceberg
    PARTITIONED BY (source, row_month)""",
    RECONCILIATION: """
        run_id STRING NOT NULL,
        recorded_at TIMESTAMP NOT NULL,
        dataset STRING NOT NULL,
        scope STRING NOT NULL,
        source STRING NOT NULL,
        stage STRING NOT NULL,
        row_count BIGINT NOT NULL,
        note STRING
    ) USING iceberg""",
}

# Within each month, rows are written sorted by time (ADR-001), one month per
# write task so that each month's files are filled before a new one starts.
_WRITE_ORDER = {
    EVENTS: "WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY event_ts, event_id",
}


def ensure_tables(spark: SparkSession) -> None:
    for name, definition in _DEFINITIONS.items():
        namespace = name.rsplit(".", 1)[0]
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        if spark.catalog.tableExists(name):
            continue
        spark.sql(f"CREATE TABLE {name} ({definition} TBLPROPERTIES ({FILE_PROPERTIES})")
        if name in _WRITE_ORDER:
            spark.sql(f"ALTER TABLE {name} {_WRITE_ORDER[name]}")
