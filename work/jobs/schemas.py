"""Explicit schemas for every raw export: the contract the pipeline reads with.

One schema per variant found by work/profiling/schema_inventory.py. Nothing is
inferred or merged: each variant is read from its own folders with its own
schema.

Timestamps are declared as what they are:
- TimestampType: an exact instant. The new platform's event_ts is stored as UTC.
- TimestampNTZType: a wall-clock reading with no time zone. The old platform's
  event_ts, the orders' order_ts and exported_at, and the promotion calendar's
  local times. Converting these to instants is a cleaning decision, not a
  reading one.

Partition columns (the folder names) are declared too, so their types are not
inferred from the folder text.

Spark treats every column of a file source as nullable whatever the schema
says, so "required" columns are enforced by validation, not here.
"""

from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

MONEY = DecimalType(12, 2)  # the exports store money as decimal(12, 2)


def _schema(*fields: tuple) -> StructType:
    return StructType([StructField(name, data_type, True) for name, data_type in fields])


_EVENT_COMMON = (
    ("event_id", StringType()),
    ("session_id", StringType()),
    ("customer_id", LongType()),
    ("product_id", IntegerType()),
    ("event_type", StringType()),
)

# Old platform: clickstream/year=YYYY/month=MM/, events up to the move in July 2025.
CLICKSTREAM_LEGACY = _schema(
    *_EVENT_COMMON,
    ("event_ts", TimestampNTZType()),
    ("price_ghs", DoubleType()),
    ("device", StringType()),
    ("city", StringType()),
    ("referrer", StringType()),
    ("order_id", StringType()),
    ("year", IntegerType()),    # partition: year the event arrived
    ("month", IntegerType()),   # partition: month the event arrived
)

# New platform: clickstream/ingest_date=YYYY-MM-DD/, from 14 July 2025.
CLICKSTREAM_PLATFORM = _schema(
    *_EVENT_COMMON,
    ("event_ts", TimestampType()),
    ("price_pesewas", LongType()),
    ("device", StringType()),
    ("city", StringType()),
    ("referrer", StringType()),
    ("order_id", StringType()),
    ("app_version", StringType()),
    ("ingest_date", DateType()),  # partition: day the event arrived
)


def _order_schema(customer_id_type) -> StructType:
    return _schema(
        ("order_id", StringType()),
        ("line_no", IntegerType()),
        ("customer_id", customer_id_type),
        ("product_id", IntegerType()),
        ("quantity", IntegerType()),
        ("unit_price_ghs", MONEY),
        ("discount_ghs", MONEY),
        ("promo_code", StringType()),
        ("order_ts", TimestampNTZType()),
        ("channel", StringType()),
        ("city", StringType()),
        ("status", StringType()),
        ("exported_at", TimestampNTZType()),
        ("export_date", DateType()),  # partition: date of the monthly export
    )


# Order exports up to export_date=2025-07-02: customer_id is a number.
ORDERS_V1 = _order_schema(LongType())
ORDERS_V1_LAST_EXPORT = "2025-07-02"

# Order exports from export_date=2025-08-02: customer_id is text ("C0000123").
ORDERS_V2 = _order_schema(StringType())
ORDERS_V2_FIRST_EXPORT = "2025-08-02"

PRODUCTS = _schema(
    ("product_id", IntegerType()),
    ("product_name", StringType()),
    ("category", StringType()),
    ("subcategory", StringType()),
    ("brand", StringType()),
    ("list_price_ghs", MONEY),
    ("launched_on", DateType()),
)

# CSV: marketing's promotion calendar. Times are "yyyy-MM-dd HH:mm", local time.
PROMOTIONS = _schema(
    ("promo_code", StringType()),
    ("promo_name", StringType()),
    ("category", StringType()),
    ("hero_product_id", IntegerType()),
    ("discount_pct", IntegerType()),
    ("starts_at_local", TimestampNTZType()),
    ("ends_at_local", TimestampNTZType()),
)
PROMOTIONS_TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm"

# CSV: Finance's correction list.
CORRECTIONS = _schema(
    ("order_id", StringType()),
    ("line_no", IntegerType()),
    ("correct_discount_ghs", MONEY),
    ("reason", StringType()),
    ("raised_on", DateType()),
)
