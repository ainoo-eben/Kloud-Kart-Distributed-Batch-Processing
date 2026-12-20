"""Curate order lines: both export formats in one shape, at their true time, deduplicated.

Rules and where they come from (data_findings.md, ADR-001, ADR-002):
  - F-07: customer_id is a number up to the 2025-07-02 export and text
    ("C0000123") from the 2025-08-02 export; both become the number, and the
    exported value is kept. A negative number, or text in another form, stops
    the run.
  - F-05: an order's true time is its earliest purchase event; the recorded
    time is kept. A gap between them that is neither a few seconds nor, for an
    app order, about one hour stops the run. An order with no purchase event
    keeps its recorded time and is counted.
  - F-02: copies of one (order_id, line_no) keep the latest export; the others
    go to quarantine. Copies that differ in anything but their status and
    export, or whose status does anything but move from pending to final,
    stop the run.
  - An unknown status or channel stops the run: revenue and the F-05 rule
    depend on both.

Every line read comes out curated or quarantined with a reason.
"""

from dataclasses import dataclass
from datetime import timedelta

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

import raw_sources
from pipeline_run import month_bounds, stop_if

STATUSES = ["pending", "delivered", "cancelled", "returned"]
CHANNELS = ["app", "web", "whatsapp"]
SHIFTED_CHANNEL = "app"  # F-05: only app orders were shifted
# F-05: seconds from purchase event to recorded order time. Profiled: 5 to 59
# seconds normally, 3,605 to 3,659 for shifted app orders.
NORMAL_GAP_SECONDS = (0, 60)
SHIFTED_GAP_SECONDS = (3600, 3660)
TEXT_CUSTOMER_ID = r"^C(\d{7})$"  # F-07: the text form, "C" and 7 digits

LINE_KEY = ["order_id", "line_no"]
EXPORTED_COLUMNS = [
    "order_id",
    "line_no",
    "product_id",
    "quantity",
    "unit_price_ghs",
    "discount_ghs",
    "promo_code",
    "order_ts",
    "channel",
    "city",
    "status",
    "exported_at",
    "export_date",
    "source_file",
]
CURATED_COLUMNS = [
    "order_id",
    "line_no",
    "order_ts",
    "recorded_order_ts",
    "order_ts_source",
    "customer_id",
    "source_customer_id",
    "product_id",
    "category",
    "quantity",
    "unit_price_ghs",
    "discount_ghs",
    "exported_discount_ghs",
    "promo_code",
    "channel",
    "city",
    "status",
    "exported_at",
    "export_date",
    "source_file",
    "correction_reason",
]
# Copies of a line must agree on everything except their status and export.
COMPARED_COLUMNS = [
    "order_id",
    "line_no",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price_ghs",
    "exported_discount_ghs",
    "promo_code",
    "recorded_order_ts",
    "channel",
    "city",
]
RAW_COLUMNS = [
    "order_id",
    "line_no",
    "source_customer_id",
    "product_id",
    "quantity",
    "unit_price_ghs",
    "exported_discount_ghs",
    "promo_code",
    "recorded_order_ts",
    "channel",
    "city",
    "status",
    "exported_at",
    "export_date",
]


@dataclass(frozen=True)
class OrderLinesResult:
    curated: DataFrame  # one row per (order_id, line_no); discount_ghs not yet corrected
    quarantine: DataFrame  # lake_tables quarantine columns, without run_id
    read: DataFrame  # every line read in scope: order_ts_source, gap_hours, channel


def _exported_lines(spark: SparkSession, dataset: str) -> DataFrame:
    v1 = raw_sources.orders_v1(spark, dataset).select(
        *EXPORTED_COLUMNS,
        F.col("customer_id").cast("string").alias("source_customer_id"),
        F.lit("number").alias("customer_id_form"),
    )
    v2 = raw_sources.orders_v2(spark, dataset).select(
        *EXPORTED_COLUMNS,
        F.col("customer_id").alias("source_customer_id"),
        F.lit("text").alias("customer_id_form"),
    )
    return (
        v1.unionByName(v2)
        .withColumnRenamed("discount_ghs", "exported_discount_ghs")
        .withColumn("recorded_order_ts", F.col("order_ts").cast("timestamp"))  # read as UTC
        .withColumn("exported_at", F.col("exported_at").cast("timestamp"))
        .drop("order_ts")
    )


def _customer_id() -> Column:
    source = F.col("source_customer_id")
    is_text = F.col("customer_id_form") == "text"
    bad_form = source.isNotNull() & (
        (is_text & ~source.rlike(TEXT_CUSTOMER_ID)) | (~is_text & (source.cast("bigint") < 0))
    )
    parsed = F.when(is_text, F.regexp_extract(source, TEXT_CUSTOMER_ID, 1).cast("bigint")).otherwise(
        source.cast("bigint")
    )
    return stop_if(bad_form, F.concat(F.lit("customer_id in an unexpected form (F-07): "), source), parsed)


def purchase_times(spark: SparkSession, events_table: str, month: str | None) -> DataFrame:
    """Each order's earliest purchase event in the curated events table (F-05).

    For one month, purchases from a day before the month are read too, so a
    line recorded early in the month whose purchase fell in the previous month
    is placed there, not here.
    """
    purchases = spark.table(events_table).filter(
        (F.col("event_type") == "purchase") & F.col("order_id").isNotNull()
    )
    if month is not None:
        start, end = month_bounds(month)
        purchases = purchases.filter(
            (F.col("event_ts") >= F.lit(start - timedelta(days=1))) & (F.col("event_ts") < F.lit(end))
        )
    return purchases.groupBy("order_id").agg(F.min("event_ts").alias("purchase_ts"))


def _gap_seconds() -> Column:
    return (F.unix_micros("recorded_order_ts") - F.unix_micros("purchase_ts")) / 1_000_000


def _gap_is_expected() -> Column:
    gap = _gap_seconds()
    normal = (gap >= NORMAL_GAP_SECONDS[0]) & (gap < NORMAL_GAP_SECONDS[1])
    shifted = (
        (F.col("channel") == SHIFTED_CHANNEL)
        & (gap >= SHIFTED_GAP_SECONDS[0])
        & (gap < SHIFTED_GAP_SECONDS[1])
    )
    return F.col("purchase_ts").isNull() | F.col("recorded_order_ts").isNull() | normal | shifted


def _rejection_reason() -> Column:
    """Why a line cannot be curated, or null. The first failed rule wins."""
    line_amount = F.col("quantity") * F.col("unit_price_ghs")
    missing = [
        F.when(F.col(column).isNull(), f"missing {column}")
        for column in (
            "order_id",
            "line_no",
            "source_customer_id",
            "product_id",
            "quantity",
            "unit_price_ghs",
            "exported_discount_ghs",
            "recorded_order_ts",
            "channel",
            "status",
            "exported_at",
        )
    ]
    rules = [
        F.when(F.col("quantity") <= 0, "quantity not positive"),
        F.when(F.col("unit_price_ghs") < 0, "negative price"),
        F.when(F.col("exported_discount_ghs") < 0, "negative discount"),
        F.when(F.col("exported_discount_ghs") > line_amount, "discount larger than the line amount"),
        F.when(F.col("category").isNull(), "product not in the catalogue"),
    ]
    return F.coalesce(*missing, *rules)


def _quarantine_rows(rows: DataFrame, reason: Column) -> DataFrame:
    return rows.select(
        F.lit("order_lines").alias("source"),
        "row_month",
        reason.alias("reason"),
        F.concat_ws("#", "order_id", F.col("line_no").cast("string")).alias("row_key"),
        "source_file",
        F.to_json(F.struct(*RAW_COLUMNS)).alias("raw_row"),
    )


def _recorded_near_month(lines: DataFrame, month: str) -> DataFrame:
    """Lines whose purchase is in the month are recorded in it or up to about an
    hour after it; rows without a recorded time stay in, so the row checks can
    quarantine them."""
    start, end = month_bounds(month)
    return lines.filter(
        F.col("recorded_order_ts").isNull()
        | (
            (F.col("recorded_order_ts") >= F.lit(start))
            & (F.col("recorded_order_ts") < F.lit(end + timedelta(days=1)))
        )
    )


def _stop_if_unknown(column: str, known: list[str], label: str) -> Column:
    return stop_if(
        F.col(column).isNotNull() & ~F.col(column).isin(known),
        F.concat(F.lit(f"unknown order {label}: "), F.col(column)),
        F.col(column),
    )


def _with_order_time(
    spark: SparkSession, lines: DataFrame, events_table: str, products: DataFrame, month: str | None
) -> DataFrame:
    """Checked status and channel, customer id, category, and the order's time and month (F-05)."""
    return (
        lines.withColumn("status", _stop_if_unknown("status", STATUSES, "status"))
        .withColumn("channel", _stop_if_unknown("channel", CHANNELS, "channel"))
        .withColumn("customer_id", _customer_id())
        .join(F.broadcast(products.select("product_id", "category")), "product_id", "left")
        .join(purchase_times(spark, events_table, month), "order_id", "left")
        .withColumn(
            "purchase_ts",
            stop_if(
                ~_gap_is_expected(),
                F.concat(
                    F.lit(
                        "order time neither seconds nor, for an app order, an hour "
                        "after its purchase (F-05): "
                    ),
                    F.col("order_id"),
                    F.lit(" gap "),
                    _gap_seconds().cast("string"),
                    F.lit(" s"),
                ),
                F.col("purchase_ts"),
            ),
        )
        .withColumn("order_ts", F.coalesce("purchase_ts", "recorded_order_ts"))
        .withColumn(
            "order_ts_source",
            F.when(F.col("purchase_ts").isNotNull(), "purchase event").otherwise("recorded"),
        )
        .withColumn("row_month", F.coalesce(F.trunc("order_ts", "month"), F.trunc("export_date", "month")))
    )


def _ranked_copies(valid: DataFrame) -> DataFrame:
    """Each line's copies ranked latest export first (ADR-002); the run stops if
    copies differ beyond a pending status completing."""
    latest_first = Window.partitionBy(*LINE_KEY).orderBy(
        F.col("export_date").desc(), F.col("source_file").desc()
    )
    per_line = Window.partitionBy(*LINE_KEY)
    ranked = (
        valid.withColumn("copy_rank", F.row_number().over(latest_first))
        .withColumn("latest_status", F.first("status").over(latest_first))
        .withColumn("versions", F.size(F.collect_set(F.xxhash64(*COMPARED_COLUMNS)).over(per_line)))
    )
    unexpected_copy = (F.col("versions") > 1) | (
        (F.col("status") != F.col("latest_status")) & (F.col("status") != "pending")
    )
    return ranked.withColumn(
        "order_id",
        stop_if(
            unexpected_copy,
            F.concat(
                F.lit("copies of a line differ beyond a pending status completing (ADR-002): "),
                F.col("order_id"),
                F.lit(" line "),
                F.col("line_no").cast("string"),
            ),
            F.col("order_id"),
        ),
    )


def build_order_lines(
    spark: SparkSession, dataset: str, events_table: str, products: DataFrame, month: str | None = None
) -> OrderLinesResult:
    """Curated order lines and quarantined rows, for the whole history or one month.

    Reads the curated events table for purchase times, so events must be built first.
    """
    lines = _exported_lines(spark, dataset)
    if month is not None:
        lines = _recorded_near_month(lines, month)
    lines = _with_order_time(spark, lines, events_table, products, month)
    if month is not None:
        lines = lines.filter(F.col("row_month") == F.lit(month_bounds(month)[0].date()))

    checked = lines.withColumn("reject_reason", _rejection_reason())
    rejected = checked.filter(F.col("reject_reason").isNotNull())
    ranked = _ranked_copies(checked.filter(F.col("reject_reason").isNull()))

    curated = (
        ranked.filter("copy_rank = 1")
        .withColumn("discount_ghs", F.col("exported_discount_ghs"))
        .withColumn("correction_reason", F.lit(None).cast("string"))  # set by the MERGE
        .select(*CURATED_COLUMNS)
    )
    quarantine = _quarantine_rows(rejected, F.col("reject_reason")).unionByName(
        _quarantine_rows(ranked.filter("copy_rank > 1"), F.lit("copy in an earlier export"))
    )
    read = lines.select(
        "order_ts_source", "channel", (_gap_seconds() >= SHIFTED_GAP_SECONDS[0]).alias("shifted_an_hour")
    )
    return OrderLinesResult(curated=curated, quarantine=quarantine, read=read)
