"""Curate shopper events: both clickstream platforms in one shape, checked and deduplicated.

Rules and where they come from (data_findings.md, ADR-001, ADR-002):
  - F-01: the new platform renamed two event types; both vocabularies map to the
    new names, and any name outside a platform's known list stops the run.
  - Price units check: old-platform prices are cedis, new-platform prices are
    pesewas; both become decimal cedis.
  - F-07: an anonymous shopper is empty on the old platform and 0 on the new;
    both become empty. A negative id stops the run.
  - Time zones check: every time is UTC. The old platform's wall-clock times
    become instants under a UTC session, which build_events checks.
  - F-03: copies of one event_id keep the first delivery; the others go to
    quarantine. Copies that differ in anything but their arrival stop the run.

Every row read comes out either curated or quarantined with a reason, so raw
rows always equal curated rows plus quarantined rows.

The stop rules are written into the rows (pipeline_run.stop_if).
"""

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

import raw_sources
import schemas
from pipeline_run import StopRun, month_start, next_month, stop_if


# F-01: each platform's own names, mapped to the curated (new-platform) names.
EVENT_TYPES = {
    "old": {
        "page_view": "view",
        "cart_add": "add_to_cart",
        "search": "search",
        "wishlist": "wishlist",
        "purchase": "purchase",
    },
    "new": {
        "view": "view",
        "add_to_cart": "add_to_cart",
        "search": "search",
        "wishlist": "wishlist",
        "purchase": "purchase",
    },
}

# ADR-001: a month's events can arrive in the next month's old-platform folder,
# or up to this many days into the next month on the new platform (measured
# maximum lag 4 days, plus a 3-day margin).
NEW_PLATFORM_LOOKAHEAD_DAYS = 7

CURATED_COLUMNS = [
    "event_id",
    "event_ts",
    "event_type",
    "source_event_type",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "price_ghs",
    "device",
    "city",
    "referrer",
    "order_id",
    "app_version",
    "platform",
    "arrival_month",
    "arrival_day",
    "source_file",
]
# Copies of an event must agree on every column except where and when they arrived.
ARRIVAL_COLUMNS = {"arrival_month", "arrival_day", "source_file"}
COMPARED_COLUMNS = [column for column in CURATED_COLUMNS if column not in ARRIVAL_COLUMNS]

# What a quarantined row keeps: the values as exported, not the cleaned ones.
RAW_COLUMNS = [
    "platform",
    "event_id",
    "session_id",
    "source_customer_id",
    "product_id",
    "source_event_type",
    "event_ts",
    "source_price",
    "device",
    "city",
    "referrer",
    "order_id",
    "app_version",
    "arrival_month",
    "arrival_day",
]


@dataclass(frozen=True)
class EventsResult:
    curated: DataFrame  # one row per event_id, CURATED_COLUMNS
    quarantine: DataFrame  # source, row_month, reason, row_key, source_file, raw_row
    read: DataFrame  # every raw row read: row_month, platform and arrival


def _folder_filters(month: str | None):
    """Which arrival folders can hold a month's events (ADR-001); None reads all."""
    if month is None:
        return None, None
    start = month_start(month)
    following = next_month(start)
    old_folders = {
        f"year={first_of_month.year}/month={first_of_month.month:02d}"
        for first_of_month in (start, following)
    }
    last_day = following.replace(day=NEW_PLATFORM_LOOKAHEAD_DAYS).isoformat()
    first_day = start.isoformat()
    return (
        lambda folder: folder in old_folders,
        lambda folder: first_day <= folder.removeprefix("ingest_date=") <= last_day,
    )


def _old_platform(spark: SparkSession, dataset: str, keep) -> DataFrame:
    return raw_sources.clickstream_legacy(spark, dataset, keep).select(
        F.lit("old").alias("platform"),
        "event_id",
        "session_id",
        "product_id",
        "device",
        "city",
        "referrer",
        "order_id",
        F.col("event_type").alias("source_event_type"),
        F.col("event_ts").cast("timestamp").alias("event_ts"),  # wall clock, read as UTC
        F.col("customer_id").alias("source_customer_id"),
        F.col("price_ghs").alias("source_price"),
        F.round("price_ghs", 2).cast(schemas.MONEY).alias("price_ghs"),
        F.lit(None).cast("string").alias("app_version"),
        F.make_date("year", "month", F.lit(1)).alias("arrival_month"),
        F.lit(None).cast("date").alias("arrival_day"),
        "source_file",
    )


def _new_platform(spark: SparkSession, dataset: str, keep) -> DataFrame:
    return raw_sources.clickstream_platform(spark, dataset, keep).select(
        F.lit("new").alias("platform"),
        "event_id",
        "session_id",
        "product_id",
        "device",
        "city",
        "referrer",
        "order_id",
        F.col("event_type").alias("source_event_type"),
        "event_ts",
        F.col("customer_id").alias("source_customer_id"),
        F.col("price_pesewas").cast("double").alias("source_price"),
        (F.col("price_pesewas").cast("decimal(14,0)") / 100).cast(schemas.MONEY).alias("price_ghs"),
        "app_version",
        F.trunc("ingest_date", "month").alias("arrival_month"),
        F.col("ingest_date").alias("arrival_day"),
        "source_file",
    )


def _mapped_event_type() -> Column:
    mapping = F.create_map(
        *[
            F.lit(value)
            for platform, names in EVENT_TYPES.items()
            for name, curated in names.items()
            for value in (f"{platform}:{name}", curated)
        ]
    )
    return mapping[F.concat_ws(":", "platform", "source_event_type")]


def _rejection_reason() -> Column:
    """Why a row cannot be curated, or null. The first failed rule wins."""
    is_search = F.col("event_type") == "search"
    return (
        F.when(F.col("event_id").isNull(), "missing event_id")
        .when(F.col("event_ts").isNull(), "missing event time")
        .when(F.col("session_id").isNull(), "missing session_id")
        .when(F.col("source_event_type").isNull(), "missing event type")
        .when(
            is_search & (F.col("product_id").isNotNull() | F.col("price_ghs").isNotNull()),
            "search with a product or price",
        )
        .when(
            ~is_search & (F.col("product_id").isNull() | F.col("price_ghs").isNull()),
            "product event without a product or price",
        )
        .when(F.col("price_ghs") < 0, "negative price")
        .when(F.col("product_id").isNotNull() & F.col("category").isNull(), "product not in the catalogue")
    )


def _row_month() -> Column:
    """The month a row belongs to: its event's month, or its arrival month if it has no time."""
    return F.coalesce(F.trunc("event_ts", "month"), F.col("arrival_month"))


def _quarantine_rows(rows: DataFrame, reason: Column) -> DataFrame:
    return rows.select(
        F.lit("events").alias("source"),
        "row_month",
        reason.alias("reason"),
        F.col("event_id").alias("row_key"),
        "source_file",
        F.to_json(F.struct(*RAW_COLUMNS)).alias("raw_row"),
    )


def outside_reprocess_window() -> Column:
    """True for a row that a one-month reprocess of its own month would not read (ADR-001)."""
    month = _row_month()
    old_late = (F.col("platform") == "old") & (F.col("arrival_month") > F.add_months(month, 1))
    new_late = (F.col("platform") == "new") & (
        F.col("arrival_day") > F.date_add(F.add_months(month, 1), NEW_PLATFORM_LOOKAHEAD_DAYS - 1)
    )
    return old_late | new_late


def _both_platforms(spark: SparkSession, dataset: str, products: DataFrame, month: str | None) -> DataFrame:
    """Both platforms' events in one shape: mapped event type, customer id,
    category and row month. A month keeps only its own rows."""
    old_keep, new_keep = _folder_filters(month)
    events = (
        _old_platform(spark, dataset, old_keep)
        .unionByName(_new_platform(spark, dataset, new_keep))
        .withColumn(
            "event_type",
            stop_if(
                F.col("source_event_type").isNotNull() & _mapped_event_type().isNull(),
                F.concat(
                    F.lit("event type outside the known list (F-01): "),
                    F.col("platform"),
                    F.lit(" "),
                    F.col("source_event_type"),
                ),
                _mapped_event_type(),
            ),
        )
        .withColumn(
            "customer_id",
            stop_if(
                F.col("source_customer_id") < 0,
                F.concat(F.lit("negative customer_id (F-07) on event "), F.col("event_id")),
                F.when(F.col("source_customer_id") != 0, F.col("source_customer_id")),
            ),
        )
        .join(F.broadcast(products.select("product_id", "category")), "product_id", "left")
        .withColumn("row_month", _row_month())
    )
    if month is not None:
        events = events.filter(F.col("row_month") == F.lit(month_start(month)))
    return events


def _ranked_repeats(valid: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Valid events flagged when their id arrived more than once, and only those
    ids' copies ranked by arrival (ADR-002); the run stops if copies differ.

    Only ids delivered more than once need ranking, so the full rows are never
    shuffled: a count by id finds those ids, and only their rows are ranked.
    Both results are kept for the run (local checkpoints, computed here), so the
    curated and quarantine writes reuse them instead of ranking 108M rows each.
    """
    repeated_ids = (
        valid.groupBy("event_id")
        .count()
        .filter("count > 1")
        .select("event_id", F.lit(True).alias("repeated"))
        .localCheckpoint()
    )
    flagged = valid.join(F.broadcast(repeated_ids), "event_id", "left")

    first_delivery = Window.partitionBy("event_id").orderBy(
        "arrival_month", F.col("arrival_day").asc_nulls_first(), "source_file"
    )
    per_event = Window.partitionBy("event_id")
    content = F.xxhash64(*COMPARED_COLUMNS)
    ranked = (
        flagged.filter(F.col("repeated"))
        .withColumn("copy_rank", F.row_number().over(first_delivery))
        .withColumn("versions", F.size(F.collect_set(content).over(per_event)))
        .withColumn(
            "event_id",
            stop_if(
                F.col("versions") > 1,
                F.concat(F.lit("copies differ beyond their arrival (ADR-002): event "), F.col("event_id")),
                F.col("event_id"),
            ),
        )
        .localCheckpoint()
    )
    return flagged, ranked


def build_events(
    spark: SparkSession, dataset: str, products: DataFrame, month: str | None = None
) -> EventsResult:
    """Curated events and quarantined rows for the whole history, or for one month ("YYYY-MM").

    products is the curated product table (product_id, category).
    """
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise StopRun("the session time zone must be UTC to read old-platform times (ADR-001)")

    events = _both_platforms(spark, dataset, products, month)
    checked = events.withColumn("reject_reason", _rejection_reason())
    rejected = checked.filter(F.col("reject_reason").isNotNull())
    flagged, ranked = _ranked_repeats(checked.filter(F.col("reject_reason").isNull()))

    curated = (
        flagged.filter(F.col("repeated").isNull())
        .select(*CURATED_COLUMNS)
        .unionByName(ranked.filter("copy_rank = 1").select(*CURATED_COLUMNS))
    )
    quarantine = _quarantine_rows(rejected, F.col("reject_reason")).unionByName(
        _quarantine_rows(ranked.filter("copy_rank > 1"), F.lit("repeated delivery"))
    )
    return EventsResult(
        curated=curated,
        quarantine=quarantine,
        read=events.select("row_month", "platform", "arrival_month", "arrival_day"),
    )


# The shopper measures the promotion table counts (ADR-003): column -> curated event type.
SHOPPER_MEASURES = {"views": "view", "cart_adds": "add_to_cart", "purchases": "purchase"}


def with_scopes(frame: DataFrame) -> DataFrame:
    """One row per scope a row counts in: its own category, and ALL (site-wide promotions)."""
    return frame.withColumn("scope", F.explode(F.array("category", F.lit("ALL")))).filter(
        F.col("scope").isNotNull()
    )


def hourly_shopper_counts(curated: DataFrame) -> DataFrame:
    """Views, cart adds and purchases per scope and clock hour, from curated events.

    Kept as its own table, month by month with the events (build_events.py), so
    the promotion table reads about 200K hourly rows instead of every event."""
    return (
        with_scopes(curated.filter(F.col("event_type").isin(*SHOPPER_MEASURES.values())))
        .groupBy("scope", F.date_trunc("hour", "event_ts").alias("hour"))
        .agg(
            *[
                F.sum((F.col("event_type") == kind).cast("long")).alias(name)
                for name, kind in SHOPPER_MEASURES.items()
            ]
        )
    )
