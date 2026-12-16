"""Build the fixtures for stop_rule_check.py: small datasets, each with one deliberate fault.

Copies June and July 2025 of the `dev` dataset (both storefront platforms and
both order-export formats) into the container's own /tmp, never into the raw
exports, in the same folder layout. Each scenario gets its own copy, with one
fault injected; "clean" has none. The drill 2 scenarios add a new export folder
whose columns differ from the contract (a renamed column, a changed type, a
renamed CSV header, an added column).

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/checks/stop_rule_fixtures.py <fixture root>
"""

import shutil
import sys
from collections.abc import Callable
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import raw_sources  # noqa: E402  (jobs/ is not a package; added to the path above)

SOURCE_DATASET = "dev"
FIXTURE_DATASET = "stop_test"
START, END = "2025-06-01", "2025-08-01"  # the two months copied
V1_EXPORT, V2_EXPORT = "2025-07-02", "2025-08-02"

Frames = dict[str, DataFrame]


def base_frames(spark: SparkSession) -> Frames:
    in_window = (F.col("event_ts") >= F.lit(START)) & (F.col("event_ts") < F.lit(END))
    old = (
        raw_sources.clickstream_legacy(
            spark, SOURCE_DATASET, lambda folder: folder in ("year=2025/month=06", "year=2025/month=07")
        )
        .filter(in_window)
        .drop("source_file")
    )
    new = (
        raw_sources.clickstream_platform(
            spark,
            SOURCE_DATASET,
            lambda folder: "ingest_date=2025-07-01" <= folder <= "ingest_date=2025-08-07",
        )
        .filter(in_window)
        .drop("source_file")
    )
    v1 = (
        raw_sources.orders_v1(spark, SOURCE_DATASET)
        .filter(F.col("export_date") == F.lit(V1_EXPORT))
        .drop("source_file")
    )
    v2 = (
        raw_sources.orders_v2(spark, SOURCE_DATASET)
        .filter(F.col("export_date") == F.lit(V2_EXPORT))
        .drop("source_file")
    )
    return {
        "old": old.cache(),
        "new": new.cache(),
        "v1": v1.cache(),
        "v2": v2.cache(),
        "products": raw_sources.products(spark, SOURCE_DATASET).cache(),
        "promotions": raw_sources.promotions(spark, SOURCE_DATASET).cache(),
        "corrections": raw_sources.corrections(spark, SOURCE_DATASET).cache(),
    }


def one(frame: DataFrame, condition: str, column: str) -> object:
    """A deterministic victim: the smallest value of column among rows matching condition."""
    return frame.filter(condition).agg(F.min(column)).first()[0]


def change(frame: DataFrame, key: str, value: object, column: str, new_value) -> DataFrame:
    return frame.withColumn(column, F.when(F.col(key) == F.lit(value), new_value).otherwise(F.col(column)))


def line_change(frame: DataFrame, condition: str, column: str, new_value) -> DataFrame:
    order_id = one(frame, condition, "order_id")
    hit = (F.col("order_id") == order_id) & (F.col("line_no") == 1)
    return frame.withColumn(column, F.when(hit, new_value).otherwise(F.col(column)))


def unknown_event_type(frames: Frames) -> Frames:
    victim = one(frames["new"], "event_type = 'view'", "event_id")
    return {**frames, "new": change(frames["new"], "event_id", victim, "event_type", F.lit("click"))}


def negative_customer(frames: Frames) -> Frames:
    victim = one(frames["old"], "customer_id IS NOT NULL", "event_id")
    return {**frames, "old": change(frames["old"], "event_id", victim, "customer_id", F.lit(-5).cast("long"))}


def differing_event_copies(frames: Frames) -> Frames:
    victim = one(frames["new"], "event_type = 'view'", "event_id")
    copy = (
        frames["new"]
        .filter(F.col("event_id") == victim)
        .withColumn("city", F.lit("Somewhere else"))
        .withColumn("ingest_date", F.date_add("ingest_date", 1))
    )
    return {**frames, "new": frames["new"].unionByName(copy)}


def unknown_status(frames: Frames) -> Frames:
    return {**frames, "v2": line_change(frames["v2"], "line_no = 1", "status", F.lit("lost"))}


def unknown_channel(frames: Frames) -> Frames:
    return {**frames, "v2": line_change(frames["v2"], "line_no = 1", "channel", F.lit("kiosk"))}


def malformed_customer(frames: Frames) -> Frames:
    return {**frames, "v2": line_change(frames["v2"], "line_no = 1", "customer_id", F.lit("X0000001"))}


def two_hour_gap(frames: Frames) -> Frames:
    # A mid-July web order, so its purchase event is certainly in the fixture.
    return {
        **frames,
        "v2": line_change(
            frames["v2"],
            "channel = 'web' AND order_ts >= '2025-07-15'",
            "order_ts",
            F.col("order_ts") + F.expr("INTERVAL 2 HOURS"),
        ),
    }


def status_goes_back_to_pending(frames: Frames) -> Frames:
    order_id = one(frames["v2"], "status = 'delivered' AND line_no = 1", "order_id")
    copy = (
        frames["v2"]
        .filter((F.col("order_id") == order_id) & (F.col("line_no") == 1))
        .withColumn("status", F.lit("pending"))
        .withColumn("export_date", F.lit("2025-09-02").cast("date"))
    )
    return {**frames, "v2": frames["v2"].unionByName(copy)}


def export_in_no_format(frames: Frames) -> Frames:
    order_id = one(frames["v2"], "line_no = 1", "order_id")
    copy = (
        frames["v2"]
        .filter((F.col("order_id") == order_id) & (F.col("line_no") == 1))
        .withColumn("export_date", F.lit("2025-07-20").cast("date"))
    )
    return {**frames, "v2": frames["v2"].unionByName(copy)}


def conflicting_corrections(frames: Frames) -> Frames:
    first = frames["corrections"].orderBy("order_id", "line_no").limit(1)
    copy = first.withColumn("correct_discount_ghs", (F.col("correct_discount_ghs") + 1).cast("decimal(12,2)"))
    return {**frames, "corrections": frames["corrections"].unionByName(copy)}


def duplicate_product(frames: Frames) -> Frames:
    return {
        **frames,
        "products": frames["products"].unionByName(frames["products"].orderBy("product_id").limit(1)),
    }


def promotion_ends_before_start(frames: Frames) -> Frames:
    victim = one(frames["promotions"], "TRUE", "promo_code")
    return {
        **frames,
        "promotions": change(
            frames["promotions"],
            "promo_code",
            victim,
            "ends_at_local",
            F.col("starts_at_local") - F.expr("INTERVAL 1 HOUR"),
        ),
    }


def promotion_off_the_hour(frames: Frames) -> Frames:
    victim = one(frames["promotions"], "TRUE", "promo_code")
    return {
        **frames,
        "promotions": change(
            frames["promotions"],
            "promo_code",
            victim,
            "starts_at_local",
            F.col("starts_at_local") + F.expr("INTERVAL 30 MINUTES"),
        ),
    }


# Drill 2: a new export, dropped beside the others, with a changed column.
NEW_ORDER_EXPORT, NEW_EVENT_ARRIVAL = "2025-09-02", "2025-08-08"


def new_order_export(frames: Frames) -> DataFrame:
    """Twenty lines exported again later, in a new export folder of their own."""
    return (
        frames["v2"]
        .orderBy("order_id", "line_no")
        .limit(20)
        .withColumn("export_date", F.lit(NEW_ORDER_EXPORT).cast("date"))
    )


def renamed_order_column(frames: Frames) -> Frames:
    return {
        **frames,
        "new_orders": new_order_export(frames).withColumnRenamed("promo_code", "promotion_code"),
    }


def added_order_column(frames: Frames) -> Frames:
    return {**frames, "new_orders": new_order_export(frames).withColumn("loyalty_points", F.lit(0))}


def changed_event_column_type(frames: Frames) -> Frames:
    events = (
        frames["new"]
        .orderBy("event_id")
        .limit(20)
        .withColumn("ingest_date", F.lit(NEW_EVENT_ARRIVAL).cast("date"))
        .withColumn("price_pesewas", F.col("price_pesewas").cast("double"))
    )
    return {**frames, "new_events": events}


def renamed_csv_column(frames: Frames) -> Frames:
    return {**frames, "corrections": frames["corrections"].withColumnRenamed("reason", "correction_reason")}


SCENARIOS: dict[str, Callable[[Frames], Frames]] = {
    "clean": lambda frames: frames,
    "duplicate_product": duplicate_product,
    "promotion_ends_before_start": promotion_ends_before_start,
    "promotion_off_the_hour": promotion_off_the_hour,
    "unknown_event_type": unknown_event_type,
    "negative_customer": negative_customer,
    "differing_event_copies": differing_event_copies,
    "unknown_status": unknown_status,
    "unknown_channel": unknown_channel,
    "malformed_customer": malformed_customer,
    "two_hour_gap": two_hour_gap,
    "status_goes_back_to_pending": status_goes_back_to_pending,
    "export_in_no_format": export_in_no_format,
    "conflicting_corrections": conflicting_corrections,
    "renamed_order_column": renamed_order_column,
    "changed_event_column_type": changed_event_column_type,
    "renamed_csv_column": renamed_csv_column,
    "added_order_column": added_order_column,
}


def write(frames: Frames, root: Path) -> None:
    """Write frames in the raw exports' layout under root/stop_test."""
    base = root / FIXTURE_DATASET
    (
        frames["old"]
        .withColumn("month", F.lpad(F.col("month").cast("string"), 2, "0"))
        .write.partitionBy("year", "month")
        .parquet(str(base / "clickstream"), mode="append")
    )
    frames["new"].write.partitionBy("ingest_date").parquet(str(base / "clickstream"), mode="append")
    for variant in ("v1", "v2"):
        frames[variant].write.partitionBy("export_date").parquet(str(base / "orders"), mode="append")
    if "new_orders" in frames:
        frames["new_orders"].write.partitionBy("export_date").parquet(str(base / "orders"), mode="append")
    if "new_events" in frames:
        frames["new_events"].write.partitionBy("ingest_date").parquet(
            str(base / "clickstream"), mode="append"
        )
    frames["products"].coalesce(1).write.parquet(str(base / "reference" / "products.parquet"))
    (
        frames["promotions"]
        .withColumn("starts_at_local", F.date_format("starts_at_local", "yyyy-MM-dd HH:mm"))
        .withColumn("ends_at_local", F.date_format("ends_at_local", "yyyy-MM-dd HH:mm"))
        .coalesce(1)
        .write.option("header", True)
        .csv(str(base / "reference" / "promotions.csv"))
    )
    (
        frames["corrections"]
        .coalesce(1)
        .write.option("header", True)
        .csv(str(base / "corrections" / "finance_corrections.csv"))
    )


def main() -> None:
    root = Path(sys.argv[1])
    if not str(root).startswith("/tmp/"):
        raise SystemExit("fixtures are written under /tmp only, never beside the raw exports")
    shutil.rmtree(root, ignore_errors=True)
    spark = (
        SparkSession.builder.appName("stop_rule_fixtures")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    base = base_frames(spark)
    for name, fault in SCENARIOS.items():
        write(fault(base), root / name)
        print(f"fixture {name} written", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
