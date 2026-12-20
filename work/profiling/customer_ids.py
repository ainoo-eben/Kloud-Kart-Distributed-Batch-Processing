"""Detection queries for how customers are identified.

The old platform leaves customer_id empty for some events; the new platform
never does. Orders store customer_id as a number up to the 2025-07-02 export
and as text such as "C0000123" from 2025-08-02. This checks:

  1. events: customer_id empty, 0, positive or negative, by platform and type;
  2. sessions: anonymous only, one customer, anonymous then one customer, or
     two or more customers;
  3. orders: the form of customer_id in each export variant;
  4. each purchase event's customer against its order's customer, with the
     order's id reduced to its number;
  5. customers found in both order variants.

Order lines are counted after removing duplicate copies (F-02); events after
removing duplicate copies (F-03).

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/profiling/customer_ids.py <dataset>
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import cleaning  # noqa: E402
import raw_sources  # noqa: E402

V2_PATTERN = r"^C(\d{7})$"


def id_state(column: str):
    customer_id = F.col(column)
    return (
        F.when(customer_id.isNull(), "empty")
        .when(customer_id == 0, "zero")
        .when(customer_id > 0, "positive")
        .otherwise("negative")
    )


def events_with_id_state(spark: SparkSession, dataset: str) -> DataFrame:
    columns = ["event_id", "session_id", "customer_id", "event_type", "order_id"]
    events = (
        raw_sources.clickstream_legacy(spark, dataset)
        .select(*columns)
        .withColumn("platform", F.lit("old"))
        .unionByName(
            raw_sources.clickstream_platform(spark, dataset)
            .select(*columns)
            .withColumn("platform", F.lit("new"))
        )
        .dropDuplicates(["event_id"])
        .withColumn("id_state", id_state("customer_id"))
        .cache()
    )
    return events


def print_event_ids(events: DataFrame) -> None:
    print("\n=== 1. events: customer_id by platform and event type")
    (
        events.groupBy("platform", "event_type")
        .pivot("id_state", ["empty", "zero", "positive", "negative"])
        .count()
        .na.fill(0)
        .orderBy("platform", "event_type")
        .show(truncate=False)
    )


def print_session_classes(events: DataFrame) -> None:
    print("=== 2. sessions by the customers they carry")
    anonymous = F.col("id_state").isin("empty", "zero")
    sessions = events.groupBy("platform", "session_id").agg(
        F.max(anonymous.cast("int")).alias("has_anonymous"),
        F.countDistinct(F.when(~anonymous, F.col("customer_id"))).alias("customers"),
    )
    (
        sessions.withColumn(
            "session_class",
            F.when(F.col("customers") == 0, "1 anonymous only")
            .when((F.col("customers") == 1) & (F.col("has_anonymous") == 0), "2 one customer")
            .when(F.col("customers") == 1, "3 anonymous and one customer")
            .otherwise("4 two or more customers"),
        )
        .groupBy("platform", "session_class")
        .count()
        .orderBy("platform", "session_class")
        .show(truncate=False)
    )


def order_lines_by_variant(spark: SparkSession, dataset: str) -> DataFrame:
    """Order lines of both export variants, with the customer_id as written and as a number."""
    v1 = cleaning.latest_order_lines(raw_sources.orders_v1(spark, dataset)).select(
        "order_id",
        "line_no",
        "export_date",
        F.col("customer_id").cast("string").alias("raw_id"),
        F.col("customer_id").alias("customer_number"),
        F.lit("v1").alias("variant"),
    )
    v2 = (
        cleaning.latest_order_lines(raw_sources.orders_v2(spark, dataset))
        .select(
            "order_id",
            "line_no",
            "export_date",
            F.col("customer_id").alias("raw_id"),
            F.regexp_extract("customer_id", V2_PATTERN, 1).alias("digits"),
            F.lit("v2").alias("variant"),
        )
        .withColumn("customer_number", F.when(F.col("digits") != "", F.col("digits").cast("long")))
        .drop("digits")
    )
    orders = v1.unionByName(v2).cache()
    return orders


def print_order_id_forms(spark: SparkSession, dataset: str) -> DataFrame:
    """Prints section 3 and returns the order lines it built."""
    print("=== 3. orders: form of customer_id per export variant (one row per order line)")
    orders = order_lines_by_variant(spark, dataset)
    form = (
        F.when(F.col("raw_id").isNull(), "empty")
        .when((F.col("variant") == "v2") & F.col("customer_number").isNull(), "text not C + 7 digits")
        .when(F.col("customer_number") == 0, "zero")
        .when(F.col("customer_number") > 0, "positive number")
        .otherwise("negative number")
    )
    (
        orders.groupBy("variant", form.alias("form"))
        .agg(
            F.count(F.lit(1)).alias("lines"),
            F.countDistinct("order_id").alias("orders"),
            F.min("customer_number").alias("min_number"),
            F.max("customer_number").alias("max_number"),
            F.min("raw_id").alias("example_min_raw"),
        )
        .orderBy("variant", "form")
        .show(truncate=False)
    )
    ids_per_order = orders.groupBy("order_id").agg(F.countDistinct("customer_number").alias("customer_ids"))
    print(
        "orders with more than one customer_id across their lines: "
        f"{ids_per_order.filter('customer_ids > 1').count()}"
    )
    return orders


def print_purchase_matches(events: DataFrame, orders: DataFrame) -> None:
    print("\n=== 4. purchase events against their order's customer")
    order_customer = orders.groupBy("order_id", "variant").agg(
        F.first("customer_number").alias("order_customer")
    )
    (
        events.filter("event_type = 'purchase'")
        .join(order_customer, "order_id", "left")
        .withColumn(
            "match",
            F.when(F.col("variant").isNull(), "no order")
            .when(F.col("id_state").isin("empty", "zero"), "event anonymous")
            .when(F.col("customer_id") == F.col("order_customer"), "same customer number")
            .otherwise("different customer number"),
        )
        .groupBy("platform", "variant", "match")
        .count()
        .orderBy("platform", "variant", "match")
        .show(truncate=False)
    )


def print_customers_in_both_variants(orders: DataFrame) -> None:
    print("=== 5. customers in both order variants")
    per_customer = (
        orders.filter("customer_number IS NOT NULL")
        .groupBy("customer_number")
        .agg(
            F.max((F.col("variant") == "v1").cast("int")).alias("in_v1"),
            F.max((F.col("variant") == "v2").cast("int")).alias("in_v2"),
        )
    )
    (per_customer.groupBy("in_v1", "in_v2").count().orderBy("in_v1", "in_v2").show(truncate=False))


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    spark = (
        SparkSession.builder.appName("profile_customer_ids")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    events = events_with_id_state(spark, dataset)
    print_event_ids(events)
    print_session_classes(events)
    orders = print_order_id_forms(spark, dataset)
    print_purchase_matches(events, orders)
    print_customers_in_both_variants(orders)
    spark.stop()


if __name__ == "__main__":
    main()
