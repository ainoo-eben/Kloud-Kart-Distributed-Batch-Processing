"""The promotion-performance table: one row per promotion, with its lift (ADR-003).

For each promotion it gives, inside its window and on its category (every
product for a site-wide promotion): views, cart adds and purchases from the
shopper events; orders and revenue from the order lines; and, for each, the
mean of the same clock hours on comparable ordinary days and the lift over it.

Comparable ordinary days (ADR-003): every day from 14 before to 14 after the
promotion, at the same clock hours and on the same category, leaving out a day
whose hours touch any promotion window, a day the shop was not trading, and a
day outside the whole days of history.

Every rule is taken from the data, so new exports and a larger history are
judged the same way:
  - a day left out: from the first to the last day with any shopper event,
    a day with fewer orders than 10% of the median day's. That is a day the
    shop was not trading (F-08: 12 July 2025 has no order, 13 July one, the
    median day about 3,800) and a partial day at either edge of the history
    (30 September 2024 holds only a few early events and no order);
  - a large buyer: a customer whose median line is more than 10 units (F-09:
    one account at 110; ordinary shoppers buy 1 to 3). Retail is everyone else.

The margin of error is measured on every run, not copied: the same lift is
computed for placebo windows, each promotion's hours and category moved 5 to
10 weeks to a time with no promotion. Nothing happened there, so 90% of their
lifts bound what an ordinary window does. A lift inside that margin is "not
distinguishable from ordinary days". With fewer than 50 placebo windows (a
history of a few months) a 90% bound would rest on a handful of windows, so the
margin is left empty and the verdict says it is not measurable.

Windows are compared hour by hour. That is exact because every promotion
starts and ends on the hour, which build_reference checks (a promotion off the
hour stops the run there).

Revenue is the analyst's line revenue (quantity x unit price - discount),
after Finance's corrections, at the true order time (F-05), every status. The
retail revenue is also split by status (F-04): delivered, returned,
cancelled, and pending, with the share of pending expected to be delivered.
"""

from dataclasses import dataclass
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from events import SHOPPER_MEASURES, with_scopes

COMPARISON_DAYS = 14  # either side of the promotion (ADR-003)
FEW_COMPARISON_DAYS = 7  # fewer is flagged (ADR-003)
# Placebo windows: a real promotion's hours moved 5 to 10 weeks either way (ADR-003).
PLACEBO_WEEKS = [week for week in range(-10, 11) if abs(week) >= 5]
PLACEBO_MIN_DAYS = 2  # as in the placebo test ADR-003 was decided on
MARGIN_QUANTILE = 0.9  # the margin covers 90% of placebo windows (ADR-003)
# A line's seen price matches the promotion price when they differ by less than
# half a pesewa: both are money to two decimals, so this absorbs rounding only.
PRICE_MATCH_TOLERANCE_GHS = 0.005
MIN_PLACEBO_WINDOWS = 50  # fewer: no margin (the history has about 800)
LARGE_BUYER_MEDIAN_UNITS = 10  # a median line above this is a bulk buyer, not a shopper (F-09, ADR-003)
LEFT_OUT_SHARE = 0.10  # of the median day's orders
ONE_LINE_SHARE = 0.10  # a promotion where one line is more of its revenue is flagged (F-09)
# Pending lines' only observed outcome: the November 2025 re-export, where 90.7% became
# delivered (data_findings.md, F-04). Only that share is estimated as delivered revenue.
PENDING_DELIVERED_SHARE = 0.907

EVENT_MEASURES = SHOPPER_MEASURES  # counted per hour by build_events.py
ORDER_MEASURES = ["retail_orders", "retail_revenue_ghs", "total_orders", "total_revenue_ghs"]
LIFT_MEASURES = [*EVENT_MEASURES, *ORDER_MEASURES]
VERDICT_MEASURES = ["retail_orders", "retail_revenue_ghs"]
STATUSES = ["delivered", "returned", "cancelled", "pending"]
LINE_KEY = ["order_id", "line_no"]
MONEY = "decimal(16, 2)"
MONEY_SUM = "decimal(26, 2)"  # what Spark makes of a sum of MONEY values
# Detail columns that are 0, not empty, for a promotion with no order line in its window.
DETAIL_COUNTS_AND_MONEY = [
    *[f"retail_{status}_revenue_ghs" for status in STATUSES],
    "large_buyer_orders",
    "large_buyer_revenue_ghs",
    "total_delivered_revenue_ghs",
    "retail_revenue_before_corrections_ghs",
    "lines_corrected_by_finance",
    "retail_unrecorded_discount_ghs",
]


@dataclass
class Inputs:
    """What every window is measured from: the rules found in the data, and hourly measures."""

    lines: DataFrame  # curated order lines with large_buyer and revenue
    hours: DataFrame  # every lift measure per scope and clock hour
    first_day: date
    last_day: date
    left_out: list[date]
    large_buyers: int


@dataclass
class Result:
    table: DataFrame  # one row per promotion, without run_id
    margins: dict[str, float | None]  # measure -> margin of error, as a fraction; None if too few windows
    placebo_windows: int
    first_and_last_day: tuple[date, date]
    days_left_out: list[date]
    large_buyers: int


def build(
    spark: SparkSession,
    products: DataFrame,
    promotions: DataFrame,
    events: DataFrame,
    shopper_counts: DataFrame,
    lines: DataFrame,
) -> Result:
    inputs = prepare(spark, events, shopper_counts, lines)
    lines = inputs.lines
    windows = promotion_windows(promotions).unionByName(placebo_windows(promotions))
    values = window_values(daily_values(windows, inputs, promotion_hours(promotions))).cache()

    placebo = values.filter(
        (F.col("kind") == "placebo")
        & ~F.col("window_blocked")
        & (F.col("comparison_days") >= PLACEBO_MIN_DAYS)
    )
    margins = margins_of_error(placebo)
    real = values.filter(F.col("kind") == "promotion").drop("kind", "window_blocked")

    table = (
        promotions.drop("run_id", "hero_product_id")
        .join(real.withColumnRenamed("window_id", "promo_code"), "promo_code")
        .join(window_detail(lines, events, promotions), "promo_code", "left")
        .fillna(0, subset=DETAIL_COUNTS_AND_MONEY)
        .join(usual_rates(lines, promotions), "category", "left")
    )
    return Result(
        table=finish(table, margins),
        margins=margins,
        placebo_windows=placebo.count(),
        first_and_last_day=(inputs.first_day, inputs.last_day),
        days_left_out=inputs.left_out,
        large_buyers=inputs.large_buyers,
    )


def prepare(spark: SparkSession, events: DataFrame, shopper_counts: DataFrame, lines: DataFrame) -> Inputs:
    # min and max of event_ts itself, so Iceberg can answer from its file statistics.
    first_day, last_day = events.agg(F.to_date(F.min("event_ts")), F.to_date(F.max("event_ts"))).first()
    left_out = days_left_out(spark, lines, first_day, last_day)
    large = large_buyers(lines).cache()
    lines = (
        lines.join(F.broadcast(large), "customer_id", "left")
        .withColumn("large_buyer", F.coalesce("large_buyer", F.lit(False)))
        .withColumn("revenue", line_revenue("discount_ghs"))
    )
    # The hourly measures feed both sides of every lift, the window's own day and
    # its comparison days; kept for the run (a local checkpoint, about 200K
    # rows) so they are built once, not once per side.
    hours = hourly_measures(lines, shopper_counts).localCheckpoint()
    return Inputs(
        lines=lines,
        hours=hours,
        first_day=first_day,
        last_day=last_day,
        left_out=left_out,
        large_buyers=large.count(),
    )


def days_left_out(spark: SparkSession, lines: DataFrame, first: date, last: date) -> list[date]:
    """Days from first to last with fewer orders than LEFT_OUT_SHARE of the median day's
    (a day with no order at all included)."""
    calendar = spark.range((last - first).days + 1).select(
        F.date_add(F.lit(first), F.col("id").cast("int")).alias("day")
    )
    per_day = (
        calendar.join(
            lines.groupBy(F.to_date("order_ts").alias("day")).agg(
                F.countDistinct("order_id").alias("orders")
            ),
            "day",
            "left",
        )
        .withColumn("orders", F.coalesce("orders", F.lit(0)))
        .cache()
    )
    median = per_day.agg(F.median("orders")).first()[0]
    return [
        row.day for row in per_day.filter(F.col("orders") < LEFT_OUT_SHARE * median).orderBy("day").collect()
    ]


def large_buyers(lines: DataFrame) -> DataFrame:
    return (
        lines.groupBy("customer_id")
        .agg(F.median("quantity").alias("median_units"))
        .filter(F.col("median_units") > LARGE_BUYER_MEDIAN_UNITS)
        .select("customer_id", F.lit(True).alias("large_buyer"))
    )


def line_revenue(discount: str) -> Column:
    return (F.col("quantity") * F.col("unit_price_ghs") - F.col(discount)).cast(MONEY)


def hourly_measures(lines: DataFrame, shopper_counts: DataFrame) -> DataFrame:
    """Every lift measure per scope and clock hour.

    The shopper measures come from the hourly counts table (built with the
    events), so the events are not read again here.

    Orders are counted per scope, so an order with lines in two categories is
    one order site-wide. They are counted in two levels, one row per order
    first, rather than with two distinct counts in one aggregation, which
    would copy every line three times. Each money total keeps the type of a
    single sum (MONEY_SUM), so the figures are exactly those of one level."""
    retail = ~F.col("large_buyer")
    per_order = (
        with_scopes(lines)
        .groupBy("scope", F.date_trunc("hour", "order_ts").alias("hour"), "order_id")
        .agg(
            F.max(retail.cast("int")).alias("retail"),
            F.sum(F.when(retail, F.col("revenue")).otherwise(0)).alias("retail_revenue_ghs"),
            F.sum("revenue").alias("total_revenue_ghs"),
        )
    )
    orders = per_order.groupBy("scope", "hour").agg(
        F.sum("retail").cast("long").alias("retail_orders"),
        F.sum("retail_revenue_ghs").cast(MONEY_SUM).alias("retail_revenue_ghs"),
        F.count(F.lit(1)).alias("total_orders"),
        F.sum("total_revenue_ghs").cast(MONEY_SUM).alias("total_revenue_ghs"),
    )
    shopper = shopper_counts.select("scope", "hour", *EVENT_MEASURES)
    return orders.join(shopper, ["scope", "hour"], "full")


def window_hours(promotions: DataFrame) -> DataFrame:
    return promotions.withColumn(
        "hours", ((F.unix_timestamp("ends_at") - F.unix_timestamp("starts_at")) / 3600).cast("int")
    )


def promotion_windows(promotions: DataFrame) -> DataFrame:
    return window_hours(promotions).select(
        F.col("promo_code").alias("window_id"),
        F.lit("promotion").alias("kind"),
        F.col("category").alias("scope"),
        "starts_at",
        "hours",
    )


def placebo_windows(promotions: DataFrame) -> DataFrame:
    """Each promotion's hours and category, moved by whole weeks."""
    weeks = F.explode(F.array(*[F.lit(week) for week in PLACEBO_WEEKS]))
    return (
        window_hours(promotions)
        .withColumn("weeks", weeks)
        .select(
            F.concat_ws("@", "promo_code", F.col("weeks").cast("string")).alias("window_id"),
            F.lit("placebo").alias("kind"),
            F.col("category").alias("scope"),
            F.expr("timestampadd(DAY, weeks * 7, starts_at)").alias("starts_at"),
            "hours",
        )
    )


def promotion_hours(promotions: DataFrame) -> DataFrame:
    """Every clock hour inside any promotion window, whatever its category."""
    return (
        window_hours(promotions)
        .select(F.explode(F.sequence(F.lit(0), F.col("hours") - 1)).alias("hour_index"), "starts_at")
        .select(F.expr("timestampadd(HOUR, hour_index, starts_at)").alias("hour"))
        .distinct()
        .withColumn("promotion_hour", F.lit(True))
    )


def daily_values(windows: DataFrame, inputs: Inputs, promo_hours: DataFrame) -> DataFrame:
    """Each window's measures on its own day (offset 0) and on each day up to 14 either side.

    blocked says whether that day's hours touch a promotion, a day left out or a
    day outside the history."""
    every_hour = (
        windows.withColumn(
            "offset_days", F.explode(F.sequence(F.lit(-COMPARISON_DAYS), F.lit(COMPARISON_DAYS)))
        )
        .withColumn("hour_index", F.explode(F.sequence(F.lit(0), F.col("hours") - 1)))
        .withColumn("hour", F.expr("timestampadd(HOUR, offset_days * 24 + hour_index, starts_at)"))
    )
    day = F.to_date("hour")
    blocked = (
        F.col("promotion_hour").isNotNull()
        | (day < F.lit(inputs.first_day))
        | (day > F.lit(inputs.last_day))
        | day.isin(*inputs.left_out)
    )
    return (
        every_hour.join(inputs.hours, ["scope", "hour"], "left")
        .join(F.broadcast(promo_hours), "hour", "left")
        .groupBy("window_id", "kind", "offset_days")
        .agg(
            F.max(blocked).alias("blocked"),
            *[F.sum(F.coalesce(measure, F.lit(0))).alias(measure) for measure in LIFT_MEASURES],
        )
    )


def window_values(per_day: DataFrame) -> DataFrame:
    """Each window's measures, its comparison days' mean and the lift over it.

    window_blocked says whether the window itself touches a promotion, a day
    left out or a day outside the history (it must not, for a placebo window)."""
    actual = per_day.filter(F.col("offset_days") == 0).select(
        "window_id", "kind", F.col("blocked").alias("window_blocked"), *LIFT_MEASURES
    )
    baseline = (
        per_day.filter((F.col("offset_days") != 0) & ~F.col("blocked"))
        .groupBy("window_id")
        .agg(
            F.count(F.lit(1)).alias("comparison_days"),
            *[F.avg(measure).cast("double").alias(f"{measure}_baseline") for measure in LIFT_MEASURES],
        )
    )
    return (
        actual.join(baseline, "window_id", "left")
        .withColumn("comparison_days", F.coalesce("comparison_days", F.lit(0)))
        .select(
            "*",
            *[
                F.when(
                    F.col(f"{measure}_baseline") > 0,
                    F.col(measure).cast("double") / F.col(f"{measure}_baseline") - 1,
                ).alias(f"{measure}_lift")
                for measure in LIFT_MEASURES
            ],
        )
    )


def margins_of_error(placebo: DataFrame) -> dict[str, float | None]:
    """Per measure, the absolute lift that 90% of placebo windows stay within."""
    rows = placebo.select(*[f"{measure}_lift" for measure in LIFT_MEASURES]).collect()
    margins = {}
    for measure in LIFT_MEASURES:
        values = sorted(abs(row[f"{measure}_lift"]) for row in rows if row[f"{measure}_lift"] is not None)
        margins[measure] = (
            values[int(MARGIN_QUANTILE * (len(values) - 1))] if len(values) >= MIN_PLACEBO_WINDOWS else None
        )
    return margins


def in_windows(frame: DataFrame, time_column: str, promotions: DataFrame) -> DataFrame:
    """Rows inside each promotion's window and category, with the promotion's code and discount."""
    hours = (
        window_hours(promotions)
        .select(
            "promo_code",
            F.col("category").alias("promo_category"),
            "discount_pct",
            F.explode(F.sequence(F.lit(0), F.col("hours") - 1)).alias("hour_index"),
            "starts_at",
        )
        .select(
            "promo_code",
            "promo_category",
            "discount_pct",
            F.expr("timestampadd(HOUR, hour_index, starts_at)").alias("hour"),
        )
    )
    # An order line's own promo_code (the code the shopper entered) is not this promotion's.
    return (
        frame.drop("promo_code")
        .withColumn("hour", F.date_trunc("hour", time_column))
        .join(F.broadcast(hours), "hour")
        .filter((F.col("promo_category") == "ALL") | (F.col("promo_category") == F.col("category")))
        .drop("hour", "promo_category")
    )


def window_detail(lines: DataFrame, events: DataFrame, promotions: DataFrame) -> DataFrame:
    """Per promotion, what the hourly measures cannot hold: status, buyers, lines, corrections."""
    in_window = in_windows(lines, "order_ts", promotions)
    retail = ~F.col("large_buyer")

    def retail_sum(value: Column, condition: Column | None = None) -> Column:
        if condition is None:
            condition = F.lit(True)
        return F.coalesce(F.sum(F.when(retail & condition, value)), F.lit(0)).cast(MONEY)

    # F-06 sensitivity: lines recorded without a discount whose purchase event showed
    # the promotion price. Not applied (what was charged is not in the data); summed apart.
    seen = (
        events.filter(F.col("event_type") == "purchase")
        .join(in_window.select("order_id").distinct(), "order_id", "left_semi")
        .groupBy("order_id", "product_id")
        .agg(F.min("price_ghs").alias("seen_price_ghs"))
    )
    single = (
        in_window.select(*LINE_KEY, "product_id")
        .distinct()
        .groupBy("order_id", "product_id")
        .agg(F.count(F.lit(1)).alias("product_lines"))
    )
    promo_price = F.col("unit_price_ghs") * (1 - F.col("discount_pct") / 100)
    unrecorded = (
        (F.col("discount_ghs") == 0)
        & (F.col("product_lines") == 1)
        & (F.abs(F.col("seen_price_ghs") - promo_price) < PRICE_MATCH_TOLERANCE_GHS)
    )
    implied = F.round(F.col("quantity") * F.col("unit_price_ghs") * F.col("discount_pct") / 100, 2)
    not_cancelled = F.col("status") != "cancelled"

    return (
        in_window.join(seen, ["order_id", "product_id"], "left")
        .join(single, ["order_id", "product_id"])
        .groupBy("promo_code")
        .agg(
            *[
                retail_sum(F.col("revenue"), F.col("status") == status).alias(f"retail_{status}_revenue_ghs")
                for status in STATUSES
            ],
            F.countDistinct(F.when(F.col("large_buyer"), F.col("order_id"))).alias("large_buyer_orders"),
            F.coalesce(F.sum(F.when(F.col("large_buyer"), F.col("revenue"))), F.lit(0))
            .cast(MONEY)
            .alias("large_buyer_revenue_ghs"),
            F.coalesce(F.sum(F.when(F.col("status") == "delivered", F.col("revenue"))), F.lit(0))
            .cast(MONEY)
            .alias("total_delivered_revenue_ghs"),
            F.max(F.when(not_cancelled, F.col("revenue"))).alias("largest_line_ghs"),
            F.sum(F.when(not_cancelled, F.col("revenue"))).alias("not_cancelled_revenue_ghs"),
            retail_sum(line_revenue("exported_discount_ghs")).alias("retail_revenue_before_corrections_ghs"),
            F.sum((F.col("discount_ghs") != F.col("exported_discount_ghs")).cast("int")).alias(
                "lines_corrected_by_finance"
            ),
            retail_sum(implied, unrecorded).alias("retail_unrecorded_discount_ghs"),
        )
    )


def usual_rates(lines: DataFrame, promotions: DataFrame) -> DataFrame:
    """Per category (and ALL), retail returned and cancelled shares of final-status revenue
    outside every promotion window: what a promotion's own rates are compared with."""
    inside = in_windows(lines, "order_ts", promotions).select(*LINE_KEY).distinct()
    outside = lines.filter(~F.col("large_buyer") & (F.col("status") != "pending")).join(
        inside, LINE_KEY, "left_anti"
    )
    final = F.sum("revenue")
    return (
        with_scopes(outside)
        .groupBy(F.col("scope").alias("category"))
        .agg(
            F.try_divide(
                F.coalesce(F.sum(F.when(F.col("status") == "returned", F.col("revenue"))), F.lit(0)), final
            )
            .cast("double")
            .alias("usual_returned_rate"),
            F.try_divide(
                F.coalesce(F.sum(F.when(F.col("status") == "cancelled", F.col("revenue"))), F.lit(0)), final
            )
            .cast("double")
            .alias("usual_cancelled_rate"),
        )
    )


def verdict(measure: str, margin: float | None) -> Column:
    lift = F.col(f"{measure}_lift")
    decided = F.when(F.col("comparison_days") == 0, "no comparison days").when(lift.isNull(), "no baseline")
    if margin is None:
        return decided.otherwise("margin of error not measurable")
    return (
        decided.when(lift > margin, "higher than ordinary days")
        .when(lift < -margin, "lower than ordinary days")
        .otherwise("not distinguishable from ordinary days")
    )


def finish(table: DataFrame, margins: dict[str, float | None]) -> DataFrame:
    """The table's columns, in order. Ratios use try_divide: a promotion with no activity
    (no view, no final-status revenue) has no ratio, which is empty, not an ANSI error."""
    final = sum(F.col(f"retail_{status}_revenue_ghs") for status in ("delivered", "returned", "cancelled"))
    money = [measure for measure in LIFT_MEASURES if measure.endswith("_ghs")]
    counts = [measure for measure in LIFT_MEASURES if measure not in money]
    return table.select(
        "promo_code",
        "promo_name",
        "category",
        "discount_pct",
        "starts_at",
        "ends_at",
        F.col("comparison_days").cast("int").alias("comparison_days"),
        (F.col("comparison_days") < FEW_COMPARISON_DAYS).alias("few_comparison_days"),
        *[
            column
            for measure in counts
            for column in (
                F.col(measure).cast("long").alias(measure),
                F.col(f"{measure}_baseline"),
                F.col(f"{measure}_lift"),
                F.lit(margins[measure]).cast("double").alias(f"{measure}_margin"),
            )
        ],
        *[
            column
            for measure in money
            for column in (
                F.col(measure).cast(MONEY).alias(measure),
                F.col(f"{measure}_baseline").cast(MONEY).alias(measure.replace("_ghs", "_baseline_ghs")),
                F.col(f"{measure}_lift").alias(measure.replace("_ghs", "_lift")),
                F.lit(margins[measure]).cast("double").alias(measure.replace("_ghs", "_margin")),
            )
        ],
        F.try_divide(F.col("purchases"), F.col("views")).cast("double").alias("view_to_purchase"),
        *[
            verdict(measure, margins[measure]).alias(f"{measure.removesuffix('_ghs')}_verdict")
            for measure in VERDICT_MEASURES
        ],
        *[F.col(f"retail_{status}_revenue_ghs") for status in STATUSES],
        (F.col("retail_pending_revenue_ghs") * PENDING_DELIVERED_SHARE)
        .cast(MONEY)
        .alias("retail_pending_expected_delivered_ghs"),
        F.try_divide(F.col("retail_returned_revenue_ghs"), final)
        .cast("double")
        .alias("retail_returned_rate"),
        F.try_divide(F.col("retail_cancelled_revenue_ghs"), final)
        .cast("double")
        .alias("retail_cancelled_rate"),
        "usual_returned_rate",
        "usual_cancelled_rate",
        F.col("large_buyer_orders").cast("long").alias("large_buyer_orders"),
        "large_buyer_revenue_ghs",
        "total_delivered_revenue_ghs",
        F.try_divide(F.col("largest_line_ghs"), F.col("not_cancelled_revenue_ghs"))
        .cast("double")
        .alias("largest_line_share"),
        F.coalesce(
            F.col("largest_line_ghs") > ONE_LINE_SHARE * F.col("not_cancelled_revenue_ghs"), F.lit(False)
        ).alias("one_line_over_10pct"),
        "retail_revenue_before_corrections_ghs",
        F.col("lines_corrected_by_finance").cast("int").alias("lines_corrected_by_finance"),
        "retail_unrecorded_discount_ghs",
    )
