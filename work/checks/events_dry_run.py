"""Dry run of the events transform: build curated events and quarantine, write nothing.

Checks that every raw row read comes out curated or quarantined (raw = curated +
quarantined), counts quarantine reasons, and counts rows that a one-month
reprocess would miss (ADR-001). For the full history of the `history` dataset
the totals are compared with what profiling measured (data_findings.md,
reconciliation table).

Run inside the spark container:
    spark-submit --driver-memory 3g /home/jovyan/work/checks/events_dry_run.py <dataset> [YYYY-MM]
"""

import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import events  # noqa: E402  (jobs/ is not a package; added to the path above)
import raw_sources  # noqa: E402

# Profiling of the full history (data_findings.md, reconciliation table).
PROFILED_HISTORY = {"read": 107_923_388, "curated": 107_493_893, "repeated delivery": 429_495}
failures: list[str] = []


def check(condition: bool, message: str) -> None:
    print(f"  {'ok  ' if condition else 'FAIL'} {message}")
    if not condition:
        failures.append(message)


def main() -> None:
    dataset = sys.argv[1]
    month = sys.argv[2] if len(sys.argv) > 2 else None
    spark = (
        SparkSession.builder.appName("events_dry_run")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    started = time.monotonic()

    products = raw_sources.products(spark, dataset)
    result = events.build_events(spark, dataset, products, month)
    print(f"dataset {dataset}, {'month ' + month if month else 'full history'}")

    print("\nrows read, by platform")
    read = {row.platform: row["count"] for row in result.read.groupBy("platform").count().collect()}
    for platform in sorted(read):
        print(f"  {platform}: {read[platform]:,}")
    total_read = sum(read.values())

    curated = result.curated.count()
    reasons = {row.reason: row["count"] for row in result.quarantine.groupBy("reason").count().collect()}
    quarantined = sum(reasons.values())
    print(f"\ncurated events: {curated:,}")
    print("quarantined, by reason")
    for reason in sorted(reasons):
        print(f"  {reason}: {reasons[reason]:,}")

    print("\nchecks")
    check(
        total_read == curated + quarantined,
        f"rows read {total_read:,} = curated {curated:,} + quarantined {quarantined:,}",
    )
    distinct = result.curated.select("event_id").distinct().count()
    check(distinct == curated, f"one curated row per event_id ({distinct:,} distinct)")
    null_types = result.curated.filter(F.col("event_type").isNull()).count()
    check(null_types == 0, f"every curated event has a curated type ({null_types:,} without)")
    if month is None:
        late = result.read.filter(events.outside_reprocess_window()).count()
        check(late == 0, f"rows read that a month reprocess would miss: {late:,}")
    if month is None and dataset == "history":
        check(
            total_read == PROFILED_HISTORY["read"],
            f"rows read match profiling ({PROFILED_HISTORY['read']:,})",
        )
        check(
            curated == PROFILED_HISTORY["curated"],
            f"curated events match profiling ({PROFILED_HISTORY['curated']:,})",
        )
        check(
            reasons.get("repeated delivery", 0) == PROFILED_HISTORY["repeated delivery"],
            f"repeated deliveries match profiling ({PROFILED_HISTORY['repeated delivery']:,})",
        )

    print(f"\nelapsed {time.monotonic() - started:,.0f} s (dry run, not a measurement)")
    spark.stop()
    if failures:
        print(f"\n{len(failures)} check(s) FAILED")
        sys.exit(1)
    print("\nall checks passed")


if __name__ == "__main__":
    main()
