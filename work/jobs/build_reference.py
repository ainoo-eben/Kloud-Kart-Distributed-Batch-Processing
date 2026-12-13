"""Build lake.curated.products and lake.curated.promotions, always in full.

    spark-submit /home/jovyan/work/jobs/build_reference.py <dataset>

Run it before build_events.py and build_order_lines.py, which take product
categories and promotion windows from these tables.

Steps (ADR-001, ADR-002): check every row (a bad row stops the run, listing
every problem); replace both tables on this run's branch; reconcile rows read
against rows written; publish by fast-forwarding `main`; record the counts in
audit.reconciliation.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import audit_branch
import lake_tables
import pipeline_run
import raw_sources
import reference
from pipeline_run import Count, StopRun


def main() -> None:
    spark, run = pipeline_run.start("build_reference", __doc__, monthly=False)
    run_job(spark, run)
    spark.stop()


def run_job(spark: SparkSession, run: pipeline_run.Run) -> None:
    """The whole job in an open session; run_pipeline.py calls it too."""
    pipeline_run.announce("build_reference", run)
    stage = pipeline_run.Stage()
    tables = run.tables
    written = [tables.products, tables.promotions]
    lake_tables.ensure_tables(spark, tables)

    raw_products = raw_sources.products(spark, run.dataset).cache()
    raw_promotions = raw_sources.promotions(spark, run.dataset).cache()
    try:
        products = reference.curated_products(raw_products)
        promotions = reference.curated_promotions(raw_promotions, products)
    except StopRun as error:
        print(f"\nSTOPPED, nothing written: {error}")
        spark.stop()
        raise SystemExit(pipeline_run.STOPPED_EXIT_CODE) from None
    stage.done("checked")

    audit_branch.start(spark, written, run.branch)
    for frame, table in ((products, tables.products), (promotions, tables.promotions)):
        (frame.withColumn("run_id", F.lit(run.run_id))
         .writeTo(audit_branch.branch_of(table, run.branch)).overwrite(F.lit(True)))
    stage.done("written to the branch")

    counts = reconcile(spark, run.branch, [("products", raw_products, tables.products),
                                           ("promotions", raw_promotions, tables.promotions)])
    pipeline_run.show(counts)
    unexplained = [c for c in counts if c.stage == "unexplained" and c.rows != 0]
    if unexplained:
        pipeline_run.record(spark, run, counts, outcome="not published")
        pipeline_run.stopped(spark, run, "; ".join(f"{c.source} unexplained: {c.rows:,}"
                                                   for c in unexplained))

    audit_branch.publish(spark, written, run.branch)
    pipeline_run.record(spark, run, counts, outcome="published")
    stage.done("published and recorded")
    print("published", flush=True)


def reconcile(spark: SparkSession, branch: str,
              sources: list[tuple[str, DataFrame, str]]) -> list[Count]:
    counts = []
    for source, raw, table in sources:
        read = raw.count()
        curated = spark.read.option("branch", branch).table(table).count()
        counts += [Count(source, "rows read", read), Count(source, "curated", curated),
                   Count(source, "unexplained", read - curated)]
    return counts


if __name__ == "__main__":
    main()
