"""Run the whole curated pipeline: the full history, or one month.

    spark-submit --driver-memory 3g /home/jovyan/work/jobs/run_pipeline.py <dataset> [YYYY-MM]

Full rebuild: reference tables, then events, then order lines, then the
promotion-performance table (each needs the ones before it). One month:
events and order lines for that month only, then the promotion-performance
table in full (a promotion's comparison days and the margin of error reach
across months). The reference tables are not month data, so a month run
leaves them as they are; they must already exist.

All jobs run in one Spark session under one run id, so every table the run
publishes carries the same run id in its snapshot history. Each job writes on
its own branch and publishes only after it reconciles (ADR-002). If any job
stops, the pipeline stops with exit code 2 and the later jobs do not run;
the jobs before it have already published.
"""

from pyspark.sql import SparkSession

import build_events
import build_order_lines
import build_promotion_performance
import build_reference
import pipeline_run


def main() -> None:
    run = pipeline_run.parse("run_pipeline", __doc__)
    spark = pipeline_run.open_session(run)
    pipeline_run.run_or_stop(spark, run, run_all)


def run_all(spark: SparkSession, run: pipeline_run.Run) -> None:
    """Every step of one pipeline run, in an open session; checks call it too."""
    pipeline_run.stamp(spark, run)
    stage = pipeline_run.Stage()
    if run.month is None:
        build_reference.run_job(spark, run)
    else:
        pipeline_run.require(spark, run.tables.products, "a full rebuild")
        pipeline_run.require(spark, run.tables.promotions, "a full rebuild")
        print("reference tables left as they are: a month run does not rebuild them", flush=True)
    build_events.run_job(spark, run)
    build_order_lines.run_job(spark, run)
    build_promotion_performance.run_job(spark, run)
    stage.done(f"pipeline {run.run_id}, scope {run.scope}")


if __name__ == "__main__":
    main()
