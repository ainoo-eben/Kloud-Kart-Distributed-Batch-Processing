"""What every build job shares: the run id, its scope, timings and the reconciliation record.

A run covers the full history or one month ("YYYY-MM"). Every Iceberg commit
it makes carries its run id as a snapshot property (ADR-001), set once on the
session so that MERGE commits carry it too.
"""

import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from uuid import uuid4

from pyspark.errors import PySparkException
from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

import audit_branch
import lake_tables

STOP_PREFIX = "STOP RUN: "
STOPPED_EXIT_CODE = 2


class StopRun(Exception):
    """The data broke an assumption the evidence has not covered; a person must decide."""


def stop_if(condition: Column, message: Column, value: Column) -> Column:
    """value, or a failed task carrying message when condition holds.

    The stop rules are written into the rows: the first offending row fails
    the write it belongs to, and the data is read once, with no separate
    counting pass over the history.
    """
    return F.when(condition, F.raise_error(F.concat(F.lit(STOP_PREFIX), message))).otherwise(value)


def month_start(month: str) -> date:
    year, number = (int(part) for part in month.split("-"))
    return date(year, number, 1)


def next_month(start: date) -> date:
    return date(start.year + start.month // 12, start.month % 12 + 1, 1)


def month_bounds(month: str) -> tuple[datetime, datetime]:
    """The month as a UTC interval [start, end)."""
    start = month_start(month)
    following = next_month(start)
    return (
        datetime(start.year, start.month, 1, tzinfo=UTC),
        datetime(following.year, following.month, 1, tzinfo=UTC),
    )


def time_in_month(column: str, month: str | None) -> Column:
    """Rows whose time falls in the month; every row for the full history."""
    if month is None:
        return F.lit(True)
    start, end = month_bounds(month)
    return (F.col(column) >= F.lit(start)) & (F.col(column) < F.lit(end))


def quarantine_scope(source: str, month: str | None) -> Column:
    in_source = F.col("source") == source
    if month is None:
        return in_source
    return in_source & (F.col("row_month") == F.lit(month_start(month)))


@dataclass
class Run:
    job: str
    dataset: str
    month: str | None
    run_id: str = field(default_factory=lambda: f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}_{uuid4().hex[:6]}")

    @property
    def tables(self) -> lake_tables.Tables:
        return lake_tables.for_dataset(self.dataset)

    @property
    def scope(self) -> str:
        return self.month or "full"

    @property
    def branch(self) -> str:
        return audit_branch.branch_name(self.run_id)


def parse(job: str, usage: str, monthly: bool = True) -> Run:
    """Parse `<dataset> [YYYY-MM]` into a new run.

    A job that is not monthly takes only `<dataset>` and always runs in full.
    """
    if len(sys.argv) not in ((2, 3) if monthly else (2,)):
        raise SystemExit(usage)
    month = sys.argv[2] if len(sys.argv) == 3 else None
    if month is not None and not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
        raise SystemExit(f"month must be YYYY-MM, got {month!r}")
    return Run(job=job, dataset=sys.argv[1], month=month)


# Spark's heap must leave room in the 6 GB container for the JVM's memory
# outside the heap, the Python driver and Jupyter. With spark-defaults.conf's
# 4g, runs reached 97% of the limit and were killed (runtime_report.md, tuning
# step 4), so every documented command passes --driver-memory 3g.
MAX_HEAP = "3g"


def open_session(run: Run) -> SparkSession:
    """A UTC session whose every Iceberg commit carries the run id.

    Refuses to run with a heap larger than MAX_HEAP."""
    spark = (
        SparkSession.builder.appName(f"{run.job} {run.dataset} {run.scope}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.iceberg.snapshot-property.run_id", run.run_id)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    heap = spark.sparkContext.getConf().get("spark.driver.memory", "1g")
    to_mib = spark._jvm.org.apache.spark.util.Utils.memoryStringToMb
    if to_mib(heap) > to_mib(MAX_HEAP):
        spark.stop()
        raise SystemExit(
            f"Spark's heap is {heap}, more than {MAX_HEAP}: the container would run "
            f"out of memory. Run spark-submit --driver-memory {MAX_HEAP} ..."
        )
    return spark


def stamp(spark: SparkSession, run: Run) -> None:
    """Make every Iceberg commit from now on carry this run's id (for a reused session)."""
    spark.conf.set("spark.sql.iceberg.snapshot-property.run_id", run.run_id)


def start(job: str, usage: str, monthly: bool = True) -> tuple[SparkSession, Run]:
    """For a job run on its own: parse its arguments and open its session."""
    run = parse(job, usage, monthly)
    return open_session(run), run


def announce(job: str, run: Run) -> None:
    print(
        f"run {run.run_id}: {job}, dataset {run.dataset}, scope {run.scope}, branch {run.branch}", flush=True
    )


def other_spark_jobs() -> int:
    """How many Spark jobs run in this container besides the caller (ops tools refuse then)."""
    found = subprocess.run(
        ["pgrep", "-f", "org.apache.spark.deploy.SparkSubmit"], capture_output=True, text=True
    ).stdout.split()
    return len(found) - 1


def require(spark: SparkSession, table: str, built_by: str) -> None:
    """Stop with a clear message if an input table has not been built yet."""
    if not spark.catalog.tableExists(table):
        raise SystemExit(f"{table} does not exist yet: run {built_by} first")


# Set by work/measurement/measure_spark.sh: each step's name, start and end (epoch
# seconds) are appended here, so stage_report.py can match Spark's stages to steps.
STEP_LOG = os.environ.get("KK_STEP_LOG")


class Stage:
    """Prints how long each step took. Not a measurement: the measurement harness
    (work/measurement/) times runs and reads Spark's event log."""

    def __init__(self) -> None:
        self.started = time.monotonic()
        self.started_at = time.time()

    def done(self, name: str) -> None:
        now, now_at = time.monotonic(), time.time()
        print(f"  {name}: {now - self.started:,.0f} s", flush=True)
        if STEP_LOG:
            with open(STEP_LOG, "a", encoding="utf-8") as log:
                log.write(f"{name}\t{self.started_at:.3f}\t{now_at:.3f}\n")
        self.started, self.started_at = now, now_at


def stop_from(error: PySparkException) -> StopRun:
    """The StopRun behind a task failed by stop_if; any other error is raised again."""
    text = str(error)
    if STOP_PREFIX not in text:
        raise error
    message = text.split(STOP_PREFIX, 1)[1].splitlines()[0]
    return StopRun(message.split(" SQLSTATE:", 1)[0])  # drop Spark's error code


def plural(count: int, noun: str) -> str:
    return f"{count:,} {noun}" + ("" if count == 1 else "s")


def run_or_stop(spark: SparkSession, run: Run, work) -> None:
    """Run work(spark, run) and stop the session. A StopRun ends the command with exit code 2.

    Every step publishes only at its end, so a stop leaves `main` as it was;
    the run's branch, if the step had made it, stays for inspection.
    """
    try:
        work(spark, run)
    except StopRun as stop:
        print(
            f"\nSTOPPED, nothing published by this step: {stop}\n"
            f"its branch {run.branch}, if made, is left for inspection",
            flush=True,
        )
        spark.stop()
        sys.exit(STOPPED_EXIT_CODE)
    spark.stop()


@dataclass
class Count:
    source: str
    stage: str
    rows: int
    note: str | None = None


def show(counts: list[Count]) -> None:
    for count in counts:
        note = f"  ({count.note})" if count.note else ""
        print(f"    {count.source} | {count.stage}: {count.rows:,}{note}")


def record(spark: SparkSession, run: Run, counts: list[Count], outcome: str) -> None:
    """Append the run's counts to audit.reconciliation (on main: it is an append-only log)."""
    recorded_at = datetime.now(UTC)
    rows = [
        (
            run.run_id,
            recorded_at,
            run.dataset,
            run.scope,
            count.source,
            count.stage,
            count.rows,
            f"{outcome}; {count.note}" if count.note else outcome,
            run.job,
        )
        for count in counts
    ]
    table = run.tables.reconciliation
    spark.createDataFrame(rows, spark.table(table).schema).writeTo(table).append()
