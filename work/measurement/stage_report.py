"""Turn one Spark event log into a per-step and per-stage report, as text.

    python stage_report.py <event log folder> [steps.tsv]

The history server shows the same figures; this keeps them in the repository
as evidence, matched to the pipeline's steps. steps.tsv (written by the job
timer when measure_spark.sh sets KK_STEP_LOG) holds each step's name, start
and end; a stage belongs to the innermost step running when it was submitted.

Figures, all from the tasks Spark recorded:
  task time    sum of the tasks' executor run time (CPU-seconds of work, roughly)
  input        bytes read from files
  shuffle      bytes written to and read from the shuffle between stages
  spill        bytes spilled from memory to disk (memory size / disk size)
  scanned      per table: rows, data files read and skipped, and bytes of data
               files read. Iceberg reads through its own file layer, so Spark's
               task input bytes miss it; Iceberg's scan metrics (and Spark's
               "size of files read" for raw files) are used instead
  skew         the slowest task's time against the median task's time
  busy         task time / (stage or step wall time x cores): how much of the
               4 cores the stage kept working
Plain Python (no Spark), so it can run after the job has ended.
"""

import glob
import io
import json
import statistics
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

import zstandard

CORES = 4
MIB = 1024 * 1024
TOP_STAGES = 15
SKEW_RATIO = 3.0
SKEW_MIN_SECONDS = 10


@dataclass
class StageRecord:
    stage_id: int
    name: str = ""
    submitted: float = 0.0
    completed: float = 0.0
    run_ms: list[int] = field(default_factory=list)
    gc_ms: int = 0
    input_bytes: int = 0
    shuffle_read: int = 0
    shuffle_write: int = 0
    spill_memory: int = 0
    spill_disk: int = 0
    step: int = -1  # index into the steps; -1 if none held it

    @property
    def seconds(self) -> float:
        return max(self.completed - self.submitted, 0.0)

    @property
    def task_seconds(self) -> float:
        return sum(self.run_ms) / 1000

    @property
    def skew(self) -> float:
        median = statistics.median(self.run_ms) if self.run_ms else 0
        return max(self.run_ms) / median if median else 0.0


def events(folder: str):
    for path in sorted(glob.glob(f"{folder}/events_*")):
        with open(path, "rb") as raw:
            stream = (
                io.TextIOWrapper(zstandard.ZstdDecompressor().stream_reader(raw), encoding="utf-8")
                if path.endswith(".zstd")
                else io.TextIOWrapper(raw, encoding="utf-8")
            )
            for line in stream:
                yield json.loads(line)


# Scan metrics kept, by the name Iceberg or Spark gives them.
SCAN_METRICS = {
    "number of output rows": "rows",
    "number of result data files": "files",
    "number of files read": "files",
    "number of skipped data files": "skipped",
    "total data file size (bytes)": "bytes",
    "size of files read": "bytes",
}


@dataclass
class Scans:
    """Scan metrics: accumulator id -> (SQL execution, table or source, metric)."""

    metric: dict[int, tuple[int, str, str]] = field(default_factory=dict)
    value: dict[int, int] = field(default_factory=lambda: defaultdict(int))
    started: dict[int, float] = field(default_factory=dict)  # SQL execution -> start time

    def walk(self, execution: int, plan: dict) -> None:
        name = plan["nodeName"]
        label = None
        if name.startswith("BatchScan "):
            label = name.removeprefix("BatchScan ").strip()
        elif name.startswith("Scan parquet") or name.startswith("Scan csv"):
            location = plan.get("metadata", {}).get("Location", "")
            source = location.split("/data/", 1)[1].split("/")[:2] if "/data/" in location else []
            label = f"raw {name.split()[1]}: " + ("/".join(source) or "files")
        if label:
            for plan_metric in plan.get("metrics", []):
                if plan_metric["name"] in SCAN_METRICS:
                    self.metric[plan_metric["accumulatorId"]] = (
                        execution,
                        label,
                        SCAN_METRICS[plan_metric["name"]],
                    )
        for child in plan.get("children", []):
            self.walk(execution, child)


def numeric(value) -> int | None:
    text = str(value)
    return int(text) if text.lstrip("-").isdigit() else None


def read_log(folder: str) -> tuple[dict[tuple[int, int], StageRecord], float, float, Scans]:
    stages: dict[tuple[int, int], StageRecord] = {}
    scans = Scans()
    app_start = app_end = 0.0
    for event in events(folder):
        kind = event["Event"]
        if kind.endswith("SparkListenerSQLExecutionStart"):
            scans.started[event["executionId"]] = event["time"] / 1000
            scans.walk(event["executionId"], event["sparkPlanInfo"])
        elif kind.endswith("SparkListenerSQLAdaptiveExecutionUpdate"):
            scans.walk(event["executionId"], event["sparkPlanInfo"])
        elif kind.endswith("SparkListenerDriverAccumUpdates"):
            for accumulator, value in event["accumUpdates"]:
                scans.value[accumulator] += value
        if kind == "SparkListenerTaskEnd":
            for accumulable in event["Task Info"].get("Accumulables", []):
                update = numeric(accumulable.get("Update"))
                if update is not None:
                    scans.value[accumulable["ID"]] += update
        if kind == "SparkListenerApplicationStart":
            app_start = event["Timestamp"] / 1000
        elif kind == "SparkListenerApplicationEnd":
            app_end = event["Timestamp"] / 1000
        elif kind == "SparkListenerStageCompleted":
            info = event["Stage Info"]
            key = (info["Stage ID"], info["Stage Attempt ID"])
            record = stages.setdefault(key, StageRecord(info["Stage ID"]))
            record.name = info["Stage Name"]
            record.submitted = info.get("Submission Time", 0) / 1000
            record.completed = info.get("Completion Time", 0) / 1000
        elif kind == "SparkListenerTaskEnd" and event.get("Task Metrics"):
            key = (event["Stage ID"], event["Stage Attempt ID"])
            record = stages.setdefault(key, StageRecord(event["Stage ID"]))
            task_metrics = event["Task Metrics"]
            record.run_ms.append(task_metrics["Executor Run Time"])
            record.gc_ms += task_metrics["JVM GC Time"]
            record.input_bytes += task_metrics["Input Metrics"]["Bytes Read"]
            read = task_metrics["Shuffle Read Metrics"]
            record.shuffle_read += read["Remote Bytes Read"] + read["Local Bytes Read"]
            record.shuffle_write += task_metrics["Shuffle Write Metrics"]["Shuffle Bytes Written"]
            record.spill_memory += task_metrics["Memory Bytes Spilled"]
            record.spill_disk += task_metrics["Disk Bytes Spilled"]
    return stages, app_start, app_end, scans


def read_steps(path: str | None) -> list[tuple[str, float, float]]:
    if not path or not Path(path).exists():
        return []
    steps = []
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        name, start, end = line.split("\t")
        steps.append((name, float(start), float(end)))
    return steps


def innermost(steps: list[tuple[str, float, float]], moment: float) -> int:
    """The shortest step running at `moment`, as an index; -1 if none."""
    holding = [i for i, step in enumerate(steps) if step[1] <= moment <= step[2]]
    return min(holding, key=lambda i: steps[i][2] - steps[i][1]) if holding else -1


def step_name(steps: list[tuple[str, float, float]], index: int) -> str:
    return f"{index + 1}. {steps[index][0]}" if index >= 0 else "(no step)"


def mib(value: int) -> str:
    return f"{value / MIB:,.0f}"


def spill(group: list) -> str:
    """A group of stages' spill, as memory/disk MiB."""
    memory = sum(record.spill_memory for record in group)
    disk = sum(record.spill_disk for record in group)
    return mib(memory) + "/" + mib(disk)


Steps = list[tuple[str, float, float]]


def print_summary(folder: str, records: list[StageRecord], app_start: float, app_end: float) -> None:
    app_seconds = app_end - app_start
    total_task = sum(record.task_seconds for record in records)
    print(f"event log: {Path(folder).name}")
    print(
        f"application: {app_seconds:,.1f} s from start to end; {len(records)} stages; "
        f"task time {total_task:,.0f} s, so the {CORES} cores were busy "
        f"{total_task / (app_seconds * CORES):.0%} of the time"
        if app_seconds
        else f"application did not record its end; {len(records)} stages; task time {total_task:,.0f} s"
    )


def print_steps(steps: Steps, records: list[StageRecord]) -> None:
    print("\n=== per step (stages counted in the innermost step running when they started)")
    print(
        f"{'step':<58} {'wall s':>8} {'stages':>7} {'task s':>8} {'busy':>5} {'input MiB':>10} "
        f"{'shuffle w MiB':>14} {'shuffle r MiB':>14} {'spill mem/disk MiB':>19} {'GC s':>6}"
    )
    by_step = defaultdict(list)
    for record in records:
        by_step[record.step].append(record)
    for index, (_, start, end) in enumerate(steps):
        group = by_step.get(index, [])
        wall = end - start
        task = sum(record.task_seconds for record in group)
        busy = f"{task / (wall * CORES):.0%}" if wall > 0 and group else ""
        print(
            f"{step_name(steps, index)[:58]:<58} {wall:>8,.1f} {len(group):>7} {task:>8,.0f} {busy:>5} "
            f"{mib(sum(record.input_bytes for record in group)):>10} "
            f"{mib(sum(record.shuffle_write for record in group)):>14} "
            f"{mib(sum(record.shuffle_read for record in group)):>14} "
            f"{spill(group):>19} "
            f"{sum(record.gc_ms for record in group) / 1000:>6,.0f}"
        )


def print_longest_stages(steps: Steps, records: list[StageRecord]) -> None:
    print(f"\n=== the {TOP_STAGES} longest stages")
    print(
        f"{'stage':>6} {'step':<40} {'wall s':>7} {'tasks':>6} {'median s':>9} {'max s':>7} "
        f"{'skew':>5} {'busy':>5} {'input MiB':>10} {'shuffle w MiB':>14} {'shuffle r MiB':>14} "
        f"{'spill disk MiB':>15}"
    )
    for record in sorted(records, key=lambda record: -record.seconds)[:TOP_STAGES]:
        median = statistics.median(record.run_ms) / 1000 if record.run_ms else 0
        longest = max(record.run_ms) / 1000 if record.run_ms else 0
        busy = f"{record.task_seconds / (record.seconds * CORES):.0%}" if record.seconds else ""
        print(
            f"{record.stage_id:>6} {step_name(steps, record.step)[:40]:<40} {record.seconds:>7,.1f} "
            f"{len(record.run_ms):>6} {median:>9,.1f} "
            f"{longest:>7,.1f} {record.skew:>5.1f} {busy:>5} {mib(record.input_bytes):>10} "
            f"{mib(record.shuffle_write):>14} {mib(record.shuffle_read):>14} {mib(record.spill_disk):>15}"
        )


def print_scans(steps: Steps, scans: Scans) -> None:
    print("\n=== data scanned, per step and table (Iceberg scan metrics; raw files: Spark's)")
    print(
        f"{'step':<44} {'table or source':<36} {'rows':>14} {'files read':>11} "
        f"{'skipped':>8} {'MiB read':>10}"
    )
    totals = defaultdict(lambda: defaultdict(int))
    for accumulator, (execution, label, metric) in scans.metric.items():
        index = innermost(steps, scans.started.get(execution, 0.0))
        totals[(index, label)][metric] += scans.value.get(accumulator, 0)
    for (index, label), metrics in sorted(totals.items()):
        if not any(metrics.values()):
            continue
        print(
            f"{step_name(steps, index)[:44]:<44} {label[:36]:<36} {metrics['rows']:>14,} "
            f"{metrics['files']:>11,} {metrics['skipped']:>8,} {mib(metrics['bytes']):>10}"
        )


def print_skewed_stages(steps: Steps, records: list[StageRecord]) -> None:
    skewed = [
        record for record in records if record.skew >= SKEW_RATIO and record.seconds >= SKEW_MIN_SECONDS
    ]
    print(
        f"\n=== stages of {SKEW_MIN_SECONDS} s or more whose slowest task took {SKEW_RATIO:g} times "
        f"the median or longer: {len(skewed)}"
    )
    for record in sorted(skewed, key=lambda record: -record.seconds):
        print(
            f"  stage {record.stage_id} ({step_name(steps, record.step)}): {record.seconds:,.1f} s, "
            f"{len(record.run_ms)} tasks, "
            f"slowest {max(record.run_ms) / 1000:,.1f} s against median "
            f"{statistics.median(record.run_ms) / 1000:,.1f} s ({record.skew:.1f}x)"
        )


def main() -> None:
    folder = sys.argv[1]
    steps = read_steps(sys.argv[2] if len(sys.argv) > 2 else None)
    stages, app_start, app_end, scans = read_log(folder)
    for record in stages.values():
        record.step = innermost(steps, record.submitted)
    records = list(stages.values())
    print_summary(folder, records, app_start, app_end)
    if steps:
        print_steps(steps, records)
    print_longest_stages(steps, records)
    print_scans(steps, scans)
    print_skewed_stages(steps, records)


if __name__ == "__main__":
    main()
