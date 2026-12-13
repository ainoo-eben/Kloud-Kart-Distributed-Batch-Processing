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
    tasks_planned: int = 0
    submitted: float = 0.0
    completed: float = 0.0
    run_ms: list[int] = field(default_factory=list)
    gc_ms: int = 0
    input_bytes: int = 0
    shuffle_read: int = 0
    shuffle_write: int = 0
    spill_memory: int = 0
    spill_disk: int = 0
    output_bytes: int = 0
    step: int = -1                # index into the steps; -1 if none held it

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
            stream = (io.TextIOWrapper(zstandard.ZstdDecompressor().stream_reader(raw), encoding="utf-8")
                      if path.endswith(".zstd") else io.TextIOWrapper(raw, encoding="utf-8"))
            for line in stream:
                yield json.loads(line)


# Scan metrics kept, by the name Iceberg or Spark gives them.
SCAN_METRICS = {
    "number of output rows": "rows",
    "number of result data files": "files", "number of files read": "files",
    "number of skipped data files": "skipped",
    "total data file size (bytes)": "bytes", "size of files read": "bytes",
}


@dataclass
class Scans:
    """Scan metrics: accumulator id -> (SQL execution, table or source, metric)."""
    metric: dict[int, tuple[int, str, str]] = field(default_factory=dict)
    value: dict[int, int] = field(default_factory=lambda: defaultdict(int))
    started: dict[int, float] = field(default_factory=dict)   # SQL execution -> start time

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
            for m in plan.get("metrics", []):
                if m["name"] in SCAN_METRICS:
                    self.metric[m["accumulatorId"]] = (execution, label, SCAN_METRICS[m["name"]])
        for child in plan.get("children", []):
            self.walk(execution, child)


def numeric(value) -> int | None:
    text = str(value)
    return int(text) if text.lstrip("-").isdigit() else None


def read_log(folder: str) -> tuple[dict[tuple[int, int], StageRecord], float, float, Scans]:
    stages: dict[tuple[int, int], StageRecord] = {}
    scans = Scans()
    app_start = app_end = 0.0
    for e in events(folder):
        kind = e["Event"]
        if kind.endswith("SparkListenerSQLExecutionStart"):
            scans.started[e["executionId"]] = e["time"] / 1000
            scans.walk(e["executionId"], e["sparkPlanInfo"])
        elif kind.endswith("SparkListenerSQLAdaptiveExecutionUpdate"):
            scans.walk(e["executionId"], e["sparkPlanInfo"])
        elif kind.endswith("SparkListenerDriverAccumUpdates"):
            for accumulator, value in e["accumUpdates"]:
                scans.value[accumulator] += value
        if kind == "SparkListenerTaskEnd":
            for a in e["Task Info"].get("Accumulables", []):
                update = numeric(a.get("Update"))
                if update is not None:
                    scans.value[a["ID"]] += update
        if kind == "SparkListenerApplicationStart":
            app_start = e["Timestamp"] / 1000
        elif kind == "SparkListenerApplicationEnd":
            app_end = e["Timestamp"] / 1000
        elif kind == "SparkListenerStageCompleted":
            info = e["Stage Info"]
            key = (info["Stage ID"], info["Stage Attempt ID"])
            record = stages.setdefault(key, StageRecord(info["Stage ID"]))
            record.name = info["Stage Name"]
            record.tasks_planned = info["Number of Tasks"]
            record.submitted = info.get("Submission Time", 0) / 1000
            record.completed = info.get("Completion Time", 0) / 1000
        elif kind == "SparkListenerTaskEnd" and e.get("Task Metrics"):
            key = (e["Stage ID"], e["Stage Attempt ID"])
            record = stages.setdefault(key, StageRecord(e["Stage ID"]))
            m = e["Task Metrics"]
            record.run_ms.append(m["Executor Run Time"])
            record.gc_ms += m["JVM GC Time"]
            record.input_bytes += m["Input Metrics"]["Bytes Read"]
            read = m["Shuffle Read Metrics"]
            record.shuffle_read += read["Remote Bytes Read"] + read["Local Bytes Read"]
            record.shuffle_write += m["Shuffle Write Metrics"]["Shuffle Bytes Written"]
            record.spill_memory += m["Memory Bytes Spilled"]
            record.spill_disk += m["Disk Bytes Spilled"]
            record.output_bytes += m["Output Metrics"]["Bytes Written"]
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
    holding = [i for i, s in enumerate(steps) if s[1] <= moment <= s[2]]
    return min(holding, key=lambda i: steps[i][2] - steps[i][1]) if holding else -1


def step_name(steps: list[tuple[str, float, float]], index: int) -> str:
    return f"{index + 1}. {steps[index][0]}" if index >= 0 else "(no step)"


def mib(value: int) -> str:
    return f"{value / MIB:,.0f}"


def main() -> None:
    folder = sys.argv[1]
    steps = read_steps(sys.argv[2] if len(sys.argv) > 2 else None)
    stages, app_start, app_end, scans = read_log(folder)
    for record in stages.values():
        record.step = innermost(steps, record.submitted)
    records = list(stages.values())
    app_seconds = app_end - app_start
    total_task = sum(r.task_seconds for r in records)

    print(f"event log: {Path(folder).name}")
    print(f"application: {app_seconds:,.1f} s from start to end; {len(records)} stages; "
          f"task time {total_task:,.0f} s, so the {CORES} cores were busy "
          f"{total_task / (app_seconds * CORES):.0%} of the time" if app_seconds else
          f"application did not record its end; {len(records)} stages; task time {total_task:,.0f} s")

    if steps:
        print("\n=== per step (stages counted in the innermost step running when they started)")
        print(f"{'step':<58} {'wall s':>8} {'stages':>7} {'task s':>8} {'busy':>5} {'input MiB':>10} "
              f"{'shuffle w MiB':>14} {'shuffle r MiB':>14} {'spill mem/disk MiB':>19} {'GC s':>6}")
        by_step = defaultdict(list)
        for r in records:
            by_step[r.step].append(r)
        for index, (_, start, end) in enumerate(steps):
            group = by_step.get(index, [])
            wall = end - start
            task = sum(r.task_seconds for r in group)
            busy = f"{task / (wall * CORES):.0%}" if wall > 0 and group else ""
            print(f"{step_name(steps, index)[:58]:<58} {wall:>8,.1f} {len(group):>7} {task:>8,.0f} {busy:>5} "
                  f"{mib(sum(r.input_bytes for r in group)):>10} "
                  f"{mib(sum(r.shuffle_write for r in group)):>14} "
                  f"{mib(sum(r.shuffle_read for r in group)):>14} "
                  f"{mib(sum(r.spill_memory for r in group)) + '/' + mib(sum(r.spill_disk for r in group)):>19} "
                  f"{sum(r.gc_ms for r in group) / 1000:>6,.0f}")

    print(f"\n=== the {TOP_STAGES} longest stages")
    print(f"{'stage':>6} {'step':<40} {'wall s':>7} {'tasks':>6} {'median s':>9} {'max s':>7} "
          f"{'skew':>5} {'busy':>5} {'input MiB':>10} {'shuffle w MiB':>14} {'shuffle r MiB':>14} "
          f"{'spill disk MiB':>15}")
    for r in sorted(records, key=lambda r: -r.seconds)[:TOP_STAGES]:
        median = statistics.median(r.run_ms) / 1000 if r.run_ms else 0
        longest = max(r.run_ms) / 1000 if r.run_ms else 0
        busy = f"{r.task_seconds / (r.seconds * CORES):.0%}" if r.seconds else ""
        print(f"{r.stage_id:>6} {step_name(steps, r.step)[:40]:<40} {r.seconds:>7,.1f} {len(r.run_ms):>6} {median:>9,.1f} "
              f"{longest:>7,.1f} {r.skew:>5.1f} {busy:>5} {mib(r.input_bytes):>10} "
              f"{mib(r.shuffle_write):>14} {mib(r.shuffle_read):>14} {mib(r.spill_disk):>15}")

    print("\n=== data scanned, per step and table (Iceberg scan metrics; raw files: Spark's)")
    print(f"{'step':<44} {'table or source':<36} {'rows':>14} {'files read':>11} {'skipped':>8} {'MiB read':>10}")
    totals = defaultdict(lambda: defaultdict(int))
    for accumulator, (execution, label, metric) in scans.metric.items():
        index = innermost(steps, scans.started.get(execution, 0.0))
        totals[(index, label)][metric] += scans.value.get(accumulator, 0)
    for (index, label), m in sorted(totals.items()):
        if not any(m.values()):
            continue
        print(f"{step_name(steps, index)[:44]:<44} {label[:36]:<36} {m['rows']:>14,} {m['files']:>11,} "
              f"{m['skipped']:>8,} {mib(m['bytes']):>10}")

    skewed = [r for r in records if r.skew >= SKEW_RATIO and r.seconds >= SKEW_MIN_SECONDS]
    print(f"\n=== stages of {SKEW_MIN_SECONDS} s or more whose slowest task took {SKEW_RATIO:g} times "
          f"the median or longer: {len(skewed)}")
    for r in sorted(skewed, key=lambda r: -r.seconds):
        print(f"  stage {r.stage_id} ({step_name(steps, r.step)}): {r.seconds:,.1f} s, {len(r.run_ms)} tasks, "
              f"slowest {max(r.run_ms) / 1000:,.1f} s against median "
              f"{statistics.median(r.run_ms) / 1000:,.1f} s ({r.skew:.1f}x)")


if __name__ == "__main__":
    main()
