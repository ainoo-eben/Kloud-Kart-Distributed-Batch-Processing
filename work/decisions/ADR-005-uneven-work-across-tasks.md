# ADR-005: Fix uneven work only where it leaves cores idle or spills to disk

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Ainoo Ebenezer (Data Engineer)

## Context

Spark splits each stage into tasks, and a stage ends only when its slowest
task does. When one task holds far more work than the rest, the other cores
can sit idle waiting for it, or a task can run out of memory and spill to
disk. The brief asks how I dealt with uneven work across tasks.

The measurement harness reports every stage of 10 s or more whose slowest
task took 3 times the median or longer, with the share of time the 4 cores
were busy ([runtime report](../runtime_report.md), stages.txt in each run).
Across the measured runs it found four kinds of uneven work:

| Where | What the stage report shows | Cause |
|---|---|---|
| Reading the raw clickstream in a full rebuild (three scans) | Slowest task 80 to 150 times the median, but the cores 99 to 100% busy | The raw exports: 30 old-platform files, median 30.4 MiB and up to 34.7 MiB (693 MiB in all), next to 9,199 new-platform files with a median of 0.03 MiB ([script](../profiling/raw_file_sizes.py), [output](../results/profiling/raw_file_sizes_history.txt)). Each large file is read by one long task. |
| Writing one month's events in a month run | One task, 16.7 s, the cores 25% busy | Rows are grouped by month before writing (ADR-001), so a month went to one task |
| Counting the 108M event ids in a full rebuild | 15 tasks, 72.7 s, 828 MiB spilled to disk | Adaptive query execution merged the 824 MiB shuffle into partitions too large for a task's memory |
| Reading February's raw events in a month run | Slowest task 13.8 times the median, the cores 86% busy, a 10 s stage | February's largest day folder (16 February) holds 8.5 MiB, more than twice the next |

Nothing joins two large tables on a skewed key: the product catalogue (1,200
rows) and the list of repeated event ids are broadcast to every task, so
there is no skewed join to split.

- (+) **Assumptions:**

| Assumption | Verified? | How |
|---|---|---|
| A stage that is uneven but keeps all 4 cores busy costs no time | Yes | The raw scans ran at 99 to 100% busy across all measured runs (stages.txt in each run) |
| The raw files cannot be rewritten to even them out | Yes | The brief: the raw exports are evidence and are never modified |
| A large raw file splits only at row-group boundaries | Yes | 1 or 2 row groups per old-platform file ([script](../profiling/raw_file_sizes.py), [output](../results/profiling/raw_file_sizes_history.txt)) |

## Decision

I fix uneven work only where the stage report shows it costs time: cores
left idle, or a task spilling to disk. A long task among many short ones,
with the cores still busy, is left alone. Two fixes were made, each measured
on its own:

- **The month write** is split by adaptive query execution once a month
  exceeds 128 MiB of shuffled rows (Iceberg's
  `write.spark.advisory-partition-size-bytes`): February's write became four
  tasks and 9.9 s instead of one task and 16.7 s (tuning step 7).
- **The event-id count** uses a 16 MiB partition target in the events job:
  67 tasks, 26.3 s and no spill instead of 15 tasks, 72.7 s and 828 MiB on
  disk (tuning step 8).

## Alternatives considered

### Alternative A: Spread the raw rows evenly after reading them

- **How it would work:** repartition the raw events into equal partitions
  right after the read, before any other work.
- **Why it is attractive:** every later task would get the same amount of
  work.
- **Why rejected:** it adds a full shuffle of 108M rows, 9.1 GiB, to every
  full rebuild, to fix scans whose cores are already 99 to 100% busy. The long
  tasks overlap with the many short ones, so there is no idle time to win
  back.

### Alternative B: Split the large raw files into smaller reads

- **How it would work:** lower `spark.sql.files.maxPartitionBytes` so each
  old-platform file of about 30 MiB is read by more than one task.
- **Why it is attractive:** it shortens the longest tasks without a shuffle.
- **Why rejected:** a Parquet file splits only at row-group boundaries, and
  these files have 1 or 2 row groups each, so each could become at most two tasks;
  with the cores already busy, the stage would not end sooner. Rewriting the
  raw files is not allowed: they are evidence.

### Alternative C: Salt the keys or turn adaptive query execution off

- **How it would work:** add a random salt to the event id before counting,
  or disable AQE so the count keeps Spark's 200 partitions.
- **Why it is attractive:** both remove the spill in the count.
- **Why rejected:** the problem was partition size, not one hot key, so a
  smaller target fixes it with one setting. Turning AQE off removed the spill
  but cost a month run 43 s at the median (174.5 s against 217.4 s, alternated
  runs), because AQE merges the month run's many small shuffles.

## Consequences

- **What this buys:** about 7 s off every month run and about 46 s off every
  full rebuild, each traced to one stage, with no change to the results.
- **What this costs:** two settings to understand, kept next to the code that
  needs them: the table property in `jobs/lake_tables.py` and the events job's
  partition target in `jobs/build_events.py`. A month now has a few files
  instead of one (the events table went from 34 to 37 files at the time; the
  the category partitions added on 16 December later took it to 89 to 93, ADR-001).
- **What it costs the client if I am wrong:** runs slower than measured, not
  wrong numbers: none of these changes alters a row.
- **What would make me revisit this:** a stage report showing cores idle or
  spill in a new stage, for example the id count spilling again as the data
  grows, which a smaller partition target would answer.

## What this survives

- (+) **Evidence / tests run:** the stage reports of every measured run;
  tuning steps 7 and 8 and the AQE on and off runs in the
  [runtime report](../runtime_report.md). The rerun check confirms that the
  tables' contents did not change.
- (+) **Challenges it withstands:**
  - **"The raw scans are badly skewed":** they are uneven, but the cores stay
    busy, so evening them out would cost a shuffle and save nothing.
  - **Flash sales:** a two-hour window quadruples traffic, but the promotion
    job works on hourly counts (87,380 rows), so no task holds a sale's raw
    events.
- (+) **Where it is weakest:** the month write's split depends on adaptive
  query execution, so a run with AQE off goes back to one task per month.
