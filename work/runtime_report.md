# Runtime report

## Target

The brief sets two targets, both measured inside the provided containers with
their limits unchanged:

- A full rebuild of the curated history in under 20 minutes.
- One month reprocessed in under 3 minutes, without touching the other months.

It also asks where and why the analyst's Pandas script fails, with its peak
memory and the largest scale it survives. This report covers that baseline,
the Spark pipeline's untuned baseline, nine tuning steps (one rejected), the
AQE comparison, the file-layout experiments, a single-machine alternative run
at today's volume and at twice it, and whether the targets held.

## Method

- **Hardware / container spec:** Windows 11 host with 8 logical CPUs and
  31.7 GB of RAM, running Docker Desktop 29.9.2 (8 CPUs and 15.5 GB available
  to Docker). The baseline runs in the provided `pandas` service: image
  `quay.io/jupyter/pyspark-notebook:2026-07-13`, Python 3.13.14, pandas 2.2.3,
  pyarrow 24.0.0. I read its limits from the container's cgroup rather than
  trusting the compose file: 2 CPUs (`cpu.max` 200000/100000), 2,048 MiB of
  memory, no swap.
- **What was timed, from which event to which event:** from just before the
  Python process starts to the moment it exits, whether it finishes or is
  killed. The time includes interpreter start-up and imports. Peak memory is
  the container's cgroup peak (`memory.peak`), the figure the 2,048 MiB limit
  enforces. Out-of-memory kills are counted from the cgroup's `memory.events`,
  so a kill is recorded, not inferred from the exit code alone.
- **Runs, warm or cold, and which figure is reported:** one run per scale,
  one run at a time, with no other job running in the containers. The cache was
  not controlled: each dataset had been written or read shortly before, so its
  files were probably in the operating system's cache (warm). The figure
  reported is that single run.
- **How to reproduce:** generate a copy of the history at a given scale, then
  run the harness on it from the project root. In Git Bash, set
  `MSYS_NO_PATHCONV=1` first.

  ```bash
  docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/scale_0_03 --scale 0.03'
  docker compose --profile baseline run --rm --entrypoint bash pandas \
      /home/jovyan/work/measurement/measure_baseline.sh scale_0_03 0.03
  ```

  The harness is `work/measurement/measure_baseline.sh`. It runs the
  analyst's script unmodified and writes one folder per run under
  `work/results/baseline/`, indexed in
  [results/baseline/README.md](results/baseline/README.md).

### Spark pipeline

- **Hardware / container spec:** the same host. The pipeline runs in the
  provided `spark` service, same image, with Spark 4.1.2 in local mode and
  Iceberg 1.11.0. The harness reads the limits from the container's cgroup
  before every run and records them: 4 CPUs and 6,144 MiB of memory. The
  container also runs Jupyter, whose processes hold about 100 MiB; that memory
  counts against the same limit.
- **Spark settings:** Spark 4.1.2's defaults, read from the running session,
  except the session time zone (UTC, which the events job requires) and the
  driver's heap, 4 GB from the image's `spark-defaults.conf` until tuning
  step 4 set it to 3 GB on every command. So the untuned
  baseline runs with adaptive query execution (AQE) on, 200 shuffle partitions,
  partition coalescing and skew-join handling on, a 64 MiB advisory partition
  size, 128 MiB file splits and a 10 MiB broadcast threshold, on `local[*]`
  with 4 cores.
- **What was timed, from which event to which event:** from just before
  `spark-submit` starts to the moment it exits, including JVM start-up and
  session creation. Memory is sampled every 0.5 s, in two parts: process
  memory, which the kernel cannot free and which decides an out-of-memory
  kill, and the file cache, which the kernel frees when it needs room. The
  harness also counts out-of-memory kills during each run. Runs up to tuning
  step 2 recorded only the total of the two (see Caveats). Each step's start and end are logged by the pipeline itself, and
  `work/measurement/stage_report.py` matches Spark's event log to those steps:
  time, task time, shuffle, spill and the data each step scanned.
- **Runs, warm or cold, and which figure is reported:** three runs of each
  scenario, one at a time, with no other Spark job running. Each row names
  the commit it was measured from. The runs followed one another, so the source files were probably
  in the operating system's cache (warm). The table reports the median and the
  worst. With three runs, p95 by nearest rank is the worst run.
- **How to reproduce:** from the project root, in Git Bash:

  ```bash
  export MSYS_NO_PATHCONV=1
  docker compose exec -T -e KK_COMMIT="$(git describe --always --dirty)" spark \
      bash /home/jovyan/work/measurement/measure_spark.sh full_rebuild jobs/run_pipeline.py history
  docker compose exec -T -e KK_COMMIT="$(git describe --always --dirty)" spark \
      bash /home/jovyan/work/measurement/measure_spark.sh month_2026_02 jobs/run_pipeline.py history 2026-02
  ```

  Each run writes one folder under `work/results/spark/`.
- **Spark UI evidence:** every run's Spark event log is kept in the lake
  volume (`/home/jovyan/lake/spark-events`), named by the application id in
  the run's `summary.txt`. The history server opens it with every stage,
  task, shuffle and spill figure (`docker compose --profile history up -d
  spark-history`, then http://localhost:18080). Each run's `stages.txt` is
  the same event log read by `work/measurement/stage_report.py`, matched to
  the pipeline's steps; the stage, shuffle, spill and skew figures in this
  report come from those files.
  Screenshots from the history server of step 8's second full rebuild
  (1,104.7 s, application `local-1797351406466`), in
  `work/results/spark_ui/`:
  - [Jobs](results/spark_ui/1_jobs.png) and [all stages](results/spark_ui/2_stages.png),
    including the promotion job's 8-task stages (tuning step 6).
  - [Stage 55, reading the raw clickstream](results/spark_ui/3_stage55_raw_scan_skew.png):
    309 tasks, median 0.4 s, longest 34 s; the longest each read one
    old-platform file of about 1.5 million rows and 30 MiB (ADR-005).
  - [Stage 47, counting the 108M event ids](results/spark_ui/4_stage47_event_id_count.png):
    67 even tasks of 1 to 3 s with no spill, after tuning step 8.
  - [Stage 57, writing the curated events](results/spark_ui/5_stage57_month_write.png):
    9.1 GiB of shuffle read, split into 89 write tasks (tuning step 7).

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Pandas baseline, full history (scale 1.0) | 1 | Killed after 19.5 s | n/a (1 run) | n/a (1 run) | No: killed by the kernel for running out of memory before producing any result |
| Spark full rebuild, untuned, commit `5c42f97` (target 1,200 s) | 3 | 1,417.8 s | 1,474.8 s | 1,474.8 s | No: 18% over at the median |
| Spark one month (2026-02), untuned, commit `5c42f97` (target 180 s) | 3 | 280.1 s | 281.3 s | 281.3 s | No: 56% over at the median |
| Spark full rebuild, after tuning step 1, commit `9b4cf62` (target 1,200 s) | 3 | 1,052.4 s | 1,096.3 s | 1,096.3 s | Yes: 12% under at the median, 9% under at the worst |
| Spark one month (2026-02), after tuning step 1, commit `9b4cf62` (target 180 s) | 3 | 245.2 s | 264.2 s | 264.2 s | No: 36% over at the median |
| Spark full rebuild, after tuning step 2, commit `ffa96e5` (target 1,200 s) | 3 | 1,016.5 s | 1,034.7 s | 1,034.7 s | Yes: 15% under at the median, 14% under at the worst |
| Spark one month (2026-02), after tuning step 2, commit `ffa96e5` (target 180 s) | 3 | 213.0 s | 217.6 s | 217.6 s | No: 18% over at the median |
| Spark full rebuild, after tuning step 3, commit `a1e3b1f` (target 1,200 s) | 3 | 905.7 s | 956.0 s | 956.0 s | Yes: 25% under at the median, 20% under at the worst |
| Spark one month (2026-02), after tuning step 3, commit `a1e3b1f` (target 180 s) | 3 | 197.0 s | 214.8 s | 214.8 s | No: 9% over at the median |
| Spark full rebuild, after tuning step 4, commit `9b3b8b3` (target 1,200 s) | 3 | 914.8 s | 915.7 s | 915.7 s | Yes: 24% under at the median and at the worst |
| Spark one month (2026-02), after tuning step 4, commit `9b3b8b3` (target 180 s) | 3 | 198.3 s | 203.5 s | 203.5 s | No: 10% over at the median |
| Spark full rebuild, after tuning step 5, commit `7b1eba4` (target 1,200 s) | 3 | 1,058.6 s | 1,122.9 s | 1,122.9 s | Yes: 12% under at the median, 6% under at the worst |
| Spark one month (2026-02), after tuning step 5, commit `7b1eba4` (target 180 s) | 3 | 187.3 s | 203.0 s | 203.0 s | No: 4% over at the median |
| Spark full rebuild, after tuning step 6, commit `ceb4179` (target 1,200 s) | 3 | 1,193.4 s | 1,265.3 s | 1,265.3 s | Only at the median, 1% under; the worst run is 5% over |
| Spark one month (2026-02), after tuning step 6, commit `ceb4179` (target 180 s) | 3 | 191.1 s | 203.9 s | 203.9 s | No: 6% over at the median |
| Spark full rebuild, after tuning step 7, commit `e53838a` (target 1,200 s) | 3 | 1,233.6 s | 1,647.4 s | 1,647.4 s | No: 3% over at the median |
| Spark one month (2026-02), after tuning step 7, commit `e53838a` (target 180 s) | 3 | 174.5 s | 216.8 s | 216.8 s | Yes at the median, 3% under; the worst run is 20% over |
| Spark full rebuild, after tuning step 8, commit `c83e74e` (target 1,200 s) | 3 | 1,153.6 s | 1,515.4 s | 1,515.4 s | Yes at the median, 4% under; the worst run is 26% over |
| Spark one month (2026-02), after tuning step 8, commit `c83e74e` (target 180 s) | 3 | 246.1 s | 259.7 s | 259.7 s | No: 37% over at the median, on a loaded computer (see step 8) |
| Spark full rebuild at twice today's volume, step 8, commit `c83e74e` | 1 | 1,967.7 s | n/a (1 run) | n/a (1 run) | No: 64% over the 1,200 s target |
| DuckDB, the events part of a full rebuild, today's volume, commit `e53838a` | 3 | 319.0 s | 377.4 s | 377.4 s | No target of its own; Spark's same part takes 878.3 s |
| DuckDB, the events part of a full rebuild, twice today's volume, commit `c83e74e` | 3 | 364.6 s | 366.0 s | 366.0 s | No target of its own; Spark's same part takes 1,642.2 s |

Evidence: full rebuild runs
[1](results/spark/20261214T144332Z_baseline_full_rebuild_run1/summary.txt) (1,386.8 s),
[2](results/spark/20261214T150640Z_baseline_full_rebuild_run2/summary.txt) (1,474.8 s),
[3](results/spark/20261214T153117Z_baseline_full_rebuild_run3/summary.txt) (1,417.8 s);
month runs
[1](results/spark/20261214T142431Z_baseline_month_2026_02_run1/summary.txt) (280.1 s),
[2](results/spark/20261214T142912Z_baseline_month_2026_02_run2/summary.txt) (272.1 s),
[3](results/spark/20261214T143345Z_baseline_month_2026_02_run3/summary.txt) (281.3 s).
After tuning step 1: full rebuild runs
[1](results/spark/20261214T175225Z_quarantine_fix_full_rebuild_run1/summary.txt) (1,096.3 s),
[2](results/spark/20261214T181042Z_quarantine_fix_full_rebuild_run2/summary.txt) (1,052.4 s),
[3](results/spark/20261214T182816Z_quarantine_fix_full_rebuild_run3/summary.txt) (1,034.9 s);
month runs
[1](results/spark/20261214T184532Z_quarantine_fix_month_2026_02_run1/summary.txt) (264.2 s),
[2](results/spark/20261214T184958Z_quarantine_fix_month_2026_02_run2/summary.txt) (245.2 s),
[3](results/spark/20261214T185404Z_quarantine_fix_month_2026_02_run3/summary.txt) (237.0 s).
After tuning step 2: full rebuild runs
[1](results/spark/20261214T194633Z_hourly_measures_full_rebuild_run1/summary.txt) (1,034.7 s),
[2](results/spark/20261214T200349Z_hourly_measures_full_rebuild_run2/summary.txt) (1,007.6 s),
[3](results/spark/20261214T202038Z_hourly_measures_full_rebuild_run3/summary.txt) (1,016.5 s);
month runs
[1](results/spark/20261214T203735Z_hourly_measures_month_2026_02_run1/summary.txt) (217.6 s),
[2](results/spark/20261214T204114Z_hourly_measures_month_2026_02_run2/summary.txt) (207.0 s),
[3](results/spark/20261214T204442Z_hourly_measures_month_2026_02_run3/summary.txt) (213.0 s).
After tuning step 3: full rebuild runs
[1](results/spark/20261214T222900Z_unsorted_full_rebuild_run1/summary.txt) (956.0 s),
[2](results/spark/20261214T224458Z_unsorted_full_rebuild_run2/summary.txt) (905.7 s),
[3](results/spark/20261214T230005Z_unsorted_full_rebuild_run3/summary.txt) (898.2 s);
month runs
[1](results/spark/20261214T231504Z_unsorted_month_2026_02_run1/summary.txt) (197.0 s),
[2](results/spark/20261214T231822Z_unsorted_month_2026_02_run2/summary.txt) (214.8 s),
[3](results/spark/20261214T232158Z_unsorted_month_2026_02_run3/summary.txt) (194.1 s).
These were the first runs to record process memory: it peaked at 4,829–5,624
MiB, 79–92% of the limit, with Spark's 4 GB heap. No run was killed.
After tuning step 4: full rebuild runs
[1](results/spark/20261214T233332Z_heap_3g_full_rebuild_run1/summary.txt) (899.5 s),
[2](results/spark/20261214T234833Z_heap_3g_full_rebuild_run2/summary.txt) (914.8 s),
[3](results/spark/20261215T000349Z_heap_3g_full_rebuild_run3/summary.txt) (915.7 s);
month runs
[1](results/spark/20261215T001906Z_heap_3g_month_2026_02_run1/summary.txt) (198.3 s),
[2](results/spark/20261215T002226Z_heap_3g_month_2026_02_run2/summary.txt) (203.5 s),
[3](results/spark/20261215T002550Z_heap_3g_month_2026_02_run3/summary.txt) (192.8 s).
After tuning step 5: full rebuild runs
[7](results/spark/20261215T093141Z_hourly_counts_full_rebuild_run7/summary.txt) (978.4 s),
[8](results/spark/20261215T094801Z_hourly_counts_full_rebuild_run8/summary.txt) (1,058.6 s),
[9](results/spark/20261215T100541Z_hourly_counts_full_rebuild_run9/summary.txt) (1,122.9 s);
month runs
[4](results/spark/20261215T102425Z_hourly_counts_month_run4/summary.txt) (203.0 s),
[5](results/spark/20261215T102749Z_hourly_counts_month_run5/summary.txt) (187.3 s),
[6](results/spark/20261215T103058Z_hourly_counts_month_run6/summary.txt) (173.9 s).
Earlier runs of this step are not used (see Caveats).
After tuning step 6: full rebuild runs
[1](results/spark/20261215T104304Z_shuffle_8_full_rebuild_run1/summary.txt) (1,106.3 s),
[2](results/spark/20261215T110132Z_shuffle_8_full_rebuild_run2/summary.txt) (1,193.4 s),
[3](results/spark/20261215T112126Z_shuffle_8_full_rebuild_run3/summary.txt) (1,265.3 s);
month runs
[1](results/spark/20261215T114233Z_shuffle_8_month_run1/summary.txt) (176.6 s),
[2](results/spark/20261215T114530Z_shuffle_8_month_run2/summary.txt) (203.9 s),
[3](results/spark/20261215T114855Z_shuffle_8_month_run3/summary.txt) (191.1 s).
After tuning step 7: full rebuild runs
[1](results/spark/20261215T130030Z_step7_full_rebuild_run1/summary.txt) (1,186.4 s),
[2](results/spark/20261215T133827Z_step7_full_rebuild_run2/summary.txt) (1,233.6 s),
[3](results/spark/20261215T135903Z_step7_full_rebuild_run3/summary.txt) (1,647.4 s);
month runs
[1](results/spark/20261215T124026Z_step7_month_run1/summary.txt) (174.5 s),
[2](results/spark/20261215T124701Z_step7_month_run2/summary.txt) (172.8 s),
[3](results/spark/20261215T125313Z_step7_month_run3/summary.txt) (216.8 s).
After tuning step 8: full rebuild runs
[1](results/spark/20261215T154817Z_step8_full_rebuild_run1/summary.txt) (1,515.4 s),
[2](results/spark/20261215T161641Z_step8_full_rebuild_run2/summary.txt) (1,104.7 s),
[3](results/spark/20261215T163916Z_step8_full_rebuild_run3/summary.txt) (1,153.6 s);
month runs
[1](results/spark/20261215T161334Z_step8_month_run1/summary.txt) (185.7 s),
[2](results/spark/20261215T163508Z_step8_month_run2/summary.txt) (246.1 s),
[3](results/spark/20261215T165832Z_step8_month_run3/summary.txt) (259.7 s).
In the runs up to tuning step 2 the container's total memory reached the
6,144 MiB limit, but that total includes the file cache: an idle container
holds about 100 MiB of process memory and 1,100 MiB of cache. Those runs did
not record process memory on its own; from step 3 on, the harness records it
(64 to 75% of the limit in step 8's runs). No measured run was killed for
running out of memory.

### Pandas baseline: peak memory by scale

Scale is the share of the full two-year history the copy was generated with.

| Scale | Data on disk | Peak memory | Share of the limit | Result | Elapsed | Evidence |
|---|---|---|---|---|---|---|
| 0.01 | 55.7 MiB | 813 MiB | 39% | Survived | 24.7 s | [summary](results/baseline/20261212T124048Z_scale_0_01/summary.txt) |
| 0.02 | 79.7 MiB | 1,462 MiB | 71% | Survived | 32.5 s | [summary](results/baseline/20261212T124115Z_scale_0_02/summary.txt) |
| 0.025 | 91.0 MiB | 1,754 MiB | 85% | Survived | 34.6 s | [summary](results/baseline/20261212T124150Z_scale_0_025/summary.txt) |
| 0.03 | 102.2 MiB | 2,048 MiB | 100% | Killed, out of memory | 33.6 s | [summary](results/baseline/20261212T124227Z_scale_0_03/summary.txt) |
| 0.04 | 124.1 MiB | 2,048 MiB | 100% | Killed, out of memory | 35.3 s | [summary](results/baseline/20261212T124302Z_scale_0_04/summary.txt) |
| 1.0 | 2,057.1 MiB | 2,048 MiB | 100% | Killed, out of memory | 19.5 s | [summary](results/baseline/20261212T125412Z_scale_1_0/summary.txt) |

The largest scale the script survives is **0.025**, at 85% of the limit. It is
killed at **0.03**.

### Where and why the baseline fails

**Where.** On the full history the kernel killed the script after 19.5 s. Its
only output was the message that it had started reading the 9,229 clickstream
files, so it never reached the order exports. Memory rose steadily from 3 MiB to
2,024 MiB in 19.2 s, about 105 MiB per second, from the first second. I infer
from that shape that it died during the file-by-file read, before the files
were combined. The script prints nothing per file, so I cannot prove the exact
line.

**Why.** The run at scale 0.02 shows two stages. For the first 21.3 s, while
the script read the 9,198 clickstream files one by one, memory grew slowly,
from 94 MiB at 3 s to 181 MiB. In the next 9 seconds it jumped past
1,200 MiB (1,272 MiB at 28.9 s), and it peaked at 1,462 MiB. The script prints nothing between these stages, so
I matched them to the code by its order: after the read, it combines the
per-file tables into one, converts the timestamps and joins the product
catalogue, and each of those makes a full copy of the events. Three design choices in the script drive the memory use:

- It reads every column of every file, although it uses only a few.
- It holds text values as Python objects, which take far more space than in
  Parquet.
- It holds all the data at once, and makes copies on top of it.

Memory per MiB on disk grew with scale: 14.6 times at 0.01, 18.3 times at 0.02
and 19.3 times at 0.025.

**Would a bigger laptop do?** A straight line through the three surviving runs
fits them within 14 MiB: about 187 MiB plus 630 MiB for each 1% of the
history. Extended to the full history, that line gives about 62 GiB; at three
times today's volume, about 185 GiB. These two figures are extrapolations, not
measurements (see Caveats). They are far beyond an ordinary laptop. The memory
problem comes from how the script loads data, not only from the size of the
data.

### Spark baseline: where the time goes

Figures from the median full rebuild
([stages](results/spark/20261214T153117Z_baseline_full_rebuild_run3/stages.txt)),
whose pipeline steps took 1,401 s in all:

| Step | Time | Share | Read | Spill (memory / disk) |
|---|---|---|---|---|
| Curated events written | 671 s | 48% | 9,229 raw clickstream files, 1,963 MiB, 108M rows | 31,392 / 7,589 MiB |
| Events quarantine written | 438 s | 31% | the same 9,229 files twice: 18,458 files, 3,927 MiB | none |
| Promotion table: rules and margins of error | 109 s | 8% | curated events, 1,436 MiB | 5,860 / 286 MiB |
| Everything else (13 steps) | 183 s | 13% | | |

- **The two events steps take 79% of the rebuild.** The first removes
  duplicates across 108M rows and does not fit in memory: it spills 31 GB from
  memory, 7.6 GB of it to disk. The second rebuilds the same duplicate check
  from the raw files, reading all 9,229 of them twice.
- **The raw clickstream is many small files:** 9,229 files averaging about
  0.2 MiB each.
- **The cores are busy:** 94–95% of the run's time in all three runs, so the
  time is work being done, not waiting.
- **In a month run** the same pattern shows at a smaller size: the promotion
  table's margins of error take 104–113 s of 272–281 s, and the table is computed
  a second time when it is written.

## Before / after

One change at a time, each measured with three runs of each scenario (step 9,
rejected, with one). Before
is the median of the previous row's runs, after the median of the new runs;
step times are medians of the three runs' stage reports.

### Step 1: rank only the repeated copies of an event, once for both writes

Duplicate copies of an event are ranked to keep the first delivery
(ADR-002). Both the curated write and the quarantine write ranked all 108M
events by `event_id`, so each moved the full rows between tasks: 9–10 GB,
twice. Now a count by id finds the ids delivered more than once, only their
rows (about 860K) are ranked, and both writes reuse the result. The rule is
unchanged; the rerun check shows the same contents in every table
([output, commit `9b4cf62`](https://github.com/ainoo-eben/Kloud-Kart-Distributed-Batch-Processing/blob/9b4cf62/work/results/checks/rerun_check_history_2026_02.txt)).

| Query / stage | Before | After | Change |
|---|---|---|---|
| Full rebuild, median | 1,417.8 s | 1,052.4 s | −365.4 s (−26%) |
| Full rebuild, worst | 1,474.8 s | 1,096.3 s | −378.5 s (−26%) |
| Events quarantine written (full) | 437.6 s | 70.3 s | −367.3 s (−84%) |
| Raw clickstream files read by that step | 18,458 | 9,229 | −50% |
| Curated events written (full) | 672.2 s | 693.8 s | +21.6 s (+3%) |
| One month, median | 280.1 s | 245.2 s | −34.9 s (−12%) |
| One month, worst | 281.3 s | 264.2 s | −17.1 s (−6%) |
| Events quarantine written (month) | 30.3 s | 9.1 s | −21.2 s (−70%) |
| Curated events written (month) | 52.7 s | 66.4 s | +13.7 s (+26%) |

The curated step is slower, slightly in the full rebuild and clearly in a
month run: finding and ranking the repeated ids reads the raw files once more.
February is the month with the repeated deliveries, so its run also ranks
them all. Its largest cost is now the write into the
month-partitioned table, which moves 9.3 GB between tasks and spills about
7.7 GB to disk.

### Step 2: build the promotion table's hourly measures once per run

Most of the promotion table's "rules and margins of error" step was spent
building hourly totals, not measuring the placebo windows. The totals feed
both sides of every lift, the window's own day and its comparison days, so
Spark built them twice; and counting retail orders and all orders as two
distinct counts in one aggregation copied every order line three times. The
totals are now kept for the run, and orders are counted in two levels, one
row per order and hour first. Margins are still measured on every run
(ADR-003), and the rerun check shows the same contents in every table.

| Query / stage | Before | After | Change |
|---|---|---|---|
| Full rebuild, median | 1,052.4 s | 1,016.5 s | −35.9 s (−3%) |
| Full rebuild, worst | 1,096.3 s | 1,034.7 s | −61.6 s (−6%) |
| Rules and margins of error (full) | 105.3 s | 59.1 s | −46.2 s (−44%) |
| One month, median | 245.2 s | 213.0 s | −32.2 s (−13%) |
| One month, worst | 264.2 s | 217.6 s | −46.6 s (−18%) |
| Rules and margins of error (month) | 94.7 s | 57.6 s | −37.1 s (−39%) |
| Spill in that step (month, disk) | 121–286 MiB | 0 | none left |

### Step 3: stop sorting rows within each month when writing

Events and order lines were written sorted by time within each month
(ADR-001), so that a reader could skip data by time. Every data file turned
out to be a single Parquet row group, so its minimum and maximum times cover
the whole month whether the rows are sorted or not: the sort let no reader
skip anything, and it was the slowest part of every write. Rows are still
written one month per task, unsorted. The rerun check shows the same
contents in every table, and a month reprocess replaces only its month's
files ([output, commit `a1e3b1f`](https://github.com/ainoo-eben/Kloud-Kart-Distributed-Batch-Processing/blob/a1e3b1f/work/results/checks/rerun_check_history_2026_02.txt)). ADR-001
records the change.

This is also the first file-layout experiment: sorted against unsorted
files, with their size and the data read.

| Query / stage | Before | After | Change |
|---|---|---|---|
| Full rebuild, median | 1,016.5 s | 905.7 s | −110.8 s (−11%) |
| Full rebuild, worst | 1,034.7 s | 956.0 s | −78.7 s (−8%) |
| Curated events written (full) | 690.4 s | 593.3 s | −97.1 s (−14%) |
| One month, median | 213.0 s | 197.0 s | −16.0 s (−8%) |
| One month, worst | 217.6 s | 214.8 s | −2.8 s (−1%) |
| Curated events written (month) | 62.8 s | 54.1 s | −8.7 s (−14%) |
| Events table on disk (34 files each time) | 1,477,011,942 bytes | 1,784,666,684 bytes | +21% |
| Order lines table on disk (24 files each time) | 108,751,104 bytes | 115,451,284 bytes | +6% |
| Events read by the margins step | 2,817 MiB | 3,404 MiB | +21% |
| Rules and margins of error (month) | 57.6 s | 57.0 s | no measurable change |

Unsorted rows compress less well, so the tables are larger and a full read
scans 21% more bytes, but the steps that read them took no measurably longer.

### Step 4: a 3 GB heap instead of 4 GB

The provided `spark-defaults.conf` gives Spark a 4 GB heap. In the 6 GB
container that left too little room for the JVM's memory outside the heap,
the Python driver and Jupyter: with process memory measured, a full rebuild
reached 91% of the limit, a month run 92%, and a rerun check, which runs two pipelines in one
Spark process, 97% before the kernel killed it (two of four rerun checks
were killed). Every documented command now passes `--driver-memory 3g`, the
pipeline refuses a larger heap, and `spark-defaults.conf` stays unmodified.

| Query / stage | Before | After | Change |
|---|---|---|---|
| Peak process memory, full rebuild (worst run) | 5,582 MiB (91%) | 4,733 MiB (77%) | −849 MiB |
| Peak process memory, month (worst run) | 5,624 MiB (92%) | 4,494 MiB (73%) | −1,130 MiB |
| Out-of-memory kills in the six runs | 0 | 0 | none |
| Rerun check, peak process memory | 5,985 MiB (97%), killed | 4,983 MiB (81%), passed | −1,002 MiB |
| Full rebuild, median | 905.7 s | 914.8 s | +9.1 s (+1%) |
| Full rebuild, worst | 956.0 s | 915.7 s | −40.3 s (−4%) |
| One month, median | 197.0 s | 198.3 s | +1.3 s (+1%) |
| One month, worst | 214.8 s | 203.5 s | −11.3 s (−5%) |
| Curated events written (full), spill memory / disk | 12,096 / 1,117 MiB | 11,839 / 1,117 MiB | no measurable change |

The smaller heap costs no measurable time: the medians moved by about 1%,
within the run-to-run spread, and the worst runs were faster. It leaves
about 1.4 GB of the limit free in the heaviest run instead of 0.5 GB.

### Step 5: keep the hourly shopper counts in their own table

The promotion table counts views, cart adds and purchases per category and
clock hour. It counted them from all 107M curated events on every run, a
month run included. The events job now writes those counts to
`lake.curated.hourly_shopper_counts` (87,380 rows), partitioned by month like
the events and published with them, so a month run counts only its own
month; the promotion table reads the counts instead of the events. The events
job stops before publishing unless the counts add up to the curated events
they summarise (96,566,037), and the promotion job stops if the counts miss a
month the events have. The promotion table's contents are unchanged, and the
rerun check passed with the new table included
([output, commit `7b1eba4`](https://github.com/ainoo-eben/Kloud-Kart-Distributed-Batch-Processing/blob/7b1eba4/work/results/checks/rerun_check_history_2026_02.txt)). ADR-001 records
the table.

| Query / stage | Before | After | Change |
|---|---|---|---|
| Rules and margins of error (month) | 58.2 s | 32.7 s | −25.5 s (−44%) |
| Hourly shopper counts written (month, new step) | none | 3.1 s | +3.1 s |
| Rules and margins of error (full) | 57.3 s | 30.1 s | −27.2 s (−47%) |
| Hourly shopper counts written (full, new step) | none | 35.2 s | +35.2 s |
| Events reconciled (full; now also checks the counts) | 17.2 s | 22.5 s | +5.3 s |
| One month, median | 198.3 s | 187.3 s | −11.0 s (−6%) |
| One month, worst | 203.5 s | 203.0 s | −0.5 s (0%) |
| Full rebuild, median | 914.8 s | 1,058.6 s | +143.8 s (+16%) |
| Full rebuild, worst | 915.7 s | 1,122.9 s | +207.2 s (+23%) |
| Curated events written (full; code unchanged) | 585.9 s | 682.1 s | +96.2 s (+16%) |
| Curated order lines written (full; code unchanged) | 48.8 s | 59.7 s | +10.9 s (+22%) |

The steps this change touches add up to what was expected: about 22 s saved
in a month run and about 13 s added to a full rebuild. The totals moved more
than that because the computer was slower on 15 December than on 14
December: steps whose code did not change took 10 to 22% longer in the full
rebuilds, and the curated events step grew from run to run (629, 682 and
759 s). The month run's own steps changed little (curated events 54.9 s to
57.7 s), so its median fell by 11 s rather than 22 s. On these runs the month
target is still missed, by 7 s.

### Step 6: 8 shuffle partitions for the promotion job

Spark splits every shuffle into 200 partitions by default. The promotion
job's largest shuffle is about 240 MiB, so most of those partitions were
nearly empty. The promotion job now sets 8, two per core, and restores the
default when it finishes; the events job keeps 200 because it moves about
10 GB in a full rebuild. The promotion table's contents are unchanged (same
fingerprint over every column but the run id). I expected a small saving:
the stage reports of step 5 show the 200-task stages cost about 15 s of task
time in all, and most of the promotion write's time is real work, the
per-promotion detail recomputed from the order lines and purchase events.

| Query / stage | Before | After | Change |
|---|---|---|---|
| Rules and margins of error (month) | 32.7 s | 27.7 s | −5.0 s (−15%) |
| Promotion table written (month) | 29.4 s | 27.8 s | −1.6 s (−5%) |
| Rules and margins of error (full) | 30.1 s | 25.1 s | −5.0 s (−17%) |
| Promotion table written (full) | 29.6 s | 25.5 s | −4.1 s (−14%) |
| One month, median | 187.3 s | 191.1 s | +3.8 s (+2%) |
| One month, worst | 203.0 s | 203.9 s | +0.9 s (0%) |
| Full rebuild, median | 1,058.6 s | 1,193.4 s | +134.8 s (+13%) |
| Full rebuild, worst | 1,122.9 s | 1,265.3 s | +142.4 s (+13%) |
| Curated events written (full; code unchanged) | 682.1 s | 806.9 s | +124.8 s (+18%) |
| Curated events written (month; code unchanged) | 57.7 s | 63.9 s | +6.2 s (+11%) |

The two steps this change touches saved 6.6 s in a month run and 9.1 s in a
full rebuild, as expected. The totals went the other way because the steps
it does not touch kept slowing down (see Caveats): the curated events step
alone grew by 125 s in the full rebuilds. On these runs the full rebuild
meets its target only at the median, and the month target is missed by 11 s.

### Step 7: split a large month's write across tasks

The events and order lines tables group rows by month before writing
(ADR-001), and each month went to one write task. In a month run that is one
task for the whole month: in step 6's month runs, February's write was a
single 16.7 s task while three of the four cores waited (25% busy). Both
tables now carry Iceberg's `write.spark.advisory-partition-size-bytes` of
128 MiB, so adaptive query execution splits a month larger than that across
several write tasks; rows stay grouped by month. The property is metadata
only. The month runs were alternated with the AQE-off runs below, so both
sets saw the same machine.

| Query / stage | Before | After | Change |
|---|---|---|---|
| February's events write stage (month) | 1 task, 16.7 s, cores 25% busy | 4 tasks, 9.9 s, 82% busy | −6.8 s |
| Curated events written (month) | 63.9 s | 60.6 s | −3.3 s (−5%) |
| One month, median | 191.1 s | 174.5 s | −16.6 s (−9%) |
| One month, worst | 203.9 s | 216.8 s | +12.9 s (+6%) |
| Full rebuild, median | 1,193.4 s | 1,233.6 s | +40.2 s (+3%) |
| Full rebuild, worst | 1,265.3 s | 1,647.4 s | +382.1 s (+30%) |
| Curated events written (full) | 806.9 s | 805.0 s | no measurable change |
| Events table, data files | 34 | 37 | +3 |

The write stage the change touches saved 6.8 s; the month median fell by
16.6 s, more than that, because two of the three runs found the computer
faster. The month target is met at the median (174.5 s) and missed in the
third run. The third full rebuild needed 6,146 s of task time for the same
work that took 4,409 s in the first (see Caveats, host load); the full
rebuild's own steps did not change.

### Adaptive query execution on and off

Every run above has AQE on, Spark's default. To measure what it does, the
step 7 month runs were alternated with month runs with
`spark.sql.adaptive.enabled=false` (same commit, set with the harness's
`KK_SPARK_CONF`), and one full rebuild with AQE off ran between step 7's
first and second.

| Query / stage | AQE on | AQE off | Change with AQE off |
|---|---|---|---|
| One month, median of 3 (alternated) | 174.5 s | 217.4 s | +42.9 s (+25%) |
| One month, worst | 216.8 s | 217.9 s | +1.1 s |
| Curated events written (month) | 60.6 s | 72.5 s | +11.9 s |
| Curated order lines written (month) | 9.5 s | 13.5 s | +4.0 s |
| Full rebuild, one run each, back to back | 1,186.4 s | 1,087.6 s | −98.8 s (−8%) |
| Counting the 108M event ids (full) | 15 tasks, 72.7 s, 828 MiB spilled to disk | 200 tasks, 25.3 s, no spill | −47.4 s |

In a month run AQE helps: most shuffles are small, and it merges Spark's 200
default partitions into a few, so tasks are not spent on nearly empty
partitions. In the full rebuild it cost time in one stage: it merged the
count of 108M event ids (824 MiB of shuffle) into 15 partitions of about
55 MiB, whose counts did not fit in a task's memory and spilled to disk. The
rest of the full rebuild's difference is in stages AQE does not change
(the raw scans), so it is the computer's speed, not AQE. Step 8 keeps AQE on
and fixes that one stage.

Evidence: AQE-off month runs
[1](results/spark/20261215T124321Z_aqe_off_month_run1/summary.txt) (217.9 s),
[2](results/spark/20261215T124955Z_aqe_off_month_run2/summary.txt) (197.3 s),
[3](results/spark/20261215T125651Z_aqe_off_month_run3/summary.txt) (217.4 s);
AQE-off full rebuild
[1](results/spark/20261215T132017Z_aqe_off_full_rebuild_run1/stages.txt) (1,087.6 s),
against step 7's first full rebuild
([stages](results/spark/20261215T130030Z_step7_full_rebuild_run1/stages.txt)).

### Step 8: keep the event-id count in memory

The AQE comparison above showed one stage where AQE cost time: the count of
108M event ids that finds repeated deliveries (ADR-002). AQE merges small
shuffle partitions up to a 64 MiB target by default; it merged this 824 MiB
shuffle into 15 partitions, and their counts spilled to disk. The events job
now sets the target to 16 MiB while it runs and restores the default when it
ends, so the same shuffle becomes 67 partitions. AQE stays on, for the month
run's sake.

| Query / stage | Before | After | Change |
|---|---|---|---|
| Counting the 108M event ids (full), median | 15 tasks, 72.7 s, 828 MiB spilled to disk | 67 tasks, 26.3 s, no spill | −46.4 s (−64%) |
| Spill in the curated events step (full), memory / disk | 11,839 / 1,117 MiB | 3,199 / 289 MiB | −8,640 / −828 MiB |
| Curated events written (full) | 805.0 s | 719.8 s | −85.2 s (−11%) |
| Full rebuild, median | 1,233.6 s | 1,153.6 s | −80.0 s (−6%) |
| Full rebuild, worst | 1,647.4 s | 1,515.4 s | −132.0 s (−8%) |
| One month, median | 174.5 s | 246.1 s | +71.6 s (+41%) |
| One month, worst | 216.8 s | 259.7 s | +42.9 s (+20%) |

The change the stage report can attribute to step 8 is the 46 s in the
count; the rest of the curated events step's 85 s is the computer's speed.
The month runs did not get slower because of step 8: a month's id count is
small and its plan is unchanged. They ran while other applications were
using the computer (Windows showed its processors 51 to 80% busy with Spark
using half of them), and their task time for the same work grew from run to
run: 501, 694 and 739 s, against 485 to 496 s in step 7's two faster month
runs. The first full rebuild ran under the same load (5,597 s of task time
against 4,111 and 4,222 s in the other two).

### Step 9, rejected: read the raw clickstream once per run

A full rebuild reads the 9,229 raw clickstream files about six times: to
count the event ids, to rank the repeated ones, for the curated and the
quarantine writes, and twice in the reconciliation counts. Step 9 kept the
checked raw rows on local disk for the run (Spark's `DISK_ONLY` cache, since
they do not fit in the heap), so the raw files were read once
(commit `5d69095`). The rerun check passed with it
([output, commit `6b7bfd8`](https://github.com/ainoo-eben/Kloud-Kart-Distributed-Batch-Processing/blob/6b7bfd8/work/results/checks/rerun_check_history_2026_02.txt)). It was measured
with one full rebuild and one month run, then reverted (commit `b2e50ae`):

| Query / stage | Step 8 | Step 9 | Change |
|---|---|---|---|
| First read of the raw files, which now also writes the 5.3 GB copy (full) | 137–243 s | 490.9 s | +248 to +354 s |
| The later reads, from the copy (full) | about 445 s | about 255 s | about −190 s |
| Quarantine written (full) | 96.4 s | 10.1 s | −86.3 s |
| Curated events written (full) | 719.8 s | 1,008.9 s | +289.1 s (+40%) |
| Full rebuild | 1,153.6 s (median) | 1,313.6 s (one run) | +160.0 s |
| Curated events written (month) | 60.6 s (step 7) | 92.1 s | +31.5 s |
| One month | 174.5 s (step 7, median) | 246.7 s (one run) | +72.2 s |

Writing Spark's cache to disk cost more than the reads it saved. The
computer was also busy during these two runs (Windows showed its processors
55 to 67% busy, with Spark using half), which inflates the totals, but the
first stage alone more than doubled. The remaining four runs were not taken.
The rerun check ran on step 9's code; step 9 changed only how the events
job reads, not how any table is written, so it also covers step 8's writes.

Evidence: [full rebuild](results/spark/20261216T093124Z_step9_full_rebuild_run1/stages.txt),
[month run](results/spark/20261216T095319Z_step9_month_run1/stages.txt).

## File-layout experiments

Step 3 compared sorted and unsorted files. The other layout choices were
measured with `work/measurement/layout_experiments.py`
([stages](results/spark/20261215T142632Z_layout_experiments/stages.txt),
[output](results/spark/20261215T142632Z_layout_experiments/stdout.txt)). It
copies the 107.5M curated events into one table per layout, changing one
setting from the curated table's layout (ADR-001), and runs two queries
three times each: the hourly shopper counts for one month (2026-02), what a
month run counts, and the same counts over all months, what a full rebuild
counts. Times are medians of the three runs; data read is from Iceberg's
scan metrics in the event log. The copies were dropped afterwards.

| Layout | Data files | On disk | Write | One month | One month read | All months | All months read |
|---|---|---|---|---|---|---|---|
| Curated: month partitions, zstd, 128 MiB target | 37 | 1,787 MB | 392 s | 3.1 s | 1 file, 71 MiB | 40.6 s | 1,704 MiB |
| File size: 8 MiB target | 310 | 1,753 MB | 447 s | 2.9 s | 13 files, 70 MiB | 40.3 s | 1,672 MiB |
| Compression: snappy | 52 | 2,440 MB | 477 s | 2.5 s | 2 files, 98 MiB | 41.2 s | 2,327 MiB |
| Compression: gzip | 37 | 1,775 MB | 552 s | 3.1 s | 1 file, 71 MiB | 40.8 s | 1,692 MiB |
| Partitioning: by day | 732 | 1,658 MB | 517 s | 2.8 s | 28 files, 66 MiB | 43.3 s | 1,582 MiB |
| Partitioning: none | 85 | 1,767 MB | 380 s | 5.9 s | 5 files, 81 MiB | 53.0 s | 1,685 MiB |

- **Partitioning by month is what makes a month cheap.** Without it, a
  one-month query reads 5 files instead of 1 and takes about twice as long;
  the full-history query was slower too.
- **More, smaller files did not pay.** An 8 MiB target gives 310 files and
  day partitions 732; their writes took 14% and 32% longer and a full scan
  was no faster, while a month read saved at most 0.3 s.
- **zstd stays.** snappy stores and reads 37% more bytes; it answered the
  month query 0.6 s faster but the full scan no faster, and its write took
  22% longer. gzip is the same size as zstd and writes 41% slower.

The curated layout is kept. ADR-001 records the results.

## Single machine against Spark, today, at twice and at three times the volume

The brief asks whether Kloud Kart needs distributed processing at today's
volume and at triple it, tested against a single-machine alternative that is
actually run. I ran DuckDB 1.5.6, a single-process columnar engine, pinned and
installed into the lake volume, inside the same `spark` container with the
same limits: 4 CPUs and 6 GB, with DuckDB's own memory limit at 4 GB.

- **What it runs:** `work/measurement/single_machine_events.py` does the
  events part of a full rebuild, the part that takes 76% of Spark's full
  rebuild (878.3 of 1,153.6 s at step 8): read both clickstream platforms,
  apply the same rules as the Spark job (event types, price units, anonymous
  shoppers, the catalogue join, the rejection reasons and the first-delivery
  rule), write the curated events partitioned by month, the hourly shopper
  counts and the quarantine, and reconcile. It writes plain Parquet, allowed
  for experiments; what Adwoa queries stays in Iceberg.
- **Same result:** `work/checks/single_machine_agreement.py` compares its
  output with the curated Iceberg tables: row counts and a hash over every
  column for the events and hourly counts, and the count per reason for the
  quarantine. Both volumes give the same rows
  ([today](results/checks/single_machine_agreement_history.txt),
  [twice today](results/checks/single_machine_agreement_scale_2_0.txt)).
- **Twice today's volume:** the generator stops at scale 2.0, so twice is the
  largest history it can produce (`--scale 2.0`, the same cohort): 216.0M raw
  events in 9,253 files, against 107.9M in 9,229.
- **Spark's comparable part** is the events job's four steps: curated events,
  hourly counts, quarantine and reconciliation (medians of step 8's three
  runs today; the one run at twice the volume).

| Volume | Raw events | DuckDB, median of 3 | DuckDB peak process memory | Spark, events job | Spark, full rebuild | Spark peak process memory |
|---|---|---|---|---|---|---|
| Today (scale 1.0) | 107.9M | 319.0 s | 4,122–4,360 MiB (67–70%) | 878.3 s | 1,153.6 s | 4,574–4,666 MiB (74–75%) |
| Twice today (scale 2.0) | 216.0M | 364.6 s | 4,214–4,249 MiB (68–69%) | 1,642.2 s | 1,967.7 s | 4,667 MiB (75%) |
| Three times today (DuckDB measured, Spark projected) | 323.9M | 684.2 s in 1 of 3 runs; 2 ran out of memory | 5,337 MiB (86%) in the run that finished | about 2,410 s, projected | about 2,780 s, projected | not measured |

Evidence: DuckDB today
[1](results/spark/20261215T152735Z_duckdb_history_run1/summary.txt),
[2](results/spark/20261215T153256Z_duckdb_history_run2/summary.txt),
[3](results/spark/20261215T153915Z_duckdb_history_run3/summary.txt);
DuckDB at twice
[1](results/spark/20261215T174332Z_duckdb_scale_2_0_run1/summary.txt),
[2](results/spark/20261215T174936Z_duckdb_scale_2_0_run2/summary.txt),
[3](results/spark/20261215T175542Z_duckdb_scale_2_0_run3/summary.txt);
Spark at twice
[1](results/spark/20261215T171042Z_scale_2_0_full_rebuild/stages.txt).
The three DuckDB summaries of today's volume say PUBLISHED: they were
recorded before the harness learned to report a DuckDB run as FINISHED, as
it publishes nothing.

- **On the same hardware, one process is faster:** DuckDB did the events work
  2.8 times faster than Spark today and 4.5 times faster at twice the volume,
  with identical rows.
- **Neither ran out of memory today or at twice the volume.** Both engines
  spill to disk instead: Spark's events step spilled 3,199 MiB in memory and
  289 MiB to disk today, 16,970 and 1,145 MiB at twice the volume.
- **Spark on this machine stops meeting the full-rebuild target as the
  volume grows:** 1,967.7 s at twice today's volume, 64% over 1,200 s.
- **Three times today, DuckDB measured:** the generator cannot produce it,
  so the script reads today's history and the twice-today copy as one input
  (`history+scale_2_0`), each event id prefixed with one digit for its
  dataset so every row stays distinct. The run that finished did exactly the
  two histories' work: 323,925,352 rows read, 322,632,715 curated and
  1,292,637 repeated deliveries, each the sum of the two single runs, with 0
  unexplained. Three runs on 16 December (commit `85579ee`, script changed):
  [1](results/spark/20261216T224512Z_duckdb_triple_short_ids_run1/summary.txt)
  finished in 684.2 s at 86% of the memory limit;
  [2](results/spark/20261216T225637Z_duckdb_triple_short_ids_run2/stderr_tail.txt)
  and [3](results/spark/20261216T225835Z_duckdb_triple_short_ids_run3/stderr_tail.txt)
  stopped after 104 and 140 s, out of DuckDB's own 4 GB memory limit while
  grouping the 324M event ids to find repeated deliveries (the container
  killed nothing). Before them, three runs with the dataset's name as the
  prefix
  ([1](results/spark/20261216T223808Z_duckdb_triple_run1/stderr_tail.txt),
  [2](results/spark/20261216T224022Z_duckdb_triple_run2/stderr_tail.txt),
  [3](results/spark/20261216T224223Z_duckdb_triple_run3/stderr_tail.txt))
  all ran out at the same step: ids of 18 to 20 characters no longer fit
  DuckDB's 12-byte inline strings.
- **The projection was wrong:** a straight line through today and twice
  today gave about 410 s and flat memory; the finished run took 684.2 s, 67%
  more, and memory rose from 69% to 86%. At three times, this machine's memory,
  not its speed, is what runs out. Spark at three times was not run; its
  projection comes from the same kind of line, so I read it as a lower
  bound.
- **Not compared:** the order lines, Finance's corrections and the promotion
  table, 24% of Spark's full rebuild, were not rebuilt in DuckDB, and a month
  run was not measured at twice the volume.

ADR-004 draws the conclusion for Nana's question.

## Did the targets hold

| Target | Measured | Held? |
|---|---|---|
| Full rebuild under 20 minutes (1,200 s) | 1,153.6 s, median of step 8's three runs; worst 1,515.4 s on a loaded computer; **1,114.8 s, median of three runs of the final code** (below), worst 1,371.9 s | **Yes, at the median: by 4% at step 8, by 7% on the final code.** The fastest medians were 905.7 s and 914.8 s (steps 3 and 4, 14 December); the same code ran slower on 15 December (Caveats). |
| One month under 3 minutes (180 s) | 174.5 s, median of step 7's three runs, alternated with other runs on a quieter computer; 246.1 s in step 8's runs, on a loaded computer; **165.9 s, median of three runs of the final code** (below) | **Yes on a quiet computer: by 8% on the final code, all three runs under; no when other applications use it.** Step 8 does not change a month run's slow stages; the month runs of step 8 needed up to 52% more task time for the same work. |
| A month reprocess touches no other month | The rerun check: 2026-02's files replaced, every other month's files kept | **Yes** ([output](results/checks/rerun_check_history_2026_02.txt)) |
| At twice today's volume | Full rebuild 1,967.7 s, one run | **No**, on this machine with Spark |

Both of today's targets hold, with little margin, on the lab machine when
little else is running on it. At larger volumes Spark on this machine does
not hold the full-rebuild target; ADR-004 covers what that means.

**Rechecked on the final code.** The code measured above changed twice
afterwards: Phase 8 added the category to the events layout, and Phase 10
added the column contract, which reads every export file's footer before the
first row (1.2 to 4.7 s over the 9,255 history files, timed on their own in
the container). One full rebuild of
the final code, on the maintained lake, took
[961.0 s](results/spark/20261216T194626Z_phase10_full_rebuild/summary.txt)
(commit `a08cdc4`): 20% under the limit, with every step published and nothing
unexplained, process memory at most 76% of the limit and no kill. Its curated
events step took 614 s. It was one run on a quiet computer, so the full
rebuild was then measured three times on the final code (commit `a6cd20f`,
17 December):
[1,371.9 s](results/spark/20261217T110531Z_final_full_rebuild_run1/summary.txt),
[1,066.4 s](results/spark/20261217T112825Z_final_full_rebuild_run2/summary.txt) and
[1,114.8 s](results/spark/20261217T114613Z_final_full_rebuild_run3/summary.txt).
The median, 1,114.8 s, is 7% under the limit; every run published every step
with nothing unexplained, process memory at most 76%, no kill. Run 1 is 14%
over, and its extra time is in one step: curated events took 958 s against
715 and 698 s, the same work. That step reads every raw clickstream file;
run 1 was the first job after the containers restarted, so likely none of
those files was in the file cache, and the laptop was in use during it. Both
are likely causes, not measured ones. The 961.0 s run was faster than all
three: the target holds on the final code, with a small margin that a busy
or freshly restarted machine can use up.

The month target was measured again on the final code (commit `85579ee`),
three runs of 2026-02 in a row on a quiet computer:
[171.3 s](results/spark/20261216T222934Z_final_month_run1/summary.txt),
[165.9 s](results/spark/20261216T223226Z_final_month_run2/summary.txt) and
[164.0 s](results/spark/20261216T223513Z_final_month_run3/summary.txt).
The median, 165.9 s, is 8% under the limit, and the slowest run 5% under;
every step published, process memory at most 61% of the limit, no kill.
On a computer busy with other applications the month still runs over, as
step 8's runs showed.

## Phase 8: the two requirement changes

On 16 December, commit `f4e39f5`, the history was changed in place: the
events table also partitioned by category for the last 90 days, and a
correction reason on every corrected order line (ADR-001 and ADR-002, Phase 8
revisions). Each step ran through the harness, one at a time, with sleep
turned off:

| Step | Elapsed | Result |
|---|---|---|
| [Fill the reason on the 1,884 corrected lines](results/spark/20261216T103408Z_add_correction_reasons/summary.txt) | 22.8 s | 1,884 lines with Finance's reason; 0 without; 0 reasons on lines not corrected |
| [Reprocess 2026-07](results/spark/20261216T103431Z_phase8_month_2026_07/summary.txt) | 165.0 s | published, nothing unexplained |
| [Reprocess 2026-08](results/spark/20261216T103717Z_phase8_month_2026_08/summary.txt) | 165.3 s | published, nothing unexplained |
| [Reprocess 2026-09](results/spark/20261216T104004Z_phase8_month_2026_09/summary.txt) | 169.0 s | published, nothing unexplained |
| [Reprocess 2026-10](results/spark/20261216T104254Z_phase8_month_2026_10/summary.txt) (470 events) | 114.6 s | published, nothing unexplained |

Every month run wrote the new layout and stayed inside the 3-minute target;
these are single runs of different months, so they add to the month
target's evidence but do not replace its medians. Peak process memory was
69% of the limit.

The [history check](results/checks/history_untouched_history.txt) compared
every data file before and after: all months not reprocessed keep every
file they had, and in `main`'s lineage the only data files removed are the
four reprocessed months'.

The tables are now written differently, so the
[rerun check](results/checks/rerun_check_history_2026_02.txt) ran again
afterwards, on the same commit, and passed:
- **Full rerun:** left every table's contents identical. That includes the
  reasons the one-off job had filled, so the pipeline now produces them on
  its own.
- **Reprocess of 2026-02:** replaced only that month's files.

That full rerun rewrote every month in the new layout. The history check
above was taken before it.

All 1,884 corrected lines are in 2026-03, the only month where a month run
rewrites the lines and then applies Finance's corrections to them with
merge-on-read. I reprocessed that month on its own
([run](results/spark/20261216T115051Z_phase8_month_2026_03/summary.txt)):
- **Time:** 162.0 s.
- **Reconciliation:** it published with nothing unexplained.
- **Count afterwards** ([output](results/checks/march_reprocess_reasons_history.txt)):
  - 1,884 lines carry a reason, and all 1,884 are Finance's applied corrections;
  - no line has a reason without a correction;
  - no correction is missing its reason or its amount.
- **Files the month now holds:**
  - a data file with the month's lines;
  - a data file with the 1,884 corrected lines;
  - a delete file marking their old copies as replaced.

### The questions on the last 90 days, before and after

[`measurement/ninety_day_queries.py`](measurement/ninety_day_queries.py) runs
four of Adwoa's kinds of question over 3 July to 1 October 2026, three times
each. Below, runs 2 and 3 (run 1 includes warming up), and the data each
read, from Iceberg's scan metrics
([before](results/spark/20261216T102317Z_ninety_day_before/stages.txt),
[after](results/spark/20261216T104506Z_ninety_day_after/stages.txt)):

| Question | Before: wall s | Before: files, MiB read | After: wall s | After: files, MiB read |
|---|---|---|---|---|
| Every category, by day | 2.3, 2.2 | 17, 258 | 2.3, 1.8 | 21, 258 |
| One category (Fashion), by day and device | 1.3, 1.2 | 17, 258 | 0.9, 0.9 | 4, 78 |
| One category on one day, by hour | 0.5, 0.3 | 3, 58 | 0.4, 0.4 | 1, 26 |
| Orders, every category by day | 1.4, 1.2 | 3, 17 | 1.8, 1.3 | 3, 17 |

- A question about one category now reads 70% less data (78 MiB instead of
  258 MiB) because Iceberg skips the other categories' files from metadata.
  One category on one day reads 55% less.
- A question across every category reads the same data, as expected: it
  needs every category.
- At today's volume the time saved is a few tenths of a second; reading
  258 MiB already takes about 2 s. The saving in data read grows with the
  volume, and so does the time it saves.
- The order lines were not re-laid out, so the orders question is unchanged;
  its 1.4 s to 1.8 s difference is run-to-run variation.
- Both summaries say `PUBLISHED`: the harness labels every Spark run that
  exits with code 0 that way, but these query runs write nothing.

## Phase 9: table maintenance

On 16 December `jobs/maintain_tables.py` ran on the history tables for the
first time, inside `checks/maintenance_check.py`. The check records every
table's contents, applies maintenance, then verifies (ADR-001, Phase 9
revision).

| Table | On disk before | Compacted | Snapshots expired, kept | Orphan files deleted | On disk after | Time |
|---|---|---|---|---|---|---|
| events | 84,490 MiB | 19 partitions of 2 or 3 files, into 1 each | 104, 22 | 348 | 2,258 MiB | 154 s |
| order_lines | 6,029 MiB | March's 2 data files and delete file, into 1 data file | 204, 7 | 499 | 157 MiB | 12 s |
| quarantine | 1,779 MiB | nothing to do | 205, 6 | 678 | 73 MiB | 6 s |
| promotion_performance | 109 MiB | 8 files into 1 | 96, 4 | 303 | 14 MiB | 5 s |
| reconciliation | 76 MiB | 1,435 files into 1 | 349, 11 | 262 | 37 MiB | 12 s |
| finance_corrections | 35 MiB | nothing to do | 102, 3 | 317 | 11 MiB | 6 s |
| hourly_shopper_counts | 30 MiB | nothing to do | 50, 3 | 109 | 7 MiB | 7 s |
| products, promotions | 9 and 8 MiB | nothing to do | 48, 3 each | 101 each | 5 MiB each | 11 and 8 s |
| **All** | **90.4 GiB** | | | | **2.5 GiB** | **221 s** |

- **The check failed on that first run, on one point**
  ([run](results/spark/20261216T125552Z_maintenance_check_history/summary.txt)):
  the order lines still had something to compact.
  - Every table's contents were identical, the tags read the same rows,
    and each table held exactly its last three runs.
  - Compaction had merged March's two data files into one with the right
    233,851 rows, but kept the delete file.
  - The cause: the new file took the sequence number of the snapshot the
    rewrite started from, the same as the delete file's (210). Iceberg only
    drops a delete file whose sequence number is lower than every live
    data file's.
  - It changed no rows, but every reader would still open the file, and
    every later maintenance run would rewrite March again.
- **Fixed and run again**
  ([run](results/spark/20261216T130335Z_maintenance_check_history/summary.txt),
  192.8 s, mostly the check's own content comparisons). Compaction now gives
  its files new sequence numbers. The second run rewrote March into one
  file, removed the delete file, found nothing else to do, and passed every
  check.
- **Peak process memory** was 57% of the container's limit, with no
  out-of-memory kill.
- **Orphan files:** every file removed as an orphan was an old
  `vN.metadata.json` that had dropped out of its table's metadata log. Before
  deleting anything I checked the full list: it held no data file, and
  never the current metadata file or the catalog's `version-hint.text`.
- **After maintenance:**
  - `ops/lake_status.py` reports `OK`;
  - a look-only rollback to the 2026-02 run lists every table it would move;
  - a rollback to an older run, whose snapshots were expired, is refused,
    with nothing rolled back.
- **What remains:** events keep 2,258 MiB on disk for 1,676 MiB of live
  data, the files of the last three runs' snapshots. Each full rebuild adds
  about 1.6 GiB to the events table until the next maintenance.
- **Small files return with every run.** Every run writes the small tables
  in many small files again (the history's 1,435 reconciliation files grew
  from about 13 per run). Maintenance compacts them; writing them in fewer
  files would avoid the work, but was not changed.

## Caveats

- **A disrupted Spark run is left out.** The first full rebuild, on
  14 December, includes 293 s during which the computer slept; its memory
  samples show the gap. It is kept as
  [evidence](results/spark/20261214T135017Z_baseline_full_rebuild/NOT_VALID.txt)
  and was replaced by three runs with sleep turned off on mains power.
- **Two runs of the rerun check were killed for running out of memory.**
  On 14 December, with Spark's 4 GB heap, the kernel killed the Spark process
  during the check's month run, which follows a full rebuild in the same
  Spark session: once testing tuning step 1, and once testing step 3
  ([evidence](results/spark/20261214T212314Z_rerun_check_unsorted/NOT_VALID.txt)).
  Neither published anything, and their branches were removed with the
  recovery runbook. Two of the four rerun checks that day were killed (tuning
  step 4); with a 4 GB heap inside a 6 GB container, memory outside the heap
  had too little room, so step 4 lowered the heap to 3 GB. No measured
  pipeline run was killed. The runs up to
  tuning step 2 sampled only the container's total memory, which includes the
  file cache, so they cannot show how close a run came to the limit; the
  harness now samples process memory and counts kills per run.
- **Nine runs of tuning step 5 are left out.** On 15 December the computer
  ran on battery from 06:54 to 07:38 UTC (Windows System log, Kernel-Power
  event 105), during the first three full rebuilds; three more full rebuilds
  and three month runs followed while the battery recharged, and the code
  that step 5 does not touch ran 10 to 30% slower in them than earlier that
  morning. All nine are kept with a `NOT_VALID.txt` explaining why, and the
  step was measured again after a restart with the battery full. A 31-second
  switch to battery at 09:38 UTC, during the first of those full rebuilds
  (978.4 s, the fastest of the three), is the only power change in them.
- **The computer was slower on 15 December than on 14 December**, in code
  that did not change (step 5). The cause is not established. One candidate
  is the lake's growth: until table maintenance (Phase 9) no old snapshot
  had been expired, so every full rebuild kept the previous files, and on
  15 December the events table's folder held 58 GB in 1,292 data files for a
  1.7 GiB table. Maintenance brought the lake down to 2.5 GiB (Phase 9 above).
  The first full rebuild timed on the maintained lake (961.0 s, above) ran its
  curated events step in 614 s: close to 14 December's 584 to 588 s, and
  faster than every full rebuild of 15 December. That fits the lake's growth as a cause, but the run came
  after hours of light load, so heat and other applications are not ruled
  out, and the cause is still not established. The slowdown continued through tuning
  step 6: in the six full rebuilds after the restart, run one after another
  with only three month runs between them, the
  curated events step, whose code did not change, took 629, 682, 759, 761,
  807 and 888 s, against 586 to 587 s in the three runs of step 4 on
  14 December. The lake grew during those runs too, but on 14 December
  three back-to-back rebuilds showed no such climb, so heat or the host's
  memory after hours of load is as likely a cause. By then the events folder
  held 64 GB in 1,397 data files. A full rebuild after 20 minutes' rest (run
  at 12:15 UTC) did the same work as step 4's runs, with the same bytes read,
  shuffled and spilled, but needed 39% more task time (3,159 against 2,273
  task seconds in the events step), so each core was doing less per second.
  The same 4-core benchmark loop in the container took 27.6 s, 31.3 s and
  35.1 s within minutes of each other, whichever Windows power mode was set,
  and that afternoon Windows showed other applications using the processors
  during several runs (below). Totals measured on different days or hours are
  therefore not comparable; the per-step times of the steps a change touches,
  and runs alternated with each other, are the fair comparison.
- **Other applications competed with Spark during several runs.** The host
  has 4 physical cores with 8 threads, and Spark's 4 cores share them with
  everything else running on Windows. In step 7's third full rebuild
  (1,647.4 s), step 8's first full rebuild (1,515.4 s) and step 8's month
  runs, the same work needed 36 to 52% more task time than in the quieter
  runs, and Windows showed its processors 51 to 80% busy while Spark used
  half of them. These runs are kept and reported, because they happened.
- **Run-to-run variation in the Spark pipeline.** The three untuned baseline
  full rebuilds range from 1,386.8 s to 1,474.8 s (6%); later steps spread
  more, up to 39% (step 7, 1,186.4 to 1,647.4 s), when other applications
  used the host (above). An earlier full run on 13 December, timed by
  the job alone and outside the harness, took 1,284 s; its events steps were
  faster (627 s and 397 s). I report only harness runs.

The remaining caveats concern the Pandas baseline.

- **One run per scale.** An earlier round of the same five small scales, using
  an older summary format, agreed with these runs within 1% (for example
  1,470 MiB against 1,462 MiB at scale 0.02). Of that round, only the scale 0.02
  run is kept, in git history (commit `2378d8d`).
- **Warm cache, not controlled.** Cold-cache runs could be slower to read; the
  memory figures should not change much.
- **Host load not controlled.** Other applications were running on the host
  during the runs. The container limits cap what the script can use, but not
  competition for the host's CPUs.
- **"Died during the read" is an inference** from the shape of the memory
  curve, not a direct observation.
- **The 62 GiB and 185 GiB figures are extrapolations** from three points
  between 1% and 2.5% of the data, assuming memory keeps growing in a straight
  line. Extrapolations from small copies can be wrong: my straight-line estimate
  of the full history's size on disk overshot the real 2,057 MiB by about 10%.
- **Two peak figures.** Each run summary also shows the script's own peak
  resident memory, which is up to 70 MiB higher than the container peak. It
  counts shared pages, such as Python libraries, that the kernel may charge to
  another container. I report the container peak because the limit enforces it.
