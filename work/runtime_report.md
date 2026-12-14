# Runtime report

## Target

The brief sets two targets, both measured inside the provided containers with
their limits unchanged:

- A full rebuild of the curated history in under 20 minutes.
- One month reprocessed in under 3 minutes, without touching the other months.

It also asks where and why the analyst's Pandas script fails, with its peak
memory and the largest scale it survives. This version of the report covers
that baseline, the Spark pipeline's untuned baseline and the first two tuning
steps. The other tuning steps and the file-layout experiments have not been
measured yet.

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
  driver's heap, 4 GB from the image's `spark-defaults.conf`. So the untuned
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
In every run the container's total memory reached the 6,144 MiB limit, but
that total includes the file cache: an idle container holds about 100 MiB of
process memory and 1,100 MiB of cache. These runs did not record process
memory on its own, so they do not show how close Spark came to running out.
No out-of-memory kill happened in any of them.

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
from 94 MiB at 3 s to 181 MiB. In the next 9 seconds it jumped to 1,218 MiB,
and it peaked at 1,462 MiB. The script prints nothing between these stages, so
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

One change at a time, each measured with three runs of each scenario. Before
is the median of the previous row's runs, after the median of the new runs;
step times are medians of the three runs' stage reports.

### Step 1: rank only the repeated copies of an event, once for both writes

Duplicate copies of an event are ranked to keep the first delivery
(ADR-002). Both the curated write and the quarantine write ranked all 108M
events by `event_id`, so each moved the full rows between tasks: 9–10 GB,
twice. Now a count by id finds the ids delivered more than once, only their
rows (about 860K) are ranked, and both writes reuse the result. The rule is
unchanged; the rerun check shows the same contents in every table
([output](results/checks/rerun_check_history_2026_02.txt)).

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
| Spill in that step (month, disk) | 145–286 MiB | 0 | none left |

## Caveats

- **A disrupted Spark run is left out.** The first full rebuild, on
  14 December, includes 293 s during which the computer slept; its memory
  samples show the gap. It is kept as
  [evidence](results/spark/20261214T135017Z_baseline_full_rebuild/NOT_VALID.txt)
  and was replaced by three runs with sleep turned off on mains power.
- **One run of the rerun check was killed for running out of memory.** On
  14 December, testing tuning step 1, the kernel killed the Spark process
  during the check's month run, which follows a full rebuild in the same
  Spark session; the container counted one out-of-memory kill. It published
  nothing, and its branches were removed with the recovery runbook. The same
  check then passed, and none of the measured runs was killed: the
  container's count stayed at one. Spark's heap is 4 GB inside a 6 GB
  container, so memory outside the heap has little room. The runs up to
  tuning step 2 sampled only the container's total memory, which includes the
  file cache, so they cannot show how close a run came to the limit; the
  harness now samples process memory and counts kills per run.
- **Run-to-run variation in the Spark pipeline.** The three full rebuilds range
  from 1,386.8 s to 1,474.8 s (6%). An earlier full run on 13 December, timed by
  the job alone and outside the harness, took 1,284 s; its events steps were
  faster (627 s and 397 s). I report only harness runs.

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
