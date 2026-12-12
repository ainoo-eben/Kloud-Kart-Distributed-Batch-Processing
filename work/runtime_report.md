# Runtime report

## Target

The brief sets two targets, both measured inside the provided containers with
their limits unchanged:

- A full rebuild of the curated history in under 20 minutes.
- One month reprocessed in under 3 minutes, without touching the other months.

It also asks where and why the analyst's Pandas script fails, with its peak
memory and the largest scale it survives. This version of the report covers
that baseline only. The Spark rebuild, the tuning steps and the file-layout
experiments have not been measured yet.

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

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Pandas baseline, full history (scale 1.0) | 1 | Killed after 19.5 s | n/a (1 run) | n/a (1 run) | No: killed by the kernel for running out of memory before producing any result |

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

## Before / after

No tuning has been measured yet. This section will record each Spark tuning
step as a before/after pair.

## Caveats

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
