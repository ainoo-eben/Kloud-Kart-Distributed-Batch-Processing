# Kloud Kart promotion history

A curated, queryable history of two years of Kloud Kart storefront activity
(1 October 2024 to 30 September 2026), built to answer one business question
with evidence: did the flash sales and Black Friday promotions pay for
themselves? I also measure whether this workload needs distributed processing
at today's volume and at three times that volume.

## The problem

Kloud Kart's leadership must set next quarter's promotion budget. Marketing
says flash sales pay for themselves; Finance says the discounts cost more than
they bring in. The analyst's report script works on a few months of data but
runs out of memory on the full history, so there is no evidence either way.
Two fixes have been suggested, renting a cluster or buying a bigger laptop,
and neither has been tested.

This project delivers:

- a cleaned, reconciled history of every shopper event and order line, stored
  as Apache Iceberg tables and queryable with SQL;
- promotion performance (views, cart adds, purchases, orders and net revenue)
  compared with the same window on comparable ordinary days;
- Finance's corrections applied, with the numbers before and after each
  correction available for audit;
- measured answers on rebuild time (target: full history in under 20 minutes,
  one month in under 3 minutes) and on whether distributed processing is
  justified.

## Deliverables

Listed in the recommended reading order.

| Deliverable | Location | Status |
|---|---|---|
| Data findings and row reconciliation | [work/data_findings.md](work/data_findings.md) | In progress |
| Pipeline: full rebuild, single-month reprocess, promotion-performance table, table maintenance | [work/jobs/](work/jobs/) | Built: reference tables, curated events and order lines, the promotion table, and table maintenance |
| Decision records (4 to 6) | [work/decisions/](work/decisions/) | Five written: table layout, duplicates and corrections, promotion baseline, no cluster needed, uneven work across tasks |
| Measurement report | [work/runtime_report.md](work/runtime_report.md) | Measured: the Pandas baseline, nine Spark tuning steps, the file layouts, the single-machine alternative at today's volume and twice it, whether the targets held, the Phase 8 changes before and after, table maintenance, and a full rebuild of the final code |
| Memo to the client | [work/client_memo.md](work/client_memo.md) | Written |
| Improvement beyond the brief | [work/improvement.md](work/improvement.md) | Built and checked: data-quality trend alerts |
| Recovery runbook | [work/runbooks/recovery.md](work/runbooks/recovery.md) | Written and rehearsed once; updated after each drill |
| Incident post-mortems | `work/postmortems/` | Not started |

## Prerequisites

- Docker Desktop, or Docker Engine with Compose v2.
- About 8 GB of free RAM and 12 GB of free disk (the image is about 7 GB; the
  full history is a few GB).
- The cohort name issued for this lab. It seeds the generated history, so the
  same cohort always produces the same data.

## Setup

Copy the environment file, then set `COHORT` and a `JUPYTER_TOKEN` of your own
in `.env`. Never commit `.env`.

```bash
# bash
cp .env.example .env
```

```powershell
# PowerShell
Copy-Item .env.example .env
```

Start the environment (the same command in both shells):

```bash
docker compose up -d
docker compose ps    # iceberg-jar should show "exited (0)", spark "running"
```

Generating the history, running the Pandas baseline and opening the Spark
history server are described in
[resources_readme.md](resources_readme.md).

## Running the pipeline

Each step writes on its own Iceberg branch and publishes only after every raw
row reconciles (see [ADR-002](work/decisions/ADR-002-duplicates-and-corrections.md)).
Run one pipeline or step at a time: the `lake` catalog is not safe for
concurrent writers.
In Git Bash, prefix the commands with `MSYS_NO_PATHCONV=1` so the container
paths are not rewritten.

```bash
# Full rebuild: reference tables, events, order lines, then the promotion table
docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/run_pipeline.py history

# One month: that month's events and order lines, then the promotion table in full
docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/run_pipeline.py history 2026-03
```

Every pipeline command and the rerun check take `--driver-memory 3g`. The
provided `spark-defaults.conf` gives Spark a 4 GB heap, which leaves too little
room in the 6 GB container: runs reached 97% of the limit and were killed. The
pipeline refuses to start with a larger heap
([measurement report](work/runtime_report.md), tuning step 4).

Each step can also run on its own, in this order, for example to rerun one
step after a stop:

| Step | Command (after `docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/`) | Scope |
|---|---|---|
| Product catalogue and promotion calendar | `build_reference.py history` | always in full |
| Curated events, their hourly shopper counts and their quarantine rows | `build_events.py history [YYYY-MM]` | full or one month |
| Curated order lines with Finance's corrections | `build_order_lines.py history [YYYY-MM]` | full or one month |
| Promotion performance: each promotion against comparable ordinary days ([ADR-003](work/decisions/ADR-003-promotion-lift-baseline.md)) | `build_promotion_performance.py history` | always in full |
| Once, after the Phase 8 change: Finance's reason on lines corrected before `correction_reason` existed ([ADR-002](work/decisions/ADR-002-duplicates-and-corrections.md)) | `add_correction_reasons.py history` | always in full; done for `history` on 16 December |

The `history` dataset writes to the namespaces `lake.curated`, `lake.audit`
and `lake.marts` (the promotion table, `lake.marts.promotion_performance`).
Any other dataset writes to its own, prefixed with its name (`dev` writes to
`lake.dev_curated`, `lake.dev_audit` and `lake.dev_marts`), so test runs never
mix with the real history.

A run prints its counts and records them in `lake.audit.reconciliation`. If
a stop rule fires or any row is unexplained, the step publishes nothing,
leaves its branch (`run_<run id>`) for inspection and exits with code 2; the
pipeline does not run the steps after it.

### Checking the pipeline

| Check | Command (inside the `spark` container) | What it proves |
|---|---|---|
| Rerun and month isolation | `spark-submit --driver-memory 3g /home/jovyan/work/checks/rerun_check.py history 2026-02` | A full rerun leaves every table's contents identical; a month reprocess replaces only that month's files and does not commit to the reference tables ([result](work/results/checks/rerun_check_history_2026_02.txt)) |
| Agreement with the analyst | `spark-submit /home/jovyan/work/checks/analyst_comparison.py dev /home/jovyan/work/results/baseline/20261212T124115Z_scale_0_02/baseline_report.csv` | The analyst's rules, recomputed from the raw exports, reproduce her report exactly; correcting one finding at a time then reaches the promotion table exactly, so every difference is explained ([result](work/results/checks/analyst_comparison_dev.txt)) |
| Single machine gives the same rows | `spark-submit --driver-memory 3g /home/jovyan/work/checks/single_machine_agreement.py history` | The DuckDB version of the events step wrote the same curated events, hourly counts and quarantine rows as the Spark pipeline ([result](work/results/checks/single_machine_agreement_history.txt)) |
| History not rewritten by a change | `spark-submit --driver-memory 3g /home/jovyan/work/checks/history_untouched.py record history <file.json>` before the change, then `... compare history <file.json> <YYYY-MM> ...` naming the months reprocessed | Every other month keeps every data file it had, and `main`'s snapshot lineage since is listed; run for Phase 8 ([result](work/results/checks/history_untouched_history.txt)) |
| Table maintenance is safe | `spark-submit --driver-memory 3g /home/jovyan/work/checks/maintenance_check.py history` | Applies the maintenance job, then checks every table's contents and the reconciliation log are unchanged, the correction tags read the same rows, each table keeps its last three runs, and nothing is left to compact ([run](work/results/spark/20261216T130335Z_maintenance_check_history/stdout.txt)) |
| Quality alerts catch export faults | `spark-submit --driver-memory 3g /home/jovyan/work/checks/quality_trends_check.py history` | On the real history the alerts raise nothing new, and with no finding to explain them they find exactly F-02, F-03 and F-08; each of four faults planted in a copy of the daily counts raises exactly its expected alert ([result](work/results/checks/quality_trends_check_history.txt)) |
| Stop rules | `python /home/jovyan/work/checks/stop_rule_check.py` | Each of 16 deliberate faults, injected into copies of `dev` data under `/tmp`, stops its step with exit code 2 and leaves `main` of every table it writes unchanged. Three of them are drill 2's changed column in a new export (a renamed column, a changed type, a renamed CSV header), stopped by the column contract in `jobs/raw_sources.py`; a new export with an added column is handled: its step publishes and names the column it did not read ([result](work/results/checks/stop_rule_check.txt)) |

### Maintaining the tables

After a pipeline run has published, and never during one or during a
recovery:

```bash
spark-submit --driver-memory 3g /home/jovyan/work/jobs/maintain_tables.py history            # look only
spark-submit --driver-memory 3g /home/jovyan/work/jobs/maintain_tables.py history --apply    # maintain
```

It compacts partitions that hold delete files or more files than their size
needs. It expires snapshots older than each table's last three runs, keeping
Finance's correction tags and any branch a failed run left. It removes orphan
files older than 24 hours. No row changes; see
[ADR-001](work/decisions/ADR-001-curated-table-layout.md) (Phase 9 revision).

### Checking a month's data quality

After a pipeline run has published:

```bash
spark-submit --driver-memory 3g /home/jovyan/work/ops/quality_trends.py history [YYYY-MM]
```

Read-only. It judges every full month, or the month given, against itself
and the three months before it: thin days, repeated copies, a volume drop, and
a change in order lines per event. It exits with code 3 if an alert is new,
meaning no finding in [data_findings.md](work/data_findings.md) explains it
([result on the history](work/results/checks/quality_trends_history.txt)). Why
and how: [improvement.md](work/improvement.md).

### Summarising the promotions

```bash
spark-submit --driver-memory 3g /home/jovyan/work/ops/promotion_summary.py history
```

Read-only. For flash sales and Black Fridays: each verdict, and the window's
retail revenue as a multiple of its comparable ordinary days; then the
promotions Finance's corrections changed. The memo's figures come from it
([result](work/results/pipeline/promotion_summary_history.txt)).

### Recovering from a failed run

The [recovery runbook](work/runbooks/recovery.md) says when and how to use
these tools. Each prints what it would do unless given `--apply`.

| Tool | Command (inside the `spark` container) | What it does |
|---|---|---|
| Lake status | `spark-submit /home/jovyan/work/ops/lake_status.py history` | Read-only: which run each table's `main` shows, any branch a failed run left behind, the latest runs, and a verdict (`OK` or `NOT FINISHED`) |
| Clean up a failed run | `spark-submit /home/jovyan/work/ops/clean_up_run.py history <run id> [--apply]` | Drops the run's branches and deletes files it wrote that no table refers to |
| Roll back | `spark-submit /home/jovyan/work/ops/roll_back.py history <run id> [--apply]` | Moves `main` of each table back to the snapshot that run published |

### Measuring a run

Timings in the [measurement report](work/runtime_report.md) come from this
harness, which runs one job inside the `spark` container with its limits
unchanged. Run one measurement at a time, from the project root:

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T -e KK_COMMIT="$(git describe --always --dirty)" spark \
    bash /home/jovyan/work/measurement/measure_spark.sh month_2026_02 jobs/run_pipeline.py history 2026-02
```

Each run writes a folder under `work/results/spark/`:
- the elapsed time, Spark's heap (3 GB unless `KK_DRIVER_MEMORY` says
  otherwise), peak process memory and out-of-memory kills;
- the commit measured;
- a report of each pipeline step's time, spill and data scanned, built from
  Spark's event log by `work/measurement/stage_report.py`.

The same harness runs the other measurements:

| Measurement | How |
|---|---|
| A Spark setting for one experiment, such as AQE off | `-e KK_SPARK_CONF="spark.sql.adaptive.enabled=false"`; recorded in the run's summary |
| The file-layout experiments | `measure_spark.sh layout_experiments measurement/layout_experiments.py` |
| Adwoa's questions on the last 90 days | `measure_spark.sh ninety_day_after measurement/ninety_day_queries.py history` |
| The single-machine alternative (DuckDB) | install once: `pip install --target /home/jovyan/lake/tools/duckdb-1.5.6 duckdb==1.5.6`; then `-e KK_RUNNER=duckdb` and `measure_spark.sh duckdb_history measurement/single_machine_events.py history` |

Keep the computer from sleeping during a run: a pause counts as run time.
Close other applications too: Spark's 4 cores share the host's processors,
and other work on the host slowed some measured runs by up to 52%.

## Repository layout

| Path | What it holds |
|---|---|
| `docker-compose.yml`, `spark-defaults.conf`, `.env.example` | The provided lab environment, unmodified |
| `generate_history.py` | The provided history generator, unmodified |
| `analyst_promo_report.py` | The analyst's Pandas script, unmodified (the baseline) |
| `resources_readme.md` | The provided resources README, unmodified |
| `work/` | Everything I produce: code, decision records, reports and runbooks. It is mounted into the container at `/home/jovyan/work`. |

The generated exports and the Iceberg warehouse are not in this repository.
They live in the Docker volumes `kk-data` and `kk-lake`, because a folder
shared between Windows and a container is slow for thousands of small files
and that slowness would distort every measurement.

## Conventions

- **File names:** `snake_case`, except decision records, which follow the
  required house format `ADR-NNN-short-slug.md`.
- **Headings:** sentence case.
- **Voice:** first person ("I"), in every document.
- **Commits:** Conventional Commits, `type(scope): summary`, one logical change
  per commit.
- **Raw exports:** read-only evidence. Nothing the generator wrote is ever
  modified, moved or deleted.
- **Measurements:** taken only inside the provided containers with their
  limits unchanged (Spark: 4 CPUs and 6 GB; Pandas baseline: 2 CPUs and 2 GB).
