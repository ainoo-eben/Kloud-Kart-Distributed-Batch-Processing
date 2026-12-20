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
| Data findings and row reconciliation | [work/data_findings.md](work/data_findings.md) | Complete: ten findings ranked by risk, every raw row reconciled |
| Pipeline: full rebuild, single-month reprocess, promotion-performance table, table maintenance | [work/jobs/](work/jobs/) | Built: reference tables, curated events and order lines, the promotion table, and table maintenance |
| Decision records (4 to 6) | [work/decisions/](work/decisions/) | Five written: table layout, duplicates and corrections, promotion baseline, no cluster needed, uneven work across tasks |
| Measurement report | [work/runtime_report.md](work/runtime_report.md) | Measured: the Pandas baseline, nine Spark tuning steps, the file layouts, the single-machine alternative at today's volume and twice it, whether the targets held, the two requirement changes before and after, table maintenance, and a full rebuild of the final code |
| Memo to the client | [work/client_memo.md](work/client_memo.md) | Written |
| Improvement beyond the brief | [work/improvement.md](work/improvement.md) | Built and checked: data-quality trend alerts |
| Recovery runbook | [work/runbooks/recovery.md](work/runbooks/recovery.md) | Written and rehearsed twice (2026-12-13, 2026-12-19); to be updated after each drill |
| Incident post-mortems | [work/postmortems/](work/postmortems/) | Two post-mortems of my own rehearsals (19 December 2026), labelled as such; the instructor's two drills have not happened yet, and each gets its own post-mortem within a day |

## Headline results and where they come from

| Result | Value | Source |
|---|---|---|
| Every raw row accounted for | 107,923,388 raw events and 5,310,290 raw order lines; each curated or quarantined with a reason, 0 unexplained | [Reconciliation](work/data_findings.md#reconciliation) |
| What the promotions did | All 74 lifted retail orders and revenue above comparable ordinary days, beyond the margin of error (±29.7% for revenue); flash sales a median 16.8 times the same hours' revenue, Black Fridays about 2.1 times | [Promotion summary](work/results/pipeline/promotion_summary_history.txt), [ADR-003](work/decisions/ADR-003-promotion-lift-baseline.md) |
| What Finance's corrections changed | One sale (FS2603A): revenue −12.3%, retail revenue −10.2%; verdict unchanged | [F-06](work/data_findings.md#f-06-finances-discount-corrections-cover-one-flash-sale--severity-high) |
| Full rebuild (target 1,200 s) | 1,114.8 s, median of three runs of the final code (one of them 1,371.9 s, the first after a restart); 1,153.6 s on earlier code | [Did the targets hold](work/runtime_report.md#did-the-targets-hold) |
| One month (target 180 s) | 165.9 s, median of three runs of the final code on a quiet machine, all three under; 174.5 s on earlier code | [Did the targets hold](work/runtime_report.md#did-the-targets-hold) |
| The analyst's Pandas script | In its 2 GB limit it survives 2.5% of the history and is killed for memory at 3% | [Measurement report](work/runtime_report.md) |
| Cluster or not | Not needed today. At three times, a single-process engine finished the heaviest part in 684.2 s once and ran out of memory in the other 5 of 6 runs (3 before an id-length fix to the script, 2 after): one machine with more memory, not a cluster, is the likely fix (untested). Today and at twice it ran the heaviest part 2.8 to 4.5 times faster than Spark | [ADR-004](work/decisions/ADR-004-no-cluster-needed.md) |
| Table maintenance | Lake 90.4 GiB → 2.5 GiB; every table's contents identical before and after | [Table maintenance](work/runtime_report.md#table-maintenance) |
| Data-quality alerts | Four alerts on the two-year history, all explained by known export faults (F-02, F-03, F-08) | [Improvement](work/improvement.md) |

## Prerequisites

- Docker Desktop, or Docker Engine with Compose v2.
- About 8 GB of free RAM.
- About 30 GB of free disk, measured on 2026-12-16: the image 7.0 GB, the
  generated data 6.8 GB (the history, the twice-the-volume copy and the dev
  sample) and the lake 14.6 GB. Every run keeps its snapshots until table
  maintenance expires them: before the first maintenance the lake had grown
  to 90.4 GiB, so run maintenance after a series of runs.
- The cohort name issued for this lab. It seeds the generated history, so the
  same cohort always produces the same data.

Versions, all pinned by the image `quay.io/jupyter/pyspark-notebook:2026-07-13`
in `docker-compose.yml`: Spark 4.1.2 (Scala 2.13), Java 21, Python 3.13 and
Apache Iceberg 1.11.0 (`iceberg-spark-runtime-4.1_2.13-1.11.0.jar`). The
single-machine experiment adds DuckDB 1.5.6 and the code style is checked with
ruff 0.17.7, both installed only when needed (below).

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

Generating the history and opening the Spark history server are described
in [resources_readme.md](resources_readme.md). The Pandas baseline runs the
analyst's script, unmodified, in the 2 GB container and records its memory
(`<dataset>` is a folder under the data volume, `<scale>` the `--scale` it was
generated with):

```bash
docker compose --profile baseline run --rm --entrypoint bash pandas \
    /home/jovyan/work/measurement/measure_baseline.sh dev 0.02
python work/measurement/build_baseline_index.py    # rebuilds the index of every baseline run
```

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
| Once, after the correction-reason change: Finance's reason on lines corrected before `correction_reason` existed ([ADR-002](work/decisions/ADR-002-duplicates-and-corrections.md)) | `add_correction_reasons.py history` | always in full; done for `history` on 16 December 2026 |

The `history` dataset writes to the namespaces `lake.curated`, `lake.audit`
and `lake.marts` (the promotion table, `lake.marts.promotion_performance`).
Any other dataset writes to its own, prefixed with its name (`dev` writes to
`lake.dev_curated`, `lake.dev_audit` and `lake.dev_marts`), so test runs never
mix with the real history.

**Expected output.** Each step prints its counts, then `published`. On the
history a full rebuild reads 107,923,388 raw events and 5,310,290 raw order
lines and curates 107,493,893 events and 5,089,479 order lines, with
`unexplained: 0` on every source
([the final code's run](work/results/spark/20261216T194626Z_phase10_full_rebuild/stdout.txt)).

A run prints its counts and records them in `lake.audit.reconciliation`. If
a stop rule fires or any row is unexplained, the step publishes nothing,
leaves its branch (`run_<run id>`) for inspection and exits with code 2; the
pipeline does not run the steps after it.

### Checking the pipeline

| Check | Command (inside the `spark` container) | What it proves |
|---|---|---|
| Rerun and month isolation | `spark-submit --driver-memory 3g /home/jovyan/work/checks/rerun_check.py history 2026-02` | A full rerun leaves every table's contents identical; a month reprocess replaces only that month's files and does not commit to the reference tables ([result on the history](work/results/checks/rerun_check_history_2026_02.txt); [on `dev`, final code](work/results/checks/rerun_check_dev_2025_11.txt)) |
| Agreement with the analyst | `spark-submit --driver-memory 3g /home/jovyan/work/checks/analyst_comparison.py dev /home/jovyan/work/results/baseline/20261212T124115Z_scale_0_02/baseline_report.csv` | The analyst's rules, recomputed from the raw exports, reproduce her report exactly; correcting one finding at a time then reaches the promotion table exactly, so every difference is explained ([result](work/results/checks/analyst_comparison_dev.txt)) |
| Single machine gives the same rows | `spark-submit --driver-memory 3g /home/jovyan/work/checks/single_machine_agreement.py history` | The DuckDB version of the events step wrote the same curated events, hourly counts and quarantine rows as the Spark pipeline ([result](work/results/checks/single_machine_agreement_history.txt)) |
| History not rewritten by a change | `spark-submit --driver-memory 3g /home/jovyan/work/checks/history_untouched.py record history <file.json>` before the change, then `... compare history <file.json> <YYYY-MM> ...` naming the months reprocessed | Every other month keeps every data file it had, and `main`'s snapshot lineage since is listed; run for the category change ([result](work/results/checks/history_untouched_history.txt)) |
| Table maintenance is safe | `spark-submit --driver-memory 3g /home/jovyan/work/checks/maintenance_check.py history` | Applies the maintenance job, then checks every table's contents and the reconciliation log are unchanged, the correction tags read the same rows, each table keeps its last three runs, and nothing is left to compact ([run on the history](work/results/spark/20261216T130335Z_maintenance_check_history/stdout.txt); [on `dev`, final code](work/results/checks/maintenance_check_dev.txt)) |
| Quality alerts catch export faults | `spark-submit --driver-memory 3g /home/jovyan/work/checks/quality_trends_check.py history` | On the real history the alerts raise nothing new, and with no finding to explain them they find exactly F-02, F-03 and F-08; each of four faults planted in a copy of the daily counts raises exactly its expected alert ([result](work/results/checks/quality_trends_check_history.txt)) |
| The environment works | `spark-submit --driver-memory 3g /home/jovyan/work/checks/smoke_test.py` | Spark, the Iceberg runtime and the `lake` catalog: a throwaway table written twice, read back at both snapshots, then dropped |
| The catalog supports the publish steps | `spark-submit --driver-memory 3g /home/jovyan/work/checks/branch_publish_check.py` | On a throwaway table: branch writes leave `main` unchanged, tags read back, `fast_forward` publishes and refuses when `main` moved ([result](work/results/checks/branch_publish_check.txt)) |
| Schemas read the files faithfully | `spark-submit --driver-memory 3g /home/jovyan/work/checks/schema_contract_check.py history` | Each explicit schema gives the same rows, null counts and time ranges as the files' own metadata ([result](work/results/checks/schema_contract_history.txt)) |
| Events transform, writing nothing | `spark-submit --driver-memory 3g /home/jovyan/work/checks/events_dry_run.py history [YYYY-MM]` | Every raw event comes out curated or quarantined, totals match the profiling ([result](work/results/pipeline/events_dry_run_history.txt)) |
| Stop rules | `python /home/jovyan/work/checks/stop_rule_check.py` (it builds its fixtures with `checks/stop_rule_fixtures.py`) | Each of 16 deliberate faults, injected into copies of `dev` data under `/tmp`, stops its step with exit code 2 and leaves `main` of every table it writes unchanged. Three of them are drill 2's changed column in a new export (a renamed column, a changed type, a renamed CSV header), stopped by the column contract in `jobs/raw_sources.py`; a new export with an added column is handled: its step publishes and names the column it did not read ([result](work/results/checks/stop_rule_check.txt)) |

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
[ADR-001](work/decisions/ADR-001-curated-table-layout.md) ("Table maintenance").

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

```bash
spark-submit --driver-memory 3g /home/jovyan/work/ops/correction_time_travel.py history
```

Read-only. Reads the order lines by time travel at the `before_corrections`
and `after_corrections` tags: the whole table and each promotion's revenue at
both, and the lines whose discount differs between them
([result](work/results/pipeline/correction_time_travel_history.txt)).

### Recovering from a failed run

The [recovery runbook](work/runbooks/recovery.md) says when and how to use
these tools. Each prints what it would do unless given `--apply`.

| Tool | Command (inside the `spark` container) | What it does |
|---|---|---|
| Lake status | `spark-submit --driver-memory 3g /home/jovyan/work/ops/lake_status.py history` | Read-only: which run each table's `main` shows, any branch a failed run left behind, the latest runs, and a verdict (`OK` or `NOT FINISHED`) |
| Clean up a failed run | `spark-submit --driver-memory 3g /home/jovyan/work/ops/clean_up_run.py history <run id> [--apply]` | Drops the run's branches and deletes files it wrote that no table refers to |
| Roll back | `spark-submit --driver-memory 3g /home/jovyan/work/ops/roll_back.py history <run id> [--apply]` | Moves `main` of each table back to the snapshot that run published |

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

## Personal data

- The exports hold no names, email addresses, phone numbers or postal
  addresses. They identify shoppers only by pseudonymous keys: `customer_id`,
  `session_id` and `device` on events, `customer_id` on order lines.
- Those keys stay in three tables, where the rules need them:
  `curated.events` and `curated.order_lines` (one copy per event or line,
  the large-buyer rule) and `audit.quarantine`, whose `raw_row` keeps a
  rejected row as it arrived so it can be traced.
- What Nana and Adwoa read is aggregated, with no customer-level column:
  `marts.promotion_performance`, `curated.hourly_shopper_counts`, the summaries
  and the memo.
- One account is named in the findings: customer 100001, the large buyer of
  F-09, so that Finance can find it. No other customer's activity appears in
  any committed file.
- The lake and the exports stay in local Docker volumes, are never committed
  (`.gitignore`), and are read only by the pipeline and the person running it.

## Assumptions

Each is stated, and checked where it can be, where it is applied:

- All timestamps are UTC, so one time axis serves every source
  ([ADR-001](work/decisions/ADR-001-curated-table-layout.md)).
- An order happened at its earliest purchase event, not its recorded time
  (F-05 in [data_findings.md](work/data_findings.md)).
- A comparable ordinary day lies within 14 days of the promotion, is measured
  over the same clock hours and category, and overlaps no promotion window;
  12 and 13 July 2025, when trading almost stopped (F-08), are left out
  ([ADR-003](work/decisions/ADR-003-promotion-lift-baseline.md)).
- Promotions are judged on retail customers; a customer whose median line is
  more than 10 units is a large buyer, shown apart (F-09, ADR-003).
- The verdict counts revenue of every status; the headline revenue is
  delivered revenue, with pending revenue's outcome estimated and labelled
  (F-04, ADR-003).
- Discounts shoppers saw but the orders did not record are not applied; they
  are shown as a sensitivity range ("Could not verify" in data_findings.md).
- Three times today's volume is today's history and the twice-today copy
  (the generator's largest) read as one input, measured for the
  single-process engine only ([ADR-004](work/decisions/ADR-004-no-cluster-needed.md)).

## Known limitations

- The one-month target holds only when the laptop is otherwise quiet: 165.9 s
  at the median on the final code, up to 259.7 s on earlier code while other
  applications used the processors
  ([measurement report](work/runtime_report.md#did-the-targets-hold)).
- At three times today's volume, Spark is projected, not measured, and the
  single-process engine finished only 1 of 3 runs on this laptop.
- Profit cannot be computed: the data holds prices and discounts, not product
  costs.
- After table maintenance, a rollback reaches back only to each table's last
  three runs ([runbook](work/runbooks/recovery.md)).
- Events written before July 2026 keep the month-only layout until they are
  reprocessed (ADR-001).
- The post-mortems describe my own rehearsals. The instructor's drills have not
  happened yet; each gets a post-mortem beside these within a day.

## Repository layout

| Path | What it holds |
|---|---|
| `docker-compose.yml`, `spark-defaults.conf`, `.env.example` | The provided lab environment, unmodified |
| `generate_history.py` | The provided history generator, unmodified |
| `analyst_promo_report.py` | The analyst's Pandas script, unmodified (the baseline) |
| `resources_readme.md` | The provided resources README, unmodified |
| `work/` | Everything I produce. It is mounted into the container at `/home/jovyan/work`. |
| `work/data_findings.md`, `runtime_report.md`, `client_memo.md`, `improvement.md` | The written deliverables |
| `work/decisions/` | ADR-001 to ADR-005 |
| `work/runbooks/` | `recovery.md` |
| `work/postmortems/` | One post-mortem per drill: `drill_1_killed_job_rehearsal.md` and `drill_2_changed_column_rehearsal.md`, of my own rehearsals |
| `work/jobs/` | Entry points: `run_pipeline.py`, `build_reference.py`, `build_events.py`, `build_order_lines.py`, `build_promotion_performance.py`, `maintain_tables.py`, `add_correction_reasons.py`. Modules they share: `pipeline_run.py` (run id, session, reconciliation record), `audit_branch.py` (branch, tag, publish), `lake_tables.py` (table definitions), `raw_sources.py` and `schemas.py` (reading the exports, the column contract), `cleaning.py`, `reference.py`, `events.py`, `order_lines.py`, `corrections.py`, `promotion_windows.py`, `promotion_performance.py` (the rules of each table) |
| `work/checks/` | The checks in "Checking the pipeline" above |
| `work/ops/` | `lake_status.py`, `clean_up_run.py`, `roll_back.py`, `quality_trends.py`, `promotion_summary.py`, `correction_time_travel.py` |
| `work/measurement/` | `measure_spark.sh` and `measure_baseline.sh` (the harnesses), `stage_report.py`, `build_baseline_index.py`, `layout_experiments.py`, `ninety_day_queries.py`, `single_machine_events.py` |
| `work/profiling/` | One script per question asked of the raw exports; each finding in data_findings.md links the script and its output |
| `work/results/` | Every output the documents cite: `baseline/`, `spark/` (one folder per measured run), `checks/`, `pipeline/`, `profiling/`, `rehearsal/`, `spark_ui/` |
| `work/ruff.toml` | The code style, checked with `ruff check work` and `ruff format --check work` |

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
- **Code style:** `work/ruff.toml`; every file passes `ruff check` and
  `ruff format --check`. To run them without installing anything on the host:
  `docker compose exec spark bash -c 'pip install -q --target /tmp/ruff_pkg ruff==0.17.7 && cd /home/jovyan/work && /tmp/ruff_pkg/bin/ruff check . && /tmp/ruff_pkg/bin/ruff format --check .'`
- **Raw exports:** read-only evidence. Nothing the generator wrote is ever
  modified, moved or deleted.
- **Measurements:** taken only inside the provided containers with their
  limits unchanged (Spark: 4 CPUs and 6 GB; Pandas baseline: 2 CPUs and 2 GB).
