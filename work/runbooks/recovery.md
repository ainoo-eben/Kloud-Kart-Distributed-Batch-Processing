# Recovery runbook: the curated history

This runbook is for whoever is on call when a pipeline run fails, including
someone who has never read the code. It covers four tasks:

1. [Find out whether the last run finished](#1-find-out-whether-the-last-run-finished)
2. [Recover from a failed run](#2-recover-from-a-failed-run)
3. [Rerun one month safely](#3-rerun-one-month-safely)
4. [Roll the tables back to a known-good version](#4-roll-the-tables-back-to-a-known-good-version)

It ends with a record of each time it was rehearsed or used, and what changed
in it as a result (section 5).

## What you need to know first

- **Readers only ever see published data.** Every step of the pipeline
  writes on its own branch of each table, named `run_<run id>`, and only
  moves the table's `main` (what Adwoa and every query read) once all its
  rows reconcile. A run that fails part-way never changes `main`. So the
  question after a failure is never "is the data half-written?" but "which
  step did not publish, and what did it leave behind?"
- **Every run has a run id**, for example `20261213T202819Z_f35812` (UTC
  start time and a random suffix). Every table commit carries it, and every
  run records its row counts, step by step, in `lake.audit.reconciliation`.
- **Steps and their order.** A full rebuild runs reference tables
  (products, promotions), then events, then order lines (with Finance's
  corrections), then the promotion table. A one-month run runs events and
  order lines for that month only, then the promotion table in full. Each step publishes on its own, so a run killed in the order-lines
  step has already published its events; that is safe, because a rerun
  replaces the same rows with the same values.
- **Exit codes.** `0`: published. `2`: a stop rule found data it was not
  built for, and the step published nothing (the message after `STOPPED`
  says what). Anything else: the job crashed or was killed.

### Rules that keep a recovery safe

- Run one job at a time. The `lake` catalog is not safe for two writers.
- Never edit, move or delete the raw exports under `data/`: they are the
  evidence every number is checked against.
- Never delete files in the warehouse by hand. Use the tools below; they
  only touch what no table refers to.
- Never write to a table's `main` directly. Rerun the pipeline instead.
- Do not run table maintenance (`jobs/maintain_tables.py`) until the
  recovery is finished. It expires snapshots older than each table's last
  three runs, which can remove the run you need to roll back to.

## How to run the commands

Open a shell in the Spark container from the project folder, and run every
command below inside it:

```bash
docker compose exec spark bash
```

Before any recovery step, check that no other Spark job is running. The
tools that change anything refuse to start if one is, but check anyway:

```bash
pgrep -fa org.apache.spark.deploy.SparkSubmit || echo "nothing running"
```

Each line it prints is a running Spark job (a pipeline step, a check or a
notebook session). If you run this through `docker compose exec spark bash
-c '...'` instead of an open shell, the `bash -c` line of your own command
also matches: ignore that one.

## 1. Find out whether the last run finished

```bash
spark-submit --driver-memory 3g /home/jovyan/work/ops/lake_status.py history 2>/dev/null
```

It prints three parts:

- **Tables:** for each table, the run whose data `main` shows and when it
  was committed, and any `LEFT BEHIND` branch from a run that did not
  publish. That line says one of two things:
  - `the run committed on it at ...`: the run wrote on this table before it
    stopped. This is the table where work was left unpublished.
  - `no commit by this run` or `no commit on it`: the run wrote nothing on
    this table, and the branch still points at a version `main` has or had.
    A table written by two steps of one run (the quarantine, by events and by
    order lines) shows this when the step that failed never reached it.
  `files compacted by table maintenance at ...` after a table means
  maintenance rewrote its files after that run, without changing a row: the
  data is still that run's.
- **Latest runs:** the last five runs in the reconciliation log, with the
  command, the scope (`full` or a month) and which steps published.
- **Verdict:** either `OK`, or one `NOT FINISHED` line per run that left
  something behind or did not publish every step.

If the verdict is `OK`, the last run finished and there is nothing to do.
Otherwise go to section 2.

## 2. Recover from a failed run

### 2.1 Note the failed run's id and scope

From the `NOT FINISHED` line of `lake_status.py`, note the **run id**. Find
its **scope** (`full` or a month such as `2026-02`) in one of these places,
in this order:

1. the job's own output, whose first line reads
   `run <run id>: <step>, dataset history, scope <scope>, ...`;
2. the "latest runs" list of `lake_status.py`, if the run recorded any step;
3. if neither shows it, treat the scope as `full`.

### 2.2 Show what readers could see

For the table the run was writing (from the `LEFT BEHIND` lines), list the
snapshots `main` has shown, newest first, and the table's branches:

```bash
spark-sql --conf spark.sql.session.timeZone=UTC -e "
  SELECT h.made_current_at, h.snapshot_id, s.summary['run_id'] AS run_id
  FROM lake.curated.events.history h JOIN lake.curated.events.snapshots s USING (snapshot_id)
  ORDER BY h.made_current_at DESC LIMIT 5;
  SELECT r.name, r.type, s.committed_at, s.summary['run_id'] AS run_id
  FROM lake.curated.events.refs r JOIN lake.curated.events.snapshots s USING (snapshot_id);" 2>/dev/null
```

Replace `lake.curated.events` with the table concerned. If the failed run's
id appears only on its `run_...` branch and not in the history of `main`,
no reader ever saw its writes: `main` still shows the last published run in
full. Keep this output for the incident record.

### 2.3 Decide: rerun, or stop and ask

- **The job was killed or crashed** (exit code other than 0 or 2, or no
  `STOPPED` line): rerun the same scope (2.4). The pipeline replaces whole
  months, so a rerun gives the same result as an uninterrupted run.
- **A stop rule fired** (exit code 2, a line starting `STOPPED`): do not
  rerun until someone has looked at the message. It means the data broke
  an assumption that the numbers depend on, such as a new event name or a
  changed column. The run's branch holds what it had written, for
  inspection. Record the message and escalate to the data engineer; a rerun
  will stop again in the same place.
- **The message mentions "the column contract"**: a file
  arrived with a column missing, renamed, of another type, or a CSV with a
  different header. It names the column, how many files and the first one.
  The step stopped before writing any row, so readers still see the last
  published run; the step's branch, if it was made, is empty and is cleaned
  up with 2.6 once the run has been rerun. Do not edit or move the export. Ask whoever sends it
  whether the change is intended. If it is, the data engineer adds the new
  shape to `jobs/schemas.py` as a variant, as was done when the order
  exports changed in July 2025, and you rerun. If it is not, the sender
  re-delivers the file and you rerun.
- **A line says `column contract ... new column ... not read`**: an export
  gained a column the pipeline does not use. Nothing is wrong, and the step
  carries on. Mention it to the data engineer, in case the column is wanted.

### 2.4 Rerun the same scope

```bash
# scope full
spark-submit --driver-memory 3g /home/jovyan/work/jobs/run_pipeline.py history
# scope one month, for example 2026-02
spark-submit --driver-memory 3g /home/jovyan/work/jobs/run_pipeline.py history 2026-02
```

Each step ends with `published`. A full rebuild takes about 18 to 19 minutes on
a quiet machine (up to 23 just after a restart), one month about 3.

### 2.5 Check the recovery

Run `lake_status.py` again (section 1). The new run must be listed with
every step published. The failed run's branch is still listed as
`LEFT BEHIND` until you clean it up.

### 2.6 Clean up what the failed run left behind

First look, then clean:

```bash
spark-submit --driver-memory 3g /home/jovyan/work/ops/clean_up_run.py history <failed run id> 2>/dev/null
spark-submit --driver-memory 3g /home/jovyan/work/ops/clean_up_run.py history <failed run id> --apply 2>/dev/null
```

The first command lists the branches it would drop and the orphan files:
files under a table's folder, written since the failed run started, that the
table does not refer to (a killed job can leave data files it never
committed). The second drops the branches, deletes those files and confirms
none is left. Files that later runs wrote are referenced by their snapshots,
so they are never selected. Run `lake_status.py` once more: the verdict must
be `OK`.

If `lake_status.py` said `the run committed on it` for a table, that commit's
data and metadata files stay on disk after the branch is dropped, because the
branch's snapshot still refers to them. They are not orphans, and the tool does
not delete them. Table maintenance removes them once the run is older than the
last three runs (`jobs/maintain_tables.py` prints its plan unless given
`--apply`). In the second rehearsal this was one data file of 4.5 MiB. Do not
delete it by hand.

Iceberg's own `remove_orphan_files` procedure is not used here: it refuses
to look at files less than 24 hours old, so it cannot clean up on the day of
the failure.

## 3. Rerun one month safely

Use this when one month's source data has been corrected or re-delivered.

1. Check nothing is running, and that `lake_status.py` reports `OK`. If it
   does not, recover first (section 2).
2. Run the month:

   ```bash
   spark-submit --driver-memory 3g /home/jovyan/work/jobs/run_pipeline.py history 2026-02
   ```

3. Check that every step printed `unexplained: 0` and `published`, and that
   the events step printed `events the hourly counts do not add up to: 0`.

What it changes: the month's partitions of events, hourly shopper counts,
order lines and the quarantine; and the Finance corrections and promotion
tables, which are always rebuilt whole because each correction's outcome and
each promotion's comparison days depend on other months. It does not
change any other month's files, the product catalogue or the promotion calendar. This is
tested by `work/checks/rerun_check.py`.

## 4. Roll the tables back to a known-good version

Use this when a run published numbers that later turn out to be wrong, and
the previous version must be restored while the cause is found.

1. Choose the known-good run from the "latest runs" list of
   `lake_status.py`: normally the last run before the bad one.
2. See what the rollback would do:

   ```bash
   spark-submit --driver-memory 3g /home/jovyan/work/ops/roll_back.py history <good run id> 2>/dev/null
   ```

   It lists, for each table that run wrote, the snapshot `main` would move
   back to. Tables the run did not write are left as they are. Table
   maintenance keeps only each table's last three runs. If the run you chose
   is older than that on any table, the command says so and rolls nothing
   back. That run can then only be restored by rerunning the pipeline at its
   commit.
3. Roll back:

   ```bash
   spark-submit --driver-memory 3g /home/jovyan/work/ops/roll_back.py history <good run id> --apply 2>/dev/null
   ```

4. Run `lake_status.py`: each table now shows the good run.

Nothing is deleted. The bad run's snapshots stay in each table's history,
so the rollback can be undone by rolling back to the later run, until table
maintenance next runs. The next pipeline run starts from the rolled-back
tables.

### Reading the order lines before and after Finance's corrections

The last full rebuild tags the order lines before and after it applied
Finance's correction list. Read either without changing anything:

```bash
spark-sql -e "SELECT sum(discount_ghs) FROM lake.curated.order_lines VERSION AS OF 'before_corrections';
              SELECT sum(discount_ghs) FROM lake.curated.order_lines VERSION AS OF 'after_corrections';" 2>/dev/null
```

The exported discount is also kept on every line, in `exported_discount_ghs`.
For the full comparison (each promotion's revenue at both tags, and the lines
that differ), run `ops/correction_time_travel.py history`.

## 5. Rehearsals and uses of this runbook

Each entry lists what was done, what the runbook got right, and what was
changed in it or in the tools as a result. The outputs are kept in
`work/results/rehearsal/`.

### 2026-12-13: rehearsal, a one-month run killed during its events step

**What was done.** I started `run_pipeline.py history 2026-02` (run
`20261213T214740Z_ea415a`) and killed the Spark job with SIGKILL at
21:48:10 UTC, 30 seconds in, while it was building the month's events on
its branch. It exited with code 137. Then I followed section 2 using only this runbook.

| Step | Result | Output |
|---|---|---|
| 1. Did the last run finish? | `NOT FINISHED`: branch `run_20261213T214740Z_ea415a` left on `curated.events` and `audit.quarantine` | `02_status_after_kill.txt` |
| 2.2 What readers could see | The killed run is absent from the history of `main`, which still shows run `20261213T212103Z_62f440`; its branch points at that same snapshot; no data file was written | `03_what_readers_saw.txt` |
| 2.3 Decide | Killed, not stopped: rerun | `01_killed_run.txt` |
| 2.4 Rerun 2026-02 | Run `20261213T214913Z_c7ce5c` published every step with 0 unexplained rows, in 117 s | `04_rerun.txt` |
| 2.5 Check | New run published; failed run's branches still listed, as expected | `05_status_after_rerun.txt` |
| 2.6 Clean up, look | Both branches listed; no orphan file. To prove the scan finds one, I first planted a dummy file in the events data folder: it was the only file listed | `06_clean_up_look.txt` |
| 2.6 Clean up, apply | Branches dropped, planted file deleted, 0 left | `07_clean_up_apply.txt` |
| Final status | `OK` | `08_status_after_clean_up.txt` |

**Answer to "could a reader have seen a half-written result?"** No. `main`
never moved during the killed run, so every query read run `62f440`'s
complete data throughout.

**What the runbook got right.** The status tool found the failed run and the
tables concerned on its own; the decision rule (killed, so rerun) and the
rerun needed no knowledge of the code; the rerun gave a complete month.

**What was changed as a result.**

1. The cleanup failed on its first try: Iceberg's `remove_orphan_files`
   refuses any file less than 24 hours old. `clean_up_run.py` now finds
   orphan files itself, limited to files written since the failed run
   started, and section 2.6 explains this.
2. `lake_status.py` labelled the left-behind branch with a "last commit"
   time that was really the time of the snapshot the branch was made from,
   which suggested the killed run had committed. It now says
   `no commit by this run` in that case (section 1).
3. The `pgrep SparkSubmit` check also matched the shell that ran it when
   used through `bash -c`. It now uses the full class name, and the section
   says which line to ignore.

### 2026-12-19: second rehearsal, both drills of the brief

Readable summary and evidence:
[work/results/rehearsal/second_rehearsal_2026-12-19/](../results/rehearsal/second_rehearsal_2026-12-19/README.md).
Both drills were run by me, so they are rehearsals, not the instructor's
drills.

**Drill 1, a job killed while writing.** I started `run_pipeline.py history
2026-02` (run `20261219T162031Z_345473`) and killed it with SIGKILL at 16:22:14
UTC, after it had published its events and while it was writing the order lines
(exit code 137). The order lines and Finance's corrections were on its branch,
unpublished. `main` never moved on `order_lines`, so no reader saw a
half-written result. I followed sections 1, 2.2 to 2.6: the rerun published every
step with 0 unexplained rows in 193 s, and the clean-up dropped three branches.
The final verdict was `OK`, and the figures Nana's table rests on were identical
before and after.

**Drill 2, a changed column in a new export.** On a copy of the `dev` dataset
that had been built and published once, I dropped a new order export beside the
history with `unit_price_ghs` renamed to `unit_price`. The next run stopped with
exit code 2 and the message `column unit_price_ghs is missing in 1 file(s),
first export_date=2026-11-02/part-00000.parquet`, before writing a row of it.
The numbers readers see were identical before and after the stop. Following
section 2.3, I did not rerun; the sender re-delivered the export, and the rerun
published every step with exit code 0 and identical numbers.

**What the runbook got right.** The status tool found the failed run, the
tables it had reached and the tables it had not; the decision rule (killed:
rerun; contract message: ask the sender, do not edit the export) was enough
without reading code; every rerun gave the same numbers as before.

**What was wrong, and what changed.**

1. `lake_status.py` said `the run committed on it` for the quarantine's
   left-behind branch, but only the events step had committed on that table.
   The order-lines step never reached it. The branch's snapshot carried the
   run's id, so the tool credited a commit that this step did not make. It now
   says `no commit on it` when the branch still points at a version `main`
   already has (section 1).
2. Section 2.6 said the clean-up leaves nothing. A run that had committed on its
   branch leaves that commit's files until table maintenance expires them. The
   section now says so, with the one data file of 4.5 MiB as the example.

**Contributing factors.** A run publishes its steps one at a time, so a run
stopped part-way leaves some tables on the new run and others on the old one.
Here that is harmless, because a rerun replaces the same rows with the same
values; the runbook already says so, and the second drill shows the same.

**Follow-up actions taken.** The `lake_status.py` fix, the section 1 and 2.6
wording, and the rehearsal's own cleanup: the `drill2` copy, its tables and its
namespaces were dropped, and the status of the real tables is `OK`.

