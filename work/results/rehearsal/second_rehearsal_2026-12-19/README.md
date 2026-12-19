# Second rehearsal of both drills, 19 December 2026

I ran both drills of the brief myself, to test the recovery runbook before the
instructor does. They are rehearsals. The post-mortems in `postmortems/` are for
the instructor's drills.

## The result in one table

| | Drill 1: a job killed while writing | Drill 2: a changed column in a new export |
|---|---|---|
| What I did | Started a one-month run on the real history and killed it, after it had published its events and while it wrote the order lines | Dropped a new order export beside a copy of the history, with `unit_price_ghs` renamed to `unit_price` |
| What happened | The job died (exit code 137). Its order lines and Finance's corrections sat on a private branch, unpublished | The run stopped loudly (exit code 2) before reading a row of the new export |
| Could a reader see a wrong or half-written result? | **No.** `main` never moved on the order lines | **No.** Nothing the new export held reached any table |
| Did Nana's numbers change? | **No** ([before](drill1_01_numbers_before.txt), [after](drill1_11_numbers_after.txt): identical) | **No** ([before](drill2_03_numbers_before.txt), [after the stop](drill2_07_numbers_after_stop.txt), [after the fix](drill2_12_numbers_after.txt): identical) |
| How I found out | `lake_status.py`: `NOT FINISHED`, with the run id and the branch left behind | The message itself: `column unit_price_ghs is missing in 1 file(s), first export_date=2026-11-02/part-00000.parquet` |
| How I recovered | Reran the same month: every step published, 0 unexplained rows, 193 s | The sender re-delivered the export; the rerun published every step, exit code 0, 128 s |
| Clean-up | Dropped three branches the run left; final status `OK` | Dropped three branches the stopped run left; final status `OK` |

## Drill 1 step by step

Times are UTC. Steps without a line in the timeline files are approximate to the minute. Evidence files are in this folder.

| Time | Step | What it showed | Evidence |
|---|---|---|---|
| 16:20 | Starting point | Every table shows the last full rebuild; verdict `OK` | [status](drill1_00_status_before.txt) |
| 16:22:14 | Killed the job | The events were published; the order lines and the corrections were on the branch, not on `main` | [timeline](drill1_02_timeline.txt), [output](drill1_03_killed_run_output.txt) |
| 16:24 | Runbook section 1 | Verdict `NOT FINISHED`; branch `run_20261219T162031Z_345473` left on three tables | [status](drill1_04_status_after_kill.txt) |
| 16:24 | Runbook 2.2, what readers saw | The order lines' history shows the previous full rebuild as the newest version; the killed run's work is only on its branch | [history](drill1_05_what_readers_saw.txt) |
| 16:24 | Runbook 2.3, decide | Killed, not stopped (no `STOPPED` line): rerun | |
| 16:28 | Runbook 2.4, rerun | Every step published, 0 unexplained | [rerun](drill1_06_rerun.txt) |
| 16:29 | Runbook 2.5 and 2.6 | The new run is listed; the branches are listed, then dropped | [look](drill1_08_clean_up_look.txt), [apply](drill1_09_clean_up_apply.txt) |
| 16:30 | Final status | `OK` | [status](drill1_10_status_after_clean_up.txt) |

## Drill 2 step by step

| Time | Step | What it showed | Evidence |
|---|---|---|---|
| 16:31 | Starting point | A copy of `dev`, built and published once | [build](drill2_02_first_build.txt) |
| 16:34 | The sender drops the export | A new order export with a renamed price column | [timeline](drill2_01_timeline.txt) |
| 16:36 | The next run | Stopped, exit code 2, naming the column, the number of files and the first file | [run](drill2_04_changed_export_run.txt), [exit code](drill2_05_exit_code.txt) |
| 16:37 | Status | `NOT FINISHED`; readers still see the last good order lines and promotion table | [status](drill2_06_status_after_stop.txt) |
| 16:37 | Runbook 2.3, decide | A contract message: do not rerun, do not touch the export, ask the sender | |
| 16:37 | The sender re-delivers | The export again, with its original columns | |
| 16:40 | Rerun | Every step published, exit code 0, 0 unexplained | [rerun](drill2_08_rerun_after_redelivery.txt) |
| 16:41 | Clean-up | The stopped run's three branches dropped; status `OK` | [apply](drill2_10_clean_up_apply.txt), [status](drill2_11_status_after_clean_up.txt) |

The stop is the right behaviour for this fault. The change was a missing column,
so the numbers could not have been computed from that file. Silently reading it
would have given a price of nothing for 5,233 order lines.

## What the rehearsal found wrong, and what changed

1. **`lake_status.py` credited a commit that never happened.** For the
   quarantine table it said "the run committed on it", but only the events step
   had committed there. The order-lines step never reached it. The status tool now
   says `no commit on it` when a branch still points at a version `main` already
   has. See the [before](drill1_04_status_after_kill.txt) and
   [after](drill1_07_status_after_rerun.txt) outputs.
2. **The clean-up leaves one thing behind.** The killed run had committed its
   order lines on its branch. Dropping the branch does not delete that commit's
   files: one data file of 4.5 MiB stays on disk until table maintenance expires
   it. The runbook (2.6) now says so. The plan maintenance would follow is in
   [this file](drill1_12_maintenance_plan_only.txt); I did not apply it.

## Things to know about how I ran it

- Drill 1 ran on the real history, as the instructor's will. It left the tables
  with new snapshots and the same contents.
- Drill 2 ran on a copy of the `dev` dataset (`drill2`), so that the real
  history was never touched. I removed the copy, its tables and its namespaces
  afterwards; the status of the real tables is `OK`.
- The first version of the dropped file carried an extra `export_date` column,
  because of how I wrote it. The run reported it correctly as an extra column it
  did not read. The re-delivered file is a plain copy of the original.
- The 193 s rerun in drill 1 is not a timing test: the containers had just
  restarted, and the one-month target is measured in the
  [runtime report](../../../runtime_report.md).
- [numbers.sql](numbers.sql) and [numbers_drill2.sql](numbers_drill2.sql) are
  the queries behind the "before" and "after" figures.
