# Post-mortem: a job killed while writing the order lines (rehearsal)

**Status:** rehearsal, run by me on 19 December 2026. It is not the instructor's
drill. When the instructor runs the drill, a post-mortem of what happened then
is added beside this one.

**Owner:** Ainoo Ebenezer (Data Engineer)

**Evidence:** [work/results/rehearsal/second_rehearsal_2026-12-19/](../results/rehearsal/second_rehearsal_2026-12-19/README.md)

## Summary

I killed a one-month run on the real history while it wrote the order lines.
No reader could have seen a half-written result, and Nana's figures did not
change. I recovered by following the runbook only. The rehearsal found two
faults in my own tooling and documentation, and I fixed both.

## Timeline

Times are UTC, 19 December 2026. Those marked "about" were not logged.

| Time | What happened |
|---|---|
| 16:20:27 | I started `run_pipeline.py history 2026-02` (run `20261219T162031Z_345473`). Before it, the status was `OK` and every table showed the last full rebuild |
| 16:21:36 to 16:21:53 | The events step published: events, hourly counts, quarantine rows and the reconciliation log now showed this run |
| 16:22:06 | The order-lines step had written the order lines and merged Finance's corrections on its own branch. Nothing of it was published |
| 16:22:14 | I killed the Spark job with SIGKILL. It exited with code 137 |
| about 16:23 | Runbook section 1: `lake_status.py` said `NOT FINISHED` and named the branch left on three tables |
| about 16:24 | Runbook 2.2: the history of the order lines showed the previous full rebuild as the newest version, and the killed run only on its branch |
| 16:24:47 | Runbook 2.3: killed, not stopped (no `STOPPED` line), so rerun the same month |
| 16:24:51 to 16:28:11 | The rerun published every step with 0 unexplained rows, in 193 s |
| about 16:30 | Runbook 2.5 and 2.6: I checked the new run, listed the branches, then dropped them. The final status was `OK` |

## Impact on Nana's numbers

None. I took the same four figures before and after
([before](../results/rehearsal/second_rehearsal_2026-12-19/drill1_01_numbers_before.txt),
[after](../results/rehearsal/second_rehearsal_2026-12-19/drill1_11_numbers_after.txt)),
and they are identical:

| Figure | Before and after |
|---|---|
| Curated events | 107,493,893 |
| Order lines | 5,089,479, with 113,676,706 GHS of discount |
| Promotion table, 74 promotions | 315,345,558 GHS retail revenue |
| FS2603A retail revenue | 1,666,376.31 GHS |

A reader of the live order lines never saw the killed run, because the table's
history shows its snapshot only on the run's branch. A reader of the events
saw the new run's events for February, the same number of events as before. I
compared counts and totals, not every row, so I do not claim more than that for
this rehearsal; the rerun check compares every row's contents, and passed on the
final code. The figures finished the rehearsal as they began it.

## How it was detected

By the status command, not by a person noticing. `lake_status.py` read the
tables' own history and gave the verdict `NOT FINISHED`, the run id, the three
tables that held its branch, and which steps had published. In a real night, the
first sign would be the job's exit code, which was not 0 or 2.

## What the runbook got right

- The status tool found the failed run, and the tables it had reached, without
  help.
- The rule in 2.3 (killed, so rerun; a stop message, so escalate) was enough to
  decide without reading code.
- The rerun gave the same figures as the run it replaced, as section 2.3 says it
  would, because the pipeline replaces whole months.
- The clean-up tool listed what it would drop before dropping it.

## What the runbook and the tools got wrong

1. **The status tool credited a commit that did not happen.** For the quarantine
   table it said "the run committed on it", but only the events step had
   committed there. The order-lines step died before it reached that table.
   The branch pointed at a snapshot that carried the run's id, and the tool read
   that as the step's own commit. Someone on call would have been told that work
   was left on a table where there was none.
2. **The clean-up leaves one thing and the runbook did not say so.** The killed
   run had committed the order lines on its branch. Dropping the branch does not
   delete that commit's files, because they belong to a snapshot. One data file
   of 4.5 MiB stayed on disk. The runbook said the clean-up left nothing.

## Contributing factors

- A run publishes its steps one at a time. A run stopped part-way therefore
  leaves some tables on the new run and others on the old one. That is safe
  here, because a rerun replaces the same rows with the same values, but it
  makes the status harder to read.
- One table (the quarantine) is written by two steps of the same run, which the
  status tool had not allowed for.
- The tool judged a branch by the run id on its snapshot, which a branch
  inherits from the snapshot it was made from.

## Follow-up actions taken

| Action | Where |
|---|---|
| `lake_status.py` now says `no commit on it` when a branch points at a version `main` already has, and only says "committed" for work that was not published | [ops/lake_status.py](../ops/lake_status.py), runbook section 1 |
| The runbook says that a committed branch's files stay until table maintenance expires them, and not to delete them by hand | Runbook section 2.6 |
| I read the plan maintenance would follow, without applying it | [output](../results/rehearsal/second_rehearsal_2026-12-19/drill1_12_maintenance_plan_only.txt) |
| The runbook records the rehearsal | Runbook section 5 |
