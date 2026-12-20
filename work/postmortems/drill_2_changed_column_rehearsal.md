# Post-mortem: a changed column in a new export (rehearsal)

**Status:** rehearsal, run by me on 19 December 2026. It is not the instructor's
drill. When the instructor runs the drill, a post-mortem of what happened then
is added beside this one.

**Owner:** Ainoo Ebenezer (Data Engineer)

**Evidence:** [work/results/rehearsal/second_rehearsal_2026-12-19/](../results/rehearsal/second_rehearsal_2026-12-19/README.md)

## Summary

I dropped a new order export beside a copy of the history, with the price column
renamed. The next run stopped with a clear message, before reading a row of the
new export, and no number a reader sees changed. After the sender re-delivered
the export, the rerun published. The rehearsal found nothing to fix in the
pipeline. It showed one thing to know: the stop came after two earlier steps had
published.

## Timeline

Times are UTC, 19 December 2026. I ran this drill on a copy of the `dev`
dataset (`drill2`), so that the real history was never touched.

| Time | What happened |
|---|---|
| 16:31:46 | I copied `dev` as `drill2` and built it once, so readers had a last good run. It published every step in 135 s |
| 16:34:40 | The "sender" dropped a new order export, `export_date=2026-11-02`, 5,233 lines, with `unit_price_ghs` renamed to `unit_price` |
| 16:34:47 | The next run (`20261219T163447Z_0aac04`) started. The reference tables and the events published, as they do not read the orders |
| about 16:36:48 | The order-lines step stopped with exit code 2: `column unit_price_ghs is missing in 1 file(s), first export_date=2026-11-02/part-00000.parquet` |
| about 16:37 | Status: `NOT FINISHED`; readers still saw the last good order lines and promotion table |
| 16:37:50 | Runbook 2.3: a column-contract message, so do not rerun and do not touch the export. The sender confirmed the rename was a mistake and re-delivered the export with its original columns |
| 16:37:54 to 16:40:08 | The rerun published every step, exit code 0, 0 unexplained rows, in 128 s |
| 16:41:03 | I dropped the stopped run's three branches. The final status was `OK` |

## Impact on Nana's numbers

None. The four figures read from the tables were identical before, after the
stop and after the fix
([before](../results/rehearsal/second_rehearsal_2026-12-19/drill2_03_numbers_before.txt),
[after the stop](../results/rehearsal/second_rehearsal_2026-12-19/drill2_07_numbers_after_stop.txt),
[after the fix](../results/rehearsal/second_rehearsal_2026-12-19/drill2_12_numbers_after.txt)).
For this copy of the data that is 2,156,831 events, 101,727 order lines, and
6,259,919 GHS of retail revenue across the 74 promotions.

Had the pipeline read the changed file, the renamed price column would have read
as empty for 5,233 order lines, and their revenue would have been wrong without
any error. This is the failure the drill tests, and it did not happen.

## How it was detected

By the pipeline itself. Before it reads a file, the pipeline compares the file's
own columns with the schema it expects. A missing column, a changed type or a
changed header stops the run, and the message names the column, how many files
and the first one. It stopped before reading a row of the new export.

## What the runbook got right

- Section 2.3 says what to do with a column-contract message: do not rerun, do
  not edit or move the export, and ask the sender whether the change was
  intended. I followed it, and the sender's re-delivery fixed the cause.
- It says the stopped step's branch is empty and is cleaned up with 2.6. It was
  empty, and the clean-up dropped it.
- The status tool named the failed run, the steps that had published and the
  tables that had not.

## What the runbook got wrong

Nothing needed changing. One observation is worth writing down.

- **The stop came late.** The reference tables and the events published before
  the order-lines step reached the new export. The data was the same as the run
  before, so no reader was affected, and the runbook already says each step
  publishes on its own. A check of every export's columns before the first step
  would have stopped the run at once. I did not build it: nothing in this drill
  went wrong, and it would add a second place that knows the schemas.

## Contributing factors

- The pipeline reads the orders in a step of its own, after the events, so a
  fault in an export is found when that step starts.
- My own fixture added an extra `export_date` column, because of how I wrote the
  file. The run reported it correctly as an extra column it did not read, and
  went on. The re-delivered file is a plain copy of the original.

## Follow-up actions taken

| Action | Where |
|---|---|
| None needed for the pipeline or the runbook | |
| I dropped the `drill2` copy, its tables and its namespaces, and confirmed the real tables show `OK` | [status](../results/rehearsal/second_rehearsal_2026-12-19/drill2_11_status_after_clean_up.txt) |
| The runbook records the rehearsal | Runbook section 5 |
