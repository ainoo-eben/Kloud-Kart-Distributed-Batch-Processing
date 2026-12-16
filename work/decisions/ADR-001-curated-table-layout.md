# ADR-001: Store the curated history as Iceberg tables partitioned by event month

- **Status:** Accepted
- **Date:** 2026-12-13; revised 2026-12-16 (Phase 7, 8 and 9 revisions below)
- **Decision owner:** Ainoo Ebenezer (Data Engineer)

## Context

Nana wants a curated history of every shopper event and order line that
Adwoa can query with SQL and that the Module 5B pipeline will read. The
layout has to meet five demands at once:

- a full rebuild in under 20 minutes, and one month reprocessed in under 3
  minutes without touching the other months;
- every raw row accounted for, with a reason for each row that does not make
  it through;
- Finance's corrections applied, with the numbers before and after
  available to an auditor;
- two announced changes absorbed without rebuilding two years of history:
  questions about the last 90 days by day and by category, and a correction
  reason on every corrected line;
- a job stopped part-way through a write must never leave a half-written
  result visible.

The raw exports are laid out by arrival, not by event time: old-platform
clickstream by arrival month, new-platform clickstream by arrival day, orders
by monthly export. They total 2,057 MiB for 24 months, about 86 MiB a month
across all sources, in 9,255 files. Profiling ([data findings](../data_findings.md))
showed which rules the curated tables must apply and which facts shape the
layout.

- (+) **Assumptions:**

| Assumption | Verified? | How |
|---|---|---|
| All timestamps are UTC, so one time axis serves every source | Yes | Purchase events sit 5 to 59 s before their order on both platforms, and traffic jumps exactly at each promotion's calendar start ([output](../results/profiling/time_zones_history.txt)) |
| New-platform events arrive at most 4 days after they happen; old-platform events at most one month folder late | Yes | Arrival lag counted at each event's first delivery ([output](../results/profiling/event_times_history.txt)) |
| An event's `event_id` identifies it, and its copies carry the same time, so all copies fall in the same month | Yes | F-03: the copies are identical in every column ([output](../results/profiling/duplicates_history.txt)) |
| Every order has a purchase event, so its true time is always known | Yes | 0 orders without one across the history ([output](../results/profiling/dark_days_history.txt)) |
| Reading all order exports for a one-month reprocess fits the 3-minute target | Yes, on a quiet machine | A month run took 174.5 s at the median, its order-lines step 9.5 s ([runtime report](../runtime_report.md), tuning step 7) |
| Month partitions with about 128 MiB files and zstd compression are a good layout | Yes | Phase 7's file-layout experiments: no alternative file size, compression or partitioning was faster ([runtime report](../runtime_report.md#file-layout-experiments)) |

## Decision

I store the curated history as Iceberg tables in the `lake` catalog,
partitioned by the month of when each event or order really happened, with
every cleaning rule applied as a column and the raw value kept beside it. A
full rebuild and a one-month reprocess each replace data in a single
commit, and Finance's corrections are applied as a separate, tagged commit.
Since Phase 8 the events are also partitioned by category, for Adwoa's
questions on the last 90 days (below).

### Namespaces and tables

The names follow the brief's own words. For readers used to the medallion
convention: the raw exports play the role of bronze and stay where the
generator wrote them, `curated` is silver, and `marts` is gold.

| Table | One row per | Partitioned by | Written by |
|---|---|---|---|
| `lake.curated.events` | distinct shopper event (`event_id`) | `months(event_ts)`, and `category` for months written since Phase 8 | full rebuild, or overwrite of one month |
| `lake.curated.hourly_shopper_counts` | scope (a category, or `ALL`) and clock hour: views, cart adds and purchases (added in Phase 7, below) | `months(hour)` | with the events, in the same run and branch: full rebuild, or overwrite of one month |
| `lake.curated.order_lines` | order line (`order_id`, `line_no`), latest export copy | `months(order_ts)`, true order time | full rebuild, or overwrite of one month; then the corrections commit |
| `lake.curated.products` | product | none (1,200 rows) | replaced each run |
| `lake.curated.promotions` | promotion | none (74 rows) | replaced each run |
| `lake.curated.finance_corrections` | row of Finance's list, with its outcome: applied, repeated row, or order not in exports | none (1,891 rows) | replaced each run |
| `lake.audit.quarantine` | raw row that did not reach a curated table, with its reason | `source`, then the month of the row's time | replaced together with the curated rows of the same month |
| `lake.audit.reconciliation` | stage of one run: rows in, rows out, delta, reason | none | appended by each run |
| `lake.marts.promotion_performance` | promotion ([ADR-003](ADR-003-promotion-lift-baseline.md)) | none (74 rows) | replaced in full by every pipeline run, full or one month, because a promotion's comparison days and the margin of error reach across months |

### What a curated row holds

| Table | Cleaned column | Raw value kept as | Rule |
|---|---|---|---|
| events | `event_type` in the new platform's names: `view`, `add_to_cart`, `search`, `wishlist`, `purchase` | `source_event_type` | F-01 |
| events | `price_ghs` as `decimal(12,2)`, converted from pesewas on the new platform | none: an exact unit conversion | price units check |
| events | `customer_id` as a number, empty when anonymous | none: `0` and empty both mean anonymous | F-07 |
| events | `event_ts` as a UTC instant | none: no change of value | time zones check |
| order lines | `order_ts`, the purchase event time | `recorded_order_ts` | F-05 |
| order lines | `customer_id` as a number | `source_customer_id` | F-07 |
| order lines | `discount_ghs` after Finance's correction | `exported_discount_ghs` | F-06 |

Both tables also carry `category` from the product catalogue, `platform` or
`channel`, the raw `source_file` and arrival or export date, and the `run_id`
that wrote the row. `status` stays on order lines as exported; how each
status counts as revenue is set in the promotion ADR. Classifying the
largest buyer (F-09) depends on the whole history, so it belongs in the mart,
not in a curated row that a one-month reprocess rewrites.

### How each write works

- **Full rebuild:** each curated table is written with one overwrite commit,
  `events` first, because `order_lines` takes each order's true time from
  its purchase event.
- **One-month reprocess:** the job replaces exactly that month's rows with
  one `overwrite` commit filtered on the month, so the other 23 months' data
  files stay exactly as they were. For events it reads
  the arrival folders that can hold the month's events: new-platform folders
  from the first day of the month to the seventh day of the next (the
  measured maximum lag is 4 days, plus a 3-day margin), and old-platform
  folders for the month and the next. For order lines it reads every export,
  5,310,290 raw lines, and keeps the lines whose true time falls in the
  month, so a re-export such as F-02's is handled without special cases.
  The month's quarantined rows are replaced in the same way, so reprocessing
  a month never counts its removed rows twice.
- **Corrections:** after the order lines are written, I tag that snapshot
  `before_corrections`, apply Finance's list with one `MERGE`, and tag the
  result `after_corrections`. An auditor can query either tag, and the
  exported discount also stays in its own column.
- **Every commit** carries the run's `run_id` as a snapshot property, so the
  table's own history shows which run wrote what.
- **File settings:** zstd compression and a 128 MiB target file size. Rows
  are grouped by month before they are written, and a month larger than
  128 MiB of shuffled rows is split across several write tasks. Rows were
  first written sorted by event time within each month; Phase 7 removed the
  sort, and split large months (see "Revised in Phase 7" below).

### Revised in Phase 7: no sort within a month

The sort was meant to let readers skip data by time. It cannot: every data
file is a single Parquet row group, so its minimum and maximum times cover the
whole month whether the rows are sorted or not. It was also the slowest part
of every write. Removed and measured
([runtime_report.md](../runtime_report.md), tuning step 3): the full
rebuild's median fell from 1,016.5 s to 905.7 s and the month run's from
213.0 s to 197.0 s. The cost is size: unsorted rows compress less well, so
the events table grew from 1,409 MiB to 1,702 MiB (+21%) and the order lines
by 6%, with no measurable change in the time to read them. A sort comes back
only with a query that can use it: the announced last-90-days query by day
and category (below), with row groups small enough to skip.

### Revised in Phase 7: hourly shopper counts kept with the events

The promotion table needs views, cart adds and purchases per category and
clock hour, and counted them from every curated event on each run, so a
one-month run read all 107M events. The counts are now a curated table of
their own, `hourly_shopper_counts` (87,380 rows), partitioned by month and
written by the events job on the same branch, so they are published with the
events they come from and a month run replaces only its month. Its
reconciliation requires the counts to add up to the curated events they
summarise. Measured ([runtime_report.md](../runtime_report.md), tuning step
5): the promotion table's measuring step fell from 58 s to 33 s in a month
run; a full rebuild spends 35 s writing the counts. The trade is one more
table to keep consistent, which the shared branch and the reconciliation
cover.

### Revised in Phase 7: a large month split across write tasks

Grouping rows by month sent each month to one write task, so a month run
wrote its whole month in one task: 16.7 s on one core while three waited.
The events and order lines tables now set Iceberg's
`write.spark.advisory-partition-size-bytes` to 128 MiB, and adaptive query
execution splits a larger month across tasks: February's write became four
tasks and 9.9 s ([runtime_report.md](../runtime_report.md), tuning step 7).
Rows stay grouped by month, so a month still has a handful of files (the
events table went from 34 to 37 files), and the property is metadata only.

### Measured in Phase 7: file size, compression and partitioning

Each setting was changed on its own in a copy of the 107.5M curated events,
and two queries were timed: one month's hourly counts and the same counts over
all months ([runtime_report.md](../runtime_report.md#file-layout-experiments)).

- **Month partitions:** without partitions a one-month query read 5 files
  instead of 1 and took 5.9 s instead of 3.1 s. Day partitions made 732
  files, a 32% slower write and a slower full scan (43.3 s against 40.6 s),
  and saved 0.3 s on a month.
- **128 MiB target:** an 8 MiB target made 310 files and a 14% slower write,
  with no faster query.
- **zstd:** snappy stored and scanned 37% more bytes with no faster full
  scan; gzip was the same size and wrote 41% slower.

The layout above is kept.

### How the announced changes were planned to land

This was the plan before the changes were announced; Phase 8 below records
what landed, and where it differs.

- **Last 90 days by day and by category:** `category` and the event time are
  already on every row, so the change is a sort-order or partition-spec
  evolution that applies to new writes, with no rewrite of history. Phase 8
  chose the partition field, because a sort lets no reader skip anything here.
- **A reason on every corrected line:** one added column on
  `order_lines`, filled from `finance_corrections` for the 1,884 corrected
  lines. Iceberg adds a column without rewriting data files. The plan was for
  the update to rewrite only the files holding those lines; Phase 8 switched
  the table to merge-on-read, so no data file is rewritten at all.

### Revised in Phase 8: the announced changes, landed

Adwoa's questions now look at the last 90 days by day and by category, and
Finance wants every corrected line to say why. Both landed on the existing
tables on 16 December 2026, without rebuilding two years of history.

- **Events partitioned by month and category.** The events table's partition
  spec gained `category` (`ALTER TABLE ... ADD PARTITION FIELD category`),
  which changes metadata only. Files already written keep the month-only
  layout; every month written from now on is split by category, and a
  search event (no category) goes in its own partition. I chose a partition
  field over a sort order because every data file is one Parquet row group
  (above): a sort would not let a reader skip anything, while a category
  partition lets Iceberg skip whole files from metadata.
- **Only the last 90 days rewritten.** The last 90 days run from 3 July to
  1 October 2026, so I reprocessed 2026-07 to 2026-10 with the ordinary month
  run, which writes the new layout. Each took 114.6 s to 169.0 s, inside the
  3-minute target.
- **A reason on every corrected line.** `order_lines` gained
  `correction_reason` (metadata only) and now uses merge-on-read
  (`write.merge.mode`), so an update writes a small delete file and the
  changed rows instead of rewriting a data file. The corrections step sets the
  reason in the same `MERGE` as the amount, and
  `jobs/add_correction_reasons.py` filled it once, on a branch, for the 1,884
  lines corrected before (ADR-002).
- **Proof that history was not rewritten.**
  [`checks/history_untouched.py`](../checks/history_untouched.py) recorded
  every data file per month before the change and compared after
  ([output](../results/checks/history_untouched_history.txt)). Every month
  not reprocessed keeps every data file it had: 22 of 22 in events and in the
  hourly counts, 21 of 21 in order lines, 3 of 3 in quarantine. In `main`'s
  snapshot lineage the only data files removed are the four reprocessed
  months'. The reason backfill removed none: all 1,884 corrected lines are in
  2026-03, whose data file stayed, and the backfill added one data file of
  1,884 rows and one delete file of 3.7 KB. Every run reconciled with nothing
  unexplained.
- **Measured** ([runtime_report.md](../runtime_report.md#phase-8-the-two-requirement-changes)):
  a query on one category over the 90 days now reads 4 files and 78 MiB
  instead of 17 files and 258 MiB (70% less), and one category on one day
  reads 26 MiB instead of 58 MiB. At today's volume the wall time barely
  moves (about 1.2 s to 0.9 s): the gain is in data read, which grows with
  the volume.

The cost: a month is now 5 or 6 smaller files instead of a few
size-split ones (events: 89 to 93 files in all), and merge-on-read leaves
delete files that every reader must apply until maintenance rewrites them
(Phase 9). Months before July 2026 keep the old layout; a query over them
reads by month only, as before, and they change layout only if they are
reprocessed.

### Revised in Phase 9: table maintenance

Every run leaves its snapshot and files behind, so by 16 December 2026 the history
tables held 90.4 GiB on disk for about 1.7 GiB of live data: 107 snapshots on
the events table, 210 on the order lines. The reconciliation log, appended to
by every run, held 4 MiB in 1,435 files. `jobs/maintain_tables.py` does
three things on every table, and changes no rows:

- **Compact only where it pays.** A partition is rewritten when it holds
  delete files from a merge-on-read update, or more data files than its
  size needs at the 128 MiB target. Rewriting a file that is already right
  would only cost time. A partition still in an older partition layout is
  left alone: it takes the current layout when it is next reprocessed (the
  Phase 8 rule).
- **Keep each table's last three runs.** Older snapshots are expired, and
  the files only they referred to are deleted. A table can still be rolled
  back to either of its two previous runs. Tags and branches are never
  expired: Finance's `before_corrections` and `after_corrections` stay
  readable, and so does any branch a failed run left for inspection. I
  chose a count of runs over an age limit because the pipeline runs on
  demand, not on a schedule. A 7-day limit would have freed nothing, since
  every snapshot was less than four days old, and would keep dozens of
  rebuilds after a busy week.
- **Remove orphan files older than 24 hours.** Younger ones may belong to a
  run that has only just failed; `ops/clean_up_run.py` removes those, scoped
  to that run. On the history tables every orphan found was an old
  `vN.metadata.json` that had dropped out of the table's metadata log; I
  checked the full list before deleting.

It prints its plan unless given `--apply`, and refuses to run while another
Spark job runs: a pipeline run publishes by fast-forwarding `main`, which
fails if maintenance has committed in the meantime.

Measured on the history tables
([runtime_report.md](../runtime_report.md#phase-9-table-maintenance)):
from 90.4 GiB to 2.5 GiB on disk, in 221 s of maintenance. Compaction
rewrote 19 events partitions of 2 or 3 files into one each, the
reconciliation log's 1,435 files into one, the promotion table's 8 into
one, and March's order lines with their delete file into one data file.
`checks/maintenance_check.py` confirmed:
- every table's contents are identical;
- both correction tags read the same rows;
- each table holds exactly its last three runs;
- nothing is left to compact.

Two things the check exposed were fixed:
- **A delete file survived compaction.** A rewritten file keeps the sequence
  number of the snapshot the rewrite started from. A delete file made by
  that same snapshot therefore still counted as live, and every later
  maintenance run would have rewritten March again. Compaction now gives
  its files new sequence numbers. That is safe because nothing else writes
  while maintenance runs.
- **Compaction snapshots carry no run id.** Iceberg's rewrite procedure does
  not copy it, so `ops/lake_status.py` reported "run None".
  - `lake_status.py` now names the run whose data each table holds, and
    notes when maintenance compacted it.
  - `ops/roll_back.py` checks every table before moving any. It refuses a
    run whose snapshots were expired on any table, rather than rolling back
    only the others.

The trade: a run more than three runs old can no longer be restored by a
rollback, only rebuilt from the raw exports at its commit.

## Alternatives considered

### Alternative A: Partition by day

- **How it would work:** `days(event_ts)` and `days(order_ts)`, one
  partition per day.
- **Why it is attractive:** it matches the announced "last 90 days by day"
  questions directly, and reprocessing could go down to a single day.
- **Why rejected:** 730 partitions per table for about 86 MiB of raw data a
  month gives files of under 3 MiB, the small-files problem the raw exports
  already have, and every query pays its overhead. Measured in Phase 7: 732
  files of 2.2 MiB on average, a write 32% slower and a full scan 7% slower,
  for 0.3 s saved on a one-month query. A month is the unit the
  brief asks to reprocess, and Iceberg still skips whole months. If day
  partitions prove better for the 90-day questions, Iceberg can evolve the
  spec for new data later without rewriting the old, as Phase 8 did with
  category.

### Alternative B: Keep the raw layout, partitioned by arrival

- **How it would work:** curated tables partitioned by arrival day or export
  date, as the raw exports are.
- **Why it is attractive:** a reprocess would read exactly one arrival
  folder, with no look-ahead into the next month.
- **Why rejected:** Adwoa and Nana ask what happened in a month, not what
  arrived in it. Up to 13% of new-platform events arrive one or more days
  late, and F-02 re-exported November 2025's lines in January 2026, so arrival
  partitions would scatter one month's events and orders across several
  partitions. A query by event time could not skip partitions, and a
  reprocess of "July" would not mean July's events.

### Alternative C: Count duplicate copies instead of quarantining them

- **How it would work:** the 650,306 duplicate copies (F-02 and F-03) are
  dropped and only their number is written to `audit.reconciliation`.
- **Why it is attractive:** the quarantine stays small and holds only rows
  that failed a check.
- **Why rejected:** a count cannot show which rows were removed or why. With
  each copy in `audit.quarantine` under its reason, raw rows equal curated
  rows plus quarantined rows, row by row, and any removed row can be traced
  to its source file.

## Consequences

- **What this buys:** month reprocessing that touches one partition in one
  commit; no half-written state visible to readers; queries by time that skip
  whole months; both announced changes absorbed without a rewrite of
  history; before and after corrections available two ways; every raw row
  traceable to a curated row or a quarantine reason.
- **What this costs:** a one-month reprocess reads more than one month of
  raw input (the next month's first folders for events, every export for
  orders). `order_lines` depends on `events`, so the jobs run in that order.
  Quarantining duplicates stores about 650,000 extra rows.
- **What it costs the client if I am wrong:** if events can arrive more than
  7 days late, a one-month reprocess would silently miss them and the month
  would undercount. The pipeline therefore counts events whose arrival lag
  exceeds the window during every full rebuild and reports them. If the
  starting file settings are poor, rebuilds are slower but still correct.
- **What would make me revisit this:** a month reprocess over 3 minutes
  because of the extra reads; arrival lags beyond 7 days; the 90-day
  questions growing slow as the volume grows, which would call for day
  partitions on new data.

## What this survives

- (+) **Evidence / tests run:** profiling of the full history: arrival lags,
  time zones, duplicate copies, true order times and the skew profile
  ([data findings](../data_findings.md)). Timings at today's volume and at
  twice it, the generator's largest, are in the
  [runtime report](../runtime_report.md).
- (+) **Challenges it withstands:**
  - **3× growth:** partitions stay monthly and grow to about 260 MiB of raw
    input a month, still a few files each, so the layout needs no change.
  - **The known data issues:** duplicate copies, late arrivals, the app time
    shift and re-exports are all handled by event-time partitioning and
    reading enough raw input, not by special cases.
  - **The incident drill:** every write is one commit, so a job killed
    mid-write leaves the previous snapshot as the visible table.
  - **The strongest alternative, day partitions:** the 90-day questions
    are served by the month-and-category partitions added in Phase 8 without
    rebuilding, and day partitions could be added to new data the same way.
- (+) **Where it is weakest:** months written before July 2026 keep the
  month-only layout, so a category question over them reads every category's
  rows until they are reprocessed; and a month reprocess still reads every
  order export, which is what puts the month run close to its 3-minute limit.
