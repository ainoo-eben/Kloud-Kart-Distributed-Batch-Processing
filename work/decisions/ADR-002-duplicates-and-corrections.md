# ADR-002: Remove duplicate copies by proven rules and apply Finance's corrections on an audit branch

- **Status:** Accepted
- **Date:** 2026-12-13; revised 2026-12-16 (Phase 8 revision below)
- **Decision owner:** Ainoo Ebenezer (Data Engineer)

## Context

Profiling found duplicate copies in two sources and a correction list with
its own defects ([data findings](../data_findings.md)):

- **F-02:** 220,811 order lines appear in two exports, because November 2025
  was exported again on 5 January 2026. The copies differ only in `status`,
  and every difference goes from `pending` to a final status.
- **F-03:** 429,495 new-platform events were delivered twice, the second
  copies arriving together on 16 February 2026. The copies are identical in
  every column.
- **F-06:** Finance's list has 1,891 rows. Two lines are listed twice with the
  same values, and five refunds name orders that are in no export. The 1,884
  lines found are app lines recorded without the promotion discount; 11 of
  them were bought minutes before their promotion opened (12 when each line
  takes its order's time, as the pipeline does), and on 13 rows
  Finance's amount differs from the discount the promotion implies.

The brief asks for Finance's corrections applied with the numbers before and
after available to an auditor, for every raw row to be accounted for, and,
later, for every corrected line to say why it was corrected. ADR-001 stores
corrections as a separate, tagged commit after the order lines are written;
without care, a reader could see the order lines in the moment between that
write and the corrections.

- (+) **Assumptions:**

| Assumption | Verified? | How |
|---|---|---|
| Order-line copies differ only in `status` (and the export columns), always from `pending` to final | Yes | Column-by-column comparison of all 220,811 copies ([output](../results/profiling/duplicates_history.txt)) |
| Event copies are identical in every column | Yes | Same comparison for all 429,495 copies ([output](../results/profiling/duplicates_history.txt)) |
| An event's copies share its time, so they fall in the same month | Yes | Follows from identical copies |
| The two repeated correction rows carry the same amount and reason | Yes | 1 distinct amount and 1 distinct reason per repeated line ([output](../results/profiling/corrections_check_history.txt)) |
| Iceberg branches and fast-forward work with the `lake` hadoop catalog in this environment | Yes | Throwaway-table check: a filtered overwrite, a MERGE and a run-id snapshot property all written to a branch while `main` stayed unchanged; both tags read back; `fast_forward` published the branch, and refused when `main` had moved on ([script](../checks/branch_publish_check.py), [output](../results/checks/branch_publish_check.txt)) |

## Decision

I remove duplicate copies by rules proven in the data, keeping every removed
copy in quarantine with its reason, and stop the run if a copy differs in a
way the evidence has not shown. I apply each line of Finance's list once,
record the outcome of every list row, and build each write on an audit
branch so that the order lines and their corrections become visible to
readers together.

### Duplicate copies

| Source | Key | Copy kept | Other copies | Stop the run if |
|---|---|---|---|---|
| Order lines | `order_id`, `line_no` | the latest export, because a later copy only ever completes a `pending` status (F-02) | quarantined: "copy in an earlier export" | copies differ in any column other than `status`, `exported_at`, `export_date` and `source_file`, or a final status changes to another final status or back to `pending` |
| Events | `event_id` | the first delivery (earliest arrival folder, then file name), so the arrival lag is measured from it (F-03) | quarantined: "repeated delivery" | copies differ in any column other than the arrival folder and `source_file` |

Ties are broken by file name, so the same input always keeps the same copy.

### Finance's corrections

Every row of the list goes to `lake.curated.finance_corrections` with one
outcome, so the list itself reconciles:

| Outcome | Rows today | What happens |
|---|---|---|
| applied | 1,884 | the line's `discount_ghs` becomes Finance's amount; the exported value stays in `exported_discount_ghs` |
| repeated row, same values | 2 | not applied a second time |
| order not in exports | 5 | not applied; listed for Finance |

Two flags on applied rows keep the questions for Finance visible:
"bought outside every promotion window" (12 rows: by its order's earliest
purchase, the 11 lines bought at 17:59 plus one line of an order begun at
17:59) and "differs from the implied promotion discount" (13 rows). Both are applied as Finance listed
them, because Finance owns the amounts. If one line is listed twice with
different amounts or reasons, the run stops: choosing one would be a guess.
Corrections are applied to cancelled lines too; they change no revenue but
keep the line's record complete.

### Order of operations

For order lines, in one run:

1. Read every export with its schema (ADR-001) and quarantine rows that fail
   validation, with the reason.
2. Keep the latest copy of each line (F-02) and quarantine the others.
3. Take each line's true time from its purchase event (F-05).
4. On the audit branch, write the lines (one commit), tag it
   `before_corrections`, apply the corrections with one `MERGE` (one commit),
   tag it `after_corrections`.
5. Check the reconciliation: raw lines equal curated lines plus quarantined
   lines, and list rows equal the sum of the three outcomes. Then publish by
   fast-forwarding `main` to the audit branch.

A one-month reprocess runs the same steps for that month's lines and the
corrections that fall in it, except the two tags: they stay on the full
rebuild that made them, and the `exported_discount_ghs` column always holds
the value before correction. Events follow steps 1, 2, 4 without
corrections or tags, and 5.

### Why an audit branch

Iceberg lets a job commit to a branch that readers of `main` do not see,
then publish by moving `main` to the branch's last snapshot. Readers
therefore go straight from the previous published version to the new,
corrected one. They never see uncorrected lines, half-written months, or a
run that failed its reconciliation, and a failed run leaves `main`
unchanged with the unpublished branch as evidence of what went wrong.

### How the announced change lands

"Every corrected line says why" is one added column on
`lake.curated.order_lines`, `correction_reason`, filled from
`finance_corrections` for the 1,884 applied lines by the same `MERGE`.
Adding a column rewrites no data files; the update rewrites only the files
that hold corrected lines.

### Revised in Phase 8: every corrected line says why

Landed on 16 December 2026 (details and proof in ADR-001, "Last 90 days by category, and a reason on every corrected line"):

- `order_lines.correction_reason` holds Finance's reason on each applied
  line and is empty on every other line. The corrections `MERGE` sets it
  together with Finance's amount.
- Reconciliation gained a stop rule: an applied line without Finance's
  reason stops the run, as one without Finance's amount already did.
- `jobs/add_correction_reasons.py` filled the reason once for the 1,884
  lines corrected before the column existed, on a branch, and published
  only after checking three counts were zero: applied lines without
  Finance's amount, without Finance's reason, and lines with a reason but
  no applied correction. It took 22.8 s.
- `order_lines` now uses merge-on-read, so the update did not rewrite a
  data file as planned above: it added the 1,884 changed rows and a 3.7 KB
  delete file. All 1,884 lines carry one reason, "promo discount not
  recorded on app orders".

## Alternatives considered

### Alternative A: Apply corrections in a view at query time

- **How it would work:** `order_lines` keeps the exported discounts, and a
  view joins `finance_corrections` to show the corrected ones.
- **Why it is attractive:** nothing is rewritten, and before and after are
  just the table and the view.
- **Why rejected:** the brief asks for a history "cleaned once and trusted by
  everyone". Anyone who queries the table instead of the view, including the
  Module 5B pipeline, would silently get uncorrected discounts. The
  correction belongs in the data.

### Alternative B: Apply corrections in the same write as the lines

- **How it would work:** the corrected discount is computed before writing,
  so lines and corrections land in one commit, with no tags.
- **Why it is attractive:** one commit, no branch, and before and after still
  sit side by side in two columns.
- **Why rejected:** an auditor could then compare discounts line by line but
  could not rerun any report against the uncorrected table as a whole. The
  `before_corrections` tag gives a complete table version for that, and the
  audit branch removes the only weakness of a two-commit write.

### Alternative C: Keep the earliest export copy of each order line

- **How it would work:** the first copy of a line is kept, as if the
  re-export were the mistake.
- **Why it is attractive:** it matches what the monthly exports said at the
  time.
- **Why rejected:** the later copy is more complete: for 31,012 lines it
  replaces a `pending` status with the real outcome. Keeping the earliest
  copy would leave those November 2025 lines pending, including 1,751 that
  the later export shows were cancelled.

## Consequences

- **What this buys:** each rule is the one the data proved; every removed copy
  and every list row is accounted for with a reason; readers only ever see
  complete, reconciled, corrected versions; an auditor can query the table as
  it was before and after the corrections; the announced change is one
  column.
- **What this costs:** about 650,000 quarantined rows; two commits and a
  publish step per write; the run stops, rather than guessing, when copies
  or corrections disagree in a new way.
- **What it costs the client if I am wrong:** if a future re-export ever
  carried a worse value than the earlier copy, "keep the latest" would keep
  it. The stop conditions catch every change the evidence has not shown,
  so such a case halts the run for a person to decide instead of reaching
  Nana's numbers.
- **What would make me revisit this:** a re-export that changes more than
  status; Finance sending corrections with reasons or amounts that conflict;
  a catalog or Iceberg upgrade that breaks branches or fast-forward, in
  which case the fallback is Alternative B with the before values kept in
  a column.

## What this survives

- (+) **Evidence / tests run:** the column-by-column comparison of every
  duplicate copy and the reconciliation of Finance's list on the full
  history ([duplicates](../results/profiling/duplicates_history.txt),
  [corrections](../results/profiling/corrections_check_history.txt)).
  The branch, tag and publish steps passed on a throwaway table
  ([branch check](../results/checks/branch_publish_check.txt)), including
  `fast_forward` refusing to publish when `main` had moved on.
- (+) **Challenges it withstands:**
  - **The incident drill:** a job killed before the publish step leaves
    `main` exactly as it was; the unpublished branch shows how far it got.
  - **A month reprocess:** the month's lines, quarantine rows and
    corrections are rebuilt together and published together.
  - **3× growth:** the rules are per key, so they scale with the data; only
    the quarantine grows.
  - **The auditor's question:** "what were the numbers before the
    correction?" is answered by the `before_corrections` tag for any query,
    and by `exported_discount_ghs` line by line. Shown on the history: read at
    the two tags, FS2603A's revenue falls 12.4% and exactly the 1,884
    corrected lines differ ([script](../ops/correction_time_travel.py),
    [output](../results/pipeline/correction_time_travel_history.txt)).
- (+) **Where it is weakest:** 13 of Finance's amounts differ from the
  discount the promotion implies and are applied as listed, unexplained; and
  the 11 lines bought just before FS2603A opened are corrected as Finance
  listed them, flagged for Finance to confirm (F-06).
