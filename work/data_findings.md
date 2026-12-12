# Data findings — Kloud Kart

## Summary

This document is in progress. I have confirmed four findings so far:

- **F-02:** November 2025's order lines were exported twice. Left in, they
  double the revenue of every November promotion, including Black Friday 2025.
- **F-01:** the storefront's move to a new platform on 14 July 2025 renamed two
  event types, so any count on the old names silently reports zero page views
  and zero cart adds for every promotion since then.
- **F-04:** orders placed in the last six days before each monthly export are
  frozen as `pending`, because the export was taken before they finished. For
  12 promotions, including Black Friday 2024, 59% to 82% of the revenue has no
  final outcome in the data.
- **F-03:** three days of shopper events (10 to 12 February 2026) were delivered
  twice, which would double those days in any comparison with ordinary days.

Finding numbers are labels in order of discovery; the list below is ranked by
risk to the promotion decision. The profiling of the exports is not finished,
so more findings will be added and the ranking may change.

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Raw clickstream exports, full history | 107,923,388 | — | Every event in every clickstream file, before any cleaning |
| Events after removing duplicate copies | 107,493,893 | −429,495 | Second copies of events re-delivered on 16 February 2026 (F-03) |
| Raw order-line exports, full history | 5,310,290 | — | Every line in every order export, before any cleaning |
| Order lines after removing duplicate copies | 5,089,479 | −220,811 | Earlier copies of lines re-exported on 5 January 2026 (F-02) |

The deltas are measured by profiling; the pipeline that applies them is not
built yet. The remaining stages (quarantined rows and the curated tables) are
added when it is.

## Findings, ranked by risk

### F-02: November 2025 order lines exported twice — Severity: Critical

- **What it is:** the order exports are monthly, written on the 2nd of the
  following month. An extra export, dated 5 January 2026, repeats November
  2025's order lines, which had already been exported on 2 December 2025.
  Each repeated line appears exactly twice. The two copies are identical except
  for `status` in 31,012 lines: every one of those changes goes from `pending`
  in the earlier export to a final status in the later one (28,123 to
  `delivered`, 1,751 to `cancelled`, 1,138 to `returned`). No line changes the
  other way, or between two final statuses.
- **How I detected it:** I counted rows per `(order_id, line_no)` across all
  order exports and compared the copies column by column, with
  `work/profiling/duplicates.py`
  ([output](results/profiling/duplicates_history.txt)). The copies come only
  from the exports of 2025-12-02 and 2026-01-05.
- **Scale:** 220,811 order lines repeated (220,751 dated November 2025 and 60
  dated 1 December 2025), 4.2% of all 5,310,290 exported lines. They cover
  220,751 of the 220,838 order lines dated November 2025; the other 87 are in
  the export of 2025-11-02 and appear once.
- **Effect on the client's number:** November 2025 holds three flash sales and
  Black Friday 2025. Measured with the analyst's revenue definition, keeping
  every exported row inflates their revenue by 100.0% (FS2511A, FS2511B,
  FS2511C) and by 103.8% for Black Friday: 37,039,292.46 GHS instead of
  18,177,870.76 GHS
  ([output](results/profiling/duplicate_effects_history.txt)). Black Friday is
  inflated by more than double because 1,751 lines are still `pending` in the
  earlier copy, so they count as revenue although they were later cancelled.
- **What I did about it:** I proved the rule in the data before choosing it:
  where a line appears in more than one export, keep the copy from the latest
  export, because the evidence shows the later copy only ever completes a
  `pending` status. The pipeline that applies the rule is not built yet.
- **Residual risk:** the rule relies on later exports never being worse than
  earlier ones, which holds for this re-export but is not guaranteed for future
  ones. Orders from the last days of other months were never re-exported, so
  they may still show `pending` although they have finished; I have not
  profiled that yet.

### F-01: Event names changed with the platform move — Severity: Critical

- **What it is:** from 14 July 2025 the new storefront records two of the same
  shopper actions under new names. A product page view is `page_view` before
  and `view` after; a cart add is `cart_add` before and `add_to_cart` after.
  `search`, `wishlist` and `purchase` keep their names. The two-year history
  therefore mixes two vocabularies for the same actions.
- **How I detected it:** first in the analyst's report. On the copy of the
  history at scale 0.02, her script returned 0 views and 0 cart adds for all
  43 promotions starting on or after 14 July 2025, while the same promotions
  had 4,718 purchases
  ([report](results/baseline/20261212T124115Z_scale_0_02/baseline_report.csv)).
  I then confirmed it in the raw data of the full history by counting event
  types separately in each export layout with
  `work/profiling/event_type_vocabulary.py`. The old-platform folders
  (`year=/month=`) contain only `page_view` and `cart_add`; the new-platform
  folders (`ingest_date=`) contain only `view` and `add_to_cart`.
- **Scale:** in the full history, 54,353,439 `view` events and 7,415,279
  `add_to_cart` events use the new names: 61,768,718 events, 57% of all
  107,923,388. 43 of the 74 promotions fall after the change.
- **Effect on the client's number:** any count that filters on the old names
  reports no views and no cart adds for every promotion since July 2025, and
  leaves their view-to-purchase rate blank. The promotion funnel would say the
  last 14 months of promotions drew no browsing at all, with no warning. A
  count using only the new names fails the same way for the first 31
  promotions. Either way, comparing promotions across the two platforms is
  meaningless until the names are aligned.
- **What I did about it:** nothing in the pipeline yet. I plan to map both
  vocabularies to one set of curated event types during cleaning, and to make
  the pipeline stop with a clear message if any event type outside the known
  list appears.
- **Residual risk:** I have not yet compared the other columns of the two
  platforms, which may differ in the same way. A future platform change could
  introduce names that no mapping covers; the planned check is meant to catch
  that.

### F-04: Late-month orders frozen as pending — Severity: High

- **What it is:** each monthly order export records the status an order had on
  the day the export was taken. Orders placed in the last six days before an
  export had often not finished yet, so they were exported as `pending`. Only
  November 2025 was exported again later (F-02); every other month's late
  orders are still `pending` in the data, although they finished long ago.
- **How I detected it:** after removing duplicate copies, I measured the share
  of pending lines by the number of days between the order date and its export
  date, with `work/profiling/pending_status.py`
  ([output](results/profiling/pending_status_history.txt)). Orders placed 1 to
  6 days before their export are 69.6% to 71.3% pending; orders placed 7 days
  or more before are never pending. November 2025, the only month exported
  again a month later, has no pending lines.
- **Scale:** 554,092 order lines (10.9% of the 5,089,479 lines after removing
  duplicates), carrying 698,419,786.24 GHS (11.0% of the revenue of all lines,
  any status). Every month except November 2025 is affected.
- **Effect on the client's number:** promotions in the last days of a month
  carry most of it. For 12 of the 74 promotions, 58.7% to 81.8% of the revenue
  in their window (cancelled lines excluded) is pending, including Black
  Friday 2024 at 71.2%. Counting pending as revenue overstates those
  promotions by whatever was later cancelled or returned; excluding it
  understates them by whatever was delivered. The final outcome is not in the
  data, so neither choice can be checked.
- **What I did about it:** I decided to report it rather than guess it. The
  promotion figures will show confirmed revenue (lines with a final status) and
  pending revenue separately, plus an estimate of how pending revenue ends,
  clearly labelled as an estimate. Whether returned lines count as revenue is a
  separate decision, still open. The estimate uses the only observed outcome of pending lines:
  in the November 2025 re-export, 90.7% of them became `delivered`, 5.6%
  `cancelled` and 3.7% `returned`. The decision will be recorded in an ADR; the
  pipeline that applies it is not built yet.
- **Residual risk:** the estimate rests on one month. November holds Black
  Friday, so its cancellation and return rates may not represent other months.

### F-03: Three days of events delivered twice — Severity: High

- **What it is:** the new platform's events from 10, 11 and 12 February 2026
  were delivered twice. The first copies arrived as normal, in the arrival
  folders of 10 to 15 February. Second copies of all of them arrived together
  on 16 February 2026. Each repeated event appears exactly twice, and the two
  copies are identical in every exported column.
- **How I detected it:** I counted rows per `event_id` on each platform and
  compared the copies column by column, with `work/profiling/duplicates.py`
  ([output](results/profiling/duplicates_history.txt)). The old platform has no
  repeated `event_id`. On the new platform, the arrival folder of 2026-02-16
  holds exactly 429,495 repeated events, the same number as the extra rows.
- **Scale:** 429,495 events, 0.6% of the new platform's 72,585,144. Almost all
  happened on 10 to 12 February 2026; 124 are from 9 February and 290 from
  13 February.
- **Effect on the client's number:** counted with every row, 10, 11 and
  12 February 2026 show 99.8% to 100.0% more events than really happened
  ([output](results/profiling/duplicate_effects_history.txt)). No promotion
  falls on those days; the February 2026 flash sales are on the 19th, 22nd
  and 25th. But promotions are compared with ordinary days, so if those days
  are part of a comparison, the comparison doubles, and the promotions it is
  measured against look weaker than they were.
- **What I did about it:** I confirmed the copies are identical, so keeping one
  copy per `event_id` loses nothing. The pipeline that applies it is not built
  yet.
- **Residual risk:** the rule assumes `event_id` is unique per real event. It
  holds across the whole history apart from these copies. The two platforms
  write ids in different formats (every old-platform id is `E` followed by
  digits, every new-platform id is `ev` followed by digits), so an id never
  matches across platforms; a future platform could reuse a format, which the
  rule would not detect.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|

None recorded yet.

## Could not verify

- **The final outcome of 554,092 pending order lines (F-04).** The exports
  stop at the status each order had on its export day, and only November 2025
  was exported again. Whether the other pending orders were delivered,
  cancelled or returned is not in the data; the promotion figures report this
  revenue separately and estimate its outcome.
