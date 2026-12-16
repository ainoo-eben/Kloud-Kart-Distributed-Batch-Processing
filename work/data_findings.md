# Data findings — Kloud Kart

## Summary

I profiled every raw export of the full history and confirmed ten findings:

- **F-05:** for 14 months (March 2025 to April 2026), every app order was
  recorded one hour later than it happened. Counted by the recorded time, 41
  flash sales in that period lose 9% to 35% of their revenue, with no sign
  that anything is wrong.
- **F-02:** November 2025's order lines were exported twice. Left in, they
  double the revenue of every November promotion, including Black Friday 2025.
- **F-01:** the storefront's move to a new platform on 13 July 2025 renamed two
  event types, so any count on the old names silently reports zero page views
  and zero cart adds for every promotion since then.
- **F-04:** orders placed in the last five days before each monthly export are
  frozen as `pending`, because the export was taken before they finished. For
  12 promotions, including Black Friday 2024, 59% to 82% of the revenue has no
  final outcome in the data.
- **F-09:** one customer account, buying like a wholesaler, accounts for 35.3%
  of all revenue. Its orders of up to 200 units make each promotion's result
  depend on whether it happened to order during the promotion: one line can be
  up to 17.8% of a promotion's revenue.
- **F-06:** Finance's correction list restores the promotion discount on app
  orders of one flash sale (17 March 2026), lowering its revenue by 12.3%. Two
  lines are listed twice and five refunds name orders that are not in the
  exports.
- **F-03:** three days of shopper events (10 to 12 February 2026) were delivered
  twice, which would double those days in any comparison with ordinary days.
- **F-08:** the shop recorded no orders for 48 hours and no shopper events
  for 47 during the platform move (12 and 13 July 2025). Counted as ordinary
  days, those two near-empty days would make the four promotions within 14
  days of them look better.
- **F-07:** customers are identified in different forms across sources: an
  anonymous shopper is empty on the old platform and `0` on the new one, and
  order exports switched from `123` to `C0000123`. Today's report does not use
  customers, but any count of customers would be wrong without aligning them.
- **F-10:** every promotion's price goes live 44 to 50 minutes before its
  advertised start, and shoppers are charged it. The early sales are 0.49% of
  the promotions' orders and revenue, too few to change any result, but the
  discount is given before the time Kloud Kart announced.

Finding numbers are labels in order of discovery; the list below is ranked by
risk to the promotion decision. F-05 ranks first because it is silent: the
shifted times look plausible, and it lowers the revenue of 43 promotions,
where F-02 doubles four and F-01's zeros are easy to notice. F-09 ranks above
F-06 because it shapes every promotion's revenue, where F-06 changes one.
F-06 ranks above F-03 because it changes a promotion's revenue directly; F-03
only affects the ordinary days promotions are compared with. F-10 ranks last
because it cannot change any promotion's result. The pipeline
applies every rule below: events, order lines and Finance's corrections in the
curated tables, and F-04, F-08 and F-09 in the promotion table,
`lake.marts.promotion_performance`.

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Raw clickstream exports, full history | 107,923,388 | — | Every event in every clickstream file, before any cleaning |
| Events after removing duplicate copies | 107,493,893 | −429,495 | Second copies of events re-delivered on 16 February 2026 (F-03) |
| Raw order-line exports, full history | 5,310,290 | — | Every line in every order export, before any cleaning |
| Order lines after removing duplicate copies | 5,089,479 | −220,811 | Earlier copies of lines re-exported on 5 January 2026 (F-02) |
| Raw Finance correction rows | 1,891 | — | Every row in the correction list |
| Corrections after removing repeated rows | 1,889 | −2 | Second copies of two lines listed twice with the same values (F-06) |
| Corrections matched to an order line | 1,884 | −5 | Refunds whose order is in no export, recorded with the outcome "order not in exports" (F-06) |
| Raw product catalogue | 1,200 | — | Every product; all 1,200 appear in both events and order lines |
| Raw promotion calendar | 74 | — | Every promotion: 72 flash sales and two Black Fridays |

The raw counts come from the schema contract check, which compares Spark's
read with each file's own row count
([output](results/checks/schema_contract_history.txt)). The deltas are
measured by profiling. The pipeline reproduces every one of them, row for
row, and publishes a table only when rows read equal rows curated plus rows
quarantined:

| Pipeline stage, full history | Rows | Where the rows went |
|---|---|---|
| Events read | 107,923,388 | 107,493,893 to `lake.curated.events`; 429,495 to `lake.audit.quarantine` as "repeated delivery"; 0 unexplained ([output](results/pipeline/build_events_history_full.txt)) |
| Order lines read | 5,310,290 | 5,089,479 to `lake.curated.order_lines`; 220,811 to `lake.audit.quarantine` as "copy in an earlier export"; 0 unexplained ([output](results/pipeline/build_order_lines_history_full.txt)) |
| Finance correction rows read | 1,891 | each recorded in `lake.curated.finance_corrections` with its outcome: 1,884 applied, 2 "repeated row, same values", 5 "order not in exports"; 0 unexplained (same output) |

Every run also appends these counts to `lake.audit.reconciliation`.

## From the analyst's report to the promotion table

The analyst's script finishes only on small data, so I compared it with the
promotion table on the `dev` dataset (scale 0.02), where it ran unmodified
under the 2 GB limit. A check recomputes her rules from the raw exports,
then corrects one finding at a time
([script](checks/analyst_comparison.py),
[output](results/checks/analyst_comparison_dev.txt)). Her rules reproduce her
report exactly for all 74 promotions, and the last step equals the table
exactly, so every difference is accounted for:

Shopper events, totals over the 74 promotions:

| Step | Views | Cart adds | Purchases |
|---|---|---|---|
| The analyst's report | 38,769 | 5,385 | 7,325 |
| One copy of each event (F-03) | 38,769 | 5,385 | 7,325 |
| The new platform's names counted (F-01): the table | 110,127 | 15,122 | 7,325 |

Orders and revenue, totals over the 74 promotions:

| Step | Orders | Revenue (GHS) |
|---|---|---|
| The analyst's report | 3,526 | 8,436,924.51 |
| One copy of each line, the latest export (F-02) | 3,513 | 7,876,478.12 |
| True order time (F-05) | 3,946 | 8,578,556.35 |
| Finance's corrections (F-06) | 3,946 | 8,576,677.85 |
| Every status counted (ADR-003): the table's total | 4,171 | 8,943,921.90 |
| Large buyers left out (F-09): the table's retail figures, which the verdict uses | 4,152 | 6,259,919.11 |

Her script counts only the old platform's names for views and cart adds, so
it misses every one after the platform move; purchases do not move, because
both platforms call a purchase `purchase`. Removing repeated event deliveries
(F-03) changes no promotion window, because the doubled days hold no
promotion; it changes only the ordinary days they are compared with.

## Findings, ranked by risk

### F-05: App order times shifted by one hour — Severity: Critical

- **What it is:** every order is recorded twice, independently: the order
  system writes `order_ts`, and the storefront writes a `purchase` event
  carrying the same `order_id`. Normally the order is written 5 to 59 seconds
  after the purchase click. For app orders placed from 1 March 2025 to
  30 April 2026, `order_ts` is that same short delay plus exactly one hour.
  Web and WhatsApp orders are never shifted, and app orders before and after
  that period are not shifted either.
- **How I detected it:** I compared `order_ts` with the time of the order's
  purchase event for every order, after removing duplicate copies, with
  `work/profiling/order_time_shift.py`
  ([output](results/profiling/order_time_shift_history.txt)). Every one of the
  2,894,210 orders has a purchase event, and the gaps fall into exactly two
  groups: 2,169,589 orders at 5 to 59 seconds and 724,621 at 3,605 to 3,659
  seconds, with nothing in between. All 724,621 are app orders; per order
  month, the share of app orders shifted is 0% up to February 2025, 100% from
  March 2025 to April 2026, and 0% from June 2026. The 42 shifted orders
  recorded in May 2026 were placed on 30 April and pushed past midnight.
- **Scale:** 724,621 orders, 25.0% of all orders and 58.2% of the 1,244,873
  app orders. 43 of the 74 promotions fall in the period: 42 flash sales and
  Black Friday 2025.
- **Effect on the client's number:** counted by `order_ts`, app orders placed
  in the last hour of a promotion window are recorded after it ends and drop
  out, while orders from the quieter hour before it are pulled in. With the
  analyst's revenue definition (cancelled lines excluded), 41 of the 42 flash
  sales in the period lose 9.1% to 35.4% of their revenue (FS2602A loses the
  most); FS2512C loses 1.0%, and Black Friday 2025, a 24-hour window, loses
  1.1%. Promotions outside the period differ by 0.0% to 4.8%, from the normal
  few-second delay at window edges. The shift also explains 1,040 lines that
  look as if they were ordered the day before their export: all are shifted
  app orders recorded between 00:00 and 01:00 on the 1st, whose purchase
  happened on the last day of the previous month.
- **What I did about it:** the pipeline takes every order's time from its
  earliest purchase event, which the evidence shows is the true moment, and
  keeps the recorded time in `recorded_order_ts`. I rejected subtracting one
  hour for a fixed date range: an unshifted app order placed between 00:00
  and 01:00 on 1 May 2026 cannot be told apart from a shifted one by its date
  alone. The pipeline stops if an order's gap is neither a few seconds nor,
  for an app order, about one hour; on the full history none is, and
  1,369,287 lines read (including duplicate copies) carry the one-hour gap
  ([output](results/pipeline/build_order_lines_history_full.txt)).
- **Residual risk:** the fix needs a purchase event for every order. That
  holds for the whole history today; an order without one would keep its
  recorded time, and the pipeline counts such lines in every run (0 today). The cause of the
  shift is not in the data, so I cannot say whether other app timestamps,
  outside the orders, were shifted the same way.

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
  from the exports of 2025-12-02 and 2026-01-05. Months here are those of the
  order time as exported, before the F-05 correction.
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
  inflated by more than double because some of its lines are still `pending`
  in the earlier copy, so they count as revenue although the later export
  shows them cancelled; across November, 1,751 copies change from `pending`
  to `cancelled`.
- **What I did about it:** I proved the rule in the data before choosing it:
  where a line appears in more than one export, keep the copy from the latest
  export, because the evidence shows the later copy only ever completes a
  `pending` status. The pipeline applies it and quarantines the 220,811
  earlier copies; it stops if copies ever differ in anything but a pending
  status completing.
- **Residual risk:** the rule relies on later exports never being worse than
  earlier ones, which holds for this re-export but is not guaranteed for future
  ones. Orders from the last days of other months were never re-exported, so
  they still show `pending` although they have finished (F-04).

### F-01: Event names changed with the platform move — Severity: Critical

- **What it is:** from its first event, at 23:16 UTC on 13 July 2025
  ([output](results/profiling/time_zones_history.txt)), the new storefront
  records two of the same shopper actions under new names. A product page
  view is `page_view` before and `view` after; a cart add is `cart_add` before and `add_to_cart` after.
  `search`, `wishlist` and `purchase` keep their names. The two-year history
  therefore mixes two vocabularies for the same actions.
- **How I detected it:** first in the analyst's report. On the copy of the
  history at scale 0.02, her script returned 0 views and 0 cart adds for all
  43 promotions starting on or after 14 July 2025, while the same promotions
  had 4,718 purchases
  ([report](results/baseline/20261212T124115Z_scale_0_02/baseline_report.csv)).
  I then confirmed it in the raw data of the full history by counting event
  types separately in each export layout with
  `work/profiling/event_type_vocabulary.py`
  ([output](results/profiling/event_type_vocabulary_history.txt)). The
  old-platform folders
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
- **What I did about it:** the pipeline maps both vocabularies to the new
  platform's names (`view`, `add_to_cart`), keeps the exported name in
  `source_event_type`, and stops with the platform and the name if any event
  type outside a platform's known list appears.
- **Residual risk:** the other columns of the two platforms differ too, and
  are handled where they matter: prices are in pesewas on the new platform
  (see "Looked wrong, is not wrong") and customer ids are written differently
  (F-07). A future platform change could introduce names that no mapping
  covers; the stop rule catches that, and the column contract stops a renamed
  or retyped column.

### F-04: Late-month orders frozen as pending — Severity: High

- **What it is:** each monthly order export records the status an order had on
  the day the export was taken. Orders placed in the last five days before an
  export (the last five days of the month) had often not finished yet, so
  they were exported as `pending`. Only November 2025 was exported again
  later (F-02); every other month's late orders are still `pending` in the
  data, although they finished long ago.
- **How I detected it:** after removing duplicate copies, I measured the share
  of pending lines by the number of days between the order date and its export
  date, with `work/profiling/pending_status.py`
  ([output](results/profiling/pending_status_history.txt)). Days and months
  are counted from the order time as exported, before the F-05 correction.
  Orders placed 2 to 6 days before their export are 69.6% to 70.0% pending; orders placed 7 days
  or more before are never pending. The output also shows 1,040 lines dated
  1 day before their export (71.3% pending); these are app orders from the
  last day of the month whose recorded time was shifted past midnight
  (F-05). November 2025, the only month exported again a month later, has no
  pending lines.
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
  promotion figures show delivered revenue as the headline and returned,
  cancelled and pending revenue each in its own column, plus an estimate of
  how pending revenue ends, clearly labelled as an estimate. Headline revenue
  counts delivered lines only, the money Kloud Kart kept: across all
  promotions, retail customers return and cancel at the same rates inside and
  outside promotion windows (3.57% against 3.49% returned, 6.05% against 5.99%
  cancelled), so this choice does not bias the comparison, but single
  promotions range from 1.2% to 20.7% returned and 2.1% to 28.4% cancelled,
  so each is shown rather than hidden
  ([output](results/profiling/returns_history.txt)). The estimate uses the
  only observed outcome of pending lines: in the November 2025 re-export,
  90.7% of them became `delivered`, 5.6% `cancelled` and 3.7% `returned`, so
  only the delivered share is estimated as headline revenue. The decisions
  are recorded in [ADR-003](decisions/ADR-003-promotion-lift-baseline.md)
  and applied in `lake.marts.promotion_performance`: retail revenue by status, the
  expected delivered share of pending revenue, and each promotion's returned
  and cancelled rates beside its category's usual rates outside promotions.
- **Residual risk:** the estimate rests on one month. November holds Black
  Friday, so its cancellation and return rates may not represent other months.

### F-09: One buyer is a third of all revenue — Severity: High

- **What it is:** customer 100001 buys like a wholesaler. Across the two
  years it placed 11,215 orders for 3,696,180 units, averaging about 110 units
  per line in every month, through all three channels. The
  next largest customer bought 10,486 units. Lines of 1 to 3 units are 97.1%
  of all lines, this account's included.
- **How I detected it:** I measured order lines by quantity, customers by units
  bought, the largest lines, and each promotion's revenue from its largest
  line and from lines of more than 10 units, then compared this customer with
  everyone else, with `work/profiling/quantities.py`
  ([output](results/profiling/quantities_history.txt)). Lines are placed in
  promotion windows by their purchase event time, which corrects F-05; cancelled
  lines are left out.
  - It is a real, active account: 11,868 sessions, activity in all 24 months,
    growing over time with a December peak like other customers.
  - It shops like a buyer who reorders known products: 2.6 product views per
    purchase against 10.6 for everyone else, one cart add per purchase
    (35,647 cart adds for 35,637 purchases), and 18 searches in two years.
  - It responds to promotions like everyone else. Promotion windows cover 192
    of the 17,520 hours in the history; inside them it orders 7.65 times as
    often per hour as outside, against 7.24 times for all other customers.
- **Scale:** 2,119,737,589.91 GHS, 35.3% of all revenue, and 34.8% of the
  revenue inside promotion windows. Of the 33,578 lines with more than 10
  units, 33,561 are this customer's; 17 other customers bought more than 10
  units once each.
- **Effect on the client's number:** lines of more than 10 units carry 7.0% to
  55.8% of each promotion's revenue, and a promotion's single largest line
  carries up to 17.8% (FS2411A: 132 bags of rice). In 15 of the 74 promotions
  one line is more than 10% of the revenue. With about 12 of its orders per
  promotion on average, whether a promotion looks strong or weak can depend
  on whether this one buyer ordered during its two hours. Removing the account
  would be wrong too: it responds to promotions, so it is part of their
  effect.
- **What I did about it:** `lake.marts.promotion_performance` shows the large
  buyers' orders and revenue, the retail figures (everyone else) and the
  total, with a lift for each. The verdict is given on retail, because on the
  total the margin of error is ±93.7% against ±29.7% for retail revenue
  ([ADR-003](decisions/ADR-003-promotion-lift-baseline.md)). Promotions
  where one line is more than 10% of revenue are flagged: 15, as profiled. The
  pipeline finds large buyers by their quantities, not by account id: a
  customer whose median line is more than 10 units. On the history that is
  this account alone (the run records "large buyers: 1",
  [output](results/pipeline/build_promotion_performance_history.txt)), and a
  second wholesale buyer would be caught too.
- **Residual risk:** see "Could not verify": whether wholesale purchases
  should count when judging promotions.

### F-06: Finance's discount corrections cover one flash sale — Severity: High

- **What it is:** Finance's correction list has 1,891 rows, all raised on
  18 September 2026. 1,886 give the reason "promo discount not recorded on app
  orders" and set the discount a line should have had; 5 are "customer
  complaint refund". Every discount correction found in the exports is an app
  order line recorded with a discount of 0. Those not cancelled all belong to
  FS2603A (17 March 2026), apart from 11 lines bought minutes before it
  opened.
- **How I detected it:** I matched every correction to the order lines after
  removing duplicate copies, and compared Finance's amount with the discount
  the promotion implies (quantity × unit price × the promotion's discount
  percentage), with `work/profiling/corrections_check.py`
  ([output](results/profiling/corrections_check_history.txt)).
- **Scale:** the 1,891 rows (348,948.51 GHS) reconcile as follows:
  - 1,884 lines found and corrected (347,582.51 GHS);
  - 2 lines listed twice, with the same amount and reason both times
    (230.00 GHS in the second copies);
  - 5 refunds whose order is in no export (1,136.00 GHS).

  Finance's amount equals the implied discount on all but 13 of the 1,875
  rows that can be compared; the 11 lines bought before the sale opened have
  no implied discount, and the 5 refunds have no order line.
  116 corrected lines are cancelled, so correcting them changes no revenue.
- **Effect on the client's number:** with the corrections applied, FS2603A's
  revenue (cancelled lines excluded) falls from 2,722,128.51 GHS to
  2,386,176.44 GHS: 335,952.07 GHS, 12.3%. No other promotion changes. The
  promotion table, which judges promotions on retail customers and every
  status, shows the same sale's retail revenue falling 10.2%, from
  1,855,985.42 GHS to 1,666,376.31 GHS over 1,872 lines
  ([output](results/pipeline/promotion_summary_history.txt)).
  11 corrected lines (1,087.49 GHS) were bought at 17:59, just before the sale
  opened at 18:00. Their order time reads 19:00, shifted by F-05, which
  suggests Finance placed lines in the sale by the shifted order time.
- **What I did about it:** the pipeline applies each correction once, keeps
  the exported value in `exported_discount_ghs`, and tags the table before
  and after the corrections so both numbers can be shown. Read by time travel
  from the two tags, FS2603A falls from 2,718,454.13 GHS to 2,382,535.56 GHS
  (12.4%), and exactly the 1,884 corrected lines differ between them
  ([script](ops/correction_time_travel.py),
  [output](results/pipeline/correction_time_travel_history.txt)). The figures
  above differ by 7 lines, all timing: the pipeline times a line by its
  order's first purchase (F-05), so 6 lines (3,808.37 GHS) bought in the
  window in orders begun before it fall outside, and 1 line (133.99 GHS) the
  other way. Every list row is
  recorded with its outcome, including the 5 refunds as "order not in
  exports". Lines bought before the sale are applied as Finance listed them
  and flagged for Finance to confirm. The pipeline times a line by its
  order's earliest purchase (F-05), so it flags 12 lines in 7 orders: the 11
  above, and the second line of an order whose first product was bought at
  17:59:34 and whose second at 18:00:21
  ([output](results/pipeline/build_order_lines_history_full.txt)). Fashion
  products already showed the 25% sale price from at least 17:50, so these
  shoppers paid the sale price.
- **Residual risk:** the same symptom appears far beyond FS2603A; see "Could
  not verify". The 13 rows where Finance's amount differs from the implied
  discount are applied as listed, unexplained.

### F-03: Three days of events delivered twice — Severity: High

- **What it is:** the new platform's events from 10, 11 and 12 February 2026
  were delivered twice. The first copies arrived as normal, in the arrival
  folders of 9 to 15 February. Second copies of all of them arrived together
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
  copy per `event_id` loses nothing. The pipeline keeps each event's first
  delivery and quarantines the 429,495 later copies; it stops if copies ever
  differ in anything but where they arrived.
- **Residual risk:** the rule assumes `event_id` is unique per real event. It
  holds across the whole history apart from these copies. The two platforms
  write ids in different formats (every old-platform id is `E` followed by
  digits, every new-platform id is `ev` followed by digits), so an id never
  matches across platforms; a future platform could reuse a format, which the
  rule would not detect.

### F-08: No trading for two days during the platform move — Severity: Medium

- **What it is:** around the move to the new storefront, the data hold no
  orders and no shopper events for two whole days. The last order before the
  gap is at 23:58 on Friday 11 July 2025 and the next at 23:59 on Sunday
  13 July; shopper events stop at 00:35 on 12 July and resume at 23:16 on
  13 July. The order system and the storefront record independently, and both
  are silent.
- **How I detected it:** the first and last event of each platform showed the
  gap in `work/profiling/time_zones.py`
  ([output](results/profiling/time_zones_history.txt)). I then counted events
  and orders per hour from 11 to 15 July 2025 and per day for July 2025, and
  listed every gap of more than one hour across the whole history, with
  `work/profiling/dark_days.py`
  ([output](results/profiling/dark_days_history.txt)). Orders are placed at
  their true time, taken from the purchase event; every order has one.
- **Scale:** one gap in two years: 48.0 hours without orders and 46.7 hours
  without events. No other gap in either source is longer than one hour. The
  days either side are normal: 5,921 orders on 11 July (a flash-sale day) and
  3,345 on Monday 14 July. On the next two weekends, a Saturday and Sunday
  together had 6,777 and 6,932 orders.
- **Effect on the client's number:** no promotion falls in the gap. But
  promotions are compared with ordinary days, and 12 and 13 July hold 0 and
  1 orders. Counted as ordinary days, they lower the baseline, so a
  promotion compared with them looks better than it was. How much depends on
  the baseline definition (ADR-003).
- **What I did about it:** I leave 12 and 13 July 2025 out of the ordinary
  days. The promotion table does this by rule, not by date: any day with
  fewer orders than 10% of the median day's is left out of every baseline and
  listed in the run's counts. On the full history that is 12 and 13 July 2025
  and the two partial edge days, 30 September 2024 and 1 October 2026, so a
  future outage cannot enter the baseline unnoticed. The order-lines step
  also reports every day with no orders (12 July 2025). The comparable
  ordinary days are defined in
  [ADR-003](decisions/ADR-003-promotion-lift-baseline.md).
- **Residual risk:** see "Could not verify": whether customers could not
  shop, or both systems failed to record. Either way the two days are not
  ordinary.

### F-07: Customer identity written differently across sources — Severity: Medium

- **What it is:** two sources write the same customer facts in different
  forms. An anonymous shopper (not logged in) has an empty `customer_id` on
  the old platform and `0` on the new one. Order exports store `customer_id`
  as a number (`123`) up to the 2025-07-02 export and as text (`C0000123`)
  from the 2025-08-02 export.
- **How I detected it:** the text form first appeared in the schema inventory
  (`work/profiling/schema_inventory.py`,
  [output](results/profiling/schema_inventory_history.txt)). I then counted each form per
  platform, event type and export variant, and compared every purchase
  event's customer with its order's customer, with
  `work/profiling/customer_ids.py`
  ([output](results/profiling/customer_ids_history.txt)).
  - Each platform uses only its own form of "anonymous"; neither has a
    negative id.
  - Every v2 value is `C` followed by 7 digits; v1 and v2 both run from
    customer 1 to 300,000, with no empty values.
  - All 5,089,479 purchase events carry the same customer as their order once
    the text form is reduced to its number, and 256,905 customers appear in
    both order variants: one numbering, two formats.
- **Scale:** 11,048,623 anonymous old-platform events (empty) and 22,591,004
  anonymous new-platform events (`0`); 3,494,707 order lines (68.7% of
  5,089,479) in the text form.
- **Effect on the client's number:** none on the analyst's report, which does
  not use customers. Any customer-level measure, such as unique shoppers per
  promotion or new against returning buyers, would be wrong. Customer `0`
  would count as one shopper with 22.6 million events, while the same
  anonymous shoppers on the old platform drop out of counts; and the 256,905
  customers in both order variants would each count twice if `123` and
  `C0000123` were compared as they are.
- **What I did about it:** the schemas already read the two order variants
  separately, because Spark cannot combine a number column with a text
  column. The pipeline writes anonymous as empty on both platforms and each
  order's customer as its number, keeping the exported value in
  `source_customer_id`. It stops on any id that is negative or does not
  match its variant's form.
- **Residual risk:** I assume `0` is never a real customer; no order, and no
  purchase event, has customer `0` or an empty customer, which supports it.

### F-10: Promotion prices go live before the advertised start — Severity: Low

- **What it is:** every promotion's price appears on its category's products
  before the calendar's start time and is charged at checkout. It ramps up
  from about 50 minutes before the start: none of the events more than an hour
  before show it, 21% between 60 and 30 minutes before, 67% between 30 and 15,
  and about 80% in the last 10 minutes. After the end, product pages and
  carts still show the promotion price for 21 to 78 minutes (median 37), but
  no purchase is charged it.
- **How I detected it:** profiling found 25% off Fashion showing from at least
  17:50 for FS2603A's 18:00 start, and Finance's list holds 11 lines bought
  minutes before a promotion opened. I then compared every event's price with
  its promotion's price from two hours before each promotion to two hours
  after it, by minute, platform and device, and matched the retail lines
  bought outside the window to their purchase events' prices
  ([script](profiling/early_sale_prices.py), [output](results/profiling/early_sale_prices_history.txt)).
  - All 74 promotions show it, starting 44 to 50 minutes early (median 47.5).
  - It is the shop, not one app: both platforms and all four devices show the
    promotion price on 36% to 55% of their events in the two hours before a
    start.
  - Before the start, 9.3% of purchase events are at the promotion price, and
    1,620 of the 1,921 retail lines bought at it (84%) have the discount
    recorded. After the end, none of the 11,512 purchase events is.
- **Scale:** 1,035 retail orders and 1,552,696.10 GHS of retail revenue bought
  at a promotion's price before its start: 0.49% of the promotions' window
  orders and revenue, at most 1.25% of any one promotion's (FS2505A).
- **Effect on the client's number:** the promotion table counts the window the
  calendar sets, so these early sales are left out of the promotion and
  slightly understate it. At most 1.25% of a promotion's revenue against a
  margin of error of ±29.7%, they cannot change a verdict. The cost is
  elsewhere: the discount is given for 44 to 50 minutes before the time
  Kloud Kart advertised.
- **What I did about it:** the table keeps the calendar's window, which is
  what the promotions promised and what the comparison days are matched on,
  and this finding records what that leaves out. The 11 lines Finance listed
  as bought before a promotion opened are part of this effect.
- **Residual risk:** see "Could not verify": whether the early start is
  intended.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Event prices use two units: `price_ghs` on the old platform, `price_pesewas` on the new | Looks like mixed units that would distort any comparison across the platform move | Against the catalogue price, every old-platform price is exactly 1× (cedis) and every new-platform price exactly 100× (pesewas), in every month; order lines are always cedis. Dividing pesewas by 100 makes them comparable ([output](results/profiling/price_units_history.txt)) |
| Some event prices are 0.6 to 0.9 of the catalogue price | Looks like wrong prices | They are promotion prices, in exact steps of 10%, 15%, 20%, 25%, 30% and 40% off; 99.6% of the purchase events showing a reduced price fall inside a promotion window ([output](results/profiling/price_units_history.txt)) |
| Old-platform event times, order times and the promotion calendar carry no time zone | Looks as if they could be in a different zone from the new platform's UTC times, shifting events against promotion windows | All are UTC, which is Ghana's local time all year. On both platforms, outside the app shift of F-05, every order is recorded 5 to 59 seconds after its purchase event; and for all 74 promotions the traffic jump is largest exactly at the calendar's start time (about 4× in 15 minutes), with none an hour either side ([output](results/profiling/time_zones_history.txt)) |
| 583 events fall just outside the two years of history: 113 between 23:19 and 23:59 on 30 September 2024, and 470 between 00:00 and 00:25 on 1 October 2026 | Looks like events with wrong dates | The orders cover exactly 1 October 2024 to 30 September 2026. Every one of these events belongs to a session that also has events inside that window: they are visits that crossed midnight at either end. None is a purchase. I keep them, and leave the two partial days at the edges out of the ordinary-day baseline ([output](results/profiling/event_times_history.txt)) |
| Events arrive in folders dated after they happened | Looks like misfiled or late data | It is normal delivery delay with a clear limit. Counting each event at its first delivery, 87.2% of new-platform events arrive the same day and none later than 4 days. 158,061 old-platform events from the last hours of a month arrive in the next month's folder; none arrive before they happened. This means reprocessing one month must also read the start of the next month's folders ([output](results/profiling/event_times_history.txt)) |
| One product of 1,200, "Ankara House Accessorie N231", holds 14.4% of all product events (14,489,645) and of all order lines (734,770) | Looks like a bot, a tracking loop or duplicated rows | No session holds more than 144 events, so its events are spread over at least about 100,600 sessions: it is genuinely popular. It draws traffic more than money, with 3.3% of revenue; two phones hold 36.9% of revenue. Its concentration matters for processing speed, not for the numbers ([output](results/profiling/skew_history.txt)) |
| Some promotions' revenue lift is far larger than their order lift: FS2608B's retail revenue is 148 times its comparison days' mean, its orders 36 times | Looks like a price error, double counting or a broken baseline | Shoppers buy the hero product. FS2608B's hero, a washing machine listed at 9,349.99 GHS, is 82.0% of the window's retail revenue against 3.1% on ordinary days, and baskets grow from 1.07 to 1.77 lines. Across the 74 promotions, (1 + revenue lift) / (1 + order lift) rises with the hero's price, from 0.86 below 500 GHS to 3.54 between 5,000 and 10,000 GHS. Every line is at its list price apart from free gifts, and the clickstream, a separate source, agrees: with the change in lines per order taken out, order lift and purchase-event lift match within 0.7% for all 74 promotions ([script](profiling/large_lifts.py), [output](results/profiling/large_lifts_history.txt)) |
| 10,773 order lines have a unit price of 0 | Looks like missing prices or lost revenue | They are free gifts. Every one has a quantity of 1 and no discount, and every one is in an order that also has paid lines. The products are also sold at full price; the 15 most often given are all groceries. No line anywhere has a discount larger than its price, so no line has negative revenue ([output](results/profiling/quantities_history.txt)) |
| 30.5% of sessions (3,737,211) never identify a customer, and none of them buys | Looks like lost customer ids or broken tracking | Buying needs a login: every purchase event and every order line has a customer. No session mixes anonymous and logged-in events or carries two customers, so anonymous sessions are visitors who browsed without signing in ([output](results/profiling/customer_ids_history.txt)) |
| 6,751,325 events have no product and no price | Looks like missing values | Every one is a `search`, and every `search` has neither: a search is not about one product ([output](results/profiling/price_units_history.txt)) |

## Could not verify

- **The final outcome of 554,092 pending order lines (F-04).** The exports
  stop at the status each order had on its export day, and only November 2025
  was exported again. Whether the other pending orders were delivered,
  cancelled or returned is not in the data; the promotion figures report this
  revenue separately and estimate its outcome.
- **Whether shoppers paid the promotion price on 46,493 lines recorded
  without a discount.** Inside promotion windows, these lines' purchase events
  show the promotion price, but the order line records the full price and no
  discount. They appear in all 74 promotions, all channels and all months, and
  the discounts they imply total 14,772,433.38 GHS (all statuses); excluding
  cancelled lines, 0.8% to 11.3% of each promotion's revenue. Finance's list
  (F-06) covers 1,427 of them. Lines with a recorded discount carry a promo
  code 100% of the time, these only 11.5%, so the likely cause is that the
  discount applies only when a code is entered while the storefront shows
  everyone the promotion price. What customers were charged is not in the
  data, so I do not apply these discounts; the promotion table shows them
  apart, as a sensitivity range, and the question goes to Finance
  ([output](results/profiling/corrections_check_history.txt)).
- **Whether the largest buyer's purchases should count when judging
  promotions (F-09).** Customer 100001 buys like a wholesaler and is 35.3% of
  revenue. Whether it is a reseller with its own price agreement, and whether
  Kloud Kart wants promotions judged with or without it, is a business
  question the data cannot answer, so the promotion figures show both and the
  question goes to Nana ([output](results/profiling/quantities_history.txt)).
- **Whether the shop was closed on 12 and 13 July 2025 (F-08).** Both the
  order system and the storefront are silent for the same 48 hours, which
  points to the shop being offline during the platform move rather than lost
  records. The data cannot show what customers saw, so I cannot rule out that
  both systems failed while customers still shopped
  ([output](results/profiling/dark_days_history.txt)).
- **Whether promotion prices are meant to go live early (F-10).** Every
  promotion's price is shown and charged from 44 to 50 minutes before its
  advertised start. Whether that is intended, for example prices published
  ahead so pages are ready at the start, or a scheduling fault that gives the
  discount away early, is not in the data; the question goes to Nana
  ([output](results/profiling/early_sale_prices_history.txt)).
