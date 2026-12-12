# Data findings — Kloud Kart

## Summary

This document is in progress. I have confirmed one finding so far (F-01): the
storefront's move to a new platform on 14 July 2025 renamed two of its event
types, so any count that looks only for the old names silently reports zero
page views and zero cart adds for every promotion since then. The full
profiling of the exports and the row-by-row reconciliation are not done yet,
so more findings will be added and the ranking may change.

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Raw clickstream exports, full history | 107,923,388 | — | Starting count of events in all clickstream files, before any cleaning. Counted with `work/profiling/event_type_vocabulary.py`. |

The remaining stages (order lines, rows removed or quarantined, and the
curated tables) are added when the pipeline is built.

## Findings, ranked by risk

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

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|

None recorded yet.

## Could not verify

Nothing recorded yet.
