# ADR-003: Measure promotion lift against every ordinary day within 14 days, on retail orders placed

- **Status:** Accepted
- **Date:** 2026-12-13
- **Decision owner:** Ainoo Ebenezer (Data Engineer)

## Context

Nana asked for each promotion's views, cart adds, purchases, orders and
revenue net of discount inside its window, "compared with the same window on
comparable ordinary days, so the lift is visible, not assumed". Lift is the
promotion window divided by that comparison, minus one. If the comparison is
wrong, every verdict is wrong, so the definition of a comparable ordinary day
and the measure the lift is computed on decide the answer.

Profiling showed what a fair comparison has to survive
([data findings](../data_findings.md)):

- **Time of day and category:** flash sales are 2-hour windows on one
  category; traffic jumps about fourfold within 15 minutes of the start.
- **Growth and season:** sales grew over the two years and peak in December.
- **Export timing (F-04):** orders from the last 5 days before each monthly
  export are frozen as `pending`, so a month-end window has far less
  delivered revenue than a mid-month window, whatever happened.
- **One large buyer (F-09):** 35.3% of revenue from orders of up to 200 units,
  so one order can be 17.8% of a promotion's revenue.
- **Days that are not ordinary:** other promotions, the 48 hours with no
  trading on 12 and 13 July 2025 (F-08), and the partial days at the edges
  of the history.

I chose the definition with a placebo test
([script](../profiling/baseline_placebo.py),
[output](../results/profiling/baseline_placebo_history.txt)): each candidate
was applied to 786 windows with no promotion, each one with the same hours
and category as a real promotion, moved 5 to 10 weeks. Nothing happened in
those windows, so a good definition reports a lift close to 0 with little
spread.

- (+) **Assumptions:**

| Assumption | Verified? | How |
|---|---|---|
| Every promotion starts and ends on a whole hour, so windows can be compared hour by hour | Yes | 0 of 74 promotions off the hour (placebo output) |
| All times are UTC, so "the same hours" means the same moment of the day in every source | Yes | Time zone check ([output](../results/profiling/time_zones_history.txt)) |
| The placebo error for orders and revenue holds for views, cart adds and purchases | Yes | The promotion table measures every margin on 799 placebo windows each run: views ±18.7%, cart adds ±20.9%, purchases ±23.0%, against ±22.7% for retail orders ([output](../results/pipeline/build_promotion_performance_history.txt)) |
| Shoppers do not buy noticeably less in the days after a promotion | Yes | Against placebo windows, which carry the history's growth, the 14 days after a promotion grow 0.5 to 0.6 points less than the days before: 39 to 41 of 74 promotions below the placebo median (sign test p = 0.42 to 0.73). The first day after is 4.5 points lower for retail revenue, one of up to 28 baseline days. A before-only baseline changes no verdict ([script](../profiling/after_promotion_dip.py), [output](../results/profiling/after_promotion_dip_history.txt)) |

## Decision

I compare each promotion with every ordinary day within 14 days either side,
at the same clock hours and on the same category, and compute its lift on
orders and revenue placed by retail customers, whatever the lines' later
status. A lift inside the measured margin of error is reported as not
distinguishable from an ordinary day.

### Comparable ordinary days

- **Same window:** the promotion's clock hours, on each day from 14 days
  before to 14 days after it.
- **Same category:** products in the promotion's category; all products for a
  site-wide promotion.
- **Left out:** any day whose window hours overlap any promotion window, 12
  and 13 July 2025, and any day outside the two years of history.
- **Baseline:** the mean of the remaining days, at most 28. The number of
  days used is reported beside every baseline; fewer than 7 is flagged.

### The measure the lift is computed on

| Measure | Used for |
|---|---|
| Orders and revenue placed by retail customers, every status | the lift and the verdict |
| Delivered revenue, with returned, cancelled and pending revenue in their own columns and the labelled estimate for pending (F-04) | the headline revenue, as decided for F-04 |
| The same measures including the largest buyer | shown beside retail, with promotions where one line exceeds 10% of revenue flagged (F-09) |
| Revenue before Finance's corrections, and revenue if the unrecorded discounts were applied | auditing and the sensitivity range (F-06) |

### Margin of error

From the placebo test, 90% of ordinary windows fall within these lifts, so a
promotion's lift inside them is not evidence of an effect:

| Measure | Margin (90% of placebo windows) |
|---|---|
| Retail orders | ±22.8% |
| Retail revenue, every status | ±29.7% |

The table that applies this is `lake.marts.promotion_performance` (ADR-001),
one row per promotion, rebuilt in full whenever the curated tables are
published.

### How the table applies it

- **The margin is measured on every run, not copied.** The job computes the
  same lift for placebo windows (each promotion's hours and category moved 5
  to 10 weeks to a time with no promotion) with the same code as the real
  lifts, and takes the 90% bound per measure. On the history it finds ±22.7%
  for retail orders and ±29.7% for retail revenue from 799 windows. The
  profiling above found ±22.8% from 786: it kept only windows where every
  candidate definition had at least 2 comparison days, while the table needs
  that only for the chosen one, so 13 more windows qualify. A new export or a larger history gets its own margin.
  With fewer than 50 placebo windows (a history of a few months) the margin
  is left empty and the verdict says it is not measurable.
- **The days left out are found by rule, not by date:** any day with fewer
  orders than 10% of the median day's. On the history that is 12 and 13 July
  2025 and the partial edge days, 30 September 2024 and 1 October 2026.
- **The large buyer is found by quantity, not by account id:** a customer
  whose median line is more than 10 units. On the history that is one
  account, the one of F-09.
- **Each lift measure has its margin and the two retail measures a
  verdict:** higher than, lower than, or not distinguishable from ordinary
  days.

## Alternatives considered

Placebo results for retail revenue of every status:

| Definition | Bias (mean lift) | Mean error | Margin (p90) |
|---|---|---|---|
| A: same weekday, 4 weeks before | +2.14% | 16.76% | 38.87% |
| B: same weekday, 4 weeks before and after | +0.37% | 15.44% | 34.30% |
| B with the median | +2.24% | 16.22% | 34.45% |
| **Chosen: every ordinary day within 14 days** | **+0.45%** | **14.50%** | **29.65%** |

### Alternative A: The same weekday in the 4 weeks before

- **How it would work:** the baseline is the same hours on the 4 previous
  same weekdays.
- **Why it is attractive:** it uses only the past, the way a forecast would,
  and it controls for the day of the week.
- **Why rejected:** it has the largest bias and error of the four, because
  it lags behind growth, and it cannot score the first two promotions
  (FS2410A and FS2410B), whose 4 previous weeks fall before the history
  starts.

### Alternative B: The same weekday, 4 weeks before and 4 after

- **How it would work:** the baseline is the same hours on 8 same weekdays
  centred on the promotion, by mean or median.
- **Why it is attractive:** centring on the promotion cancels growth, and the
  weekday stays matched.
- **Why rejected:** with 8 days, the noise of each day weighs more than the
  weekday effect it removes; its margin is 34.3%, against 29.7% for up to 28
  days within two weeks. On this history, averaging more days matters more
  than matching the weekday.

### Alternative C: Compute the lift on delivered revenue

- **How it would work:** the lift uses the headline revenue, delivered lines
  only.
- **Why it is attractive:** one revenue figure everywhere, and the one that
  matches the money Kloud Kart kept.
- **Why rejected:** its placebo margin is 65.8% to 70.2%, and windows in the
  last 5 days of a month show a lift of -62% to -66% when nothing happened,
  because their orders were still `pending` at the export (F-04). Every
  month-end promotion would look like a failure.

### Alternative D: Compute the lift on all customers

- **How it would work:** the lift includes the largest buyer.
- **Why it is attractive:** it matches total revenue.
- **Why rejected:** its placebo margin is 93.9% to 134.7%, with a bias of
  +9% to +35%: whether the largest buyer happened to order in a window
  decides the lift (F-09). Its revenue is still shown, beside retail.

## Consequences

- **What this buys:** a lift with almost no bias and a stated margin of
  error, so Nana can tell an effect from noise; month-end promotions are not
  punished for the export timing; one wholesale order cannot decide a
  verdict; every promotion can be scored, including the first ones.
- **What this costs:** the lift is on orders placed, not on the money kept,
  so the table carries two revenue views that need explaining; comparison
  days mix weekdays; days after the promotion are part of its baseline.
- **What it costs the client if I am wrong:** if shoppers bought less in the
  days after a promotion, those days would lower the baseline and overstate
  the lift. Measured on the history, they do not, beyond chance, and a
  before-only baseline changes no verdict (assumptions above). The effect
  would in any case have to be large to matter: the
  real lifts in retail revenue under this definition run from +107.1%
  (BLACKFRI24) to +14,669.5% (FS2608B), all
  four definitions agree on the direction for all 72 promotions they can
  score, and the measured margin is ±29.7%.
- **What would make me revisit this:** a dip after promotions appearing in
  new data (rerun `after_promotion_dip.py`), which would move the baseline to
  the days before only; Nana asking for
  lift on money kept, which would need a different correction for export
  timing.

## What this survives

- (+) **Evidence / tests run:** the placebo test on the full history: 786
  windows, four definitions, four measures, and the late-month split
  ([output](../results/profiling/baseline_placebo_history.txt)). Timings are
  not part of this decision.
- (+) **Challenges it withstands:**
  - **3× growth:** the definition is per window and category; more data only
    narrows the noise.
  - **The known data issues:** export timing (F-04), the largest buyer
    (F-09), the dark days (F-08) and the app time shift (F-05, via true
    order times) are all handled by the definition rather than by
    adjustments afterwards.
  - **The strongest alternative, same-weekday matching:** measured, and less
    accurate here; it remains the fallback if the after-promotion dip proves
    real.
  - **"Your baseline is chosen to make promotions look good":** the
    definition was chosen on windows with no promotion, before looking at
    which one gives the biggest lifts, and every definition gives the same
    direction for every promotion.
- (+) **Where it is weakest:** the verdict counts revenue of every status,
  so a promotion whose orders are later cancelled or returned more than usual
  still counts them (the return and cancellation rates sit beside it for that
  reason); and the margin of error is measured on this history's own
  ordinary windows, so it is only as representative as those two years.
