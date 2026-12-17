# Memo to Nana

**From:** Ebenezer Ainoo, data engineer
**Date:** 16 December 2026
**Subject:** What two years of promotions did, and whether you need a cluster

## What I found

**Every promotion brought in more than an ordinary day, even after the
discount.** I compared each of the 74 promotions with the same hours, on the
same products, on up to 28 ordinary days around it. In their two hours, flash
sales typically took 17 times the revenue of the same two hours on an
ordinary day (the weakest about 5 times, the strongest 148 times). Each Black
Friday took about twice an ordinary day. All 74 are far beyond the normal
day-to-day swing, and shoppers did not buy noticeably less in the two weeks
after. On revenue, Marketing is right; on profit, I cannot say (below).

**The raw records would have misled you.** For 14 months every app order was
logged an hour late, which hid 9% to 35% of 41 flash sales' revenue.
November 2025's orders were recorded twice, which doubled that month's sales,
Black Friday included. A platform change renamed page views, so the old
report showed none after July 2025. All of this is now corrected.

**You do not need a cluster today, and a cluster is not the fix at three
times the volume either.** The whole history rebuilds on the lab laptop in
about 19 minutes. A bigger laptop would not rescue the current report, which
would need about 62 GB of memory today. At twice today's volume the rebuild
took 33 minutes. A faster method on the same laptop ran the heaviest part,
three quarters of the work, 2.8 to 4.5 times faster. At three times the
volume it finished that part in 11 minutes once, but ran out of memory in
two of three attempts. What runs short there is one machine's memory, so the
likely answer is one machine with more memory; I have not tested one.

**Finance's corrections changed one sale.** The 17 March 2026 fashion flash
sale lacked discounts on app orders. Correcting them lowers its revenue by
10% (12% counting every customer); it still beats ordinary days by far. Both versions are kept for
auditors.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| One trusted history Adwoa can query | Done: every raw record accounted for | [Data findings](data_findings.md#reconciliation) |
| Each promotion against comparable ordinary days | Done | [Results](results/pipeline/promotion_summary_history.txt), [how they are measured](decisions/ADR-003-promotion-lift-baseline.md) |
| Finance's corrections, with before and after | Done | [Finding F-06](data_findings.md#f-06-finances-discount-corrections-cover-one-flash-sale--severity-high) |
| Full rebuild under 20 minutes | Met: 18 minutes 35 seconds, the middle of three runs of the final version (one, with the laptop just restarted and in use, took 23) | [Measurements](runtime_report.md#did-the-targets-hold) |
| One month under 3 minutes, others untouched | Met when the laptop is otherwise idle: 2 minutes 46 seconds, the middle of three runs, all under | [Measurements](runtime_report.md#did-the-targets-hold) |
| Cluster or not | Not needed | [Decision](decisions/ADR-004-no-cluster-needed.md) |
| Adwoa's and Finance's later changes | Added without rebuilding the history | [Measurements](runtime_report.md#phase-8-the-two-requirement-changes) |

## What I recommend

Budget for flash sales with confidence in the revenue they bring. Before
deciding whether they are profitable, ask Finance for product costs. Judge
promotions without the one wholesale-sized customer, as I have, unless it is
meant to be a promotion customer.

## What I could not stand behind

- **Profit.** The records hold prices and discounts, not what the products
  cost Kloud Kart, so I can show revenue after discount but not margin.
- **46,493 order lines where shoppers saw the sale price but no discount was
  recorded.** If those discounts were given, each promotion's revenue is up
  to 11% lower. Finance needs to confirm what customers paid.
- **Orders still marked as pending.** Monthly records stop before late-month
  orders were finished: for 12 promotions, including Black Friday 2024, 59% to
  82% of the revenue has no final outcome.
- **One customer is 35% of all revenue** and buys like a wholesaler. Whether
  it should count in promotion results is your call.
- **The shop recorded almost nothing on 12 and 13 July 2025,** and sale
  prices go live 44 to 50 minutes before the advertised start. The records cannot tell
  me whether either was intended.
