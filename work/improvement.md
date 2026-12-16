# Improvement beyond the brief: data-quality trend alerts

## The problem it solves

The reconciliation proves that every row read is either curated, quarantined
or deliberately left out. It cannot see a fault in what was delivered. If an
export day never arrives, or a month arrives twice under new ids, every row
that did arrive still balances, the run publishes, and the promotion numbers
move.

This history holds three such faults. I found each one by hand while profiling
in Phase 2:

- **F-08:** no trading on 12 and 13 July 2025. Counted as ordinary days, those
  two days would have lowered the baseline that every July promotion is
  compared with.
- **F-02:** November 2025's order lines were exported twice, 220,809 rows. Left
  in, they would have doubled the revenue of November's three flash sales.
- **F-03:** 429,495 events from 10 to 12 February 2026 were delivered twice.
  This doubled those days' views and cart adds.

The deduplication catches F-02 and F-03 only because the copies kept their
ids. Nobody will profile the next month by hand. Without a check, the first
person to notice a missing day would be Nana, looking at an implausible lift.

## What I built

[`work/ops/quality_trends.py`](ops/quality_trends.py) is a read-only command.
It runs after a pipeline run has published, for the whole history or one
month:

```bash
spark-submit --driver-memory 3g /home/jovyan/work/ops/quality_trends.py history [YYYY-MM]
```

It judges each full month against itself and against the three months before
it, with four rules:

| Rule | Fires when | The fault it stands for | Margin on this history |
|---|---|---|---|
| Thin day | a day has under 25% of the month's median day of events or order lines | an export day missing or cut short | the smallest ordinary day of events is 57% of its month's median (December 2025, whose median the flash sales raise); F-08's days are under 0.3% |
| Repeated copies | over 1% of a month's events or order lines are quarantined as repeated copies | an export delivered twice | ordinary months have none or a handful; F-02 is 50.0%, F-03 8.9% |
| Volume drop | a month's median day is below 70% of the median of the three months before | a source shrinking | no month's median day fell below the three before it; drops only, because December's rise is real |
| Orders per event | order lines per 1,000 events move more than 20% from the three months before | one source missing, or doubled under new ids, against the other | every month is between 47.1 and 47.4 |

An alert that a finding already explains is printed with the finding's id. The
known ones are listed in the command, so an alert is cleared only by writing
down what caused it. Any other alert is new, and the command exits with code
3. A scheduler can hold that month's numbers until a person has looked. Exit
code 2 is already taken by the pipeline's stop rules, and 1 by errors.

[`work/checks/quality_trends_check.py`](checks/quality_trends_check.py)
reads the real daily counts once. It then plants one fault at a time in a copy
of those counts; the exports and tables are never touched.

## What it is worth to Module 5B, Adwoa and Nana

**Module 5B** gets a gate it can run after every monthly load: exit code 0
means the month looks like the months before it. Run on the history
([result](results/checks/quality_trends_history.txt)), it judges all 24 full
months and raises exactly four alerts, all explained by F-02, F-03 and F-08.
It exits with 0. The check ([result](results/checks/quality_trends_check_history.txt))
passes all nine of its tests:

- **No finding to explain them:** with the explanations removed, the rules
  alone find exactly F-02, F-03 and F-08, the faults that took me hours of
  profiling to find.
- **A missing day:** one export day of events missing (14 May 2026) raises one
  new alert, "thin day".
- **A duplicated month of orders:** June 2026's order lines exported twice
  raises one new alert, "repeated copies".
- **Half a month's orders missing:** losing half of April 2026's order lines
  raises two new alerts, "volume drop" and "orders per event".
- **Copies under new ids:** August 2026's events delivered twice under new
  ids, which the deduplication cannot catch, raises one new alert, "orders per
  event".
- **One month judged on its own:** May raises its missing day; June stays
  quiet; February's F-03 is raised but already explained, so nothing new.

**Adwoa** no longer has to profile every month to trust it. The command reads
only daily counts, so it takes about 20 seconds on the full history, against
the hours Phase 2 took. The `dev` dataset, about 50 times smaller, raises the same
four alerts, so the thresholds do not depend on how much data there is.

**Nana** sets the budget from months that have passed this check. When one
has not, the problem is caught before it reaches her as an implausible lift.

## What it cost

- **Code:** about 190 lines for the command and 115 for its check. There are
  no new tables, no change to the pipeline, and nothing to maintain beyond the
  list of explained alerts.
- **Time to run:** about 20 seconds on the full history. The pipeline does not
  call it, so the measured rebuild and month times are unchanged.
- **Limits:** it counts rows, so it does not see:
  - faults inside a row: a renamed event type (F-01) or shifted order times
    (F-05);
  - a missing hour within a day;
  - a shift within one category.

  The data findings and the pipeline's stop rules cover those. I chose the
  thresholds after seeing this history, so each one leaves a wide margin
  between the largest ordinary value and the smallest fault (the table above).
  They are a starting point, to tighten when Module 5B has more months.
