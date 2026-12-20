# ADR-004: Run the curated history on one machine; Kloud Kart does not need a cluster

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Ainoo Ebenezer (Data Engineer)

## Context

Nana asked for "a straight answer on whether Kloud Kart needs distributed
processing for this at today's volume and at triple it, and what the cheaper
alternative would have been". The brief requires the answer to be tested
against at least one single-machine alternative that is actually run. Every
figure below was measured inside the provided containers with their limits
unchanged ([runtime report](../runtime_report.md)).

What the measurements show:

| Engine, on one machine | Today (107.9M raw events) | Twice today (216.0M) | Three times today |
|---|---|---|---|
| Adwoa's Pandas script, 2 CPUs and 2 GB | Killed for running out of memory; survives only 2.5% of the history | not run | not run |
| Spark, local mode, 4 CPUs and 6 GB: full rebuild | 1,153.6 s (target 1,200 s) | 1,967.7 s | about 2,780 s, projected |
| Spark: the events part of a full rebuild | 878.3 s | 1,642.2 s | about 2,410 s, projected |
| DuckDB, one process, the same container: the same events part | 319.0 s | 364.6 s | 684.2 s in 1 of 3 runs; the other 2 ran out of memory |

- DuckDB's output matched the curated Iceberg tables row for row at both
  measured volumes, so the two engines did the same work.
- Neither engine ran short of memory today or at twice: both peaked at 67
  to 75% of the 6 GB limit and spilled to disk instead of growing.
- The generator stops at twice today's volume. For three times, DuckDB read
  today's history and the twice-today copy as one input; the run that
  finished did exactly their combined work, 323.9M rows, 0 unexplained. Two of
  its three runs ran out of DuckDB's 4 GB memory limit while grouping the
  event ids to find repeated deliveries; the one that finished peaked at 86%
  of the container's limit. Three earlier runs, whose longer event ids no
  longer fit DuckDB's inline strings, ran out at the same step. Spark at three times was not run and stays a
  projection, a straight line that for DuckDB proved 67% too fast.
- The data is small for a cluster: about 2 GB of raw clickstream today, 3.8 GB
  at twice the volume, and a curated events table of 1.7 GiB.

- (+) **Assumptions:**

| Assumption | Verified? | How |
|---|---|---|
| DuckDB and Spark did the same work, so their times compare | Yes | Row counts and a hash over every column agree at both volumes ([today](../results/checks/single_machine_agreement_history.txt), [twice](../results/checks/single_machine_agreement_scale_2_0.txt)) |
| Three times today's volume continues the line through the two measured volumes | No: wrong for DuckDB, which took 684.2 s against about 410 s projected and ran out of memory in 2 of 3 runs; unmeasured for Spark | Three DuckDB runs on today's and twice-today's histories read as one ([runtime report](../runtime_report.md#single-machine-against-spark-today-at-twice-and-at-three-times-the-volume)) |
| The lab laptop is the machine the targets refer to | Yes | The brief sets the targets "on the lab machine", inside the provided containers |

## Decision

Kloud Kart does not need distributed processing for this history today:
one ordinary machine does the work, measured. At three times the volume a
cluster is still not the fix, but this laptop is not enough as configured:
one process did the heaviest part in 684.2 s, inside the target, yet ran out
of memory in 2 of 3 runs. What ran out is memory on one machine, so the
cheaper step is one machine with more memory, or a duplicate check that
groups one month at a time; neither is tested. I keep the
pipeline as built, Spark in local mode on one machine, because it meets
today's targets and already publishes to Iceberg through branches
([ADR-002](ADR-002-duplicates-and-corrections.md)). When the volume grows
past what it can rebuild in 20 minutes, the next step is a single-machine
columnar engine for the events step, or a machine with more cores, not a
cluster.

The cheaper alternative, the answer to Nana's second question: a
single-process engine such as DuckDB on the same laptop would have done the
heaviest part of the work 2.8 times faster today and 4.5 times faster at
twice the volume, with the same results and no cluster. At three times it
needs more memory than this laptop gives it.

## Alternatives considered

### Alternative A: A Spark cluster

- **How it would work:** run the same jobs on several machines, so each reads
  and shuffles a share of the data.
- **Why it is attractive:** it adds cores and memory as the data grows, and
  the jobs would run unchanged.
- **Why rejected:** no measurement shows a need for it. On one machine the
  pipeline meets today's targets, neither engine ran short of memory at twice
  the volume, and a single process on the same hardware was 2.8 to 4.5 times
  faster than Spark. At three times, what one process ran short of was memory
  in one step, which one larger machine supplies more cheaply than several. A cluster adds machines to buy and run, network shuffles
  and an operations burden, with no cloud budget to pay for them.

### Alternative B: Move the whole pipeline to DuckDB now

- **How it would work:** rewrite every job as DuckDB SQL, starting from
  `work/measurement/single_machine_events.py`.
- **Why it is attractive:** the measured part runs about three times faster,
  and at three times the volume it finished the events part in 684.2 s when
  it did not run out of memory.
- **Why rejected:** for now, the Spark pipeline already meets today's targets,
  reconciles every row and publishes through Iceberg branches, and it is what
  the incident runbook and the next module build on. The DuckDB version covers
  only the events part and writes plain Parquet; the order lines, Finance's
  corrections, the promotion table and the publish step would all need
  rebuilding and re-proving. Worth doing when the volume makes Spark on one
  machine miss the target, which the measurements put between today's volume
  and twice it.

### Alternative C: Keep the analyst's Pandas script on a bigger laptop

- **How it would work:** run the script as written on a machine with more
  memory.
- **Why it is attractive:** no new tools; Adwoa already knows the script.
- **Why rejected:** it was killed at 3% of the history in 2 GB, and its memory
  grows about 630 MiB for each 1% of the data: about 62 GiB for today's
  history and 185 GiB for three times it, by extrapolation. The memory comes
  from how it loads data, all at once and copied, so more memory only delays
  the failure.

## Consequences

- **What this buys:** no cluster to build or pay for; the measured pipeline
  stays in place; a tested, measured path for growth (the DuckDB events step
  already produces identical rows).
- **What this costs:** the full-rebuild target holds with little margin today
  (7% at the median of three runs of the final code, 1,114.8 s; the slowest
  of them took 1,371.9 s), and only on a quiet machine. Spark on this machine stops meeting it as
  the volume grows: 1,967.7 s at twice today's volume.
- **What it costs the client if I am wrong:** if the data grew much faster
  than three times, or the questions needed far more than this history, one
  machine could stop being enough; the rebuild would then take longer than
  20 minutes, not give wrong numbers.
- **What would make me revisit this:** a full rebuild over 20 minutes on the
  lab machine (the trigger to move the events step to a single-machine engine
  or more cores), a run that runs out of memory on today's volume (at three
  times it already does, on this laptop), or a volume beyond three times
  today's, which was not measured.

## What this survives

- (+) **Evidence / tests run:** the Pandas baseline at six scales; Spark full
  rebuilds and month runs at nine tuning steps; Spark and DuckDB at today's
  volume and at twice it; DuckDB at three times; the agreement check at
  today's and twice today's volume. All in the
  [runtime report](../runtime_report.md).
- (+) **Challenges it withstands:**
  - **"Spark is the big-data tool, so use it at scale":** on this data, on
    the same hardware, a single process was faster; the measured gap widened
    from 2.8 to 4.5 times as the volume doubled.
  - **"At three times the volume one machine will not cope":** partly
    right for this laptop: the single process finished once in 684.2 s and
    ran out of memory twice. What it lacked was memory in one step, not
    processors or machines, so the answer is a larger single machine before
    a cluster.
- (+) **Where it is weakest:** at three times only DuckDB was run, from two
  histories read as one, and it finished once in three runs; that a machine
  with more memory would finish every time is inferred from where it failed,
  not tested; Spark at three times is projected; the DuckDB comparison covers the
  events part (76% of Spark's full rebuild), not the whole pipeline; and every
  measurement comes from one laptop whose speed varied by up to 52% with heat
  and other applications.
