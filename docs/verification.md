# Verification

How the build was checked, what every measured number is and where it came
from, and how to reproduce it. Design reasoning is in
[decisions.md](decisions.md); this document holds the evidence.

1. [How the build was checked](#1-how-the-build-was-checked)
2. [Test harness, and what production would watch instead](#2-test-harness-and-what-production-would-watch-instead)
3. [Exit checks by stage](#3-exit-checks-by-stage)
4. [Measured figures](#4-measured-figures)
5. [Reproduce it](#5-reproduce-it)
6. [The recorded run](#6-the-recorded-run)

## 1. How the build was checked

There is no real store, so correctness can't be judged by eye. The
simulator writes a manifest for every run: each planned event with its true
time, its `event_ts` and when it was published, the fault applied to each
order, and every order cut off when the run stopped (D3). The manifest is
the ground truth. Two tools compare a run against it:

- `ManifestCheckDemo` checks the input: every planned event is on the topic
  exactly once, with the identity and `event_ts` the manifest says, and each
  fault produced the gap it was meant to.
- `OpsReconcileDemo` checks the output: every planted stall opened its alert
  at the planned deadline and resolved it at the planned event, no alert
  exists without a stall behind it, and every order ends in the stage its
  last event implies. It also measures the timings in TIME-1.

Every timing figure was predicted before the run that measured it (TIME-1 to
TIME-3), and the prediction is kept next to the measurement below.

A run counts as evidence only if its release lag stays at or under 1 s
(`ManifestCheckDemo` check C). Above that, the host paused the JVMs, events
went out later than planned, and the timings measure the laptop instead of
the pipeline. Such a run is repeated.

## 2. Test harness, and what production would watch instead

Everything below exists to test the build and would be off in production.
This pipeline is also the worked example for a later monitoring build, so
the right-hand column says what production would watch; none of it is built
here.

| harness part | what it proves here | in production instead |
|---|---|---|
| simulator and its manifest | ground truth: what should have happened, event by event | no ground truth exists; correctness is watched through invariants (below) and periodic checks against the order system of record (LIM-2) |
| `ManifestCheckDemo`, `TopicInspectDemo` | the input is exactly what the tests assume | schema and parse checks at the event gateway, and a count of records the query drops as unparseable (today they are dropped silently) |
| `OpsReconcileDemo` | every alert at its planned time, every order in its final stage | invariants: header agrees with list (already checked on every console request), no timer ignored by the guard, no event for an order with no state; each is logged today and would be a metric |
| trace files (`ops/output`, `ops/batches`) | exact rows and their commit times, for reconciliation | dropped; the serving tables and query metrics are enough |
| progress files (`ProgressRecorder`) | B, r and the watermark per batch | the same progress record, sent to monitoring: `durationMs.triggerExecution` against I, `inputRowsPerSecond` against `processedRowsPerSecond`, `sources[].metrics.maxOffsetsBehindLatest`, `stateOperators[].numRowsDroppedByWatermark`, `numRowsTotal` and `memoryUsedBytes`, and the timer counts in `customMetrics` (`numRegisteredTimers`, `numDeletedTimers`, `numExpiredTimers`). Rows written are counted by the writer: the `foreachBatch` sink reports `numOutputRows` as `-1` |
| `--crash-after-commit-batch` | a replayed batch writes nothing | dropped; restarts are covered by the guards (SERVE-4) and a restart procedure (LIM-6) |
| console's first-served log | breach to served, per alert | breach to alert row measured continuously: commit time minus `breached_at` (valid while device clocks are right) |
| release-lag gate (check C) | the run's timing can be trusted | no equivalent: real producers are late, which is the late-data increment's problem |

Production also needs three signals nothing here stands in for:

- a pipeline heartbeat, to tell a quiet store from a stopped query (LIM-3)
- an alert to the pipeline's owner when a trading store's data age passes 30 s
- a count of open orders older than some bound, since stuck orders never
  expire (LIM-5)

The field names above are as Spark 4.1.2 writes them in a progress record
from this pipeline.

## 3. Exit checks by stage

| stage | exit check | run | result |
|---|---|---|---|
| 0 | each scenario's events reach the topic exactly as planned | one run per scenario | every check passed for `stall`, `out_of_order`, `late` and `price_change` |
| 1 | each stall opens its alert and resolves it when the order moves; the never-resuming stall stays open; background orders raise nothing | `20261029T023135Z-seed42` | 5 of 5 alerts at the planned times, 0 unexplained, 0 missing; 130 orders, 0 final-stage mismatches; 992 rows in = 992 released |
| 1 | kill and restart on the same checkpoint gives the same results | `20261103T053438Z-seed42` | same verdicts as the uninterrupted run; 992 = 992; each alert exactly one open and one resolve row. Its timings are not used: release lag reached 2.8 s |
| 1 | B, r and breach to alert row measured against TIME-1 | `20261029T023135Z-seed42` | within prediction (§4) |
| 2 | serving tables a person can query and trust; a restart leaves no duplicate rows | `20261106T111640Z-seed42`, `20261107T030834Z-seed42` | reconcile A and B pass; the replayed batch wrote `orders 0/3`; 130 rows with the expected stage counts |
| 2 | alert latency and freshness within 30 s | `20261106T111640Z-seed42` | breach to alert row max 18.0 s; event to row p95 3.7 s |
| 3 | open orders, breach list and freshness indicator on one page | 2026-11-08 | 5 alerts served and 4 resolved; header and list never disagreed; API, `store_health` and `live_order_state` agree (28 open, 1 at risk); live, behind and offline states seen |
| 4 | the finished build, end to end, recorded | `20261124T110619Z-seed42` | every check passes (§6) |

The crash run also confirmed a limit: 3 of 5 alerts were raised. The two
missing were the breaches that began and ended while the query was down
(LIM-4).

## 4. Measured figures

All runs use the stall scenario on `local[*]`, with A = 10 s and I = 3 s.
Wall-clock latencies compare commit or serve time with event time, which is
valid only because these runs have no clock skew.

**Batch duration B** (`durationMs.triggerExecution`, excluding the first
batch, which includes startup). Predicted: about 1 s.

| run | p50 | p95 | max |
|---|---|---|---|
| Stage 1, test sink | 0.78 s | 0.91 s | 2.9 s |
| Stage 2, Postgres write included | 0.81 s | 1.14 s | 3.0 s |
| recorded run | 0.82 s | 0.93 s | 1.9 s |

The first batch, which includes startup, took 7.2 s (Stage 1) and 7.3 s
(recorded run). The Postgres write inside a batch takes 12 ms at p50, 16 ms
at p95 and 333 ms at most (recorded run, 396 batches), so it barely moves B;
the run-to-run spread is larger than the write.

**Event rate r.** Predicted 0.9 events/s at steady state, 0.4 to 0.5 early in
a run. Measured over the whole run: 0.83 events/s (Stage 1 and the recorded run).

**Breach to alert row** (commit time minus `breached_at`, n = 5 per run).
Predicted: about 15 to 20 s.

| run | p50 | max |
|---|---|---|
| Stage 1 | 16.2 s | 17.3 s |
| Stage 2 | 16.9 s | 18.0 s |
| recorded run | 17.2 s | 18.2 s |

**Breach to served on the console** (first `as_of` that included the alert,
minus `breached_at`, n = 5). Predicted bound: breach to row plus P = 5 s.
Target: 30 s.

| run | each alert | max |
|---|---|---|
| Stage 3 | 15.9, 16.8, 19.8, 19.9, 20.2 s | 20.2 s |
| recorded run | 21.7, 17.5, 18.3, 20.5, 18.2 s | 21.7 s |

With n = 5, read the maximum, not a percentile.

**Event to row, for stage changes** (n = 699). Target: freshness within 30 s
including the console.

| run | p50 | p95 | max |
|---|---|---|---|
| Stage 1 | 2.2 s | 3.6 s | 4.1 s |
| Stage 2 | 2.3 s | 3.7 s | 4.6 s |
| recorded run | 2.3 s | 3.6 s | 3.8 s |

**Against the budget.** TIME-1's worst case is A + w + 2I + B + P = 10 + 7 +
6 + 1 + 5 = 29 s. The worst alert measured on screen, 21.7 s, leaves about 8
seconds of headroom. A and I stand.

## 5. Reproduce it

Follow the README's quick-start for a stall run. Each run starts on an empty
checkpoint and empty serving tables, emptied in one statement:

```
docker compose exec -T postgres psql -U turant -d turant \
  -c "TRUNCATE serving.live_order_state, serving.alerts, serving.store_health;"
rm -rf local-data/ops
```

One statement matters. Truncating the three tables one at a time once let a
console request land between them: it read one table already emptied and
another not yet, and the console's header-against-list check reported the
mismatch.

After the simulator stops, stop the pipeline, then run the checks with the
run's manifest (the run id is the first line the simulator prints):

```
RUN=<run id>
sbt "pipeline/runMain turant.pipeline.ManifestCheckDemo $PWD/sim-runs/$RUN/manifest.jsonl"
sbt "pipeline/runMain turant.pipeline.ops.OpsReconcileDemo $PWD/sim-runs/$RUN/manifest.jsonl"
docker compose exec -T postgres psql -U turant -d turant < docs/serving-queries.sql
```

What to look for:

- `ManifestCheckDemo` A and B all 0, and check C's max at or under 1000 ms,
  or the run does not count.
- `OpsReconcileDemo` A: `breached_ok` and `resolved_ok` true on every row,
  0 unexplained and 0 missing alerts. B: 0 final-stage mismatches. C: input
  rows equal to the manifest's `events_released`.
- The console's log: one `first served` line per alert, each with its
  `breach_to_served_s`.

The restart test: start the pipeline with
`--crash-after-commit-batch=60`, then restart it without the argument on the
same checkpoint and tables. The replayed batch logs `orders 0/n written`.
After that replay, Spark 4.1.2's Kafka source throws a
`NullPointerException` while reporting progress, after the batch has already
committed; a second restart resumes normally.

## 6. The recorded run

Run `20261124T110619Z-seed42`, on the finished build. Its outputs are in
[runs/20261124T110619Z-seed42](runs/20261124T110619Z-seed42/README.md).

| check | result |
|---|---|
| release lag | max 27 ms |
| input | 992 events on the wire = 992 released; none missing, extra or duplicated |
| alerts | 5 of 5 opened at the planned deadline and resolved at the planned event; the never-resuming stall still open at the end; 0 unexplained, 0 missing |
| final stages | 130 orders, 0 mismatches |
| batches | 396, none missing |
| console | header and list never disagreed; 28 open orders, 1 at risk at the end, matching `store_health` |

Videos of this run:

- the whole run, annotated, about 4 minutes:
  [turant-stall-run-annotated](https://www.youtube.com/watch?v=zT3BnUMxnbQ)
- one alert from deadline to screen, 36 seconds:
  [turant-alert-clip](https://www.youtube.com/watch?v=SLHxGKgh844)
