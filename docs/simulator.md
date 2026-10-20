# Event simulator

The simulator is the pipeline's only source of orders. It plays one dark store
(`DEL-07`) during the Diwali rush: orders arrive, are picked, packed, handed to
a rider and delivered, and each step is published to Kafka (`order.events`) as
an event. Its second job matters more than the first: it produces, on demand,
the faults the pipeline exists to handle (stalls, out-of-order delivery, late
data) and records exactly what it did, so every later stage can be tested
against ground truth.

It is a test fixture, not a model of real traffic. What it can and cannot
reproduce is listed at the end; that list is part of the design.

## Running it

```
docker compose up -d                                   # Kafka, Postgres, Spark, ...
sbt "simulator/run --run-seconds=300"                  # 5 min of background traffic
sbt "simulator/run --scenario=stall"                   # a scenario on top of background
sbt "simulator/run --seed=7 --orders-per-minute=12"    # until Ctrl+C
```

Quote the whole `simulator/run ...` argument: unquoted, sbt treats
`--run-seconds=300` as its own argument and the simulator never sees it.

| option | default | meaning |
|---|---|---|
| `--seed` | 42 | master seed; same seed, same traffic and faults |
| `--orders-per-minute` | 6.0 | background arrival rate |
| `--run-seconds` | none | stop after this long; otherwise the scenario's duration, otherwise Ctrl+C |
| `--scenario` | none | `stall`, `out_of_order`, `late`, `price_change` |
| `--bootstrap-servers` | `localhost:9092` | Kafka |
| `--jdbc-url` / `--jdbc-user` / `--jdbc-password` | local Postgres on 5433 | catalogue |
| `--runs-dir` | `sim-runs` | where run manifests go |
| `--kafka.<name>=<value>` | | any producer setting, passed through (e.g. security for a managed Kafka) |

Unknown options fail at startup. So does a topic without 3 partitions or an
empty catalogue.

## How an order is generated

**Arrivals** are a Poisson process: gaps between orders are exponential,
`-ln(1 - U) / rate`, mean 10 s at 6 orders/min. Bursts and lulls are real
features of the traffic, not noise.

**Each order** is planned in full when it arrives:

| stage | event | after the previous stage |
|---|---|---|
| 0 | `order_received` (lines, `checkout_ts` 2 to 10 s earlier, `order_value`) | |
| 1 | `picking_started` | 20 to 90 s |
| 2 | `line_picked` / `line_unavailable` per line | 15 to 45 s each |
| 3 | `packed` | 20 to 60 s |
| 4 | `rider_assigned` | 30 to 120 s |
| 5 | `handover` | 60 to 180 s |
| 6 | `delivered` | 300 to 720 s |

Every happy-path gap stays under its alert threshold; a unit test
holds the planner to that. Baskets are 1 to 6 distinct SKUs drawn by category
weight (decor and sweets heaviest, dry fruits lightest). Normal branches, not
faults: a line is unavailable 3% of the time, an order is cancelled 2% of the
time (or always, if every line is unavailable).

**Three times per event.** `trueTime` (when it really happened, simulator
only), `event_ts` (what the device claims) and `publishAt` (when it reaches
Kafka; stamped as `receive_ts`). On the happy path all three are equal; faults
pull them apart. The pipeline only ever sees `event_ts` and `receive_ts`.

**Determinism.** One master seed is split into independent streams (background
planning, arrivals, scenario planning). Choices are seeded; ids are not
(`order_id` is a ULID from the checkout time, `event_id` a UUID v4), so a
re-run of the same scenario produces the same traffic with fresh ids, and the
pipeline's dedupe never mistakes a re-run for duplicates. New streams are only
ever appended, so adding one does not change existing traffic.

## Releasing and recording

A single scheduler thread plans orders as they arrive and releases each
emission when due, earliest first; ties release in the order queued. It never
sleeps more than 500 ms, so Ctrl+C is honoured promptly. At stop it truncates:
whatever is still queued is not sent, and is recorded.

Events are keyed by `order_id` (one order, one partition, Kafka keeps its
order) and sent with the producer's defaults (`acks=all`, idempotence on), so
the only duplicates on the topic are ones the simulator injects.

**The manifest** (`sim-runs/<run id>/manifest.jsonl`) is the run's ground
truth, one JSON object per line, flushed as written:

| record | contents |
|---|---|
| `run_started` | seed, rate, scenario, catalogue size |
| `order_planned` | every event with its three times, the outcome, the faults applied |
| `price_changed` | SKU, old and new price, the instant applied |
| `run_ended` | stop reason, events released, every truncated order and the event it was waiting for |

A manifest without `run_ended` means the run did not stop cleanly. The
pipeline never reads the manifest; tests do.

## Faults

A fault is a pure function from an order's plan to a new plan. Faults apply in
layers, by what they change, whatever order they are listed in:

1. **Reality**: all three times move (the work itself was slow)
2. **Device clock**: `event_ts` only
3. **Delivery**: how long after the true time an event reaches the wire
4. **Duplication**: extra emissions

So a stalled order whose handheld also goes offline is delayed by the stall
first, then held by the outage.

| fault | what it does | proves (later stage) |
|---|---|---|
| `stall` | the order stops at one of the four gaps; resumes at threshold + extra, or never | each alert type fires, and resolves (Stage 1) |
| `out_of_order` | `order_received` published after the order's k-th other event (`event_ts` unchanged); or never published | lazy state creation, `awaiting_created` (Stage 1) |
| `late`, `device_offline` | handheld events from the first one are held and flushed together at reconnect; fleet and order-service events go out on time | the late-data allowance, alert behaviour when data is late (Stage 1) |
| `late`, `backdated` | the whole order happened L earlier (true time, `event_ts`, `checkout_ts`) and is published as planned | data far past the allowance is dropped and does not bring back a finished order (Stage 1), without waiting a day |
| `price_change` | a catalogue `UPDATE` at a set time; every order priced as of its own `checkout_ts` | nothing in the current scope: the pipeline does not use prices. Kept for a possible price path (CDC, point-in-time price) |

### Scenarios

Each runs on top of background traffic, so a downstream watermark keeps moving.

| scenario | duration | orders |
|---|---|---|
| `stall` | 20 min | one per gap, resuming 2 min past the threshold; one `not_started` that never resumes |
| `out_of_order` | 10 min | `order_received` after 1 and after 3 other events; missing; after 1 combined with a `not_started` stall |
| `late` | 40 min | handheld offline 25 and 35 min (either side of 30 min); backdated 23 and 25 h (far past any ops allowance) |
| `price_change` | 4 min | `SKU-MILK-1L` discounted 10% between an order's checkout and its arrival; then changed twice in 200 ms, the second change restoring the original price |

## Verification

- **Unit tests** (CI on every push): planner promises, scheduler ordering and
  truncation with a fake clock, every fault transformation including layering.
- **`TopicInspectDemo`** (pipeline module, both profiles): the topic as Spark
  sees it: parse, keys, partitions, duplicates, ordering, lateness.
- **`ManifestCheckDemo`** (local profile): one run's manifest against the
  topic. A to C are generic, D to G one per fault:
    - A: every planned, untruncated event on the wire exactly once, nothing extra
    - B: identity and `event_ts` match the manifest
    - C: `receive_ts - publish_at` (release lag)
    - D stall, E out_of_order, F late, G price paid at checkout

**Check C is a gate.** A run whose release lag exceeds 1 s is not a clean
fixture: the host paused or starved the JVM (sleep, heavy builds alongside),
and events went out later than planned. Seen once (a 40-minute run, max 191 s);
re-run before using such a run as evidence.

## What it cannot simulate

| limit | consequence |
|---|---|
| one store, one producer process standing in for several services | no cross-store skew; producer-side failures are simulated, not real |
| no gateway, no device; offline handhelds are held events | buffering is modelled as a single flush at reconnect |
| wall-clock speed only | a 35-minute outage takes 35 minutes; host pauses show up as release lag (check C) |
| traffic shape is invented (Poisson, fixed gap ranges, category weights) | volumes and timings are plausible, not measured |
| backdated orders keep a plan-time `order_id` and price | nothing may sort by `order_id`; price history before the run is assumed flat |
| prices before the run are the catalogue as loaded | `PriceBook` starts flat; changes are only those the simulator makes |
| an order with nothing on the wire is invisible | no event-driven alert can catch an order whose first event is itself late (scenario `out_of_order`, 4th order) |
| a run stopped mid-scenario can leave a price change in place | `price_change` restores at +120.2 s; stopping earlier leaves the discount |

Deliberately not built yet, each to be added when the stage that consumes it
starts: `duplicate` (Stage 1, per-event idempotency), `clock_skew` (Stage 1,
watermark), `backlog_burst` (Stage 2, lag indicator). Background fault
probabilities are dropped: named scenarios cover every test, and random faults
in background traffic would make results harder to read.

## Facts later stages rely on

- `order_id` order is not receive order: the ULID comes from `checkout_ts`,
  2 to 10 s before receipt. Never sort by it as time.
- Kafka offset order is release order. "Out of order" means offset order
  differs from `event_ts` order; `receive_ts` never goes backwards within a
  partition.
- An order is priced as of its `checkout_ts`, which can precede a price change
  that its own `order_received` arrives after (relevant only if prices are ever
  used).
- Scenario orders never cancel and never lose a line, so a fault always finds
  its stage.