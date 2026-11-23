# Design decisions

Each choice in this repo that had a real alternative: what was chosen, what
else was considered, and why. Where the first answer was wrong, the entry says
so. Code comments cite the IDs. Measured results are in
[verification.md](verification.md).

1. [Scope](#1-scope)
2. [Service levels](#2-service-levels)
3. [Architecture](#3-architecture)
4. [Domain](#4-domain)
5. [Identifiers](#5-identifiers)
6. [Order state](#6-order-state)
7. [Timing](#7-timing)
8. [Serving](#8-serving)
9. [Console](#9-console)
10. [Infrastructure and simulator](#10-infrastructure-and-simulator)
11. [Limits and open decisions](#11-limits-and-open-decisions)

## 1. Scope

### SCOPE-1 An ops console for one store manager

One user, one question: a dark-store manager at peak asking *what is going
wrong in my store right now, and for how long?* They can act on the answer:
walk to a shelf, chase a picker, escalate to fleet. Revenue, prices, history,
analytics and multi-store views are out of scope.

The repo started as `turant-ops-lakehouse`, with a second product on the same
events: catalogue CDC through Debezium, an SCD2 product dimension, lines priced
at `checkout_ts` by a point-in-time join, revenue in gold, and a BI report on
the festival. It was dropped before it was built:

- Revenue means nothing to the store manager. Two unrelated users shared one
  pipeline.
- The timing pulled both ways. Ops needs alerts in seconds; finance waits a day
  for stragglers. A report read weeks later can't justify any watermark choice
  for the ops path.
- Real revenue comes from the payment system of record, not an ops telemetry
  topic.

The mistake was starting from an architecture and looking for a product to
fit it. Without finance, the lakehouse layers have no job left (ARCH-1).
Still in the code, unused: the `price_change` scenario, `PriceBook`, check G,
`checkout_ts` and `order_value`, and the Kafka Connect service (D2, D8).

No scale claim: the project models the failure modes a festival peak produces,
demonstrated at laptop scale.

### SCOPE-2 Stalls first, then one fault at a time

The goal is a console that stays correct under late, out-of-order and
duplicate events. The first plan handled every fault at once, and the
simulator was built for that (D2). It was scaled back to one fault, an order
that stops moving, because that is what the product exists to catch: a stuck
order is the absence of an event, which only state and a timer can see. The
MVP proves that path end to end. The other faults are added one at a time;
§11 lists them.

### SCOPE-3 One store, with the store as a parameter

One store, `DEL-07`. Serving tables carry `store_id` and the API takes it in
the path, so more stores need no redesign. Kafka is keyed by order, not store
(ID-3).

### SCOPE-4 Responsibility ends at handover

Once the rider has the bag, the store manager can do nothing, so alerts stop at
`handover` (DOM-3) and per-order state ends there (STATE-7). Handover to
delivery is a fleet concern, for another user.

## 2. Service levels

### SLA-1 Alerts and freshness within 30 seconds

| | target |
|---|---|
| alert latency: breach to visible on the console | p95 ≤ 30 s |
| freshness: event to visible on the console | p95 ≤ 30 s |
| stability | corrections visible, never silent |

The first target was 5 minutes, sized against the 20 to 25 minute order
lifecycle. That was the wrong yardstick. Alert latency adds on top of the
threshold, so it has to be sized against the shortest one: `not_started` at 2
minutes. With 5 minutes of latency the manager hears about an order nobody
picked up at up to 7 minutes, three and a half times its threshold. 30 seconds
is a quarter of it. Freshness gets the same bound: at 2 minutes the console
could still show an order as `received` after its alert should have fired and
cleared.

Every event's effect is written in the batch it arrives in, and a later row
replaces it if anything changes. Only conclusions about something not
happening (the alerts) wait for the watermark: the 10 s allowance, then the
next event and one more batch (TIME-1). Measured results:
[verification.md](verification.md).

### SLA-2 Ten seconds of late data

The watermark allowance was first set at 30 minutes, to cover handhelds that
buffer events while offline. But an alert about a missing event can fire no
sooner than the allowance after the breach, so 30 minutes made a 30 second
alert impossible. It also covered a fault the MVP does not build. With stalls
alone, no event arrives more than a second behind (D3), and the allowance is
10 seconds (TIME-1). Once late data is handled, accepting it and meeting the
alert target become a trade-off (§11).

### SLA-3 Event time for answers, processing time only for measurement

Anything the manager reads comes from event time: when an alert breached, when
it resolved, how long an order has been stuck. Processing time would make the
answers depend on when the pipeline happened to run, so a replay or a restart
would give different ones. An alert's `breached_at` is the deadline the timer
was registered for, so it is identical on every replay.

Processing time measures the pipeline and nothing else: data age on the
console, `written_at` on `store_health`, the trace's `emitted_at_ms`. When the
store goes quiet, the "stuck for" times stop and the data age grows. The
screen never claims more than its data shows (CON-5).

## 3. Architecture

### ARCH-1 Streaming, not a query every minute

The product is about now, and its main signal is something not happening. An
order nobody has picked up produces no event, so seeing it needs state carried
from one run to the next and a timer per order. A scheduled query would also
need to know which events it had already read. Structured Streaming provides
all three: state, event-time timers, and offsets with replay. A batch job run
every minute would rebuild each of them by hand, and its latency would be the
schedule.

### ARCH-2 Kafka straight into the state machine, no bronze or silver

The first design chained bronze, silver and gold Delta tables between Kafka and
the state machine (SCOPE-1). With finance gone, each layer's job was covered
already:

| layer | its job | covered by |
|---|---|---|
| bronze | a raw copy to rebuild results after a bug or a lost checkpoint | Kafka itself: rebuilding needs events back to the oldest open order, under an hour; retention is days |
| bronze | history past retention | nothing here needs it |
| silver | parsing and typing | a projection inside the one query |
| silver | deduplication | the state machine, which must ignore a replayed event anyway (ID-1) |

Each chained hop would also add a trigger, a commit and a checkpoint before an
event reaches the state machine, against a 30 second target.

Given up: raw events past retention, so no post-mortem weeks later, and no
alert history for tuning thresholds. If history is ever needed, a separate
query lands raw events in Delta beside this one, never in front of it.

### ARCH-3 One query, one `foreachBatch`

Live order state, store health and alerts are written from the same
micro-batch, in one Postgres transaction. Separate queries would have
separate checkpoints and run out of step: the header could say 3 orders at
risk while the list showed 5.

The fallback, computing store health in the API with a `GROUP BY`, is always
consistent, but it moves derived values out of the pipeline. Since
`foreachBatch` is at-least-once, every write is an idempotent upsert (SERVE-4).

### ARCH-4 The pipeline pushes; the console never reads Spark

The console reads Postgres through a small API. It never touches Spark's state
or checkpoint. One side is replayable, stateful and owned by the engine; the
other is small, indexed and built for point lookups. The pipeline writes the
serving tables, and the console reads only those. The build enforces it: the
console module depends on no other module (CON-1).

## 4. Domain

### DOM-1 Who produces events, and what the simulator stands in for

| event | produced by, in a real store |
|---|---|
| `order_received` | order service, after payment clears |
| `picking_started`, `line_picked`, `line_unavailable` | picker's handheld |
| `packed` | handheld or packing-station scan |
| `rider_assigned` | fleet allocation service |
| `handover`, `delivered` | rider app (`handover` is a QR scan at the counter) |
| `cancelled` | customer app, support console or fraud service |

No single service collects these. Each capability publishes to Kafka, and the
broker is the integration point. Devices post to an event gateway that
authenticates, stamps a receive time and publishes. The gateway is where the
faults come from: offline buffering makes events late, flush retries make
duplicates, unsynchronised device clocks skew `event_ts` against receive time.

What the project simplifies:

| real | here | why it is acceptable |
|---|---|---|
| many producing services | one simulator | the subject is the consumer |
| a gateway with auth | direct publish; the simulator stamps `receive_ts` | gateway work is API engineering |
| a schema registry | one schema in code, shared by simulator and pipeline (D4) | no producers evolving on their own |
| a topic per service | one topic, `order.events` | keeps one order's events in order; disorder is simulated on purpose |

The production side is simplified, but its consequences are kept: the
simulator produces late, duplicate, out-of-order and skewed events on demand
(D2).

### DOM-2 Events are what ops reacts to; facts are fields

An event is something the store reacts to. A fact the order was born with is a
field on `order_received`. That rule keeps the schema from sprawling. `paid` is
not an event: the manager's concern starts when the store becomes responsible.

`line_unavailable` is in the schema so the state machine never needs
retrofitting. The substitution flow behind it is out of scope. Stock counts
drift (shrinkage, the last unit taken by another cart, damage found at the
shelf), so the shelf is the truth, and the catalogue is not.

`checkout_ts`, `order_value` and `delivery_distance_km` stay on the event
because a real order carries them, but the pipeline ignores them. The first two
belonged to the dropped price path (SCOPE-1). The third is for a rider-side
alert that isn't built.

### DOM-3 Four gaps, in the manager's words

| gap | threshold | alert | on screen | who acts |
|---|---|---|---|---|
| received → picking started | 2 min | `not_started` | Not started | manager: nobody took the job |
| picking started → all lines picked | 5 min | `slow_picking` | Slow picking | manager: walk to the shelf |
| packed → rider assigned | 3 min | `awaiting_rider` | Waiting for rider | escalate to fleet |
| rider assigned → handover | 4 min | `rider_not_collected` | Rider not collected | call the rider |

The thresholds sit at the edge of the 20 to 25 minute promise, not past it. An
order just under every threshold reaches handover at about 15 minutes (2 + 5 +
about 1 to pack + 3 + 4). With the simulator's 5 to 12 minute delivery leg,
that lands at about 20 to 27 minutes. The thresholds are read from
configuration.

### DOM-4 Known gap: nothing alerts between picked and packed

An order with every line picked but never packed raises nothing. The stall
scenario doesn't exercise that gap, so the MVP leaves it out. The state
already has a `picked` stage for it (STATE-3), so adding it means one threshold
and one timer case.

## 5. Identifiers

### ID-1 `event_id` is assigned where the event is born

`event_id` answers one question: are these two records the same event? Kafka
delivery is at-least-once, so a producer retry after a timeout sends the same
event twice. An id generated at send time would differ between the two copies,
so it would make records unique without making events identifiable. The id has
to be fixed when the event happens and reused on every retry. The simulator
assigns a UUID when it plans the event.

Deduplication belongs in the state machine (ARCH-2): each order remembers the
`event_id`s it has applied, and the memory ends with the order. It is not built
yet, because the stall scenario produces no duplicates (§11). Logs also carry a
readable key, `order_id` + `event_type` + `line_id`, so someone debugging can
find "the pick event for L2" without a UUID.

### ID-2 `order_id` is a prefixed ULID

`ord_` followed by a ULID, for example `ord_01M6ZGZXWGMKVA4ENN994KVFGP`: a 48-bit
millisecond timestamp and 80 random bits, in Crockford base32.

- No central sequence, so no coordination and no bottleneck at peak.
- It sorts by creation time, which helps when debugging. The timestamp is
  checkout time, though, not receive time, so `order_id` order is never
  arrival order (D10).
- The random low bits spread keys evenly across Kafka partitions.

UUID v7 is the standardised equivalent and would serve equally well.

The store is a field, never part of the id: orders get moved between stores at
peak, and an id with the store in it would then be wrong. A line is identified
by `(order_id, line_id)`, since `line_id` is unique only within its order. The
console shows the last 6 characters, which is short enough to read out over a
phone.

### ID-3 Kafka is keyed by order, not by store

Keying by `order_id` keeps each order's events in one partition, in order, and
spreads load evenly. Keying by store would put a busy store's whole peak on one
partition. Grouping by store happens later, in the serving tables (SERVE-3).

### ID-4 `alert_id` is `order_id:alert_type`

Deterministic, so a replayed batch writes the same alert row again instead of
adding a second one. Unique, because each gap in DOM-3 can occur at most once
per order. A random id would create a duplicate alert on every replay.

## 6. Order state

### STATE-1 `transformWithState` in event time, keyed by order

A stall can only be seen from per-order state plus a timer (ARCH-1). A windowed
aggregation can't see a missing event, and a stream-stream join can't raise
anything when one side never arrives. That leaves arbitrary stateful
processing. `transformWithState` is the current API for it: typed state
variables, and timers you can list and delete, which the timer rule relies on
(STATE-4).

Timers run in event time (SLA-3): a deadline is reached when the watermark
passes it, not when the wall clock does. The state store is RocksDB, which
`transformWithState` requires.

### STATE-2 One value per order, not composite state

All of an order's state is one `ValueState[OrderState]`: store, stage, when the
stage began, picker, rider, lines with their status, the open alert if any, and
an output counter `seq`. The engine supplies `order_id` as the key.

Composite state was the alternative: a header value, a map of lines and the
alert as its own value. One value won for three reasons.

- Every event and every timer reads all of it to decide anything.
- It all ends together. One `clear()` ends the order. Composite state needs a
  clear per variable, and a missed one survives as an orphan.
- The console row is the record. A one-value read builds the row; composite
  state needs a read per piece (five for a three-line order).

Write volume doesn't decide it: about 2 KB of writes per order against 0.8 KB
(rough, unmeasured) is nothing at 6 orders a minute. Atomicity doesn't decide it
either: all state variables in a partition commit together at the end of the
batch.

Stage, line status and alert type are strings, not sealed traits, because
Spark can't derive an encoder for a sum type.

### STATE-3 Stages move only on stage events

| stage | entered by | can breach |
|---|---|---|
| `received` | `order_received` | `not_started` |
| `picking` | `picking_started` | `slow_picking` |
| `picked` | last pending line resolved | nothing (DOM-4) |
| `packed` | `packed` | `awaiting_rider` |
| `rider_assigned` | `rider_assigned` | `rider_not_collected` |
| ends | `handover` or `cancelled` | (STATE-7) |

`line_picked` and `line_unavailable` change a line, not the stage. The stage's
start time is the `event_ts` of the event that entered it, so the
`slow_picking` deadline stays at picking started + 5 minutes however many lines
are picked meanwhile.

Several events for one order can arrive in one batch, and the input iterator
doesn't guarantee their order. They're applied sorted by `event_ts`, with ties
broken by lifecycle position.

### STATE-4 One timer per order, changed once per batch

Each order has at most one timer: the current stage's start plus its
threshold. Timers change only when the stage changes, and only once per batch,
after every event in the batch has been applied. Several events in one batch
therefore cause one timer change, not one per event.

- **Delete means "delete every timer `listTimers()` returns"**, not "delete the
  deadline I computed earlier". It stays correct even if state and timers ever
  drift apart, and the list has at most one entry.
- **Nothing is deleted inside the timer callback.** The engine removes a fired
  timer itself; deleting it again double-counts it in the metrics.
- **A firing timer is checked against the state.** It opens an alert only if
  its deadline equals the current stage's deadline. Otherwise it's logged and
  ignored, so a missed delete becomes a log line rather than a false alert.

### STATE-5 The processor opens and resolves alerts

An alert opens when its timer fires. Its `breached_at` is the registered
deadline, not the firing time, so a replay produces the same value. It stays
open while the order is stuck, with no re-firing or escalation. It resolves
when the order leaves the stage or ends: `resolved_at` is that event's
`event_ts`, and `resolved_by` is its type, because "moved on" and "cancelled"
mean different things to a manager.

What the manager acts on (`detail`, such as the pending lines) is recorded when
the alert opens and copied to the resolve.

The rejected alternative: let the serving layer infer resolution from a stage
change. That puts alert logic in two places, and the only clock the serving
layer has for `resolved_at` is processing time (SLA-3).

A breach shorter than the timer's turn is never shown. If the order moves
before the watermark reaches the deadline, or in the same batch the timer
would fire in (new data runs before timers), the timer is deleted. That hides
breaches of up to about 15 to 20 seconds, and by then the order has already
moved, so there's nothing to act on. An outage widens that window to the
length of the outage (§11).

### STATE-6 One output row per changed order

`transformWithState` emits one type, and it can't be a sealed trait. Each change
emits an `OrderUpdate`: the order's full serving row plus `alert:
Option[AlertChange]`. At most one alert changes per call (opens in a timer
call, resolves in a data call), so one optional field is enough.

One batch can emit two rows for one order: a data row, then a timer row. Event
time can't order them, because the timer row carries the deadline, which can be
earlier than the data row's event. So each row carries `seq`, a per-order
counter kept in state, and the serving upsert keeps the highest (SERVE-4).

### STATE-7 State ends at handover or cancellation, and never expires

| trigger | open alert | final row | state |
|---|---|---|---|
| `handover` | resolved | stage `handed_over` | cleared, timers deleted |
| `cancelled` | resolved | stage `cancelled` | cleared, timers deleted |
| `delivered` | n/a | none | none exists; ignored |
| nothing arrives | stays open | none | kept |

State ends at handover, not delivery (SCOPE-4). The final row is built before
the clear, so the serving layer learns the order left the store.

An order that never moves keeps its state and its open alert indefinitely. An
open alert on a stuck order is the correct answer. An expiry would quietly drop
it off the screen, and state TTL is processing-time only, which isn't allowed
in event-time mode anyway. In a real store such an order is closed by
cancelling it. The cost, one state entry per abandoned order, is listed in §11.

An event for an order with no state is ignored. `delivered` arrives for every
order after its state has ended, so it's ignored silently. Anything else is
logged, because with stalls alone it shouldn't happen. Creating state from it
is the out-of-order design (§11).

## 7. Timing

Two settings decide how fast an alert reaches the screen: the watermark
allowance A and the trigger interval I. Both are paid out of one budget, the
30 second alert target (SLA-1).

| symbol | meaning | value |
|---|---|---|
| T | the order's deadline (stage start + threshold), in event time | |
| A | watermark allowance: how far behind the newest event the watermark trails | 10 s |
| r | events per second on the topic | 0.4 to 0.9 |
| w | wait, after T + A, for the first event stamped T + A or later | about 7 s at p95 |
| I | trigger interval: a batch starts every I | 3 s |
| B | how long one batch takes | about 1 s |
| P | console refresh period | 5 s |

### TIME-1 From breach to screen

**An alert can never appear sooner than A after its deadline.** The timer
fires when the watermark passes T, and the watermark trails the newest event
by A, so passing T needs an event stamped T + A or later. Here events are
published at their own `event_ts`, within a second (D3). So no such event
exists before the clock reaches T + A. Everything after that adds to this
floor.

```mermaid
flowchart TB
    T["deadline T passes<br/>nothing on the wire says so"]
    TA["the clock reaches T + A<br/>the first moment an event stamped T + A can exist"]
    E["the first such event arrives in Kafka"]
    N["batch N starts and reads it<br/>at its end the watermark moves past T"]
    N1["batch N+1 starts<br/>the timer fires"]
    PG["alert row committed to Postgres"]
    UI["alert on the console"]

    T -- "A = 10 s" --> TA
    TA -- "w ≈ 7 s" --> E
    E -- "up to I = 3 s" --> N
    N -- "I = 3 s, batch N runs inside it" --> N1
    N1 -- "B ≈ 1 s" --> PG
    PG -- "up to P = 5 s" --> UI

    classDef step fill:#eef3f8,stroke:#5b7fa6,color:#1a2a3a
    class T,TA,E,N,N1,PG,UI step
    linkStyle default stroke:#5b7fa6
```

Each link, in order:

- **A.** The floor above.
- **w.** The stuck order sends nothing, so it can't move the watermark. Any
  other order's event can. w is the wait, after T + A, until the store does
  anything at all. At r events a second the wait is random, with a 95th
  percentile of about 3/r. The stall scenario's deadlines fall early in a run,
  when r is about 0.4 to 0.5, so w ≈ 7 s. In a quiet store, w grows, and the
  alert waits with it (§11).
- **Up to I.** The event waits for the next trigger.
- **I.** Batch N reads the event, and only at its end does the watermark move
  past T. A timer fires only in a batch that starts after that, and the next
  batch starts at the next trigger tick, I after batch N started. Batch N's own
  run time sits inside this I, as long as B < I.
- **B.** Batch N+1 fires the timer, and the alert row is committed at its end.
  This batch runs even with no new data: `transformWithState` asks for another
  batch whenever the watermark moves, and no-data batches are on by default
  (Spark 4.1.2 source).
- **P.** The console shows it at its next poll (CON-6).

I appears twice, and the two waits are different. w waits for traffic, and the
first I waits for the trigger.

**Worst case: A + w + 2I + B + P ≤ 30 s.** At the chosen values: 10 + 7 + 6 + 1
+ 5 = 29 s.

Freshness is a shorter path: an arriving event is written by the batch that
reads it, so event to screen is at most I + B + P, about 9 s. The alert target
is therefore the one that constrains A and I.

**What these numbers assume.** Events arrive within a second of their
`event_ts`, and device clocks are right: the conditions the stall build
creates (SCOPE-2). Two links rest on that: the floor above, and the 1 s
disorder bound in TIME-2. Both break once late or skewed events are handled.
A must then cover the real lateness out of the same 30 s, and the budget is
reworked with that fault (§11).

### TIME-2 Ten seconds of allowance

**Lower bound.** An event is dropped if its `event_ts` is behind the watermark,
so A must cover the furthest any event can land behind the newest one already
seen. With stalls alone, every event is published at or after its own
`event_ts` and at most a second late: the simulator rejects a run whose release
lag goes past 1 s (D3). So no event lands more than 1 s behind, and **A > 1 s**.

**Upper bound.** From TIME-1, with w = 7, B = 1 and P = 5: **A + 2I ≤ 17 s.**

A = 10 s is ten times the disorder bound and inside the budget. 5 s would have
served as well. It was first set at 30 minutes, for offline handhelds (SLA-2).
It is read from configuration (`spark.turant.watermarkDelay`).

### TIME-3 A trigger every 3 seconds

With the default trigger, a new batch starts as soon as the last one ends. That
cuts each I in TIME-1 to about B. But at under one event a second, nearly every
batch would carry zero to two events, each writing offsets, a commit and a
state commit, and the number of batches would depend on how fast the laptop is.
A fixed interval gives a steady cadence and fuller batches, at the cost of up
to 2I of latency.

I = 3 s gives A + 2I = 16 s against the limit of 17, about a second of
headroom.

Measured, B stayed under I after startup and breaches reached the screen
within the budget, so A and I stand ([verification.md](verification.md)).

## 8. Serving

### SERVE-1 A `serving` schema beside the catalogue

The serving tables live in schema `serving`, in the same database as
`product_catalogue`. The other options were a separate database or a separate
Postgres instance. One connection reaches one database, so a schema keeps the
console's join to product names possible (CON-4). A separate database adds a
boundary only once access to it is revoked, and a separate instance isolates
disk, WAL and connections, which buys nothing at this scale. The tables have
no foreign key to the catalogue, so a catalogue change can never block a
pipeline write.

### SERVE-2 Three tables, holding timestamps, not durations

| table | one row per | key |
|---|---|---|
| `live_order_state` | order seen this run | `order_id` |
| `alerts` | breach | `alert_id` (ID-4) |
| `store_health` | store | `store_id` |

Every time is a `timestamptz`. Durations ("stuck for 4 min") are never stored.
Nothing rewrites a row while its order is quiet, so a stored duration would go
stale, while a timestamp stays true. The console computes durations when it
reads (CON-5).

`pending_lines` is a JSONB column on the order row, not a child table keyed
by `(order_id, line_id)`. Each update replaces the order's whole snapshot. With
a child table, every update would need a delete and re-insert of the lines
under the same guard.

"At risk" is `open_alert_type IS NOT NULL`, not a stored flag that could
disagree with it.

### SERVE-3 Store health is recomputed in SQL, in the same transaction

Each batch ends by recomputing `store_health` from `live_order_state` with one
`INSERT ... SELECT ... GROUP BY store_id`, inside the batch's transaction. The
header counts and the order list therefore come from the same rows.

Computing it in Spark doesn't work: a batch holds only the orders that changed,
not the store's open orders. Computing it in the console's API with a
`GROUP BY` would also be consistent, and remains the fallback (ARCH-3).

### SERVE-4 Every write is guarded, so a replayed batch changes nothing

`foreachBatch` is at-least-once. After a crash between the Postgres commit and
Spark's own commit, the same batch runs again. Each table has a guard:

| table | upsert rule |
|---|---|
| `live_order_state` | update only if the incoming `seq` is higher (STATE-6); an equal `seq` is a replay and is skipped |
| `alerts` | insert at open; the resolve fills `resolved_at` and `resolved_by`; a resolved row is final |
| `store_health` | recomputed from the table above, so it is a replay no-op once that is |

A replayed batch emits the same rows with the same `seq`: same offsets, same
state. So every order write is skipped, resolved alerts are skipped, and an
open alert is rewritten with identical values. The restart test shows this as
`orders 0/3 written` ([verification.md](verification.md)).

A table of processed batch ids was considered and rejected. It repeats what
the guards already guarantee, and batch ids restart at 0 on a new checkpoint.

### SERVE-5 Finished orders are marked, not deleted

When an order is handed over or cancelled, its row stays, with that stage; an
open order is one in neither. Deleting the row would lose its `seq`, and the
guard would then rely on the terminal row being the order's last ever. Marking
keeps the guard intact, and a store with no open orders still has a row of
zeros. The cost is about 360 rows an hour, cleared between runs.

### SERVE-6 One transaction per batch, written from the driver

```mermaid
flowchart LR
    C["collect() the batch<br/>to the driver"] --> L["keep the highest-seq<br/>row per order"]
    L --> O["upsert live_order_state"]
    O --> A["upsert alerts<br/>(every alert change, in seq order)"]
    A --> H["recompute store_health"]
    H --> K["commit"]
    classDef s fill:#eef3f8,stroke:#5b7fa6,color:#1a2a3a
    class C,L,O,A,H,K s
    linkStyle default stroke:#5b7fa6
```

- **One action.** The batch is collected to the driver once. A second action
  would run the stateful plan again. A batch is a few rows, so writing from
  executors would only add a transaction per partition.
- **One transaction.** The console sees all of a batch or none of it, and its
  reads aren't blocked while a write is open.
- **One statement per row.** Each count is Postgres's own, so a replay shows
  up as `0/n written`. A multi-row `ON CONFLICT` touching the same order twice
  would fail outright, which is one more reason only the highest-`seq` row per
  order is written.
- **On any error,** roll back and rethrow. The query stops, and the batch is
  replayed on restart under the guards.

### SERVE-7 Freshness is stored as a timestamp, not a lag

The console has to say how old its data is. The first design stored a lag,
computed at write time. Reading the trigger code showed why that fails: a
batch runs only when there is new data, or when the last batch asked for
another. Between events nothing is written, so a stored lag would freeze at
its last value and read as healthy while the data went stale.

`store_health.max_event_at` stores the newest stage-change time instead, and
the console computes data age as now minus it. It misses line events that
don't change the stage, so it trails the true newest event by a couple of
seconds (estimated) and only ever overstates the age. Exact alternatives were a
per-order last-event time, which is a state change for about 2 seconds, and a
store-level state variable, which isn't possible because state is per order.

### SERVE-8 Each run starts on empty tables and a new checkpoint

The query reads only events published after it first starts, so each run
starts with a new checkpoint and the three tables emptied, in one `TRUNCATE`
statement so no reader ever sees one table emptied before another. The run
procedure is in [verification.md](verification.md).

## 9. Console

The console's decisions, with the options considered, are in
[console.md](console.md#decisions). The entries below give each one an ID and
its reason in brief.

### CON-1 A separate module that reads only Postgres

The API and page are their own sbt module, which depends on no other module.
It has no way to reach Spark's state, so ARCH-4 is enforced by the build. The
framework is Cask: a handful of blocking SELECTs needs no effect system or
actor system.

### CON-2 A plain page, no framework

Static HTML, CSS and plain JavaScript, with no build step. Each refresh
replaces only the data, and a failed refresh leaves the last data on screen.
A full-page reload was rejected: it flickers, and an outage would show the
browser's error page.

### CON-3 One snapshot endpoint, one consistent read

`GET /api/stores/{store_id}/snapshot` returns everything the page shows. Its
four SELECTs run in one read-only Repeatable Read transaction, so they all see
the same committed batch (SERVE-6). Separate endpoints would be separate reads,
and the header could come from a different batch than the list.

### CON-4 Product names joined at read time

The pipeline carries SKUs; the console looks up names from the catalogue in
the same snapshot (SERVE-1). The state machine has no use for names, so
carrying them would only make state larger.

### CON-5 Two clocks: event time for durations, wall clock for data age

"For how long" and "time in stage" are measured from `max_event_at`, the
store's newest event time, not from the server clock. Data age is wall clock
minus `max_event_at`, because it measures the pipeline (SLA-3). When the store
goes quiet, durations stop and data age grows, so the screen never claims more
than its data shows. The "recently resolved" window is in event time too, so
an outage doesn't empty it.

### CON-6 Polling every 5 seconds

The page asks for a new snapshot every 5 seconds, one request at a time; this
is P in TIME-1. Push (Server-Sent Events, or Postgres `LISTEN`/`NOTIFY`) would
save at most those 5 seconds, and the alert budget had room for them.

### CON-7 The screen says when it can't be trusted

Live while data age is within 30 seconds (SLA-1). Amber when it's older, or
when there's no data yet. Red when the console can't reach its data, with the
last data kept on screen and greyed out. A manager who can't tell "nothing is
wrong" from "nothing is reaching me" is worse off than with no screen.

## 10. Infrastructure and simulator

### D1 Three partitions on `order.events`

A functional choice, not a capacity one. No real cluster exists here to
measure throughput on, and at laptop scale one partition would do. But one
partition would hide behaviour that only appears across partitions, such as a
quiet partition holding back the watermark. Three fit the docker cluster's
four task slots in one wave. Per-order ordering holds at any count, because
the topic is keyed by order (ID-3). Partitions can only be added, and adding
remaps keys, so the count was fixed before the first event was published.

### D2 Simulator faults, and which ones the MVP uses

| fault | built | used by the MVP |
|---|---|---|
| `stall` | yes | yes |
| `out_of_order`, `late` | yes | no: they wait for their increments (SCOPE-2) |
| `price_change` | yes | no: it served the dropped price path (SCOPE-1) |
| `duplicate`, `clock_skew` | no | added with their increments |

Each fault is a pure function from an order's plan to a new plan, applied in
layers by what it changes, so faults combine predictably. Details and limits:
[simulator.md](simulator.md).

### D3 Simulator mechanics

- **Wall-clock speed, not accelerated time.** Accelerated event time would
  make the pipeline's own lag unmeasurable. The cost: a 20 minute scenario
  takes 20 minutes.
- **Named scenarios on top of fault-free background traffic.** Background
  orders keep the watermark moving. Faults appear only where a scenario puts
  them, so every alert in a run has a known cause.
- **`event_id` fixed at plan time, `receive_ts` stamped at release** (ID-1).
- **The seed drives choices, not ids.** Re-running a scenario gives the same
  traffic with fresh ids, so a re-run can never look like duplicates.
- **Every run writes a manifest**: each planned event with its true time,
  `event_ts` and publish time, and every order cut off at stop. It's the
  ground truth the pipeline's output is checked against. The pipeline never
  reads it.
- **Release lag is a gate.** If any event goes out more than 1 s after its
  planned time, the host paused the JVM, and the run is redone before being
  used as evidence. TIME-2's lower bound rests on this. The gate exists
  because it happened: one 40 minute run had a release lag of 191 s.

### D4 Repo and build

| module | contains | depends on |
|---|---|---|
| `events` | the event case classes | nothing |
| `simulator` | Kafka producer, catalogue reader | `events` |
| `pipeline` | the ops query and the checking tools | `events` |
| `console` | API and page | nothing (CON-1) |

The pipeline derives its Spark schema from the `events` case classes, and the
simulator derives its JSON codecs from them, so the two can't drift apart.

The infrastructure is self-contained in `compose.yaml`. Topic auto-creation is
off, so `order.events` is created once with its 3 partitions (D1). The
pipeline also builds a fat jar for a Spark cluster, with Spark provided and
the Kafka connector and Postgres driver bundled. That path isn't run yet; the
documented way to run is local mode.

### D5 Code never knows where it runs

Configuration supplies the Spark master, the storage root for checkpoints, the
Kafka bootstrap servers and the Postgres connection. Project settings use the
`spark.turant.*` prefix, because `spark-submit` drops `--conf` keys without
the `spark.` prefix: one key name works for both `sbt run` and `spark-submit`.

### D6 The catalogue

One store, `DEL-07` (Lajpat Nagar, Delhi), and 51 products across 8
categories, in schema `product_catalogue`. The simulator draws baskets from
it, and the console takes product names from it (CON-4).

### D7 `sbt run` is the local profile

`sbt pipeline/run` puts Spark, provided at compile time, back on the run
classpath. It adds the JVM module options Spark's own launcher adds on JDK 17
(which a forked `sbt run` otherwise lacks), and points logging at a quiet
local config kept outside the jar.

### D8 Kafka Connect stays in compose, unused

The Debezium service and Postgres's logical-decoding settings remain from the
price path's catalogue CDC (SCOPE-1). Nothing reads a change feed now. They're
kept because they're harmless, and they'd be needed again if the price path
returns.

### D9 CI and stage tags

GitHub Actions runs `sbt compile test pipeline/assembly` on every push and
pull request, unit tests included. Each stage ends with an annotated tag
(`stage-0` to `stage-3`), created once its exit checks pass.

### D10 Facts the pipeline relies on

- `order_id` order is not arrival order: the ULID's timestamp is checkout
  time (ID-2).
- Kafka offset order is release order. "Out of order" means offset order
  differs from `event_ts` order.
- An order with nothing on the wire is invisible to any event-driven alert
  (§11).

## 11. Limits and open decisions

What the current build does not handle, and the decisions left open until the
increment that needs them.

### LIM-1 Only stalls are handled

| fault | what it needs | open decision |
|---|---|---|
| out of order | state created from whichever event arrives first, with a flag while `order_received` is missing | whether a never-arriving `order_received` becomes its own alert |
| duplicate | each order remembers the `event_id`s it has applied (ID-1) | how that memory is bounded |
| late | a larger allowance, paid out of the alert budget (TIME-1) | how much late data to accept against the 30 s target; what an alert says when a "stalled" order turns out to have an offline handheld whose held events later show the work was on time |
| clock skew | a guard against future-dated events dragging the watermark ahead | ignore, correct or flag them |
| illegal transitions | rules for `handover` before `packed`, a second `order_received`, events after `cancelled` | ignore, correct or flag |

### LIM-2 An order with nothing on the wire is invisible

If an order's first event never arrives, the pipeline doesn't know the order
exists, so no event-driven design can alert on it. Catching it needs a source
outside the stream, such as a periodic check against the order service.

### LIM-3 A quiet store and a stopped pipeline look the same

Both stop writes, so the console's data age grows in both, and its amber banner
says either may be the cause. A quiet store also delays alerts, because the
watermark needs some event to move it (TIME-1). A heartbeat written when the
query is idle would tell the two apart. It isn't built.

### LIM-4 Breaches during an outage are never raised

After a restart, the backlog arrives in one batch. If an order breached and
then moved on while the query was down, its moving-on event is in that batch,
data runs before timers, and the timer is deleted (STATE-5). The crash-and-
restart run showed it: 2 of 5 stall alerts were never raised. The open
decision is whether to raise such breaches after the fact, as an alert opened
and resolved in one row. It's decided together with late data, which produces
the same shape of backlog.

### LIM-5 Stuck orders keep their state forever

By design (STATE-7). The cost is one state entry per order that never gets
another event. In a real store such orders are cancelled, which clears them.

### LIM-6 Restarts need a procedure

Every run here starts on a new checkpoint and empty tables (SERVE-8). Two cases
are still open:

- **Restarting on the same checkpoint after a long gap.** A run started on the
  previous day's checkpoint raised 22 old alerts at once. The new day's events
  moved the watermark past every deadline of the orders left open the day
  before, so all their timers fired together. That's correct under event time,
  and wrong for a manager.
- **Restarting on a new checkpoint**, which a change to the state's shape can
  force. With no bronze layer, the new query has to re-read Kafka. From the
  latest offset it loses the open orders; from the earliest it replays days of
  retention and raises old alerts again. Starting from a timestamp needs the
  Kafka source's timestamp options, not yet checked.

### LIM-7 Two cases are reasoned, not yet seen in a run

- One order emitting two rows in one batch, a data row then a timer row, which
  is why rows carry `seq` (STATE-6).
- A breach shorter than the timer's turn raising nothing (STATE-5).

The stall scenario doesn't produce either reliably. Neither does an order with
two stalls, which must open and resolve two alerts in order. All three need a
scenario change.

### LIM-8 Smaller limits

- No alert between picked and packed (DOM-4).
- One store per page, no authentication, one database connection per request:
  sized for one manager's screen. The 30 s targets hold only while the console
  tab is visible, because browsers slow timers in hidden tabs
  ([console.md](console.md#limits)).
- Local mode only. The cluster build exists but hasn't been run (D4).
- Laptop scale. Nothing here measures throughput (SCOPE-1).