# Architecture

How the system works as built, following one real order through it. Why each
part is shaped this way is in [decisions.md](decisions.md); the IDs in
brackets point there. What was measured is in
[verification.md](verification.md).

1. [The parts](#1-the-parts)
2. [One stuck order, end to end](#2-one-stuck-order-end-to-end)
3. [Inside the query](#3-inside-the-query)
4. [The order's lifecycle](#4-the-orders-lifecycle)
5. [Serving and the console](#5-serving-and-the-console)
6. [Failure and recovery](#6-failure-and-recovery)
7. [Where the code is](#7-where-the-code-is)

## 1. The parts

```mermaid
flowchart TB
    CAT["Postgres: product_catalogue"]
    SIM["simulator<br/>stands in for order service, handhelds, rider apps"]
    K["Kafka: order.events<br/>3 partitions, keyed by order_id"]
    Q["ops query (Spark Structured Streaming)<br/>parse, watermark, transformWithState, foreachBatch"]
    PG["Postgres: serving<br/>live_order_state, alerts, store_health"]
    API["console API<br/>one snapshot per request"]
    UI["console page<br/>polls every 5 s"]

    CAT --> SIM --> K --> Q --> PG --> API --> UI
    CAT -- "product names" --> API

    classDef n fill:#eef3f8,stroke:#5b7fa6,color:#1a2a3a
    class CAT,SIM,K,Q,PG,API,UI n
    linkStyle default stroke:#5b7fa6
```

Three things in this picture carry the design:

- **The split at serving.** Left of Postgres is processing: replayable,
  stateful, checkpointed. Right of it is a small serving store that the
  pipeline pushes into and the console reads. The console never reads Spark
  (ARCH-4).
- **Kafka is the replay log.** There are no bronze or silver tables in
  between (ARCH-2). Recovery is the checkpoint plus Kafka replay plus guarded
  upserts (§6).
- **One query, one `foreachBatch`.** Order state, store health and alerts are
  written from the same micro-batch in one transaction, so the console's
  header and list cannot disagree (ARCH-3).

## 2. One stuck order, end to end

Order `…7BVCRK` from the recorded run, a planted slow-picking stall. Times
are UTC.

**On the topic.** Every event for the order carries `order_id` as its key, so
all of them land on one partition, in order (ID-3):

```
order_received   11:07:19.643  lines L1 Soan papdi x3, L2 Potato chips x2
picking_started  11:08:24.773  picker EMP-01
line_picked      11:08:50.879  L1
                               ... L2 is not picked for 7 minutes
line_picked      11:15:24.773  L2
packed, rider_assigned, handover follow
```

**In the state store.** After `picking_started`, the order's single state
value (STATE-2) holds stage `picking` since 11:08:24.773, picker EMP-01, L1
picked, L2 pending, no open alert. One event-time timer is registered at the
stage's deadline, 11:08:24.773 + 5 min = **11:13:24.773** (STATE-4). The L1
pick changes a line, not the stage, so the timer stays where it is
(STATE-3).

**The breach.** At 11:13:24.773 nothing happens on the wire: the order is
stuck. The timer fires once the watermark passes the deadline, which needs an
event from some other order stamped 10 s or more after it, and then one more
batch (TIME-1). Batch 142 fired it. The processor opened `slow_picking` with
`breached_at` = 11:13:24.773, the registered deadline, and
`detail` = "pending: L2 SKU-CHIPS-SALTED-90G x2" (STATE-5).

**In Postgres.** Batch 142 committed at 11:13:42.796, 18.0 s after the
deadline: the order's row in `live_order_state` (stage `picking`, pending L2,
open alert `slow_picking`, `seq` 4), a new row in `alerts`, and
`store_health` recomputed with one more order at risk.

**On the console.** The next poll, at 11:13:43.03, served it: a red card,
"Slow picking", order 7BVCRK, Potato chips salted 90 g x2, picker EMP-01. The
manager knows which shelf to walk to and whom to chase. 18.3 s from deadline
to screen.

**The resolve.** L2 was picked at 11:15:24.773. That event moved the order to
`picked`, deleted the timer, and resolved the alert in the same call, with
`resolved_at` = the event's time and `resolved_by` = `line_picked`. Batch 177
committed it about 3 s later, and the card moved to Recently resolved.

## 3. Inside the query

```
Kafka order.events
  -> from_json into OrderEvent        schema derived from the events module (D4)
  -> withWatermark(event_ts, 10 s)    A (TIME-2)
  -> groupByKey(order_id)
  -> transformWithState(OrderStateProcessor, TimeMode.EventTime)
  -> foreachBatch, every 3 s          I (TIME-3): one Postgres transaction
```

Within one micro-batch, the engine first gives each order its new events,
then fires the timers that the watermark has passed:

```mermaid
sequenceDiagram
    participant K as Kafka
    participant P as OrderStateProcessor
    participant S as state store
    participant F as foreachBatch
    participant DB as Postgres

    K->>P: new events, grouped by order
    P->>S: read the order's state
    P->>P: apply events in event_ts order
    P->>S: write state, move the timer if the stage changed
    Note over P: then, for each timer the watermark has passed
    P->>S: read state, check the deadline still applies
    P->>P: open the alert
    P->>F: one OrderUpdate row per changed order
    F->>DB: upsert orders, upsert alerts, recompute store_health, commit
    Note over F,DB: then Spark commits the batch to its own log
```

The processor's rules live in `OrderLogic`, pure functions with no Spark in
them, so every rule is unit-tested without a session. `OrderStateProcessor`
only reads state, calls `OrderLogic`, writes state back and keeps the timer
store in line (STATE-1 to STATE-7).


## 4. The order's lifecycle

```mermaid
stateDiagram-v2
    [*] --> received: order_received
    received --> picking: picking_started
    picking --> picking: line picked or unavailable, lines left
    picking --> picked: last line resolved
    picked --> packed: packed
    packed --> rider_assigned: rider_assigned
    rider_assigned --> handed_over: handover
    received --> cancelled: cancelled
    picking --> cancelled: cancelled
    picked --> cancelled: cancelled
    packed --> cancelled: cancelled
    rider_assigned --> cancelled: cancelled
    handed_over --> [*]
    cancelled --> [*]
```

| stage | timer at | alert if it fires |
|---|---|---|
| `received` | + 2 min | Not started |
| `picking` | + 5 min | Slow picking |
| `picked` | none | (DOM-4) |
| `packed` | + 3 min | Waiting for rider |
| `rider_assigned` | + 4 min | Rider not collected |

An open alert resolves when the order leaves the stage or ends. On
`handover` or `cancelled` the processor emits a final row, then clears the
state; `delivered` arrives after that and is ignored (STATE-7).

## 5. Serving and the console

| table | one row per | written |
|---|---|---|
| `serving.live_order_state` | order seen this run, finished ones marked | upsert when `seq` is higher |
| `serving.alerts` | breach | inserted at open, completed at resolve, final once resolved |
| `serving.store_health` | store | recomputed from `live_order_state` in every batch |

All three are written in one transaction per batch (SERVE-6). Times are
stored as timestamps, never durations (SERVE-2).

The console asks for `GET /api/stores/DEL-07/snapshot` every 5 s. The API
reads the store and its health, the open orders, the alerts and the product
names in one read-only Repeatable Read transaction, so all four come from the
same committed batch (CON-3). Durations on screen are counted in event time,
up to the store's newest event; data age is wall clock minus that newest
event (CON-5). How to read the screen: [console-guide.md](console-guide.md);
how the console is built: [console.md](console.md).

## 6. Failure and recovery

Spark's checkpoint holds the Kafka offsets and the state store. The order of
work in each batch is: process, write Postgres and commit, then Spark records
the batch as done. A crash can land in three places:

| crash | on restart |
|---|---|
| before the Postgres commit | the transaction rolled back; the batch runs again from the same offsets and state |
| after the Postgres commit, before Spark's commit | the batch runs again and emits the same rows with the same `seq`; every write is skipped by its guard (SERVE-4) |
| after Spark's commit | the next batch starts normally |

So the serving tables never hold a duplicate row, whatever the crash point.
Alerts are the exception to "nothing lost": a breach that starts and ends
while the query is down is never raised (LIM-4).

## 7. Where the code is

| path | what it holds |
|---|---|
| `events/` | `OrderEvent`, the event contract shared by simulator and pipeline |
| `simulator/` | traffic, faults, scenarios, the run manifest ([simulator.md](simulator.md)) |
| `pipeline/src/main/scala/turant/pipeline/ops/` | `OpsQuery` (the query), `OrderModel` (state and output types), `OrderLogic` (every rule), `OrderStateProcessor`, `ServingWriter`, `ProgressRecorder`, `OpsReconcileDemo` |
| `pipeline/src/main/scala/turant/pipeline/` | `ManifestCheckDemo`, `TopicInspectDemo`, `EventSchemaDemo`: input checks |
| `console/` | the API and the page |
| `infra/postgres/init/` | catalogue and serving schemas |
| `compose.yaml` | Kafka, Postgres and the unused services (D8) |
| `docs/` | this document, decisions, verification, simulator, console |