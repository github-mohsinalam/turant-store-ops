# Turant Store Ops

A live operations console for one quick-commerce dark store, fed by a Spark
Structured Streaming pipeline. It answers one question for the store
manager: **which orders are stuck right now, at which step, and for how
long?**

![The console during a stall run](docs/images/console-annotated.png)

https://github.com/user-attachments/assets/b3eabd1a-9c41-4537-8c69-6c571c33df8f

## The problem

A dark store at Diwali peak takes a steady stream of orders and promises
delivery in 20 to 25 minutes. Orders get stuck: nobody starts picking, an
item can't be found, no rider is assigned, a rider doesn't turn up. The
manager can fix each of these by walking to a shelf, chasing a picker or
calling fleet, but only if they know in time.

A stuck order is hard to see because it is the **absence of an event**.
Nothing arrives to say "this order is late". The pipeline has to remember
every open order and notice when an expected event doesn't come.

The project models the failure modes a festival peak produces, demonstrated
at laptop scale. Traffic comes from a simulator, a test fixture standing in
for the order service, pickers' handhelds and rider apps. Nothing here claims
real-world throughput.

## What it does today

Four gaps are watched, each with a threshold:

| the order is stuck between | for more than | the console says | who acts |
|---|---|---|---|
| received and picking started | 2 min | Not started | manager: assign a picker |
| picking started and all items picked | 5 min | Slow picking | manager: walk to the shelf |
| packed and rider assigned | 3 min | Waiting for rider | escalate to fleet |
| rider assigned and handed over | 4 min | Rider not collected | call the rider |

Alerts open when a deadline passes and resolve when the order moves on. The
console shows open orders, stuck orders with what is pending and who to
chase, recently resolved problems, and how fresh its own data is.

>This build handles one fault: orders that stall. Late, duplicate,
out-of-order and clock-skewed events are the next increments. Out of scope:
revenue, history, analytics, more than one store, and anything after
handover, which belongs to fleet.

## How it works

```mermaid
flowchart LR
    SIM["simulator"] --> K["Kafka<br/>order.events"]
    K --> Q["Spark Structured Streaming<br/>per-order state, event-time timers"]
    Q --> PG["Postgres<br/>serving tables"]
    PG --> API["console API"] --> UI["console page"]

    classDef n fill:#eef3f8,stroke:#5b7fa6,color:#1a2a3a
    class SIM,K,Q,PG,API,UI n
    linkStyle default stroke:#5b7fa6
```

- **One streaming query** reads Kafka, keeps each open order's state with
  `transformWithState`, and sets one event-time timer per order at its
  current deadline. A timer that fires opens an alert; the order's next
  event resolves it.
- **One `foreachBatch`** writes order state, alerts and store health in one
  Postgres transaction per micro-batch. Every write is a guarded upsert, so
  a replayed batch changes nothing.
- **The console reads Postgres, never Spark.** One API call returns a
  consistent snapshot, and the page polls it every 5 seconds.

One order's path through all of this, with real timestamps:
[architecture.md](docs/architecture.md).

## Why streaming, and why no bronze or silver layers

**Why streaming.** The product is about now, and its main signal is
something not happening. Seeing it needs state carried between runs and a
timer per order; Structured Streaming provides both, plus offsets and replay.
A query scheduled every minute would rebuild all three by hand, and its
latency would be its schedule.

**Why Kafka goes straight into the state machine.** The first design had a
lakehouse in between, serving a finance report as well. With finance
dropped, each layer's job was already covered:

| layer | its job | covered by |
|---|---|---|
| bronze | a raw copy to rebuild from | Kafka itself: rebuilding needs events back to the oldest open order, under an hour |
| silver | parsing and deduplication | a projection in the query, and the state machine |

Each extra hop would also add a trigger, a commit and a checkpoint before an
event reaches the state machine, against a 30-second target. Given up: raw
history past Kafka's retention. The full reasoning, including what was first
got wrong: [decisions.md](docs/decisions.md).

## Results

Target: an alert visible within 30 s of its deadline, and data on screen
within 30 s of the event. Measured with simulated traffic on a laptop,
`local[*]`:

| | measured | n | run |
|---|---|---|---|
| deadline to alert on screen | max 21.7 s | 5 alerts | recorded run `20261124T110619Z-seed42` |
| event to row in Postgres | p95 3.6 s | 699 stage changes | recorded run |
| batch replayed after a crash | 0 rows written, no duplicates | 1 replayed batch | crash test `20261107T030834Z-seed42` |

Every alert opened at its planned deadline and resolved at its planned
event, checked against the simulator's record of what it did. All figures,
earlier runs, and how they were checked: [verification.md](docs/verification.md).
Video of the run, annotated: [turant-stall-run-annotated](https://www.youtube.com/watch?v=zT3BnUMxnbQ).

## Run it locally

Needs Docker, JDK 17 and sbt 1.x, on Linux or WSL2. Ports 9092 (Kafka), 5433
(Postgres) and 8088 (console) must be free. Run every command from the repo
root.

```
# optional, no Docker needed
sbt test

# 1. Kafka, the topic and Postgres (first start creates the catalogue and empty serving tables)
docker compose up -d kafka kafka-init postgres

# 2. terminal 1: the console, then open http://localhost:8088
sbt console/run

# 3. terminal 2: the pipeline. It reads only events published after it starts,
#    so start it before the simulator. Ready when this file exists (about 10 s):
#    local-data/ops/batches/batch-00000000.json
sbt "pipeline/runMain turant.pipeline.ops.OpsQuery"

# 4. terminal 3: the simulator, with five planted stalls; stops itself after 20 min
sbt "simulator/run --scenario=stall"
```

What you will see, counting from step 4:

- about 3 min: the first alert, Not started (its deadline is at 2.5 min)
- by about 10 min: all five alerts raised
- by about 12 min: four of them resolved, as their orders move on
- at the end: one Not started still open, by design, since that order never
  resumes

The default seed makes these times repeat from run to run.

To run again, empty the serving tables in one statement and start on a new
checkpoint, then repeat steps 2 to 4:

```
docker compose exec -T postgres psql -U turant -d turant \
  -c "TRUNCATE serving.live_order_state, serving.alerts, serving.store_health;"
rm -rf local-data/ops
```

Stop with Ctrl+C in each terminal, then `docker compose down` (`down -v`
also deletes the data). Only local mode is documented: the build also
produces a jar for a Spark cluster, but that path hasn't been run.

## Repo layout

| path | what it holds |
|---|---|
| `events/` | the event contract, shared by simulator and pipeline |
| `simulator/` | order traffic, planted faults, a ground-truth manifest per run |
| `pipeline/` | the streaming query, its state machine, and the checking tools |
| `console/` | the API and the page |
| `infra/` | Postgres schemas, Spark config |
| `docs/` | architecture, decisions, verification, simulator, console |

Present but unused by this build: the `out_of_order`, `late` and
`price_change` scenarios and their faults (each waits for its increment, or
served the dropped finance path), `PriceBook` and check G, and the Kafka
Connect (Debezium) and Spark cluster services in `compose.yaml`.

## Limits

- Only stalled orders are handled; late, duplicate and out-of-order events
  are not yet.
- An order whose first event never arrives is invisible to any event-driven
  alert.
- A quiet store and a stopped pipeline look the same; the console says so.
- A breach that starts and ends while the pipeline is down is never raised.
- Stuck orders keep their state until cancelled; nothing expires.
- No alert covers the gap between all items picked and packed.
- One store; the 30 s figures hold while the console tab is visible.

Each, with what it would take: [decisions.md, §11](docs/decisions.md#11-limits-and-open-decisions).

## Further reading

- [architecture.md](docs/architecture.md): how it works, one order end to end
- [decisions.md](docs/decisions.md): every design choice, the options and the reasons
- [verification.md](docs/verification.md): how it was checked, every measured figure
- [simulator.md](docs/simulator.md): the test traffic and its faults
- [console.md](docs/console.md) and [console-guide.md](docs/console-guide.md): the console, and how to read it

## Stack

Scala 2.13 · Apache Spark 4.1 (Structured Streaming, `transformWithState`,
RocksDB state store) · Kafka 3.9 (KRaft) · Postgres 16 · Docker Compose · sbt