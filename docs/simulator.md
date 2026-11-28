# Event simulator

The simulator is the pipeline's only source of orders. It plays one dark
store (`DEL-07`) at Diwali peak: orders arrive, are picked, packed, handed to
a rider and delivered, and each step is published to Kafka (`order.events`)
as an event.

Its more important job is the second one: it plants faults on demand, and
writes down exactly what it planned, so the pipeline's output can be checked
against ground truth. It is a test fixture, not a model of real traffic; what
it cannot reproduce is listed at the end.

**This build uses one scenario, `stall`.** It is the only one the pipeline
handles and the only one reconciled end to end. The other scenarios exist in
the code and pass their input checks, and each will be used by the increment
that handles its fault (decisions SCOPE-2).

## How it works

```mermaid
flowchart LR
    A["arrivals<br/>random, 6 orders/min"] --> P["planner<br/>the order's whole lifecycle,<br/>with times"]
    S["scenario<br/>orders at fixed offsets,<br/>each with a fault"] --> P
    P --> F["faults<br/>reshape the plan"]
    F --> Q["scheduler<br/>releases each event<br/>when it is due"]
    Q --> K["Kafka<br/>order.events"]
    P --> M["manifest<br/>what was planned"]
    Q --> M

    classDef n fill:#eef3f8,stroke:#5b7fa6,color:#1a2a3a
    class A,P,S,F,Q,K,M n
    linkStyle default stroke:#5b7fa6
```

1. **An order arrives.** Background orders arrive at random (a Poisson
   process, on average one every 10 s at 6 a minute). A scenario adds its own
   orders at fixed offsets from the start.
2. **It is planned in full, at once.** The planner picks the basket from the
   catalogue and lays out every event the order will produce, each with a
   time.
3. **Faults reshape the plan.** A scenario order carries a fault, such as
   "stall at slow picking for 7 minutes", which moves or removes events in the
   plan. Background orders carry none.
4. **The scheduler releases each event when it is due,** on the wall clock,
   and stamps `receive_ts` at that moment.
5. **The manifest records everything**: each planned event with its times,
   the fault applied, and, when the run stops, every event that never went
   out.

Step by step, with the methods that do each step and one real order traced
through them: [simulator-internals.md](simulator-internals.md).

## Running it

From the repo root, with Kafka and Postgres up
(`docker compose up -d kafka kafka-init postgres`):

```
sbt "simulator/run --scenario=stall"                   # the stall scenario on background traffic, 20 min
sbt "simulator/run --run-seconds=300"                  # 5 min of background traffic only
sbt "simulator/run --seed=7 --orders-per-minute=12"    # until Ctrl+C
```

Quote the whole `simulator/run ...` argument; unquoted, sbt takes
`--run-seconds=300` as its own argument.

| option | default | meaning |
|---|---|---|
| `--scenario` | none | `stall` (used by this build); `out_of_order`, `late`, `price_change` (not yet used) |
| `--seed` | 42 | same seed, same traffic and faults |
| `--orders-per-minute` | 6.0 | background arrival rate |
| `--run-seconds` | none | stop after this long; otherwise the scenario's duration, otherwise Ctrl+C |
| `--bootstrap-servers` | `localhost:9092` | Kafka |
| `--jdbc-url`, `--jdbc-user`, `--jdbc-password` | local Postgres on 5433 | the catalogue |
| `--runs-dir` | `sim-runs` | where manifests go |
| `--kafka.<name>=<value>` | | any Kafka producer setting, passed through |

It refuses to start on an unknown option, a topic without 3 partitions, or an
empty catalogue.

## One order's plan

| step | event | after the previous step |
|---|---|---|
| 0 | `order_received`, with the lines | |
| 1 | `picking_started` | 20 to 90 s |
| 2 | `line_picked` or `line_unavailable`, per line | 15 to 45 s each |
| 3 | `packed` | 20 to 60 s |
| 4 | `rider_assigned` | 30 to 120 s |
| 5 | `handover` | 60 to 180 s |
| 6 | `delivered` | 300 to 720 s |

Every gap stays under its alert threshold, so a fault-free order never
raises an alert; a unit test holds the planner to that. Baskets have 1 to 6
products, drawn with festive categories weighted up. Two normal branches,
not faults: a line is unavailable 3% of the time, and an order is cancelled
2% of the time.

**Three times per event.** `trueTime` is when it really happened (the
simulator's knowledge only), `event_ts` is what the device claims, and the
publish time is when it reaches Kafka, stamped as `receive_ts`. Without
faults all three are equal. The pipeline only ever sees `event_ts` and
`receive_ts`.

**Repeatable choices, fresh ids.** One master seed drives every choice:
baskets, gaps, branches, faults. Ids are not seeded: `order_id` is a ULID
from the checkout time and `event_id` a random UUID. So re-running a scenario
gives the same traffic with new ids, and a re-run can never look like
duplicates.

**Release.** One scheduler thread releases events earliest first, sleeping
at most 500 ms at a time so Ctrl+C is honoured promptly. Events are keyed by
`order_id`, so one order's events share a partition and Kafka keeps their
order.

**The manifest** (`sim-runs/<run id>/manifest.jsonl`), one JSON line per
record, flushed as written:

| record | contents |
|---|---|
| `run_started` | seed, rate, scenario, catalogue size |
| `order_planned` | every event with its three times, the outcome, the fault applied |
| `run_ended` | why it stopped, events released, every order cut off and the event it was waiting for |

A manifest without `run_ended` means the run did not stop cleanly. The
pipeline never reads it; the checking tools do.

## Faults and scenarios

A fault is a pure function from an order's plan to a new plan. Faults apply
in layers by what they change: the real timing first, then the device's
clock, then delivery delay, then duplication. So two faults on one order
combine predictably whatever order they are listed in.

| scenario | what it plants | status |
|---|---|---|
| `stall` | one order stuck at each of the four gaps, resuming 2 min past the threshold, plus one `not_started` that never resumes; 20 min | **used by this build, reconciled end to end** |
| `out_of_order` | `order_received` published after the order's later events, or never | built, input checked; waits for the out-of-order increment |
| `late` | a picker's handheld offline for 25 and 35 min, then flushing; two orders backdated by about a day | built, input checked; waits for the late-data increment |
| `price_change` | catalogue price changes mid-order | built, input checked; served the dropped price path, no consumer |

Duplicate events and clock skew are not built yet; each comes with its
increment.

In the stall scenario the planted orders never cancel and never lose a line,
so every stall finds its stage.

## Checking a run

- **Unit tests** (CI on every push): planner promises, scheduler ordering and
  cut-off with a fake clock, every fault and how faults layer.
- **`ManifestCheckDemo`**: one run's manifest against the topic. A, every
  planned event on the wire exactly once; B, identity and `event_ts` as
  planned; C, release lag; D to G, one check per fault.

**Check C is a gate.** If any event went out more than 1 s after it was due,
the host paused the JVM (sleep, a heavy build alongside), and the run's
timings can't be trusted. Such a run is repeated before it is used as
evidence. It happens: one 40-minute run reached 191 s.

How the pipeline's output is checked against the manifest:
[verification.md](verification.md).

## What it cannot simulate

| limit | consequence |
|---|---|
| one store, one process standing in for several services | no cross-store effects; producer failures are simulated, not real |
| no event gateway and no devices | an offline handheld is modelled as events held, then flushed at once |
| wall-clock speed only | a 35-minute outage takes 35 minutes; a paused host shows up as release lag |
| invented traffic shape (random arrivals, fixed gap ranges, category weights) | volumes and timings are plausible, not measured |
| an order with nothing on the wire is invisible | no event-driven alert can catch an order whose first event never arrives |