# Simulator internals

What the simulator does during a run, step by step, and why each step works
the way it does. Each diagram shows the logic; the method that does it is
in brackets, for anyone reading the code alongside. The last section traces
one real order through every step. The overview is in
[simulator.md](simulator.md).

1. [Startup](#1-startup)
2. [The scheduler loop](#2-the-scheduler-loop)
3. [Planning one order](#3-planning-one-order)
4. [The stall fault](#4-the-stall-fault)
5. [Accepting a planned order](#5-accepting-a-planned-order)
6. [Release and stop](#6-release-and-stop)
7. [One order, end to end](#7-one-order-end-to-end)

## 1. Startup

Before anything is sent, the simulator checks that everything it depends on
is in place, then prepares the three things the run needs: a source of
background orders, the scenario's orders, and somewhere to record what it
does.

```mermaid
flowchart TB
    A["1. Read the run settings from the command line.<br/>Stop on any setting it doesn't know.<br/>(SimConfig.parse)"]
    B["2. Load the store's products and prices from Postgres.<br/>Stop if there are none.<br/>(Catalogue.load)"]
    C["3. Check that the Kafka topic exists with 3 partitions.<br/>Stop if not.<br/>(Main.checkTopic)"]
    D["4. Turn the one seed into three separate random sources:<br/>background orders, arrival gaps, scenario orders"]
    E["5. Prepare each scenario order as a job for later:<br/>at its offset from the start, plan it, then apply its fault<br/>(fixedArrivals)"]
    F["6. Prepare the arrival clock for background orders:<br/>random gaps averaging 10 s at 6 orders a minute<br/>(nextGapMs)"]
    G["7. Fix the start time and the run id.<br/>Open the manifest file and the Kafka producer."]
    H["8. Record run_started in the manifest.<br/>Print the run line with the time the run will end."]
    I["9. Hand over to the scheduler loop<br/>(Scheduler.run)"]

    A --> B --> C --> D --> E --> F --> G --> H --> I

    classDef n fill:#eef3f8,stroke:#5b7fa6,color:#1a2a3a
    class A,B,C,D,E,F,G,H,I n
    linkStyle default stroke:#5b7fa6
```

**Steps 1 to 3: fail before sending anything.** A mistyped setting silently
ignored would run with a default nobody intended. An empty catalogue would
give empty baskets. A topic auto-created with the wrong partition count
couldn't be fixed later, because partitions can only be added and adding
them moves keys. Each check stops the run at once with a message saying
what to fix.

**Step 4: one seed, three streams.** The seed (42 by default) creates a
master random source, and three numbers drawn from it seed three separate
sources: one for planning background orders, one for the gaps between them,
one for planning scenario orders. With separate sources, the number of
random draws one part makes can never shift what another part gets. A
scenario run gets exactly the same background traffic as a run without the
scenario, and adding a new source later (always at the end) leaves the
existing ones unchanged.

**Step 5: scenario orders wait for their time.** The `stall` scenario lists
five orders, at 30, 60, 90, 120 and 150 s from the start, each with the fault
it should get. None is planned at startup, because planning needs the moment
the order arrives: every event time is laid out from it. Instead each one is
stored as a small job, its offset plus "plan this order with its fixed spec,
then apply its fault". The scheduler runs the job when the offset comes due,
so a scenario order is planned at its arrival exactly like any other order.

**Step 6: random arrivals.** Real orders don't arrive on a beat. Each gap
between background orders is drawn as `-ln(1 - U) / rate`, with U uniform in
[0, 1): an exponential gap, which makes arrivals a Poisson process. At 6
orders a minute the gaps average 10 s, with bursts and lulls, as real traffic
has.

## 2. The scheduler loop

One thread runs the whole run. Each pass through the loop it plans whatever
has arrived, sends whatever is due, and sleeps until the next thing is due.

```mermaid
flowchart TB
    S["Read the clock"]
    STOP{"Time to stop?<br/>end time reached, Ctrl+C pressed,<br/>or a send to Kafka failed"}
    BG["1. Every background order whose arrival time has passed:<br/>plan it, accept it, draw the next arrival time<br/>(OrderPlanner.plan, accept, nextGapMs)"]
    SC["2. Every scenario order whose offset has passed:<br/>run its job: plan it, apply its fault, accept it"]
    RE["3. Every queued event whose publish time has passed:<br/>send it, earliest first, ties in the order they were queued"]
    SL["4. Sleep until the next arrival or event is due,<br/>but never longer than 500 ms"]
    END["Leave the loop (section 6)"]

    S --> STOP
    STOP -- no --> BG --> SC --> RE --> SL --> S
    STOP -- yes --> END

    classDef n fill:#eef3f8,stroke:#5b7fa6,color:#1a2a3a
    class S,STOP,BG,SC,RE,SL,END n
    linkStyle default stroke:#5b7fa6
```

**Plan on arrival, send on time.** An order is planned in full the moment it
arrives (section 3), and its events go into a queue ordered by publish time.
From then on the order needs no attention: each event is sent when its time
comes. Planning and sending are separate, which is what lets a fault reshape
a plan before any of it goes out.

**Catching up.** Each step handles *everything* now due, not just one item.
If a pass runs late, the next pass plans every arrival and sends every event
it missed, in time order, so nothing is skipped. How late an event went out
is visible afterwards as release lag (section 6).

**Ties.** Two events can be due at the same millisecond, for example a
scenario order's events after a shift. Each event gets a sequence number
when it is queued, and ties go out in that order. The release order is
therefore the same on every run.

**The 500 ms cap.** The next event might be minutes away. Sleeping at most
500 ms at a time means Ctrl+C is noticed within half a second.

## 3. Planning one order

Planning turns "an order arrives now" into its whole life: every event, with
the time it will happen. Every choice comes from the planner's own random
source, drawn in a fixed order, so the same seed gives the same orders.
`(OrderPlanner.plan)`

```mermaid
flowchart TB
    A["The customer checked out 2 to 10 s before the store received the order"]
    B["Order id: a ULID made from the checkout time plus random bits<br/>(Ids.orderId)"]
    C["Basket: 1 to 6 different products, festive categories more likely.<br/>A scenario order can fix its basket instead."]
    D["order_received, at the arrival time"]
    E["picking_started, 20 to 90 s later"]
    F["one event per line, 15 to 45 s apart:<br/>line_unavailable 3% of the time, line_picked otherwise"]
    G["packed, 20 to 60 s later"]
    H["rider_assigned, 30 to 120 s later"]
    I["handover, 60 to 180 s later"]
    J["delivered, 300 to 720 s later"]
    K["Decide the branches last:<br/>every line unavailable means cancelled,<br/>otherwise a 2% chance of cancellation at a random step"]
    L["The plan: every event with its true time,<br/>its event_ts and its publish time, all equal"]

    A --> B --> C --> D --> E --> F --> G --> H --> I --> J --> K --> L

    classDef n fill:#eef3f8,stroke:#5b7fa6,color:#1a2a3a
    class A,B,C,D,E,F,G,H,I,J,K,L n
    linkStyle default stroke:#5b7fa6
```

**Why the id comes from checkout time.** A ULID's first part is a timestamp,
so ids sort roughly by when the order was placed, which helps when reading
logs. It is checkout time, though, not arrival time, so nothing in the
pipeline may treat `order_id` order as arrival order (decisions D10).

**Ids are not seeded.** Each event gets a random UUID as its `event_id`, and
the ULID's random part is not seeded either. The seed decides *what happens*;
the ids are new on every run. A seeded `event_id` would repeat on the next
run of the same scenario, and a pipeline that removes duplicates would throw
away the second run's events as copies of the first.

**The gaps are chosen to stay under the alerts.** Each gap's range is below
its alert threshold: 90 s to start picking against 2 min, six lines at most
45 s each against 5 min, and so on. A fault-free order therefore never
raises an alert, and a unit test holds the planner to that. Every alert in a
run comes from a planted fault.

**Branches come last.** Cancellation is decided after the whole lifecycle
has been drawn, then the plan is cut at the cancellation point. Drawing in
this order means the lifecycle's times and lines come out the same whether
or not the order is cancelled; only the cancellation's own details (the
step, the reason) are drawn after them.

**Three equal times.** Without a fault, an event happens, is stamped and is
published at the same moment. Faults are what pull the three apart. A stall
moves all three together; the unused late fault, for an offline handheld,
moves only the publish time.

## 4. The stall fault

A scenario order carries its fault, and the job from startup step 5 applies
it right after planning (`Fault.applyAll`). Faults are applied in a fixed
order of layers: first what really happened, then what the device's clock
says, then how late delivery is, then duplicates. A stall belongs to the
first layer: the work itself stopped, so the events really happened later.

`Stall(gap, extra)` reshapes the plan like this:

```mermaid
flowchart TB
    A["Find where the gap starts (the anchor event)<br/>and the event that would end it (the held event)"]
    T["not started: order received, then picking started<br/>slow picking: picking started, then the LAST line event<br/>waiting for rider: packed, then rider assigned<br/>rider not collected: rider assigned, then handover"]
    B{"Are both in the plan?"}
    U["No, for example the order was cancelled first:<br/>leave the plan unchanged, record nothing"]
    C{"Does the order ever resume?"}
    N["Never: delete the held event and everything after it.<br/>The order's outcome becomes stalled."]
    S["After a delay: work out where the held event must land,<br/>anchor + threshold + extra,<br/>and move it and every later event by that same amount"]
    R["Record what was done, for the manifest:<br/>the gap, its threshold, the extra delay, the held event's id"]

    A --> T --> B
    B -- no --> U
    B -- yes --> C
    C -- never --> N --> R
    C -- "after a delay" --> S --> R

    classDef n fill:#eef3f8,stroke:#5b7fa6,color:#1a2a3a
    class A,T,B,U,C,N,S,R n
    linkStyle default stroke:#5b7fa6
```

**Landing exactly past the threshold.** The stall doesn't add a fixed delay;
it puts the held event at a chosen point: the threshold plus `extra` after
the anchor. In the stall scenario `extra` is 2 minutes, so each alert is open
for exactly 2 minutes before its order moves, and the expected breach and
resolve times are known in advance. The checking tools compare the
pipeline's alerts against exactly these times.

**Slow picking holds the last line, not the first.** The earlier lines still
go through, as when a picker gets stuck part-way. That also tests that line
events which don't finish picking leave the alert's deadline alone.

**Everything after moves by the same amount.** The gaps after the held event
keep the lengths the planner drew, so once the order resumes it carries on
normally to handover.

**All three times move together.** Because a stall is in the reality layer,
the held event's true time, `event_ts` and publish time all shift. On the
wire it looks exactly like a store where the work really stopped, with no
late data and no clock error mixed in.

## 5. Accepting a planned order

Every planned order, background or scenario, is accepted the same way: it is
recorded, announced, and its events are queued. Here a scenario order arrives
at its offset:

```mermaid
sequenceDiagram
    autonumber
    participant SC as Scheduler loop
    participant J as scenario job
    participant PL as planner
    participant FA as faults
    participant MF as manifest
    participant Q as release queue

    SC->>J: the order's offset has passed, run the job for this moment
    J->>PL: plan the order arriving now, with its fixed spec (OrderPlanner.plan)
    PL-->>J: the plan, every event timed, no fault yet
    J->>FA: apply the order's fault (Fault.applyAll)
    FA-->>J: the plan reshaped, and what was done recorded
    J-->>SC: the final plan
    SC->>MF: record the plan as one order_planned line, flushed at once (onPlanned)
    SC->>SC: print one line, planned order_id ... [stall slow_picking]
    SC->>Q: queue every event, each with a sequence number for ties (accept)
```

**The plan is recorded before anything is sent.** The manifest line holds
the plan as it will be released: every event with its three times, the
order's outcome, and the fault with its parameters. It is flushed at once,
so even a run that crashes mid-way leaves every planned order readable. This
line is the ground truth the pipeline's output is later checked against.

**One console line per order** makes a running simulator easy to follow:
the order id, its outcome, how many events, when it arrived, and its fault
if it has one.

## 6. Release and stop

**Sending an event.** When an event's publish time comes, it is sent:

```mermaid
flowchart LR
    A["The event's publish time has passed"] --> B["Stamp receive_ts<br/>with the actual moment of sending"]
    B --> C["Send to order.events,<br/>keyed by order_id"]
    C --> D["When Kafka answers:<br/>keep the first failure, if any"]

    classDef n fill:#eef3f8,stroke:#5b7fa6,color:#1a2a3a
    class A,B,C,D n
    linkStyle default stroke:#5b7fa6
```

- **`receive_ts` is stamped at sending, not planning.** It stands in for the
  time a real event gateway would have received the event. The difference
  between it and the planned publish time is the release lag: how late the
  simulator actually sent the event. A run whose lag goes past 1 s doesn't
  count as evidence, because the host paused and the timings are distorted.
- **The key is `order_id`.** Kafka puts all of one order's events on the same
  partition and keeps them in order there.
- **Sending doesn't wait.** Kafka confirms each send later. A failure is
  noted, and the loop's next stop check ends the run.

**Stopping.** The run ends when the scenario's duration is up, on Ctrl+C, or
after a failed send:

```mermaid
flowchart TB
    A["Leave the loop"] --> B["Anything still queued is not sent:<br/>those events are unreleased"]
    B --> C["Wait until Kafka has confirmed or failed<br/>every event already sent"]
    C --> D["Note why the run stopped:<br/>failed send, Ctrl+C, time limit, or end of scenario"]
    D --> E["Record run_ended in the manifest:<br/>each order cut short, and the event it was waiting for"]
    E --> F["Print the stopped line: orders planned,<br/>events sent, events left unsent"]

    classDef n fill:#eef3f8,stroke:#5b7fa6,color:#1a2a3a
    class A,B,C,D,E,F n
    linkStyle default stroke:#5b7fa6
```

**Why cut-off orders are recorded.** An order whose next event was still
queued at stop simply stops producing events, which is exactly what a stall
looks like to the pipeline. The `run_ended` record lists each such order and
the event it was waiting for, so the checking tools can tell a cut-off from
a planted stall.

## 7. One order, end to end

Order `ord_01M86KSYK71YQKKP0YMX7BVCRK` from the recorded run
`20261124T110619Z-seed42`, which started at 11:06:19.643 UTC. It is the stall
scenario's order at +60 s, with a slow-picking stall that resumes 2 minutes
past the threshold.

**Planned.** At 11:07:19.643 the scheduler found the job's offset had passed
and ran it. The planner drew two lines, L1 Soan papdi x3 and L2 Potato chips
x2, and laid out the lifecycle. The stall then took `picking_started` as the
anchor and the L2 pick as the held event, and moved the L2 pick to
11:08:24.773 + 5 min threshold + 2 min extra = 11:15:24.773. Everything after
it moved by the same amount.

**Accepted.** The manifest got one `order_planned` line with every event's
times and the fault:

```
"faults": [{"name": "stall", "params": {"gap": "slow_picking",
  "threshold_ms": "300000", "extra_ms": "120000", "held_event": "368dbc9f-…"}}]
```

and the console printed:

```
planned ord_01M86KSYK71YQKKP0YMX7BVCRK delivered  8 events, received 2026-11-24T11:07:19.643Z [stall slow_picking]
```

**The plan, as released.** The three times are equal for every event, since
a stall moves them together:

| event | time (UTC) | gap from the previous event |
|---|---|---|
| `order_received` | 11:07:19.643 | |
| `picking_started` | 11:08:24.773 | 65.1 s |
| `line_picked` L1 | 11:08:50.879 | 26.1 s |
| `line_picked` L2 (held) | 11:15:24.773 | 6 min 33.9 s: the stall |
| `packed` | 11:16:22.043 | 57.3 s |
| `rider_assigned` | 11:17:55.065 | 93.0 s |
| `handover` | 11:20:24.834 | 149.8 s |
| `delivered` | 11:29:17.338 | never sent |

The gaps after the held event (57.3 s, 93.0 s, 149.8 s) are all inside the
planner's normal ranges, so the shift kept the rest of the lifecycle's shape.
`delivered` was due after the run ended at 11:26:19.643, so it was still
queued at stop and is listed as unreleased in `run_ended`.

**On the wire.** Each sent event went out at its time, with `receive_ts`
stamped at sending. `ManifestCheckDemo` check D measured the gap from
`picking_started` to the L2 pick on the topic: 420,000 ms, exactly the 5 min
threshold plus the 2 min extra.

What the pipeline did with this order next is traced in
[architecture.md](architecture.md#2-one-stuck-order-end-to-end).