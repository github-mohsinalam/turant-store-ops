# Console

The read side of Turant Store Ops: a small HTTP API over the Postgres serving
tables and one page for a dark-store manager. It answers one question: which
orders are stuck right now, at which step, and for how long.

For what each part of the screen means and how to act on it, see [console-guide.md](console-guide.md).

## Running it

Postgres from `compose.yaml` must be up. Then:

    sbt console/run

and open <http://localhost:8088>. Settings are `turant.console.*` system
properties in the run profile (`build.sbt`):

| key | default | meaning |
|---|---|---|
| `port` | (required) | 8088; Cask's default 8080 is the Spark master UI |
| `host` | `localhost` | the run profile sets `0.0.0.0` so a Windows browser reaches WSL2 |
| `jdbcUrl`, `jdbcUser`, `jdbcPassword` | (required) | the `turant` database |
| `staleAfterS` | 30 | data age above this marks the screen as behind (freshness SLA) |
| `resolvedWindowMin` | 15 | how long, in event time, resolved alerts stay listed |

## Architecture

```mermaid
flowchart LR
    PG["Postgres<br/>serving.* and product_catalogue.*"]
    API["console (Cask)<br/>GET /api/stores/{id}/snapshot"]
    UI["page<br/>HTML, CSS, plain JavaScript"]
    PG -- "4 SELECTs, one Repeatable Read<br/>read-only transaction" --> API
    API -- "JSON, polled every 5 s" --> UI
    linkStyle default stroke:#5b7fa6
```

The `console` sbt module depends on no other module, so it cannot read Spark
state: the console reads only Postgres.

## Decisions

**Framework: Cask, a single sbt module.** The API runs a few SELECTs and serves
one page; blocking handlers are enough. Rejected: http4s and Pekko HTTP (an
effect system or an actor system for three queries), a Python service (a
second toolchain), PostgREST (moves the response logic into SQL views).

**Page: static HTML, CSS and plain JavaScript, no framework, no build step.**
JavaScript adds no dependency; the browser runs it. It lets the page replace
only the data on each refresh and keep the last data on screen when a refresh
fails. A full-page reload (`meta refresh`) was rejected: the page would flicker
and an outage would show the browser's error page. Values are inserted with
`textContent`, never `innerHTML`.

**One snapshot endpoint, one consistent read.** Separate endpoints would mean
separate reads, and the header could come from a different batch than the
lists. The four SELECTs (store and health, open orders, alerts, product names)
run in one read-only Repeatable Read transaction: every statement sees the
snapshot taken at the first one (PostgreSQL 16, "Transaction Isolation"), and
read-only transactions never fail with serialization errors. Under the default
Read Committed, each SELECT takes its own snapshot. The reader checks
`transaction_isolation` and `transaction_read_only` on every request and fails
if they are not as set.

**Product names: a fourth SELECT, joined in Scala.** About 50 catalogue rows,
same snapshot; a SKU missing from the catalogue is shown as the SKU. Rejected:
names carried by the pipeline (the state machine has no use for them).

**Two clocks, each for its own job.**

| shown | computed as | clock |
|---|---|---|
| for how long (alert), time in stage | `max_event_at` minus `breached_at` or `stage_since` | event time |
| data age | `as_of` minus `max_event_at` | wall clock: it measures the pipeline |

`as_of` is `statement_timestamp()` of the first SELECT, the instant nearest the
snapshot. `max_event_at` is the pipeline's latest event time for the store
(`serving.store_health`). Using event time, "for how long" stops growing when
the store goes quiet while data age keeps growing, so the screen never claims
more than the data shows and says when it is behind. Durations are whole
seconds, rounded down, clamped at 0.

**Recently resolved: a window in event time.** Resolved alerts are listed while
`resolved_at >= max_event_at - 15 min`. A wall-clock window would empty the
list during an outage although the data had not changed.

**Refresh: polling every 5 s, one request at a time.** Push (Server-Sent Events,
or `LISTEN`/`NOTIFY`) would save at most 5 s; the alert path already had about
7 s of headroom. The next request is scheduled only after the current one
ends, so responses cannot arrive out of order. The page refreshes at once when
its tab becomes visible.

**Freshness states.** Live (data age up to 30 s); behind, amber (above 30 s);
offline, red (a refresh failed or none succeeded for 10 s), with the last data
kept on screen and greyed out.

## API

`GET /api/stores/{store_id}/snapshot`: `200` with the snapshot, `404` for a store
not in the catalogue, `500` if Postgres cannot be read. A known store with no
data yet returns `200`, `stale: true`, a zeroed header and empty lists.

Top-level fields: `store`, `freshness` (`as_of`, `max_event_at`, `data_age_s`,
`stale`, `stale_after_s`), `header` (`open_orders`, `at_risk`,
`oldest_open_breach_at`, `worst_for_s`), `open_alerts` (with the order's current
pending lines and names), `recently_resolved`, `orders` (open orders only, at
risk first). Times are UTC ISO 8601 with milliseconds; every field is always
present (null or `[]` when empty). The shape is pinned by `SnapshotBuilderSpec`.

## Verification

Checked on stall runs with the console polled from a visible browser tab:
every alert appears and then moves to Recently resolved, the never-resuming
stall stays open, the header never disagrees with the lists, and the live,
behind and offline states show when they should. The measured figures,
including breach to served (max 21.7 s, n = 5, on the recorded run), are in
[verification.md](verification.md).

Breach to served is the snapshot's `as_of` minus `breached_at`, logged the
first time each alert is served. It includes the wait for the next poll; the
browser's render time comes on top. It is valid only without clock skew.

## Limits

- The 30 s figures hold only while the console tab is visible: browsers slow
  timers in hidden tabs (Chrome checks them once per minute after a while).
- A quiet store and a stopped pipeline look the same: both stop writes, so data
  age grows in both. The banner says "the pipeline may be behind, or the store
  is quiet".
- Data age compares Postgres's clock with producers' event times; across
  machines it includes their clock offset.
- Auto-refresh is an accessibility concern for screen-reader users; the
  freshness badge is announced as a live region, the lists are not.
- No authentication, one store per page, one database connection per request
  (no pool): sized for one manager's screen.
- The console shows what the serving tables hold. Starting a new run without
  emptying them leaves the previous run's orders on screen; restarting on an
  old checkpoint after a long gap raises the old run's alerts all at once
  (decisions LIM-6).