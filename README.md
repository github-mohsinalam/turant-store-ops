# Turant Store Ops

A live operations console for a quick-commerce dark store during the Diwali
rush. Order events stream from Kafka into a Spark Structured Streaming state
machine (`transformWithState`) that tracks every order through picking,
packing and rider handover, and raises an alert when an order stalls. Current
state, store health and alerts are pushed to Postgres and read by a
single-page console. Built with Scala, Apache Spark Structured Streaming, Kafka
and Postgres.

The question it answers for the store manager: *what is going wrong in my store
right now, and how long has it been wrong?* It has to stay correct when events
arrive late, out of order or twice, and say so when its own data is stale.

It models the failure modes a festival peak produces, demonstrated at laptop
scale. It makes no throughput claim.

> Status: **Stage 0** (foundations) of 4 is done. The state machine is next.

## What exists

| part | where | what |
|---|---|---|
| local stack | `compose.yaml` | Kafka 3.9.1 (KRaft), Postgres 16, Spark 4.1.2 standalone (master, 2 workers, client), kafka-ui; a Kafka Connect (Debezium) service, unused in the current scope |
| catalogue | `infra/postgres/init` | 51 SKUs for store `DEL-07`, schema `product_catalogue` |
| event contract | `events/` | the event case classes; the pipeline derives its Spark schema from them |
| simulator | `simulator/` | orders with faults on demand (stalls, out-of-order, late data), a ground-truth manifest per run ([docs](docs/simulator.md)) |
| pipeline | `pipeline/` | Spark jobs; for now the Stage 0 checks (`EventSchemaDemo`, `TopicInspectDemo`, `ManifestCheckDemo`) |

## Design in brief

- **One streaming query.** Kafka feeds the state machine directly; one
  `foreachBatch` upserts live order state, store health and alerts into
  Postgres from the same micro-batch, so the console's header and list never
  disagree.
- **No bronze or silver layers.** The product is about now. Kafka is the replay
  log for the window that matters (open orders are under an hour old), and
  per-event deduplication lives in the state machine, which must be idempotent
  anyway. History past Kafka's retention is out of scope.
- **Event time for every answer the manager sees.** Processing time is used only
  to measure the pipeline's own lag.
- **The console never reads Spark.** The pipeline pushes to a small, indexed
  serving store; a read API serves the page.

## Quick start

Needs Docker, JDK 17 and sbt.

```
docker compose up -d
sbt test
sbt "simulator/run --scenario=stall"
sbt "pipeline/runMain turant.pipeline.TopicInspectDemo"
```

On the Spark cluster instead of `local[*]`:

```
sbt pipeline/assembly
docker compose exec spark-client /opt/spark/bin/spark-submit \
  --class turant.pipeline.TopicInspectDemo /app/turant-pipeline.jar
```

## Roadmap

| stage | content |
|---|---|
| 0 | repo, stack, catalogue, event simulator with faults on demand |
| 1 | ops state machine: per-order state, stage timers, alerts, reading Kafka directly |
| 2 | serving: live state, store health and alerts to Postgres, with measured lag |
| 3 | console: read API and a single page |
| 4 | write-up: architecture, decisions and trade-offs |

## Licence

Apache-2.0.