package turant.pipeline.ops

import org.apache.spark.sql.{Column, Dataset, Encoders}
import org.apache.spark.sql.functions.{col, from_json, struct, to_json, transform}
import org.apache.spark.sql.streaming.{OutputMode, TimeMode, Trigger}
import turant.events.OrderEvent
import turant.pipeline.{Settings, TurantSpark}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

/** One collected output row: the update, its pending lines as JSON for the
 * jsonb column, and the whole update as JSON for the trace. All three come
 * from one projection, so the batch is executed once.
 */
final case class BatchRow(update: OrderUpdate, pendingLinesJson: String, updateJson: String)

/** The ops query (decisions ARCH-2, ARCH-3): Kafka order.events
 * straight into the state machine, output to the Postgres serving tables.
 *
 *   Kafka -> parse -> watermark (A) -> groupByKey(order_id)
 *         -> transformWithState(OrderStateProcessor, EventTime)
 *         -> foreachBatch every I: one Postgres transaction, then the trace
 *
 * The trace is test harness, read by OpsReconcileDemo:
 *   ops/output/batch-N.jsonl   every update row of a non-empty batch, with the
 *                              wall-clock time the batch became visible in Postgres
 *   ops/batches/batch-N.json   one line per batch, empty ones included: write
 *                              time, counts, and the store_health rows as committed
 *
 * Start it BEFORE the simulator, with a fresh checkpoint and empty serving
 * tables: startingOffsets is latest, so events already on the topic are
 * skipped, and an order whose order_received was skipped would only produce
 * "no state" notes. Empty the tables with:
 *   docker compose exec postgres psql -U turant -d turant -c \
 *     'TRUNCATE serving.live_order_state, serving.alerts, serving.store_health'
 *
 * Restart test (test harness only): start with
 *   sbt "pipeline/runMain turant.pipeline.ops.OpsQuery --crash-after-commit-batch=60"
 * The query stops after the first non-empty batch with id >= 60 has committed
 * to Postgres, before Spark records the batch as done. Restart WITHOUT the
 * argument, on the same checkpoint and tables, while the simulator runs on:
 * the batch is replayed and its log line shows "orders 0/n written".
 */
object OpsQuery {

  private val Topic = "order.events"
  private val QueryName = "ops"

  // spark.turant.* keys (decisions D5). Defaults are the settled values (decisions TIME-2, TIME-3, DOM-3).
  private val WatermarkDelayKey  = "spark.turant.watermarkDelay"
  private val TriggerIntervalKey = "spark.turant.triggerInterval"
  private val ThresholdPrefix = "spark.turant.threshold."

  private val CrashArg = "--crash-after-commit-batch="

  def main(args: Array[String]): Unit = {
    val spark    = TurantSpark.session("OpsQuery")
    val settings = Settings.from(spark)
    val db       = ServingDb.from(spark)
    val conf     = spark.sparkContext.getConf
    import spark.implicits._

    val crashAt: Option[Long] = args.collectFirst { case a if a.startsWith(CrashArg) => a.stripPrefix(CrashArg).toLong }

    val watermarkDelay  = conf.get(WatermarkDelayKey, "10 seconds")
    val triggerInterval = conf.get(TriggerIntervalKey, "3 seconds")

    val d  = Thresholds()   // default thresholds for gaps
    def ms(name: String, default: Long): Long = conf.getLong(ThresholdPrefix + name, default)
    val th = Thresholds(
      notStartedMs        = ms("notStartedMs", d.notStartedMs),
      slowPickingMs       = ms("slowPickingMs", d.slowPickingMs),
      awaitingRiderMs     = ms("awaitingRiderMs", d.awaitingRiderMs),
      riderNotCollectedMs = ms("riderNotCollectedMs", d.riderNotCollectedMs)
    )

    // Pinned by the checkpoint at first start.
    spark.conf.set("spark.sql.shuffle.partitions", "3")
    // transformWithState requires RocksDB.
    spark.conf.set("spark.sql.streaming.stateStore.providerClass",
      "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")

    val checkpoint  = settings.path("ops/checkpoint")
    val outDir      = Paths.get(settings.path("ops/output"))
    val batchesDir  = Paths.get(settings.path("ops/batches"))
    val progressDir = Paths.get(settings.path("ops/progress"))
    Seq(outDir, batchesDir, progressDir).foreach(Files.createDirectories(_))

    println(s"[ops] bootstrap=${settings.kafkaBootstrap} watermark=$watermarkDelay trigger=$triggerInterval")
    println(s"[ops] thresholds=$th")
    println(s"[ops] serving=$db")
    println(s"[ops] checkpoint=$checkpoint \n output=$outDir \n batches=$batchesDir \n progress=$progressDir")
    crashAt.foreach(n => println(s"[ops] TEST: will stop after the first non-empty batch >= $n commits to Postgres"))

    // Registered before start, so the first batch is recorded too.
    spark.streams.addListener(new ProgressRecorder(QueryName, progressDir))


    // Schema derived from the shared case class (decisions D4). An unparseable record
    // gives a null event_id and is dropped; none are expected.
    val schema = Encoders.product[OrderEvent].schema

    val events: Dataset[OrderEvent] = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", settings.kafkaBootstrap)
      .option("subscribe", Topic)
      .option("startingOffsets", "latest")      // birth-only: read once, at the first start
      .load()
      .select(from_json(col("value").cast("string"), schema).as("e"))
      .select("e.*")
      .where(col("event_id").isNotNull)
      .withWatermark("event_ts", watermarkDelay)
      .as[OrderEvent]

    val updates: Dataset[OrderUpdate] = events
      .groupByKey(_.order_id)
      .transformWithState(new OrderStateProcessor(th), TimeMode.EventTime(), OutputMode.Append())

    val query = updates.writeStream
      .queryName(QueryName)
      .outputMode(OutputMode.Append())
      .trigger(Trigger.ProcessingTime(triggerInterval))
      .option("checkpointLocation", checkpoint)
      .foreachBatch(writeBatch(db, outDir, batchesDir, crashAt) _)
      .start()

    query.awaitTermination()
  }

  /** ONE action on the batch (decisions SERVE-6): a second action would re-execute
   * the stateful plan. collect() is fine at laptop scale (a few rows per batch).
   *
   * Order matters: Postgres first, trace second, so the trace's time is when
   * the rows became visible. A failure in either throws, the query stops, and
   * the batch is replayed on restart: the Postgres write is a no-op for rows
   * already there, and the trace files are overwritten for the same batch id.
   */
  private def writeBatch(db: ServingDb, outDir: Path, batchesDir: Path, crashAt: Option[Long])
                        (batch: Dataset[OrderUpdate], batchId: Long): Unit = {
    import batch.sparkSession.implicits._

    val whole: Column = struct(batch.columns.map(col): _*)
    // pending_lines without status: the snapshot holds pending lines only.
    val pending = transform(col("pending_lines"),
      l => struct(l("line_id").as("line_id"), l("sku").as("sku"), l("qty").as("qty")))

    val rows = batch
      .select(whole.as("update"), to_json(pending).as("pendingLinesJson"), to_json(whole).as("updateJson"))
      .as[BatchRow]
      .collect()                                        // executes the batch: state, timers, output

    val t0        = System.nanoTime()
    val result    = ServingWriter.write(db, rows.toSeq.map(r => ServingRow(r.update, r.pendingLinesJson)))
    val writeUs   = (System.nanoTime() - t0) / 1000     // pipeline measurement only
    val visibleAt = System.currentTimeMillis()          // after commit; pipeline measurement only
    val c         = result.counts

    if (rows.nonEmpty) {
      val lines = rows.map(r => s"""{"batch_id":$batchId,"emitted_at_ms":$visibleAt,"update":${r.updateJson}}""")
      Files.write(outDir.resolve(f"batch-$batchId%08d.jsonl"),
        lines.mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8))

      // A replayed batch shows orders 0/n written: every row skipped by the seq guard.
      println(s"[ops] batch $batchId: ${rows.length} updates; orders ${c.ordersWritten}/${c.orderRows}, " +
        s"alerts ${c.alertsWritten}/${c.alertRows} written; store_health ${c.storesWritten}; write ${writeUs / 1000} ms")
      rows.filter(_.update.alert.isDefined).foreach(r => println(s"[ops]   ${r.updateJson}"))
    }

    val health = result.health.map(healthJson).mkString("[", ",", "]")
    val record =
      s"""{"batch_id":$batchId,"emitted_at_ms":$visibleAt,"write_us":$writeUs,"rows":${rows.length},""" +
        s""""order_rows":${c.orderRows},"orders_written":${c.ordersWritten},""" +
        s""""alert_rows":${c.alertRows},"alerts_written":${c.alertsWritten},"store_health":$health}"""
    Files.write(batchesDir.resolve(f"batch-$batchId%08d.json"), (record + "\n").getBytes(StandardCharsets.UTF_8))

    // Test harness: stop between the Postgres commit and Spark's commit log.
    crashAt.filter(n => batchId >= n && rows.nonEmpty).foreach { _ =>
      println(s"[ops] TEST: stopping after batch $batchId committed to Postgres; restart without $CrashArg")
      throw new IllegalStateException(s"injected crash after the Postgres commit of batch $batchId")
    }
  }

  private def healthJson(h: StoreHealth): String =
    s"""{"store_id":${quote(h.store_id)},"open_orders":${h.open_orders},"at_risk":${h.at_risk},""" +
      s""""oldest_open_breach_at_ms":${h.oldest_open_breach_at_ms.map(_.toString).getOrElse("null")},""" +
      s""""max_event_at_ms":${h.max_event_at_ms},"written_at_ms":${h.written_at_ms}}"""

  /** A JSON string literal. Enough for ids from our own data: escapes the two
   * characters that would break the literal.
   */
  private def quote(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
}