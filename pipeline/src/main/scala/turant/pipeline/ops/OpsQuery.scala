package turant.pipeline.ops

import org.apache.spark.sql.{Dataset, Encoders}
import org.apache.spark.sql.functions.{col, from_json}
import org.apache.spark.sql.streaming.{OutputMode, TimeMode, Trigger}
import turant.events.OrderEvent
import turant.pipeline.{Settings, TurantSpark}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

/** The ops query : Kafka order.events straight into the
 * state machine, output to a test sink .
 *
 *   Kafka -> parse -> watermark (A) -> groupByKey(order_id)
 *         -> transformWithState(OrderStateProcessor, EventTime)
 *         -> foreachBatch every I: one JSON-lines file per batch
 *
 * Test sink, not serving: Stage 2 replaces it with the Postgres upserts.
 * Each file holds the batch's OrderUpdate rows with the batch id and the
 * wall-clock time the batch's output existed, which is what the run is
 * reconciled and its alert latency measured against.
 *
 * Start it BEFORE the simulator, with a fresh checkpoint: startingOffsets is
 * latest, so events already on the topic are skipped, and an order whose
 * order_received was skipped would only produce "no state" notes.
 */
object OpsQuery {

  private val Topic = "order.events"
  private val QueryName = "ops"

  // spark.turant.* keys . Defaults are the settled values .
  private val WatermarkDelayKey  = "spark.turant.watermarkDelay"
  private val TriggerIntervalKey = "spark.turant.triggerInterval"
  private val ThresholdPrefix = "spark.turant.threshold."

  def main(args: Array[String]): Unit = {
    val spark    = TurantSpark.session("OpsQuery")
    val settings = Settings.from(spark)
    val conf     = spark.sparkContext.getConf
    import spark.implicits._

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

    val checkpoint = settings.path("ops/checkpoint")
    val outDir     = Paths.get(settings.path("ops/output"))
    val progressDir = Paths.get(settings.path("ops/progress"))
    Files.createDirectories(outDir)
    Files.createDirectories(progressDir)

    println(s"[ops] bootstrap=${settings.kafkaBootstrap} watermark=$watermarkDelay trigger=$triggerInterval")
    println(s"[ops] thresholds=$th")
    println(s"[ops] checkpoint=$checkpoint \n output=$outDir \n progress=$progressDir")

    // Registered before start, so the first batch is recorded too.
    spark.streams.addListener(new ProgressRecorder(QueryName, progressDir))


    // Schema derived from the shared case class . An unparseable record
    // gives a null event_id and is dropped; none are expected .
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
      .foreachBatch(writeBatch(outDir) _)
      .start()

    query.awaitTermination()
  }

  /** Test sink. ONE action on the batch: running a second action would
   * re-execute the stateful plan. collect() is fine at laptop scale (a few
   * rows per batch) and is replaced by the Postgres write in Stage 2.
   *
   * Idempotent per batch id: a replayed batch overwrites its own file.
   * Empty batches (no-data batches included) write nothing.
   */
  private def writeBatch(outDir: Path)(batch: Dataset[OrderUpdate], batchId: Long): Unit = {
    val rows      = batch.toJSON.collect()            // executes the batch: state, timers, output
    val emittedAt = System.currentTimeMillis()        // pipeline measurement only

    if (rows.nonEmpty) {
      val lines = rows.map(r => s"""{"batch_id":$batchId,"emitted_at_ms":$emittedAt,"update":$r}""")
      Files.write(outDir.resolve(f"batch-$batchId%08d.jsonl"),
        lines.mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8))

      // to_json omits null fields, so "alert":{ appears only on rows that open
      // or resolve an alert ("open_alert":{ does not match: no quote before alert).
      val alerts = rows.filter(_.contains("\"alert\":{"))
      println(s"[ops] batch $batchId: ${rows.length} updates, ${alerts.length} alert changes")
      alerts.foreach(a => println(s"[ops]   $a"))
    }
  }
}