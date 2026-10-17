package turant.pipeline

import org.apache.spark.sql.Encoders
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import turant.events.OrderEvent

import java.time.Instant

/** Build check: what the simulator actually put on order.events,
 * read back by Spark as a batch (the whole topic, earliest to latest).
 *
 * Proves:
 *   - the Kafka connector works on both profiles (local[*]: through the
 *     Provided deps; cluster: bundled in the fat jar, dialling kafka:29092)
 *   - every record parses with the schema derived from OrderEvent
 *   - key = order_id, so each events of a order sits in exactly one partition, and the
 *     orders spread over all 3 partitions
 *   - no event_id appears twice (idempotent producer; no duplicate fault yet)
 *   - within a partition, receive_ts never goes backwards along the offsets
 *   - receive_ts - event_ts is >= 0 and small (happy path: no lateness)
 *   - given a run's started_at and ended_at as arguments: the number of
 *     records received in that window equals the manifest's events_released
 *
 * Does NOT prove: anything about streaming (this is a batch read), or how the
 * pipeline treats faults (none are injected yet).
 */
object TopicInspectDemo {

  private val Topic = "order.events"

  def main(args: Array[String]): Unit = {
    val spark    = TurantSpark.session("TopicInspectDemo")
    val settings = Settings.from(spark)
    val schema   = Encoders.product[OrderEvent].schema

    println(s"[demo] master    = ${spark.sparkContext.master}")
    println(s"[demo] bootstrap = ${settings.kafkaBootstrap}")

    val raw = spark.read
      .format("kafka")
      .option("kafka.bootstrap.servers", settings.kafkaBootstrap)
      .option("subscribe", Topic)
      .option("startingOffsets", "earliest") // the batch defaults, stated explicitly
      .option("endingOffsets", "latest")
      .load()

    // localCheckpoint() is eager: the topic is read once, here, and every
    // check below runs on that one snapshot. Without it each count() would
    // re-read Kafka and resolve "latest" again, so a simulator still running
    // could make the checks disagree with each other.
    val records = raw
      .select(
        col("partition"),
        col("offset"),
        col("key").cast("string").as("key"),
        from_json(col("value").cast("string"), schema).as("e"))
      .select(col("partition"), col("offset"), col("key"), col("e.*"))
      .localCheckpoint()

    val total = records.count()
    println(s"[demo] records on $Topic: $total")

    println("[demo] A. per partition (expect all 3 used):")
    records
      .groupBy("partition")
      .agg(
        count(lit(1)).as("records"),
        countDistinct("order_id").as("orders"),
        min("offset").as("first_offset"),
        max("offset").as("last_offset"))
      .orderBy("partition")
      .show()

    println("[demo]    by event type:")
    records.groupBy("event_type").count().orderBy(col("count").desc).show(truncate = false)

    val unparsed    = records.where(col("event_id").isNull).count()
    val keyMismatch = records.where(col("key") =!= col("order_id")).count()
    val splitOrders = records
      .groupBy("order_id")
      .agg(countDistinct("partition").as("partitions"))
      .where(col("partitions") > 1)
      .count()
    val duplicates = total - records.select("event_id").distinct().count()

    val byOffset  = Window.partitionBy("partition").orderBy("offset")
    val backwards = records
      .withColumn("prev_receive_ts", lag(col("receive_ts"), 1).over(byOffset))
      .where(col("receive_ts") < col("prev_receive_ts"))
      .count()

    println(s"[demo] B. records that failed to parse        = $unparsed (expect 0)")
    println(s"[demo] C. records whose key != order_id        = $keyMismatch (expect 0)")
    println(s"[demo]    orders found in more than 1 partition = $splitOrders (expect 0)")
    println(s"[demo] D. duplicate event_ids                   = $duplicates (expect 0)")
    println(s"[demo] E. receive_ts going backwards in a partition = $backwards (expect 0)")

    // unix_millis: Spark SQL built-in since 3.1.0 (datetimeExpressions.scala).
    println("[demo] F. receive_ts - event_ts in ms (happy path: min >= 0, max small):")
    records
      .select(expr("unix_millis(receive_ts) - unix_millis(event_ts)").as("delay_ms"))
      .agg(min("delay_ms").as("min"), round(avg("delay_ms"), 1).as("avg"), max("delay_ms").as("max"))
      .show()

    args match {
      case Array(from, to) =>
        val (fromMs, toMs) = (Instant.parse(from).toEpochMilli, Instant.parse(to).toEpochMilli)
        val receivedMs     = expr("unix_millis(receive_ts)")
        val inWindow       = records.where(receivedMs >= fromMs && receivedMs < toMs).count()
        println(s"[demo] G. records received in [$from, $to) = $inWindow (expect the run's events_released)")
      case _ =>
        println("[demo] G. skipped: pass a run's started_at and ended_at to reconcile with its manifest")
    }

    spark.stop()
  }
}