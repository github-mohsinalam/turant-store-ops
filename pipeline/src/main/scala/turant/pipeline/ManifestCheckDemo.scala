package turant.pipeline

import org.apache.spark.sql.Encoders
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType
import turant.events.OrderEvent

/** Check for every fault: does the wire match the manifest?
 *
 * The manifest is the simulator's ground truth (what it planned, with which
 * faults, what it left unreleased). This reads one run's manifest and the
 * topic, restricted to that run's window, and checks:
 *
 *   A. every event planned and not truncated is on the topic exactly once,
 *      nothing on the topic is unplanned, nothing truncated leaked out
 *   B. order_id, event_type and event_ts on the wire equal the manifest's
 *   C. receive_ts is never before publish_at, and only ms after it
 *   D. stall: the gap from anchor to held-back event is threshold + extra;
 *      never: the held-back event is absent
 *   E. out_of_order: exactly k of the order's events sit at lower offsets
 *      than its order_received, which is still first in event time;
 *      missing_received: no order_received, the rest present
 *   F. late: lateness on the wire (receive_ts - event_ts) is late_ms for the
 *      affected events and ~0 for the rest; a device outage flushes at once
 *   G. price_change: every single-SKU order for a changed SKU paid the price
 *      in force at its checkout_ts (order_value / qty), per the manifest
 *
 * Local profile only: the manifest lives under the repo's sim-runs/, which
 * the docker cluster does not mount. Pass an absolute path.
 *
 * Does NOT prove: anything the pipeline does with these events (no pipeline
 * yet). It proves the input is exactly what each later stage's test assumes.
 */
object ManifestCheckDemo {

  private val Topic = "order.events" // handoff D1

  // Union of the record types' fields (run_started, order_planned,
  // price_changed, run_ended); fields a record does not have come back null.
  private val ManifestSchema = StructType.fromDDL(
    "record STRING, run_id STRING, started_at TIMESTAMP, ended_at TIMESTAMP, scenario STRING, " +
      "events_released INT, order_id STRING, outcome STRING, " +
      "faults ARRAY<STRUCT<name: STRING, params: MAP<STRING, STRING>>>, " +
      "events ARRAY<STRUCT<event_id: STRING, event_type: STRING, true_time: TIMESTAMP, " +
      "event_ts: TIMESTAMP, publish_at: TIMESTAMP>>, " +
      "truncated_orders ARRAY<STRUCT<order_id: STRING, next_due_event_type: STRING, " +
      "unreleased_event_ids: ARRAY<STRING>>>, " +
      "sku STRING, old_price DECIMAL(10,2), new_price DECIMAL(10,2), applied_at TIMESTAMP")

  def main(args: Array[String]): Unit = {
    require(args.length == 1, "usage: ManifestCheckDemo <absolute path to manifest.jsonl>")
    val spark    = TurantSpark.session("ManifestCheckDemo")
    val settings = Settings.from(spark)

    // ---- The manifest
    val m = spark.read.text(args(0))
      .select(from_json(col("value"), ManifestSchema).as("m"))
      .select("m.*")
      .localCheckpoint()
    def records(kind: String) = m.where(col("record") === kind)

    require(records("run_ended").count() == 1, "no run_ended line: the run did not stop cleanly")
    val started = records("run_started").select(col("run_id"), col("scenario"), expr("unix_millis(started_at)")).head()
    val ended   = records("run_ended").select(expr("unix_millis(ended_at)"), col("events_released")).head()
    val (runId, scenario, fromMs) = (started.getString(0), Option(started.getString(1)), started.getLong(2))
    val (toMs, releasedPerManifest) = (ended.getLong(0), ended.getInt(1))
    println(s"[demo] run $runId, scenario ${scenario.getOrElse("none")}, events_released $releasedPerManifest")

    val planned = records("order_planned")
      .select(col("order_id"), col("outcome"), explode(col("events")).as("ev"))
      .select(col("order_id"), col("outcome"), col("ev.*"))
    val unreleased = records("run_ended")
      .select(explode(col("truncated_orders")).as("t"))
      .select(explode(col("t.unreleased_event_ids")).as("event_id"))
    val expected = planned.join(unreleased, Seq("event_id"), "left_anti")

    // ---- The wire, restricted to this run's window (as TopicInspectDemo G)
    val receivedMs = expr("unix_millis(receive_ts)")
    val wire = spark.read
      .format("kafka")
      .option("kafka.bootstrap.servers", settings.kafkaBootstrap)
      .option("subscribe", Topic)
      .option("startingOffsets", "earliest")
      .option("endingOffsets", "latest")
      .load()
      .select(col("offset"), from_json(col("value").cast("string"), Encoders.product[OrderEvent].schema).as("e"))
      .select(
        col("offset"), // per partition; all of one order's events share a partition (key = order_id)
        col("e.event_id").as("event_id"),
        col("e.order_id").as("w_order_id"),
        col("e.event_type").as("w_event_type"),
        col("e.event_ts").as("w_event_ts"),
        col("e.receive_ts").as("receive_ts"),
        col("e.payload").as("payload"))
      .where(receivedMs >= fromMs && receivedMs <= toMs)
      .localCheckpoint()

    // ---- A. Completeness, both directions
    val missing = expected.join(wire, Seq("event_id"), "left_anti").count()
    val extra   = wire.join(planned, Seq("event_id"), "left_anti").count()
    val leaked  = unreleased.join(wire, Seq("event_id"), "left_semi").count()
    val dupes   = wire.groupBy("event_id").count().where(col("count") > 1).count()
    println(s"[demo] A. on the wire in the run window = ${wire.count()} (manifest events_released = $releasedPerManifest)")
    println(s"[demo]    planned, not truncated, missing from the wire = $missing (expect 0)")
    println(s"[demo]    on the wire but not planned                    = $extra (expect 0)")
    println(s"[demo]    truncated but on the wire                      = $leaked (expect 0)")
    println(s"[demo]    event_ids on the wire more than once           = $dupes (expect 0)")

    // ---- B. Identity and event time
    val matched = expected.join(wire, Seq("event_id"))
    val differ = matched.where(
      col("order_id") =!= col("w_order_id") ||
        col("event_type") =!= col("w_event_type") ||
        col("event_ts") =!= col("w_event_ts")).count()
    println(s"[demo] B. order_id / event_type / event_ts differing from the manifest = $differ (expect 0)")

    // ---- C. Release timing
    println("[demo] C. receive_ts - publish_at in ms (expect min >= 0, max small):")
    matched
      .select(expr("unix_millis(receive_ts) - unix_millis(publish_at)").as("ms"))
      .agg(min("ms").as("min"), round(avg("ms"), 1).as("avg"), max("ms").as("max"))
      .show()

    // ---- D. Stall faults, seen from the wire
    val stalls = records("order_planned")
      .select(col("order_id"), col("outcome"), explode(col("faults")).as("f"))
      .where(col("f.name") === "stall")
      .select(
        col("order_id"),
        col("outcome"),
        col("f.params").getItem("gap").as("gap"),
        col("f.params").getItem("threshold_ms").cast("long").as("threshold_ms"),
        col("f.params").getItem("extra_ms").as("extra_ms"),
        col("f.params").getItem("held_event").as("held_event"))
      .withColumn("anchor_type",
        when(col("gap") === "not_started", "order_received")
          .when(col("gap") === "slow_picking", "picking_started")
          .when(col("gap") === "awaiting_rider", "packed")
          .otherwise("rider_assigned"))

    val anchors = wire.select(col("w_order_id").as("order_id"), col("w_event_type").as("anchor_type"),
      col("w_event_ts").as("anchor_ts"))
    val held = wire.select(col("event_id").as("held_event"), col("w_event_ts").as("held_ts"))

    println("[demo] D. stalls (expect wire_gap_ms = expected_gap_ms; for 'never', held_on_wire = false):")
    stalls
      .join(anchors, Seq("order_id", "anchor_type"), "left")
      .join(held, Seq("held_event"), "left")
      .select(
        col("order_id"),
        col("gap"),
        col("extra_ms"),
        col("outcome"),
        // "never" is not a number. ANSI mode is on by default in Spark 4.1
        // (SQLConf.ANSI_ENABLED), where cast() would throw; try_cast gives null.
        expr("threshold_ms + try_cast(extra_ms AS BIGINT)").as("expected_gap_ms"),
        expr("unix_millis(held_ts) - unix_millis(anchor_ts)").as("wire_gap_ms"),
        col("held_ts").isNotNull.as("held_on_wire"))
      .orderBy("gap", "extra_ms")
      .show(truncate = false)

    // ---- E. Out-of-order delivery, seen from the wire. Offset order is
    // release order; event_ts order is lifecycle order. The fault makes them differ.
    val outOfOrder = records("order_planned")
      .select(col("order_id"), explode(col("faults")).as("f"))
      .where(col("f.name") === "out_of_order")
      .select(col("order_id"), col("f.params").getItem("mode").as("mode"), col("f.params").getItem("k").as("k"))

    val received = wire.where(col("w_event_type") === "order_received")
      .select(col("w_order_id").as("order_id"), col("offset").as("received_offset"),
        col("w_event_ts").as("received_event_ts"))
    val perOrder = wire.groupBy(col("w_order_id").as("order_id"))
      .agg(count(lit(1)).as("events_on_wire"), min("w_event_ts").as("first_event_ts"))
    val publishedBefore = wire.select(col("w_order_id").as("order_id"), col("offset"))
      .join(received, Seq("order_id"))
      .where(col("offset") < col("received_offset"))
      .groupBy("order_id")
      .agg(count(lit(1)).as("published_before_received"))

    println("[demo] E. out_of_order (expect published_before_received = k and received_first_in_event_time = true;")
    println("[demo]    for missing_received: received_on_wire = false, events_on_wire > 0)")
    outOfOrder
      .join(perOrder, Seq("order_id"), "left")
      .join(received, Seq("order_id"), "left")
      .join(publishedBefore, Seq("order_id"), "left")
      .select(
        col("order_id"),
        col("mode"),
        col("k"),
        col("events_on_wire"),
        col("received_offset").isNotNull.as("received_on_wire"),
        coalesce(col("published_before_received"), lit(0L)).as("published_before_received"),
        (col("received_event_ts") === col("first_event_ts")).as("received_first_in_event_time"))
      .orderBy("mode", "k")
      .show(truncate = false)

    // ---- F. Late delivery, seen from the wire: lateness = receive_ts - event_ts.
    val late = records("order_planned")
      .select(col("order_id"), explode(col("faults")).as("f"))
      .where(col("f.name") === "late")
      .select(
        col("order_id"),
        col("f.params").getItem("mode").as("mode"),
        col("f.params").getItem("late_ms").cast("long").as("late_ms"),
        col("f.params").getItem("held_events").as("held_events"))
    val lateness = wire.select(
      col("w_order_id").as("order_id"),
      col("w_event_type").as("event_type"),
      col("receive_ts"),
      expr("unix_millis(receive_ts) - unix_millis(w_event_ts)").as("lateness_ms"))

    println("[demo] F. late (backdated: min = max = late_ms; device_offline: handheld max = late_ms, flushed at")
    println("[demo]    1 or 2 distinct receive_ts; 'other' events of the same order ~0 ms late)")
    late
      .join(lateness, Seq("order_id"))
      .withColumn("events_of",
        when(col("mode") === "backdated", lit("whole order"))
          .when(col("event_type").isin("picking_started", "line_picked", "line_unavailable", "packed"), lit("handheld"))
          .otherwise(lit("other")))
      .groupBy("order_id", "mode", "late_ms", "held_events", "events_of")
      .agg(
        count(lit(1)).as("events"),
        min("lateness_ms").as("min_late_ms"),
        max("lateness_ms").as("max_late_ms"),
        countDistinct("receive_ts").as("distinct_receive_ts"))
      .orderBy("mode", "late_ms", "events_of")
      .show(truncate = false)

    // ---- G. Price changes: did each order pay the price in force at checkout?
    val changes = records("price_changed").select(col("sku"), col("old_price"), col("new_price"), col("applied_at"))
    println("[demo] G. price changes applied (manifest):")
    changes.orderBy("applied_at").show(truncate = false)

    // Single-line orders only: their unit price is order_value / qty. That covers
    // every scenario order and any background order of just the changed SKU.
    val orders = wire.where(col("w_event_type") === "order_received" && size(col("payload.lines")) === 1)
      .select(
        col("w_order_id").as("order_id"),
        col("payload.checkout_ts").as("checkout_ts"),
        col("payload.order_value").as("order_value"),
        col("payload.lines").getItem(0).getField("sku").as("sku"),
        col("payload.lines").getItem(0).getField("qty").as("qty"))
      .join(changes.select("sku").distinct(), Seq("sku"))

    // Price in force at checkout: the latest change applied at or before it,
    // else the price before the first change.
    val latestFirst = Window.partitionBy("order_id").orderBy(col("applied_at").desc)
    val inForce = orders.join(changes, Seq("sku"))
      .where(col("applied_at") <= col("checkout_ts"))
      .withColumn("rn", row_number().over(latestFirst))
      .where(col("rn") === 1)
      .select(col("order_id"), col("new_price").as("changed_price"))
    val original = changes.groupBy("sku").agg(expr("min_by(old_price, applied_at)").as("original_price"))

    println("[demo] G. single-line orders of a changed SKU (expect paid_unit_price = price_at_checkout):")
    orders
      .join(inForce, Seq("order_id"), "left")
      .join(original, Seq("sku"))
      .select(
        col("order_id"),
        col("sku"),
        col("checkout_ts"),
        col("qty"),
        col("order_value"),
        round(col("order_value") / col("qty"), 2).as("paid_unit_price"),
        coalesce(col("changed_price"), col("original_price")).as("price_at_checkout"))
      .orderBy("checkout_ts")
      .show(truncate = false)

    spark.stop()
  }
}