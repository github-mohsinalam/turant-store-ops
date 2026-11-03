package turant.pipeline.ops

import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{LongType, StructField, StructType}
import org.apache.spark.sql.{DataFrame, Encoders}
import turant.pipeline.{Settings, TurantSpark}

/** Reconciles one ops run against its simulator manifest (Stage 1 exit
 * criteria, handoff 10) and measures the 9.4 timing assumptions.
 *
 *   A. alerts: every planned stall has its alert, opened at anchor event_ts +
 *      threshold and resolved at the held event's event_ts (or still open if
 *      it never resumes); no alert exists that no stall explains
 *   B. final stage: each order's last output row (highest seq) is in the stage
 *      its last released event implies
 *   C. timing: B (durationMs.triggerExecution) per batch, input rows against
 *      the manifest, missing progress files, r, breach-to-emit latency for
 *      alert opens, event-to-emit freshness for stage changes
 *
 * Reads local-data/ops/{output,progress} (the local profile's storage root)
 * and the manifest under sim-runs/. Assumes the query was started on a fresh
 * checkpoint BEFORE the simulator and stopped after it, so it saw the whole
 * run.
 *
 * Wall-clock latencies are pipeline measurements only (handoff 4). They
 * compare emit time with event time, which is valid because a stall run has
 * no clock skew (event_ts = release time).
 *
 * Does NOT prove: restart behaviour (a separate run), or anything about
 * faults other than stall.
 */
object OpsReconcileDemo {

  // As ManifestCheckDemo (private there): the union of the record types'
  // fields that this check reads; missing fields come back null.
  private val ManifestSchema = StructType.fromDDL(
    "record STRING, run_id STRING, started_at TIMESTAMP, ended_at TIMESTAMP, scenario STRING, " +
      "events_released INT, order_id STRING, outcome STRING, " +
      "faults ARRAY<STRUCT<name: STRING, params: MAP<STRING, STRING>>>, " +
      "events ARRAY<STRUCT<event_id: STRING, event_type: STRING, true_time: TIMESTAMP, " +
      "event_ts: TIMESTAMP, publish_at: TIMESTAMP>>, " +
      "truncated_orders ARRAY<STRUCT<order_id: STRING, next_due_event_type: STRING, " +
      "unreleased_event_ids: ARRAY<STRING>>>")

  // The test sink's line: {"batch_id", "emitted_at_ms", "update": OrderUpdate}.
  // Derived from the case class, so the check cannot drift from the writer.
  private val OutputSchema = StructType(Seq(
    StructField("batch_id", LongType),
    StructField("emitted_at_ms", LongType),
    StructField("update", Encoders.product[OrderUpdate].schema)))

  def main(args: Array[String]): Unit = {
    require(args.length == 1, "usage: OpsReconcileDemo <absolute path to manifest.jsonl>")
    val spark = TurantSpark.session("OpsReconcileDemo")
    val ops   = Settings.from(spark).path("ops")

    // ---- The manifest
    val m = spark.read.text(args(0))
      .select(from_json(col("value"), ManifestSchema).as("m"))
      .select("m.*")
      .localCheckpoint()
    def records(kind: String) = m.where(col("record") === kind)

    require(records("run_ended").count() == 1, "no run_ended line: the run did not stop cleanly")
    val started = records("run_started")
      .select(col("run_id"), col("scenario"), expr("unix_millis(started_at)")).head()
    val ended = records("run_ended")
      .select(expr("unix_millis(ended_at)"), col("events_released")).head()
    val (runId, fromMs, toMs, releasedPerManifest) =
      (started.getString(0), started.getLong(2), ended.getLong(0), ended.getInt(1))
    println(s"[demo] run $runId, scenario ${Option(started.getString(1)).getOrElse("none")}, " +
      s"events_released $releasedPerManifest, ops dir $ops")

    val unreleased = records("run_ended")
      .select(explode(col("truncated_orders")).as("t"))
      .select(explode(col("t.unreleased_event_ids")).as("event_id"))
    val planned = records("order_planned")
      .select(col("order_id"), explode(col("events")).as("ev"))
      .select(col("order_id"), col("ev.event_id"), col("ev.event_type"), col("ev.event_ts"))
    val released = planned.join(unreleased, Seq("event_id"), "left_anti").localCheckpoint()

    // ---- The pipeline's output
    val out = spark.read.schema(OutputSchema).json(s"$ops/output")
      .select(col("batch_id"), col("emitted_at_ms"), col("update.*"))
      .localCheckpoint()
    println(s"[demo] output rows = ${out.count()}, orders = ${out.select("order_id").distinct().count()}")

    // ---- A. Alerts: expected from the stall faults, actual from the output
    val stalls = records("order_planned")
      .select(col("order_id"), explode(col("faults")).as("f"))
      .where(col("f.name") === "stall")
      .select(
        col("order_id"),
        col("f.params").getItem("gap").as("alert_type"),
        col("f.params").getItem("threshold_ms").cast("long").as("threshold_ms"),
        col("f.params").getItem("extra_ms").as("extra_ms"),
        col("f.params").getItem("held_event").as("held_event"))
      .withColumn("anchor_type",
        when(col("alert_type") === "not_started", "order_received")
          .when(col("alert_type") === "slow_picking", "picking_started")
          .when(col("alert_type") === "awaiting_rider", "packed")
          .otherwise("rider_assigned"))

    val anchors = released
      .groupBy(col("order_id"), col("event_type").as("anchor_type"))
      .agg(min("event_ts").as("anchor_ts"))
    val held = released.select(col("event_id").as("held_event"), col("event_ts").as("held_ts"))

    val expected = stalls
      .join(anchors, Seq("order_id", "anchor_type"), "left")
      .join(held, Seq("held_event"), "left")        // null when it never resumes or was truncated
      .select(
        concat(col("order_id"), lit(":"), col("alert_type")).as("alert_id"),
        col("alert_type").as("exp_type"),
        col("extra_ms"),
        (expr("unix_millis(anchor_ts)") + col("threshold_ms")).as("exp_breached_ms"),
        expr("unix_millis(held_ts)").as("exp_resolved_ms"))

    val changes = out.where(col("alert").isNotNull).select(col("emitted_at_ms"), col("alert.*"))
    val opens = changes.where(col("resolved_at_ms").isNull)
      .groupBy("alert_id")
      .agg(min("breached_at_ms").as("breached_ms"), min("emitted_at_ms").as("open_emit_ms"),
        count(lit(1)).as("open_rows"))
    val resolves = changes.where(col("resolved_at_ms").isNotNull)
      .groupBy("alert_id")
      .agg(min("resolved_at_ms").as("resolved_ms"), max("resolved_by").as("resolved_by"),
        max("detail").as("detail"), min("emitted_at_ms").as("resolve_emit_ms"),
        count(lit(1)).as("resolve_rows"))

    val alerts = expected
      .join(opens, Seq("alert_id"), "full_outer")
      .join(resolves, Seq("alert_id"), "left")
      .withColumn("open_latency_ms", col("open_emit_ms") - col("breached_ms"))
      .withColumn("resolve_latency_ms", col("resolve_emit_ms") - col("resolved_ms"))
      .localCheckpoint()

    println("[demo] A. alerts (expect every row: breached_ok and resolved_ok true, open_rows 1,")
    println("[demo]    resolve_rows 1, or null for a stall that never resumes):")
    alerts
      .select(
        expr("right(alert_id, 26)").as("alert"),       // last 6 of order_id + the type
        col("extra_ms"),
        expr("timestamp_millis(exp_breached_ms)").as("expected_breach"),
        (col("breached_ms") <=> col("exp_breached_ms")).as("breached_ok"),
        expr("timestamp_millis(exp_resolved_ms)").as("expected_resolve"),
        (col("resolved_ms") <=> col("exp_resolved_ms")).as("resolved_ok"),
        col("resolved_by"),
        col("open_rows"),
        col("resolve_rows"),
        col("detail"))
      .orderBy("expected_breach")
      .show(truncate = false)

    val unexplained = alerts.where(col("exp_type").isNull).count()
    val missing     = alerts.where(col("open_emit_ms").isNull).count()
    println(s"[demo]    alerts with no stall behind them = $unexplained (expect 0)")
    println(s"[demo]    stalls with no alert             = $missing (expect 0)")

    // ---- B. Final stage per order
    val rank = when(col("event_type") === "order_received", 0)
      .when(col("event_type") === "picking_started", 1)
      .when(col("event_type").isin("line_picked", "line_unavailable"), 2)
      .when(col("event_type") === "packed", 3)
      .when(col("event_type") === "rider_assigned", 4)
      .when(col("event_type") === "handover", 5)
      .when(col("event_type") === "cancelled", 6)
      .otherwise(7)

    val lines = planned.where(col("event_type").isin("line_picked", "line_unavailable"))
      .groupBy("order_id").agg(count(lit(1)).as("planned_lines"))
    val linesReleased = released.where(col("event_type").isin("line_picked", "line_unavailable"))
      .groupBy("order_id").agg(count(lit(1)).as("released_lines"))

    val latestFirst = Window.partitionBy("order_id").orderBy(col("event_ts").desc, rank.desc)
    val expectedStage = released
      .where(col("event_type") =!= "delivered")         // after handover: no state (9.3.6)
      .withColumn("rn", row_number().over(latestFirst))
      .where(col("rn") === 1)
      .join(lines, Seq("order_id"), "left")
      .join(linesReleased, Seq("order_id"), "left")
      .select(
        col("order_id"),
        col("event_type").as("last_event"),
        when(col("event_type") === "order_received", "received")
          .when(col("event_type") === "picking_started", "picking")
          .when(col("event_type").isin("line_picked", "line_unavailable"),
            when(col("released_lines") === col("planned_lines"), "picked").otherwise("picking"))
          .when(col("event_type") === "packed", "packed")
          .when(col("event_type") === "rider_assigned", "rider_assigned")
          .when(col("event_type") === "handover", "handed_over")
          .when(col("event_type") === "cancelled", "cancelled")
          .as("expected_stage"))

    val actualStage = out.groupBy("order_id").agg(expr("max_by(stage, seq)").as("actual_stage"))

    val stages = expectedStage.join(actualStage, Seq("order_id"), "full_outer").localCheckpoint()
    val stageMismatch = stages.where(!(col("expected_stage") <=> col("actual_stage")))
    println(s"[demo] B. orders compared = ${stages.count()}, final stage mismatches = ${stageMismatch.count()} (expect 0)")
    stageMismatch.show(truncate = false)
    println("[demo]    final stages:")
    stages.groupBy("actual_stage").count().orderBy("actual_stage").show(truncate = false)

    // ---- C. Timing (pipeline measurement only)
    val prog = spark.read.json(s"$ops/progress")
      .select(col("batchId"), col("numInputRows"), col("durationMs.triggerExecution").as("b_ms"))
      .localCheckpoint()
    val pr = prog.agg(count(lit(1)), min("batchId"), max("batchId"), sum("numInputRows")).head()
    val (nBatches, firstId, lastId, inputRows) = (pr.getLong(0), pr.getLong(1), pr.getLong(2), pr.getLong(3))
    val runSeconds = (toMs - fromMs) / 1000.0
    println(s"[demo] C. progress files = $nBatches for batch ids $firstId..$lastId, " +
      s"missing = ${lastId - firstId + 1 - nBatches} (expect 0)")
    println(s"[demo]    input rows = $inputRows (manifest events_released = $releasedPerManifest; expect equal)")
    println(f"[demo]    r over the run = ${releasedPerManifest / runSeconds}%.2f events/s (run ${runSeconds}%.0f s)")

    println("[demo]    B = durationMs.triggerExecution, ms (all batches, then without the first):")
    stats(prog, "b_ms")
    stats(prog.where(col("batchId") =!= firstId), "b_ms")

    println("[demo]    alert latency, breach to emit, ms (9.4 predicted about 15 000 to 20 000):")
    stats(alerts, "open_latency_ms")

    val firstEmitPerStage = out.groupBy("order_id", "stage")
      .agg(min("emitted_at_ms").as("emit_ms"), min("stage_since_ms").as("since_ms"))
      .withColumn("fresh_ms", col("emit_ms") - col("since_ms"))
    println("[demo]    freshness, stage-changing event to emit, ms (SLA p95 <= 30 000 incl. console):")
    stats(firstEmitPerStage, "fresh_ms")

    spark.stop()
  }

  /** n, p50, p95 and max of one column, exact percentiles. */
  private def stats(df: DataFrame, c: String): Unit =
    df.agg(
        count(col(c)).as("n"),
        expr(s"percentile($c, 0.5)").as("p50"),
        expr(s"percentile($c, 0.95)").as("p95"),
        max(col(c)).as("max"))
      .show(truncate = false)
}