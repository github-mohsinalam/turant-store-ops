package turant.simulator

import com.github.plokhotnyuk.jsoniter_scala.core._
import com.github.plokhotnyuk.jsoniter_scala.macros._
import turant.simulator.EventJson.instantCodec

import java.io.BufferedWriter
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardOpenOption}
import java.time.Instant

/** The run's ground truth, one JSON object per line (decisions D3).
 *
 * The pipeline never reads this. Tests and demos do: it says what the
 * simulator intended (true times, outcomes, later the injected faults), so a
 * pipeline result can be checked against it. Nothing in the events
 * themselves marks them as test data.
 *
 * Written line by line and flushed each time, so a run that dies mid-way
 * still leaves every complete line readable. A manifest without a
 * `run_ended` line means the run did not stop cleanly.
 */
final class Manifest private (writer: BufferedWriter, val path: Path) extends AutoCloseable {
  import Manifest._

  def runStarted(r: RunStarted): Unit = write(writeToString(r))

  def orderPlanned(plan: OrderPlan): Unit = write(writeToString(toRecord(plan)))

  def priceChanged(change: PriceChange, oldPrice: BigDecimal, appliedAt: Instant): Unit =
    write(writeToString(PriceChanged("price_changed", change.sku, change.storeId, oldPrice, change.newPrice, appliedAt)))

  def runEnded(runId: String, endedAt: Instant, stopReason: String, result: RunResult): Unit =
    write(writeToString(RunEnded("run_ended", runId, endedAt, stopReason,
      result.ordersPlanned, result.emissionsReleased, truncated(result.unreleased))))

  def close(): Unit = writer.close()

  private def write(line: String): Unit = {
    writer.write(line)
    writer.newLine()
    writer.flush()
  }
}

object Manifest {

  final case class RunStarted(
                               record: String,
                               run_id: String,
                               started_at: Instant,
                               seed: Long,
                               orders_per_minute: Double,
                               run_seconds: Option[Long], // omitted when the run is open-ended
                               scenario: Option[String],  // omitted for background-only runs
                               store_id: String,
                               topic: String,
                               catalogue_size: Int
                             )

  /** One planned event with all three times . */
  final case class PlannedEvent(
                                 event_id: String,
                                 event_type: String,
                                 true_time: Instant,
                                 event_ts: Instant,
                                 publish_at: Instant
                               )

  final case class OrderPlanned(
                                 record: String,
                                 order_id: String,
                                 received_at: Instant,
                                 outcome: String,               // delivered, cancelled or stalled
                                 faults: Seq[AppliedFault],     // [] for background orders
                                 events: Seq[PlannedEvent]
                               )

  /** A catalogue UPDATE the simulator ran. `applied_at` is the instant the
   * PriceBook uses as the new price's valid-from; Postgres's commit time is
   * milliseconds later.
   */
  final case class PriceChanged(
                                 record: String,
                                 sku: String,
                                 store_id: String,
                                 old_price: BigDecimal,
                                 new_price: BigDecimal,
                                 applied_at: Instant
                               )

  /** An order cut off at stop. To the pipeline it looks like a stall at
   * `next_due_event_type`; this record is how a test tells the two apart.
   */
  final case class TruncatedOrder(
                                   order_id: String,
                                   next_due_event_type: String,
                                   unreleased_event_ids: Seq[String]
                                 )

  final case class RunEnded(
                             record: String,
                             run_id: String,
                             ended_at: Instant,
                             stop_reason: String,
                             orders_planned: Int,
                             events_released: Int,
                             truncated_orders: Seq[TruncatedOrder]
                           )

  // transientEmpty(false): write empty lists as [] instead of dropping the
  // field (the library drops them by default), so `truncated_orders` is always
  // present. Instants use EventJson's codec (imported above): same format as
  // the wire.
  implicit val runStartedCodec: JsonValueCodec[RunStarted] =
    JsonCodecMaker.make(CodecMakerConfig.withTransientEmpty(false))
  implicit val orderPlannedCodec: JsonValueCodec[OrderPlanned] =
    JsonCodecMaker.make(CodecMakerConfig.withTransientEmpty(false))
  implicit val runEndedCodec: JsonValueCodec[RunEnded] =
    JsonCodecMaker.make(CodecMakerConfig.withTransientEmpty(false))
  implicit val priceChangedCodec: JsonValueCodec[PriceChanged] =
    JsonCodecMaker.make(CodecMakerConfig.withTransientEmpty(false))

  /** Creates `<runsDir>/<runId>/manifest.jsonl`. Fails if it already exists. */
  def create(runsDir: Path, runId: String): Manifest = {
    val dir  = Files.createDirectories(runsDir.resolve(runId))
    val path = dir.resolve("manifest.jsonl")
    new Manifest(Files.newBufferedWriter(path, StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW), path)
  }

  private def toRecord(plan: OrderPlan): OrderPlanned =
    OrderPlanned("order_planned", plan.orderId, plan.receivedAt, plan.outcome, plan.faults,
      plan.emissions.collect { case e: EventEmission =>
        PlannedEvent(e.draft.event_id, e.draft.event_type, e.trueTime, e.draft.event_ts, e.publishAt)
      })

  /** Unreleased emissions grouped per order, each group earliest-due first. */
  private def truncated(unreleased: Vector[Emission]): Seq[TruncatedOrder] =
    unreleased
      .collect { case e: EventEmission => e }
      .groupBy(_.draft.order_id)
      .toVector
      .map { case (orderId, es) =>
        val due = es.sortBy(_.publishAt.toEpochMilli)
        TruncatedOrder(orderId, due.head.draft.event_type, due.map(_.draft.event_id))
      }
      .sortBy(_.order_id)
}