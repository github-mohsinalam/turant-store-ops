package turant.pipeline.ops

/** The ops state store vocabulary and data shapes .
 *
 * Stages, line statuses and alert types are String constants, not sealed
 * traits: Spark derives encoders only for product types, so a sum type
 * cannot be a state or output field (decisions STATE-2) .
 */
object Stage {
  val Received      = "received"
  val Picking       = "picking"
  val Picked        = "picked"          // all lines resolved, waiting to pack: no alert
  val Packed        = "packed"
  val RiderAssigned = "rider_assigned"
  // Terminal: carried only on the final output row; state is cleared (decisions STATE-7).
  val HandedOver    = "handed_over"
  val Cancelled     = "cancelled"
}

object LineStatus {
  val Pending     = "pending"
  val Picked      = "picked"
  val Unavailable = "unavailable"
}

object AlertType {
  val NotStarted        = "not_started"
  val SlowPicking       = "slow_picking"
  val AwaitingRider     = "awaiting_rider"
  val RiderNotCollected = "rider_not_collected"
}

/** The four gap thresholds in milliseconds. A parameter of the
 * processor, not constants, so they come from configuration.
 */
final case class Thresholds(
                             notStartedMs: Long        = 2 * 60000L,
                             slowPickingMs: Long       = 5 * 60000L,
                             awaitingRiderMs: Long     = 3 * 60000L,
                             riderNotCollectedMs: Long = 4 * 60000L
                           ) {

  /** The alert a stage can breach, and after how long. None for stages with
   * no gap: picked and the terminal stages.
   */
  def gapFor(stage: String): Option[(String, Long)] = stage match {
    case Stage.Received      => Some(AlertType.NotStarted -> notStartedMs)
    case Stage.Picking       => Some(AlertType.SlowPicking -> slowPickingMs)
    case Stage.Packed        => Some(AlertType.AwaitingRider -> awaitingRiderMs)
    case Stage.RiderAssigned => Some(AlertType.RiderNotCollected -> riderNotCollectedMs)
    case _                   => None
  }
}

/** One line of the order and how far it has got. */
final case class LineState(line_id: String, sku: String, qty: Int, status: String)

/** The alert currently open on the order. At most one: one timer is armed at
 * a time (decisions STATE-4) .
 *
 * @param breached_at_ms the registered deadline, not the moment the timer
 *                       fired, so it is identical on replay
 * @param detail         what the manager acts on, recorded when the alert
 *                       opens and carried unchanged to its resolve row, so
 *                       the alert describes the breach as it was, whatever
 *                       moved afterwards
 */
final case class OpenAlert(alert_type: String, breached_at_ms: Long, detail: String)

/** The whole per-order state: one ValueState[OrderState] (decisions STATE-2). The
 * grouping key, order_id, is supplied by the engine and not stored.
 *
 * @param stage_since_ms event_ts of the event that entered `stage`; line
 *                       events do not move it
 * @param seq            count of output rows emitted for this order (see OrderUpdate)
 */
final case class OrderState(
                             store_id: String,
                             stage: String,
                             stage_since_ms: Long,
                             picker_id: Option[String],
                             rider_id: Option[String],
                             lines: Seq[LineState],
                             open_alert: Option[OpenAlert],
                             seq: Long
                           )

/** One alert opening or resolving (decisions STATE-5).
 *
 * @param alert_id    order_id + ":" + alert_type (decisions ID-4): deterministic, so a replayed
 *                    batch upserts the same row
 * @param resolved_by event_type of the event that resolved it
 * @param detail      what the manager acts on, as recorded at open
 */
final case class AlertChange(
                              alert_id: String,
                              alert_type: String,
                              breached_at_ms: Long,
                              resolved_at_ms: Option[Long],
                              resolved_by: Option[String],
                              detail: String
                            )

/** The processor's output: one row per change to an order (decisions STATE-6). The
 * order snapshot (the live_order_state row) plus at most one alert change.
 *
 * @param seq strictly increasing per order. One batch can emit two rows for
 *            the same order: a data row, then a timer row from the same
 *            batch. The serving upsert keeps the row with the highest seq.
 *            Event time cannot order them, because the timer row's time (the
 *            deadline) can be earlier than the data row's.
 */
final case class OrderUpdate(
                              order_id: String,
                              store_id: String,
                              stage: String,
                              stage_since_ms: Long,
                              picker_id: Option[String],
                              rider_id: Option[String],
                              pending_lines: Seq[LineState],
                              open_alert: Option[OpenAlert],
                              alert: Option[AlertChange],
                              seq: Long
                            )