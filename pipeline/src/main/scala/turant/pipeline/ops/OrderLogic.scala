package turant.pipeline.ops

import turant.events.{EventType, OrderEvent}

/** What one data invocation produces for one order.
 *
 * @param state  the state to write back; None means clear it (order ended)
 * @param update the output row, if anything about the order changed
 * @param notes  events that were not applied, with the reason, for the log
 */
final case class BatchResult(state: Option[OrderState], update: Option[OrderUpdate], notes: Vector[String])

/** What one timer invocation produces for one order. */
final case class TimerResult(state: Option[OrderState], update: Option[OrderUpdate], notes: Vector[String])

/** The ops state machine as pure functions (decisions §6).
 *
 * No Spark here. The StatefulProcessor reads state, calls these, then writes
 * the state back, emits the update and reconciles timers. Every business rule
 * lives in this file, so every rule is unit-tested without a SparkSession.
 */
object OrderLogic {

  /** Lifecycle rank: the tie-break when two events of one order share an
   * event_ts (decisions STATE-3). event_id is the last tie-break, so the order of
   * application never depends on the input iterator.
   */
  private val Rank: Map[String, Int] = Map(
    EventType.OrderReceived   -> 0,
    EventType.PickingStarted  -> 1,
    EventType.LinePicked      -> 2,
    EventType.LineUnavailable -> 2,
    EventType.Packed          -> 3,
    EventType.RiderAssigned   -> 4,
    EventType.Handover        -> 5,
    EventType.Cancelled       -> 6,
    EventType.Delivered       -> 7
  )

  private def applyOrder(e: OrderEvent): (Long, Int, String) =
    (e.event_ts.toEpochMilli, Rank.getOrElse(e.event_type, Int.MaxValue), e.event_id)

  def alertId(orderId: String, alertType: String): String = s"$orderId:$alertType"

  /** The deadline of the current stage's gap, whether or not its alert is open. */
  def stageDeadline(s: OrderState, th: Thresholds): Option[Long] =
    th.gapFor(s.stage).map { case (_, ms) => s.stage_since_ms + ms }

  /** The one timer that should be registered for this order right now (decisions STATE-4): the stage
   * deadline, unless its alert is already open (a fired
   * timer is not re-armed) or there is no state.
   */
  def armedTimer(state: Option[OrderState], th: Thresholds): Option[Long] =
    state.filter(_.open_alert.isEmpty).flatMap(stageDeadline(_, th))

  /** What the manager acts on, for the alert the current stage can breach.
   * Computed once, when the alert opens (onTimer), and stored in OpenAlert.
   */
  private def detail(s: OrderState): String = s.stage match {
    case Stage.Received      => "picking not started"
    case Stage.Picking       =>
      s.lines.filter(_.status == LineStatus.Pending)
        .map(l => s"${l.line_id} ${l.sku} x${l.qty}").mkString("pending: ", ", ", "")
    case Stage.Packed        => "no rider assigned"
    case Stage.RiderAssigned => s"rider ${s.rider_id.getOrElse("unknown")} has not collected"
    case other               => other
  }

  private def snapshot(orderId: String, s: OrderState, alert: Option[AlertChange]): OrderUpdate =
    OrderUpdate(
      order_id       = orderId,
      store_id       = s.store_id,
      stage          = s.stage,
      stage_since_ms = s.stage_since_ms,
      picker_id      = s.picker_id,
      rider_id       = s.rider_id,
      pending_lines  = s.lines.filter(_.status == LineStatus.Pending),
      open_alert     = s.open_alert,
      alert          = alert,
      seq            = s.seq
    )

  // ---------------------------------------------------------------------------
  // Data: handleInputRows
  // ---------------------------------------------------------------------------

  /** Running result while one batch's events are applied in order.
   *
   * @param resolved the alert this batch resolved; at most one, because at
   *                 most one alert is open when the batch starts and none can
   *                 open mid-batch (timers run after data)
   * @param terminal set once the order has ended in this batch; later events
   *                 in the same batch are ignored
   */
  private final case class Acc(
                                state: Option[OrderState],
                                changed: Boolean,
                                resolved: Option[AlertChange],
                                terminal: Option[String],
                                notes: Vector[String]
                              )

  /** Applies one batch of events for one order (decisions STATE-3). Emits at
   * most one row: the final snapshot, carrying the resolve if one happened.
   */
  def applyBatch(orderId: String, prior: Option[OrderState], events: Seq[OrderEvent],
                 th: Thresholds): BatchResult = {

    val start = Acc(prior, changed = false, resolved = None, terminal = None, notes = Vector.empty)
    val acc   = events.sortBy(applyOrder).foldLeft(start)((a, e) => step(orderId, a, e))

    if (!acc.changed) BatchResult(prior, None, acc.notes)
    else {
      val s   = acc.state.get.copy(seq = acc.state.get.seq + 1)
      val row = snapshot(orderId, s, acc.resolved)
      BatchResult(if (acc.terminal.isDefined) None else Some(s), Some(row), acc.notes)
    }
  }

  private def step(orderId: String, acc: Acc, e: OrderEvent): Acc = {
    val ts = e.event_ts.toEpochMilli

    def ignore(why: String): Acc =
      acc.copy(notes = acc.notes :+ s"ignored ${e.event_type} ${e.event_id} for $orderId: $why")

    /** Leave the current stage at `ts`, resolving its open alert if any. The
     * resolve carries the detail recorded at open: by now the state may have
     * moved on (e.g. the last pending line was just picked).
     */
    def leave(s: OrderState): (OrderState, Option[AlertChange]) = {
      val resolve = s.open_alert.map { a =>
        AlertChange(alertId(orderId, a.alert_type), a.alert_type, a.breached_at_ms,
          resolved_at_ms = Some(ts), resolved_by = Some(e.event_type), detail = a.detail)
      }
      (s.copy(open_alert = None), resolve)
    }

    def move(s: OrderState, to: String): Acc = {
      val (stateAfterResolve, resolve) = leave(s)
      acc.copy(state = Some(stateAfterResolve.copy(stage = to, stage_since_ms = ts)),
        changed = true, resolved = acc.resolved.orElse(resolve))
    }

    def end(s: OrderState, as: String): Acc = move(s, as).copy(terminal = Some(as))

    def line(s: OrderState): Acc = {
      val id = e.payload.line_id
      val status = if (e.event_type == EventType.LinePicked) LineStatus.Picked else LineStatus.Unavailable
      if (!s.lines.exists(l => id.contains(l.line_id) && l.status == LineStatus.Pending))
        ignore(s"line ${id.getOrElse("(none)")} unknown or already resolved")
      else {
        val lines = s.lines.map(l => if (id.contains(l.line_id)) l.copy(status = status) else l)
        val next  = s.copy(lines = lines)
        if (lines.exists(_.status == LineStatus.Pending))
          acc.copy(state = Some(next), changed = true)   // stage and its deadline unchanged
        else move(next, Stage.Picked)                    // last line resolved
      }
    }

    if (acc.terminal.isDefined) ignore(s"order already ${acc.terminal.get}")
    else acc.state match {

      case None => e.event_type match {
        case EventType.OrderReceived =>
          val lines = e.payload.lines.getOrElse(Seq.empty)
            .map(l => LineState(l.line_id, l.sku, l.qty, LineStatus.Pending))
          val s = OrderState(e.store_id, Stage.Received, ts, picker_id = None, rider_id = None,
            lines = lines, open_alert = None, seq = 0L)
          acc.copy(state = Some(s), changed = true)
        case EventType.Delivered => acc                  // every order, after its handover clear: silent
        case _                   => ignore("no state for this order")
      }

      case Some(s) => (s.stage, e.event_type) match {
        case (_, EventType.Cancelled)                       => end(s, Stage.Cancelled)
        case (Stage.Received, EventType.PickingStarted)     => move(s.copy(picker_id = e.payload.picker_id), Stage.Picking)
        case (Stage.Picking, EventType.LinePicked)          => line(s)
        case (Stage.Picking, EventType.LineUnavailable)     => line(s)
        case (Stage.Picked, EventType.Packed)               => move(s, Stage.Packed)
        case (Stage.Packed, EventType.RiderAssigned)        => move(s.copy(rider_id = e.payload.rider_id), Stage.RiderAssigned)
        case (Stage.RiderAssigned, EventType.Handover)      => end(s, Stage.HandedOver)
        case (stage, eventType)                             => ignore(s"$eventType not expected in stage $stage")
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Timer: handleExpiredTimer
  // ---------------------------------------------------------------------------

  /** A timer fired at its registered time `firedMs` (getExpiryTimeInMs).
   * Opens the current stage's alert, guarded (decisions STATE-4): the fired
   * time must equal the current stage's deadline and no alert may be open.
   * Registers nothing; the engine removes the fired timer.
   */
  def onTimer(orderId: String, prior: Option[OrderState], firedMs: Long, th: Thresholds): TimerResult = {
    def ignore(why: String) = TimerResult(prior, None, Vector(s"ignored timer $firedMs for $orderId: $why"))

    prior match {
      case None                                                  => ignore("no state")
      case Some(s) if s.open_alert.isDefined                     => ignore(s"alert ${s.open_alert.get.alert_type} already open")
      case Some(s) if !stageDeadline(s, th).contains(firedMs)    => ignore(s"not the deadline of stage ${s.stage}")
      case Some(s) =>
        val alertType = th.gapFor(s.stage).get._1   // defined: stageDeadline matched
        val opened    = OpenAlert(alertType, firedMs, detail(s))
        val state     = s.copy(open_alert = Some(opened), seq = s.seq + 1)
        val change    = AlertChange(alertId(orderId, alertType), alertType, firedMs,
          resolved_at_ms = None, resolved_by = None, detail = opened.detail)
        TimerResult(Some(state), Some(snapshot(orderId, state, Some(change))), Vector.empty)
    }
  }
}