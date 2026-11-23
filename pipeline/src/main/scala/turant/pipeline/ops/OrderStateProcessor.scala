package turant.pipeline.ops

import org.apache.spark.sql.Encoders
import org.apache.spark.sql.streaming._
import org.slf4j.{Logger, LoggerFactory}
import turant.events.OrderEvent

/** The ops state machine as a transformWithState processor (decisions STATE-1).
 *
 * Every rule is in OrderLogic; this class reads the one state
 * variable, calls OrderLogic, writes the state back, emits the row and keeps
 * the timer store in line with the state. TimeMode.EventTime, keyed by
 * order_id.
 *
 * @param th the thresholds, from configuration. A constructor parameter,
 *           so it is serialized with the processor to the executors.
 */
class OrderStateProcessor(th: Thresholds)
  extends StatefulProcessor[String, OrderEvent, OrderUpdate] {

  /** The whole order: one ValueState (decisions STATE-2).
   * Orders end through OrderLogic , never through expiry (decisions STATE-7).
   */
  @transient private var _order: ValueState[OrderState] = _

  /** Created on first use on each executor, not serialized with the processor. */
  @transient private lazy val log: Logger = LoggerFactory.getLogger(classOf[OrderStateProcessor])

  /** Registers the state variable.
   */
  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit =
    _order = getHandle.getValueState[OrderState]("order", Encoders.product[OrderState], TTLConfig.NONE)

  private def read(): Option[OrderState] =
    if (_order.exists()) Some(_order.get()) else None

  private def write(state: Option[OrderState]): Unit = state match {
    case Some(s)                   => _order.update(s)
    case None if _order.exists()   => _order.clear()          // order ended
    case None                      => ()
  }

  /** The data door: once per order with its events in this batch. */
  override def handleInputRows(key: String, inputRows: Iterator[OrderEvent],
                               timerValues: TimerValues): Iterator[OrderUpdate] = {
    // toVector: OrderLogic sorts the batch (decisions STATE-3), so it needs all of it.
    val r = OrderLogic.applyBatch(key, read(), inputRows.toVector, th)
    r.notes.foreach(n => log.warn(n))
    if (r.update.isDefined) write(r.state)                    // unchanged state is not rewritten
    reconcileTimer(OrderLogic.armedTimer(r.state, th))
    r.update.iterator
  }

  /** The timer door: once per expired timer. Registers and deletes nothing:
   * the engine removes the firing timer after this call, and the alert, once
   * open, is not re-armed (decisions STATE-4).
   */
  override def handleExpiredTimer(key: String, timerValues: TimerValues,
                                  expiredTimerInfo: ExpiredTimerInfo): Iterator[OrderUpdate] = {
    val r = OrderLogic.onTimer(key, read(), expiredTimerInfo.getExpiryTimeInMs(), th)
    r.notes.foreach(n => log.warn(n))
    if (r.update.isDefined) write(r.state)
    r.update.iterator
  }

  /** Makes the timer store hold exactly `wanted` for this order(decisions STATE-4).
   *  Unchanged when it already does, so a line event leaves the
   * slow_picking timer alone. When it differs, everything listTimers() returns
   * is deleted before the wanted timer is registered, which also clears any
   * timer left behind if state and timers ever drift apart.
   */
  private def reconcileTimer(wanted: Option[Long]): Unit = {
    val current = getHandle.listTimers().toList               // materialize before deleting
    if (current != wanted.toList) {
      current.foreach(ts => getHandle.deleteTimer(ts))
      wanted.foreach(ts => getHandle.registerTimer(ts))
    }
  }
}