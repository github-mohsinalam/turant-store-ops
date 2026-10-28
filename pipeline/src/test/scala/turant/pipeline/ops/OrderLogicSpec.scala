package turant.pipeline.ops

import org.scalatest.funsuite.AnyFunSuite
import turant.events.{EventDraft, OrderEvent, OrderLine}

import java.time.Instant

/** The ops state machine's rules , without Spark.
 *
 * Each test feeds batches to OrderLogic the way successive micro-batches
 * would, and checks state, the output row and the timer that should be armed.
 * Times are offsets from t0 so every number can be checked against the gaps.
 */
class OrderLogicSpec extends AnyFunSuite {

  private val orderId = "ord_01JAXR3K8Q7ZV4F2M9NBQX8C"
  private val store   = "DEL-07"
  private val th      = Thresholds()
  private val Sec     = 1000L
  private val Min     = 60 * Sec

  private val t0   = Instant.parse("2026-10-07T19:04:12.300Z")
  private val t0Ms = t0.toEpochMilli

  private val twoLines = Seq(OrderLine("L1", "SKU-MILK-1L", 2), OrderLine("L2", "SKU-BREAD-WW", 1))

  // Unique, readable event ids. Only the tie-break on equal event_ts reads them.
  private val ids = Iterator.from(1).map(i => f"evt-$i%04d")

  private def at(offsetMs: Long): Instant = t0.plusMillis(offsetMs)

  // Happy path on the wire: receive_ts = event_ts.
  private def ev(d: EventDraft): OrderEvent = d.received(d.event_ts)

  private def received(off: Long = 0L) =
    ev(EventDraft.orderReceived(ids.next(), orderId, store, at(off), twoLines,
      at(off - 5 * Sec), BigDecimal("218.00"), 2.4))
  private def pickingStarted(off: Long) = ev(EventDraft.pickingStarted(ids.next(), orderId, store, at(off), "EMP-22"))
  private def picked(off: Long, line: String) = ev(EventDraft.linePicked(ids.next(), orderId, store, at(off), line))
  private def unavailable(off: Long, line: String) =
    ev(EventDraft.lineUnavailable(ids.next(), orderId, store, at(off), line, "out_of_stock"))
  private def packed(off: Long) = ev(EventDraft.packed(ids.next(), orderId, store, at(off)))
  private def riderAssigned(off: Long) = ev(EventDraft.riderAssigned(ids.next(), orderId, store, at(off), "RDR-03"))
  private def handover(off: Long) = ev(EventDraft.handover(ids.next(), orderId, store, at(off)))
  private def cancelled(off: Long) =
    ev(EventDraft.cancelled(ids.next(), orderId, store, at(off), "changed_mind", "customer"))
  private def delivered(off: Long) = ev(EventDraft.delivered(ids.next(), orderId, store, at(off)))

  /** One micro-batch for this order. */
  private def batch(prior: Option[OrderState], events: OrderEvent*): BatchResult =
    OrderLogic.applyBatch(orderId, prior, events, th)

  /** State after several micro-batches, applied in sequence. */
  private def stateAfter(batches: Seq[OrderEvent]*): Option[OrderState] =
    batches.foldLeft(Option.empty[OrderState])((s, b) => OrderLogic.applyBatch(orderId, s, b, th).state)

  private def timer(prior: Option[OrderState], firedMs: Long): TimerResult =
    OrderLogic.onTimer(orderId, prior, firedMs, th)

  private def armed(s: Option[OrderState]): Option[Long] = OrderLogic.armedTimer(s, th)

  // ---------------------------------------------------------------------------

  test("order_received creates the order in stage received, every line pending") {
    val r = batch(None, received())
    val s = r.state.get
    assert(s.stage == Stage.Received)
    assert(s.stage_since_ms == t0Ms)
    assert(s.lines.forall(_.status == LineStatus.Pending))
    assert(s.seq == 1)
    assert(r.update.get.pending_lines.map(_.line_id) == Seq("L1", "L2"))
    assert(r.update.get.alert.isEmpty)
    assert(armed(r.state).contains(t0Ms + 2 * Min))
  }

  test("the armed timer follows each stage; line events do not move it") {
    val s1 = batch(None, received()).state
    val s2 = batch(s1, pickingStarted(60 * Sec)).state
    assert(s2.get.picker_id.contains("EMP-22"))
    assert(armed(s2).contains(t0Ms + 60 * Sec + 5 * Min))

    val s3 = batch(s2, picked(90 * Sec, "L1")).state
    assert(s3.get.stage == Stage.Picking)
    assert(armed(s3) == armed(s2))                      // still picking_started + 5 min

    val s4 = batch(s3, picked(120 * Sec, "L2")).state
    assert(s4.get.stage == Stage.Picked)
    assert(armed(s4).isEmpty)                           // picked has no gap

    val s5 = batch(s4, packed(150 * Sec)).state
    assert(armed(s5).contains(t0Ms + 150 * Sec + 3 * Min))

    val s6 = batch(s5, riderAssigned(200 * Sec)).state
    assert(s6.get.rider_id.contains("RDR-03"))
    assert(armed(s6).contains(t0Ms + 200 * Sec + 4 * Min))

    val r7 = batch(s6, handover(300 * Sec))
    assert(r7.state.isEmpty)                            // cleared at handover
    assert(r7.update.get.stage == Stage.HandedOver)
    assert(armed(r7.state).isEmpty)
  }

  test("several events in one batch apply in event_ts order, whatever the input order, and emit one row") {
    val r = batch(None, picked(90 * Sec, "L1"), pickingStarted(60 * Sec), received(), picked(120 * Sec, "L2"))
    assert(r.notes.isEmpty)
    assert(r.state.get.stage == Stage.Picked)
    assert(r.state.get.stage_since_ms == t0Ms + 120 * Sec)
    assert(r.state.get.picker_id.contains("EMP-22"))
    assert(r.state.get.seq == 1)                        // one row for the whole batch
  }

  test("a timer at the stage deadline opens the alert, and the timer is not re-armed") {
    val s        = stateAfter(Seq(received()))
    val deadline = t0Ms + 2 * Min
    val t        = timer(s, deadline)

    val change = t.update.get.alert.get
    assert(change.alert_id == s"$orderId:${AlertType.NotStarted}")
    assert(change.alert_type == AlertType.NotStarted)
    assert(change.breached_at_ms == deadline)           // the registered time
    assert(change.resolved_at_ms.isEmpty)
    assert(t.state.get.open_alert.contains(OpenAlert(AlertType.NotStarted, deadline, "picking not started")))
    assert(t.update.get.seq == 2)
    assert(armed(t.state).isEmpty)
  }

  test("the next transition resolves the alert at its own event_ts") {
    val opened = timer(stateAfter(Seq(received())), t0Ms + 2 * Min).state

    // The stall scenario: the held event lands 2 min past the threshold.
    val r      = batch(opened, pickingStarted(4 * Min))
    val change = r.update.get.alert.get
    assert(change.breached_at_ms == t0Ms + 2 * Min)
    assert(change.resolved_at_ms.contains(t0Ms + 4 * Min))
    assert(change.resolved_by.contains("picking_started"))
    assert(r.update.get.open_alert.isEmpty)
    assert(r.update.get.stage == Stage.Picking)
    assert(r.update.get.seq == 3)
    assert(armed(r.state).contains(t0Ms + 4 * Min + 5 * Min))
  }

  test("slow_picking detail names the lines still pending") {
    val s = stateAfter(Seq(received()), Seq(pickingStarted(60 * Sec), picked(90 * Sec, "L1")))
    val t = timer(s, t0Ms + 60 * Sec + 5 * Min)
    assert(t.update.get.alert.get.detail == "pending: L2 SKU-BREAD-WW x1")
  }

  test("the resolve row keeps the detail recorded when the alert opened") {
    // First stall run: resolving slow_picking on the last line gave "pending: ",
    // because the line was marked picked before the resolve was built.
    val s      = stateAfter(Seq(received()), Seq(pickingStarted(60 * Sec), picked(90 * Sec, "L1")))
    val opened = timer(s, t0Ms + 60 * Sec + 5 * Min).state
    val r      = batch(opened, picked(8 * Min, "L2"))
    assert(r.update.get.stage == Stage.Picked)
    assert(r.update.get.alert.get.resolved_by.contains("line_picked"))
    assert(r.update.get.alert.get.detail == "pending: L2 SKU-BREAD-WW x1")
  }

  test("guard: a timer that is not the current deadline, or finds no state, or an open alert, is ignored") {
    val s = stateAfter(Seq(received()))

    val wrong = timer(s, t0Ms + 2 * Min + 1)
    assert(wrong.update.isEmpty && wrong.state == s && wrong.notes.nonEmpty)

    val noState = timer(None, t0Ms + 2 * Min)
    assert(noState.update.isEmpty && noState.state.isEmpty && noState.notes.nonEmpty)

    val opened = timer(s, t0Ms + 2 * Min).state
    val again  = timer(opened, t0Ms + 2 * Min)
    assert(again.update.isEmpty && again.state == opened && again.notes.nonEmpty)
  }

  test("a breach that resolves before its timer fires raises no alert ") {
    val r = batch(stateAfter(Seq(received())), pickingStarted(2 * Min + 5 * Sec))
    assert(r.update.get.alert.isEmpty)
    assert(r.state.get.stage == Stage.Picking)
  }

  test("cancelled ends the order and resolves the open alert") {
    val s      = stateAfter(Seq(received()), Seq(pickingStarted(60 * Sec)))
    val opened = timer(s, t0Ms + 60 * Sec + 5 * Min).state

    val r = batch(opened, cancelled(7 * Min))
    assert(r.state.isEmpty)
    assert(r.update.get.stage == Stage.Cancelled)
    assert(r.update.get.alert.get.alert_type == AlertType.SlowPicking)
    assert(r.update.get.alert.get.resolved_by.contains("cancelled"))
  }

  test("events after the order ends in the same batch are ignored and noted") {
    val s = stateAfter(Seq(received(), pickingStarted(60 * Sec), picked(90 * Sec, "L1"),
      picked(120 * Sec, "L2"), packed(150 * Sec), riderAssigned(200 * Sec)))
    val r = batch(s, handover(300 * Sec), delivered(301 * Sec))
    assert(r.state.isEmpty)
    assert(r.update.get.stage == Stage.HandedOver)
    assert(r.notes.size == 1)
  }

  test("an event for an order with no state: delivered is silent, anything else is noted") {
    val d = batch(None, delivered(600 * Sec))
    assert(d.state.isEmpty && d.update.isEmpty && d.notes.isEmpty)

    val p = batch(None, packed(150 * Sec))
    assert(p.state.isEmpty && p.update.isEmpty && p.notes.size == 1)
  }

  test("line_unavailable resolves a line; a repeated line event is ignored") {
    val s = stateAfter(Seq(received(), pickingStarted(60 * Sec), picked(90 * Sec, "L1")))
    val r = batch(s, picked(95 * Sec, "L1"), unavailable(120 * Sec, "L2"))
    assert(r.notes.size == 1)                           // the repeated L1
    assert(r.state.get.stage == Stage.Picked)
    assert(r.state.get.lines.map(l => l.line_id -> l.status) ==
      Seq("L1" -> LineStatus.Picked, "L2" -> LineStatus.Unavailable))
  }

  test("a data row then a timer row for one order carry increasing seq") {
    // A non-final line event, then the slow_picking timer: the two rows that
    // can share one micro-batch .
    val s    = stateAfter(Seq(received()), Seq(pickingStarted(60 * Sec)))
    val data = batch(s, picked(5 * Min + 70 * Sec, "L1"))
    val tmr  = timer(data.state, t0Ms + 60 * Sec + 5 * Min)
    assert(data.update.get.open_alert.isEmpty)
    assert(tmr.update.get.open_alert.isDefined)
    assert(tmr.update.get.seq == data.update.get.seq + 1)
  }

  test("thresholds are parameters, not constants") {
    val short = Thresholds(notStartedMs = 30 * Sec)
    assert(OrderLogic.armedTimer(stateAfter(Seq(received())), short).contains(t0Ms + 30 * Sec))
  }
}