package turant.simulator

import turant.events.EventType._

/** A fault as the manifest records it: which one, with which parameters. */
final case class AppliedFault(name: String, params: Map[String, String])

/** A fault is a pure function from plan to plan (decisions D2; faults mutate
 * the plan; one scheduler releases it).
 *
 * Faults are applied in layer order, by what they change: reality first (all
 * three times), then the device clock (event_ts), then delivery (how long
 * after the true time an event reaches the wire), then duplication (extra
 * emissions). In that order a stalled order whose handheld is also offline is
 * delayed once by the stall and then held by the outage, never the other way
 * round.
 *
 * A fault that does not apply to a plan (the targeted stage is absent, e.g.
 * the order was cancelled first) returns the plan unchanged and records
 * nothing.
 */
sealed trait Fault {
  def layer: Fault.Layer
  def applyTo(plan: OrderPlan): OrderPlan
}

object Fault {
  sealed abstract class Layer(val rank: Int)
  case object Reality     extends Layer(0) // trueTime, event_ts and publishAt together
  case object DeviceClock extends Layer(1) // event_ts only
  case object Delivery    extends Layer(2) // publishAt - trueTime (see Late.Backdated)
  case object Duplication extends Layer(3) // adds emissions

  /** Stable sort: faults in the same layer keep the order given. */
  def applyAll(plan: OrderPlan, faults: Seq[Fault]): OrderPlan =
    faults.sortBy(_.layer.rank).foldLeft(plan)((p, f) => f.applyTo(p))
}

/** The four gaps, each with its alert threshold. */
sealed abstract class StallGap(val name: String, val thresholdMs: Long)

object StallGap {
  case object NotStarted        extends StallGap("not_started", 2 * 60000L)
  case object SlowPicking       extends StallGap("slow_picking", 5 * 60000L)
  case object AwaitingRider     extends StallGap("awaiting_rider", 3 * 60000L)
  case object RiderNotCollected extends StallGap("rider_not_collected", 4 * 60000L)

  val All: Vector[StallGap] = Vector(NotStarted, SlowPicking, AwaitingRider, RiderNotCollected)
}

/** The order really stops at `gap` (layer Reality: all three times move).
 *
 * The gap is measured from its anchor event to the first held-back event:
 *
 *   not_started          order_received  -> picking_started
 *   slow_picking         picking_started -> the LAST line event (earlier
 *                        lines go through: the picker got stuck part-way)
 *   awaiting_rider       packed          -> rider_assigned
 *   rider_not_collected  rider_assigned  -> handover
 *
 * `extraMs = Some(x)`: the held-back event lands at anchor + threshold + x,
 * and everything after it moves by the same amount, so the rest of the
 * lifecycle keeps its shape.
 * `None`: the order never resumes; the held-back
 * event and everything after it are removed, and the outcome is "stalled".
 */
final case class Stall(gap: StallGap, extraMs: Option[Long]) extends Fault {
  require(extraMs.forall(_ > 0), s"extraMs must be > 0, got $extraMs")

  val layer: Fault.Layer = Fault.Reality

  def applyTo(plan: OrderPlan): OrderPlan = {
    val events = plan.emissions.collect { case e: EventEmission => e }
    val others = plan.emissions.filterNot(_.isInstanceOf[EventEmission])

    def first(types: String*): Int = events.indexWhere(e => types.contains(e.draft.event_type))
    def last(types: String*): Int  = events.lastIndexWhere(e => types.contains(e.draft.event_type))

    val (anchorIdx, heldIdx) = gap match {
      case StallGap.NotStarted        => (first(OrderReceived), first(PickingStarted))
      case StallGap.SlowPicking       => (first(PickingStarted), last(LinePicked, LineUnavailable))
      case StallGap.AwaitingRider     => (first(Packed), first(RiderAssigned))
      case StallGap.RiderNotCollected => (first(RiderAssigned), first(Handover))
    }

    if (anchorIdx < 0 || heldIdx < 0) plan
    else {
      val record = AppliedFault("stall", Map(
        "gap"          -> gap.name,
        "threshold_ms" -> gap.thresholdMs.toString,
        "extra_ms"     -> extraMs.fold("never")(_.toString),
        "held_event"   -> events(heldIdx).draft.event_id))

      extraMs match {
        case None =>
          plan.copy(outcome = "stalled", emissions = others ++ events.take(heldIdx), faults = plan.faults :+ record)

        case Some(extra) =>
          val target  = events(anchorIdx).trueTime.plusMillis(gap.thresholdMs + extra)
          val shiftMs = target.toEpochMilli - events(heldIdx).trueTime.toEpochMilli
          // Positive whenever the plan's own gap is under the threshold, which
          // PlannerSpec guarantees for happy-path plans.
          require(shiftMs > 0, s"stall would move ${plan.orderId} backwards ($shiftMs ms)")
          val moved = events.zipWithIndex.map { case (e, i) => if (i < heldIdx) e else Stall.shift(e, shiftMs) }
          plan.copy(emissions = others ++ moved, faults = plan.faults :+ record)
      }
    }
  }
}

object Stall {
  private def shift(e: EventEmission, ms: Long): EventEmission =
    e.copy(
      draft     = e.draft.copy(event_ts = e.draft.event_ts.plusMillis(ms)),
      trueTime  = e.trueTime.plusMillis(ms),
      publishAt = e.publishAt.plusMillis(ms))
}

/** Delivery order differs from lifecycle order within one order (layer
 * Delivery: only publishAt changes; trueTime and event_ts stay true).
 *
 *   ReceivedAfter(k): order_received is published just after the order's
 *     k-th other event, as when the order service's message is held up
 *     behind the handheld's. On the wire, events arrive for an order whose
 *     order_received (the event that supplies its lines) has not landed yet:
 *     the case lazy state creation exists for (decisions LIM-1).
 *   MissingReceived: order_received is never published; everything else is.
 *     The awaiting_created case (decisions LIM-1).
 *
 * Kafka keeps per-partition order by offset, and offset order is release
 * order. So "out of order" means offset order differs from event_ts order;
 * receive_ts still never goes backwards along the offsets.
 */
final case class OutOfOrder(mode: OutOfOrder.Mode) extends Fault {

  val layer: Fault.Layer = Fault.Delivery

  def applyTo(plan: OrderPlan): OrderPlan = {
    val events = plan.emissions.collect { case e: EventEmission => e }
    val others = plan.emissions.filterNot(_.isInstanceOf[EventEmission])
    val r      = events.indexWhere(_.draft.event_type == OrderReceived)

    if (r < 0) plan
    else {
      val received = events(r)
      val rest     = events.patch(r, Nil, 1) // every event except order_received

      mode match {
        case OutOfOrder.MissingReceived =>
          plan.copy(
            emissions = others ++ rest,
            faults = plan.faults :+ AppliedFault("out_of_order", Map(
              "mode" -> "missing_received", "event" -> received.draft.event_id)))

        case OutOfOrder.ReceivedAfter(k) =>
          val byPublish = rest.sortBy(_.publishAt.toEpochMilli)
          if (byPublish.size < k) plan
          else {
            // 1 ms after the k-th: strictly later, so it is released after it.
            val publishAt = byPublish(k - 1).publishAt.plusMillis(1)
            val delayMs   = publishAt.toEpochMilli - received.publishAt.toEpochMilli
            plan.copy(
              emissions = others ++ events.updated(r, received.copy(publishAt = publishAt)),
              faults = plan.faults :+ AppliedFault("out_of_order", Map(
                "mode" -> "received_after", "k" -> k.toString, "delay_ms" -> delayMs.toString,
                "event" -> received.draft.event_id)))
          }
      }
    }
  }
}

object OutOfOrder {
  sealed trait Mode
  final case class ReceivedAfter(k: Int) extends Mode {
    require(k >= 1, s"k must be >= 1, got $k")
  }
  case object MissingReceived extends Mode
}

/** Data that reaches the wire late (layer Delivery). The event happened on
 * time and its event_ts is true; only its arrival is late.
 *
 *   DeviceOffline(lateMs): the picker's handheld goes offline at its first
 *     event and reconnects lateMs later, then flushes its buffer: every
 *     handheld event due before the reconnect is published AT the
 *     reconnect, in lifecycle order (the scheduler's seq tie-break). Only
 *     handheld events are held (picking_started, line_*,
 *     packed); rider_assigned comes from the fleet service and is published
 *     on time, so it can reach the wire before the order's picking events.
 *     Real waiting: the run must last longer than lateMs.
 *
 *   Backdated(lateMs): the whole order happened lateMs earlier than planned
 *     (true time, event_ts and checkout_ts all move back) and is published
 *     as planned. Same effect on the wire (every event lateMs late) without
 *     waiting, so it works for 25 h. Limits: order_id keeps the ULID minted
 *     at plan time (ids are opaque; nothing may sort by them),
 *     and order_value uses the price at plan time, not at the backdated
 *     checkout.
 */
final case class Late(mode: Late.Mode) extends Fault {

  val layer: Fault.Layer = Fault.Delivery

  def applyTo(plan: OrderPlan): OrderPlan = {
    val events = plan.emissions.collect { case e: EventEmission => e }
    val others = plan.emissions.filterNot(_.isInstanceOf[EventEmission])

    mode match {
      case Late.DeviceOffline(lateMs) =>
        val handheld = events.filter(e => Late.Handheld(e.draft.event_type))
        if (handheld.isEmpty) plan
        else {
          val offlineAt = handheld.minBy(_.trueTime.toEpochMilli).trueTime
          val reconnect = offlineAt.plusMillis(lateMs)
          def isHeld(e: EventEmission): Boolean =
            Late.Handheld(e.draft.event_type) && e.publishAt.isBefore(reconnect)
          plan.copy(
            emissions = others ++ events.map(e => if (isHeld(e)) e.copy(publishAt = reconnect) else e),
            faults = plan.faults :+ AppliedFault("late", Map(
              "mode" -> "device_offline", "late_ms" -> lateMs.toString,
              "offline_at" -> offlineAt.toString, "reconnect_at" -> reconnect.toString,
              "held_events" -> events.count(isHeld).toString)))
        }

      case Late.Backdated(lateMs) =>
        val moved = events.map { e =>
          val d = e.draft
          e.copy(
            draft    = d.copy(event_ts = d.event_ts.minusMillis(lateMs),
              payload = d.payload.copy(checkout_ts = d.payload.checkout_ts.map(_.minusMillis(lateMs)))),
            trueTime = e.trueTime.minusMillis(lateMs))
        }
        plan.copy(
          receivedAt = plan.receivedAt.minusMillis(lateMs),
          emissions  = others ++ moved,
          faults     = plan.faults :+ AppliedFault("late", Map(
            "mode" -> "backdated", "late_ms" -> lateMs.toString)))
    }
  }
}

object Late {
  sealed trait Mode
  final case class DeviceOffline(lateMs: Long) extends Mode {
    require(lateMs > 0, s"lateMs must be > 0, got $lateMs")
  }
  final case class Backdated(lateMs: Long) extends Mode {
    require(lateMs > 0, s"lateMs must be > 0, got $lateMs")
  }

  /** Events produced by the picker's handheld or the packing station (decisions DOM-1). */
  val Handheld: Set[String] = Set(PickingStarted, LinePicked, LineUnavailable, Packed)
}