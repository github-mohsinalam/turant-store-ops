package turant.simulator

import turant.events.EventType._

/** A fault as the manifest records it: which one, with which parameters. */
final case class AppliedFault(name: String, params: Map[String, String])

/** A fault is a pure function from plan to plan (faults mutate
 * the plan; one scheduler releases it).
 *
 * Faults are applied in layer order, by which of the three times they touch:
 * reality first (all three), then the device clock (event_ts), then delivery
 * (publishAt), then duplication (extra emissions). In that order a stalled
 * order whose handheld is also offline is delayed once by the stall and then
 * held by the outage, never the other way round.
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
  case object Delivery    extends Layer(2) // publishAt only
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