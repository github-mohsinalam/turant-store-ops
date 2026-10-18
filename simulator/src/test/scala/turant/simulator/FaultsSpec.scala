package turant.simulator

import org.scalatest.funsuite.AnyFunSuite
import turant.events.EventType._

import java.time.Instant
import java.util.Random

/** The fault transformations, checked on real planner output.
 *
 * Plans come from the planner with randomBranches = false (scenario orders),
 * so every stage a stall can target is present.
 */
class FaultsSpec extends AnyFunSuite {

  private val t0 = Instant.parse("2026-10-07T19:00:00.000Z")

  private val catalogue: Vector[CatalogueItem] =
    (for {
      category <- OrderPlanner.CategoryWeight.keys.toVector.sorted
      n        <- 1 to 2
    } yield CatalogueItem(s"SKU-${category.toUpperCase}-$n", s"$category $n", category,
      BigDecimal(10 * n + category.length).setScale(2))).sortBy(_.sku)

  private def scenarioPlans(seed: Long, n: Int = 200): Vector[OrderPlan] = {
    val planner = new OrderPlanner(catalogue, "DEL-07", new Random(seed))
    (0 until n).toVector.map(i => planner.plan(t0.plusSeconds(10L * i), OrderSpec(randomBranches = false)))
  }

  private def events(p: OrderPlan): Vector[EventEmission] = p.emissions.collect { case e: EventEmission => e }
  private def ms(i: Instant): Long = i.toEpochMilli

  /** The specification of each gap, as a table: (anchor index, held-back index). */
  private def anchorAndHeld(es: Vector[EventEmission], gap: StallGap): (Int, Int) = {
    def first(t: String): Int = es.indexWhere(_.draft.event_type == t)
    val lastLine = es.lastIndexWhere(e => e.draft.event_type == LinePicked || e.draft.event_type == LineUnavailable)
    gap match {
      case StallGap.NotStarted        => (first(OrderReceived), first(PickingStarted))
      case StallGap.SlowPicking       => (first(PickingStarted), lastLine)
      case StallGap.AwaitingRider     => (first(Packed), first(RiderAssigned))
      case StallGap.RiderNotCollected => (first(RiderAssigned), first(Handover))
    }
  }

  test("scenario orders (randomBranches = false) never cancel and never lose a line") {
    val ps = scenarioPlans(9, 1000)
    assert(ps.forall(_.outcome == "delivered"))
    assert(ps.flatMap(events).forall(e => e.draft.event_type != LineUnavailable && e.draft.event_type != Cancelled))
  }

  test("resume: the held-back event lands exactly threshold + extra after its anchor; the rest keeps its shape") {
    val extra = 120000L
    for (gap <- StallGap.All; p <- scenarioPlans(1)) {
      val before = events(p)
      val after  = events(Stall(gap, Some(extra)).applyTo(p))
      val (a, h) = anchorAndHeld(before, gap)

      assert(after.map(_.draft.event_id) == before.map(_.draft.event_id), "same events, same order")
      assert(ms(after(h).trueTime) - ms(after(a).trueTime) == gap.thresholdMs + extra, s"${gap.name} in ${p.orderId}")

      val shift = ms(after(h).trueTime) - ms(before(h).trueTime)
      assert(shift > 0)
      for (i <- before.indices) {
        assert(ms(after(i).trueTime) - ms(before(i).trueTime) == (if (i < h) 0L else shift))
        assert(after(i).draft.event_ts == after(i).trueTime && after(i).publishAt == after(i).trueTime,
          "Reality layer: all three times move together")
      }
    }
  }

  test("the fault is recorded with its gap, threshold, extra and the held-back event") {
    val p      = scenarioPlans(2, 1).head
    val (_, h) = anchorAndHeld(events(p), StallGap.SlowPicking)
    val q      = Stall(StallGap.SlowPicking, Some(90000L)).applyTo(p)
    assert(q.faults == Vector(AppliedFault("stall", Map(
      "gap" -> "slow_picking", "threshold_ms" -> "300000", "extra_ms" -> "90000",
      "held_event" -> events(p)(h).draft.event_id))))
    assert(q.outcome == "delivered")
  }

  test("never: the held-back event and everything after it are removed; outcome is stalled") {
    for (gap <- StallGap.All; p <- scenarioPlans(3, 50)) {
      val before = events(p)
      val (_, h) = anchorAndHeld(before, gap)
      val q      = Stall(gap, None).applyTo(p)
      assert(events(q) == before.take(h))
      assert(q.outcome == "stalled")
      assert(q.faults.map(_.params("extra_ms")) == Vector("never"))
    }
  }

  test("a stall whose stage is not in the plan leaves the plan unchanged and records nothing") {
    val p            = scenarioPlans(4, 1).head
    val onlyReceived = p.copy(emissions = p.emissions.take(1))
    for (gap <- StallGap.All)
      assert(Stall(gap, Some(60000L)).applyTo(onlyReceived) == onlyReceived)
  }

  test("two stalls on one order compose, each measured on the already-stalled plan") {
    val p = scenarioPlans(5, 1).head
    val q = Fault.applyAll(p, Seq(Stall(StallGap.NotStarted, Some(60000L)), Stall(StallGap.AwaitingRider, Some(30000L))))
    def at(t: String): Long = ms(events(q).find(_.draft.event_type == t).get.trueTime)
    assert(at(PickingStarted) - at(OrderReceived) == 120000L + 60000L)
    assert(at(RiderAssigned) - at(Packed) == 180000L + 30000L)
    assert(q.faults.map(_.params("gap")) == Vector("not_started", "awaiting_rider"))
  }

  test("refused: extra <= 0, and stalling a gap that is already past its threshold") {
    assertThrows[IllegalArgumentException](Stall(StallGap.NotStarted, Some(0L)))
    val once = Stall(StallGap.NotStarted, Some(60000L)).applyTo(scenarioPlans(6, 1).head)
    // Same target again: the shift would be 0, i.e. not a stall.
    assertThrows[IllegalArgumentException](Stall(StallGap.NotStarted, Some(60000L)).applyTo(once))
  }

  // ---- out_of_order

  private def isReceived(e: EventEmission): Boolean = e.draft.event_type == OrderReceived

  test("received_after(k): exactly k of the order's other events publish before order_received; nothing else moves") {
    for (k <- 1 to 3; p <- scenarioPlans(7)) {
      val before = events(p)
      val q      = OutOfOrder(OutOfOrder.ReceivedAfter(k)).applyTo(p)
      val after  = events(q)

      val (oldR, newR) = (before.find(isReceived).get, after.find(isReceived).get)
      val othersAfter  = after.filterNot(isReceived)
      assert(othersAfter.count(_.publishAt.isBefore(newR.publishAt)) == k, s"k=$k in ${p.orderId}")
      assert(!othersAfter.exists(_.publishAt == newR.publishAt), "strictly after the k-th, never tied")

      assert(newR.draft == oldR.draft && newR.trueTime == oldR.trueTime, "event_ts and true time stay true")
      assert(othersAfter == before.filterNot(isReceived), "every other event untouched")
      assert(q.faults == Vector(AppliedFault("out_of_order", Map(
        "mode" -> "received_after", "k" -> k.toString,
        "delay_ms" -> (ms(newR.publishAt) - ms(oldR.publishAt)).toString,
        "event" -> oldR.draft.event_id))))
    }
  }

  test("missing_received: order_received is removed, everything else is untouched") {
    for (p <- scenarioPlans(8, 50)) {
      val before = events(p)
      val q      = OutOfOrder(OutOfOrder.MissingReceived).applyTo(p)
      assert(events(q) == before.filterNot(isReceived))
      assert(q.outcome == p.outcome)
      assert(q.faults == Vector(AppliedFault("out_of_order", Map(
        "mode" -> "missing_received", "event" -> before.find(isReceived).get.draft.event_id))))
    }
  }

  test("out_of_order that cannot apply leaves the plan unchanged: too few events, or no order_received") {
    val p          = scenarioPlans(10, 1).head
    val twoEvents  = p.copy(emissions = p.emissions.take(2)) // order_received + picking_started
    assert(OutOfOrder(OutOfOrder.ReceivedAfter(2)).applyTo(twoEvents) == twoEvents)

    val noReceived = OutOfOrder(OutOfOrder.MissingReceived).applyTo(p)
    assert(OutOfOrder(OutOfOrder.ReceivedAfter(1)).applyTo(noReceived) == noReceived)
    assert(OutOfOrder(OutOfOrder.MissingReceived).applyTo(noReceived) == noReceived)

    assertThrows[IllegalArgumentException](OutOfOrder.ReceivedAfter(0))
  }

  test("layering: a stall is applied before out_of_order, whatever order they are given in") {
    val p        = scenarioPlans(11, 1).head
    val received = events(p).find(isReceived).get
    val q = Fault.applyAll(p, Seq(OutOfOrder(OutOfOrder.ReceivedAfter(1)), Stall(StallGap.NotStarted, Some(60000L))))
    // The stall puts picking_started at received + 2 min + 1 min; order_received
    // then goes 1 ms after that stalled picking_started, not the original one.
    assert(ms(events(q).find(isReceived).get.publishAt) == ms(received.trueTime) + 180000L + 1L)
    assert(q.faults.map(_.name) == Vector("stall", "out_of_order"), "applied, and recorded, in layer order")
  }

  // ---- late

  private def isHandheld(e: EventEmission): Boolean = Late.Handheld(e.draft.event_type)

  test("device_offline: handheld events due before the reconnect are all published AT it; nothing else moves") {
    for (lateMs <- Seq(60000L, 25 * 60000L); p <- scenarioPlans(12)) {
      val before    = events(p)
      val after     = events(Late(Late.DeviceOffline(lateMs)).applyTo(p))
      val offlineAt = before.filter(isHandheld).map(_.trueTime).minBy(_.toEpochMilli)
      val reconnect = offlineAt.plusMillis(lateMs)

      for ((b, a) <- before.zip(after)) {
        assert(a.draft == b.draft && a.trueTime == b.trueTime, "event_ts and true time stay true")
        val held = isHandheld(b) && b.publishAt.isBefore(reconnect)
        assert(a.publishAt == (if (held) reconnect else b.publishAt), s"${b.draft.event_type}, late $lateMs")
      }
    }
  }

  test("device_offline for 25 min holds every handheld event (the whole picking flow), and rider_assigned overtakes them") {
    val p         = scenarioPlans(13, 1).head
    val q         = Late(Late.DeviceOffline(25 * 60000L)).applyTo(p)
    val handheld  = events(q).filter(isHandheld)
    val rider     = events(q).find(_.draft.event_type == RiderAssigned).get
    assert(handheld.map(_.publishAt).distinct.size == 1, "one flush instant")
    assert(rider.publishAt.isBefore(handheld.head.publishAt), "fleet event reaches the wire before the picking events")
    assert(q.faults.head.params("held_events") == handheld.size.toString)
  }

  test("backdated: the whole order moves back L in true time, event_ts and checkout_ts; publishing is unchanged") {
    val lateMs = 25L * 3600 * 1000
    for (p <- scenarioPlans(14, 50)) {
      val q = Late(Late.Backdated(lateMs)).applyTo(p)
      for ((b, a) <- events(p).zip(events(q))) {
        assert(ms(a.trueTime) == ms(b.trueTime) - lateMs)
        assert(ms(a.draft.event_ts) == ms(b.draft.event_ts) - lateMs)
        assert(a.draft.payload.checkout_ts.map(ms) == b.draft.payload.checkout_ts.map(ms(_) - lateMs))
        assert(a.publishAt == b.publishAt, "published as planned, so every event arrives L late")
        assert(a.draft.event_id == b.draft.event_id && a.draft.order_id == b.draft.order_id)
      }
      assert(ms(q.receivedAt) == ms(p.receivedAt) - lateMs)
    }
  }

  test("layering: the outage starts at the STALLED picking_started; lateMs must be > 0") {
    val p        = scenarioPlans(15, 1).head
    val received = events(p).find(isReceived).get
    val q = Fault.applyAll(p, Seq(Late(Late.DeviceOffline(25 * 60000L)), Stall(StallGap.NotStarted, Some(60000L))))
    assert(q.faults.last.params("offline_at") == received.trueTime.plusMillis(180000L).toString)
    assertThrows[IllegalArgumentException](Late.DeviceOffline(0L))
    assertThrows[IllegalArgumentException](Late.Backdated(-1L))
  }
}