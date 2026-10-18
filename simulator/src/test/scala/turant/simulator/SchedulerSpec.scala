package turant.simulator

import org.scalatest.funsuite.AnyFunSuite
import turant.events.EventDraft

import java.time.Instant
import scala.collection.mutable.ArrayBuffer

/** The scheduler's promises, checked with a fake clock.
 *
 * The fake clock never really sleeps: `sleepUntil` jumps straight to the
 * target. A ten-minute simulated run finishes in milliseconds, and every
 * release lands exactly on its due time, so the assertions can be exact.
 */
class SchedulerSpec extends AnyFunSuite {

  private val t0 = Instant.parse("2026-10-07T19:00:00.000Z")

  private final class FakeTime(start: Instant) extends SimTime {
    private var current = start
    val sleeps: ArrayBuffer[Long] = ArrayBuffer.empty[Long] // length of each sleep, ms
    def now(): Instant = current
    def sleepUntil(t: Instant): Unit = {
      sleeps += (t.toEpochMilli - current.toEpochMilli)
      if (t.isAfter(current)) current = t
    }
  }

  /** Order k arrives at its instant; its three events are due at these offsets.
   * With 1 s between orders, order k's events fall at k, k+1 and k+2.5 s, so
   * orders interleave and order k's second event ties with order k+1's first.
   */
  private val OffsetsMs = Vector(0L, 1000L, 2500L)

  /** A scheduler wired to a fake clock and a stub planner, recording everything. */
  private final class Harness(gapMs: Long = 1000L, fixedOffsetsMs: Vector[Long] = Vector.empty) {
    val time     = new FakeTime(t0)
    val arrivals = ArrayBuffer.empty[Instant]
    val planned  = ArrayBuffer.empty[OrderPlan]
    val released = ArrayBuffer.empty[(Emission, Instant)]

    private def planOrder(arrival: Instant): OrderPlan = {
      val k = arrivals.size + 1
      arrivals += arrival
      val emissions: Vector[Emission] = OffsetsMs.zipWithIndex.map { case (offset, j) =>
        val ts = arrival.plusMillis(offset)
        EventEmission(EventDraft.packed(s"o$k-e${j + 1}", s"o$k", "DEL-07", ts), ts, ts)
      }
      OrderPlan(s"o$k", arrival, "delivered", emissions)
    }

    val scheduler = new Scheduler(time, planOrder, () => gapMs,
      (e, at) => released += ((e, at)), p => planned += p,
      fixedArrivals = fixedOffsetsMs.map(offset => (offset, planOrder)))

    def allEmissions: Vector[Emission] = planned.toVector.flatMap(_.emissions)
  }

  private def id(e: Emission): String = e match { case ee: EventEmission => ee.draft.event_id }

  private val stop10s = t0.plusSeconds(10)

  test("orders arrive one gap apart, the first one a gap after start; an arrival at stopAt is not planned") {
    val h = new Harness()
    val r = h.scheduler.run(t0, Some(stop10s), () => false)
    assert(h.arrivals == (1 to 9).map(i => t0.plusSeconds(i.toLong)))
    assert(r.ordersPlanned == 9)
    assert(h.planned.map(_.orderId) == (1 to 9).map(k => s"o$k"), "onPlanned is called once per order, in order")
  }

  test("releases in publish-time order across orders; equal times release first-queued first") {
    val h = new Harness()
    h.scheduler.run(t0, Some(stop10s), () => false)
    // A stable sort keeps the planning order among equal times, which is the
    // enqueue order, which is what `seq` encodes. Filtering first keeps that
    // order too (filter never reorders), and sorts fewer elements.
    val expected = h.allEmissions.filter(_.publishAt.isBefore(stop10s)).sortBy(_.publishAt.toEpochMilli)
    val order = h.released.map(r => id(r._1))
    assert(order == expected.map(id))
    assert(order.indexOf("o1-e2") < order.indexOf("o2-e1"), "both due at t0+2s; o1-e2 was queued first")
  }

  test("the release instant (receive_ts) is the moment of release; under the fake clock, exactly publishAt") {
    val h = new Harness()
    h.scheduler.run(t0, Some(stop10s), () => false)
    assert(h.released.nonEmpty)
    h.released.foreach { case (e, at) => assert(at == e.publishAt, s"${id(e)} released at $at") }
  }

  test("stop truncates: nothing due at or after stopAt is released, and every planned emission is accounted for") {
    val h = new Harness()
    val r = h.scheduler.run(t0, Some(stop10s), () => false)
    assert(h.released.forall(_._1.publishAt.isBefore(stop10s)))
    // o9 arrives at 9 s: its events at 10 s and 11.5 s are cut. o8's last event (10.5 s) too.
    assert(r.unreleased.map(id) == Vector("o9-e2", "o8-e3", "o9-e3"), "earliest first")
    assert(r.emissionsReleased == h.released.size)
    assert(r.emissionsReleased + r.unreleased.size == h.allEmissions.size)
  }

  test("scenario orders arrive at start + offset, alongside background; one at stopAt is not planned") {
    val h = new Harness(fixedOffsetsMs = Vector(4200L, 1500L, 1500L, 10000L))
    val r = h.scheduler.run(t0, Some(stop10s), () => false)
    val background = (1 to 9).map(i => t0.plusSeconds(i.toLong))
    val scenario   = Vector(1500L, 1500L, 4200L).map(ms => t0.plusMillis(ms))
    assert(h.arrivals.sortBy(_.toEpochMilli) == (background ++ scenario).sortBy(_.toEpochMilli))
    assert(r.ordersPlanned == 12)
  }

  test("never sleeps more than 500 ms, so a stop request is noticed within half a second") {
    val h      = new Harness(gapMs = 60000L) // first order at 60 s: a long idle stretch
    val flagAt = t0.plusMillis(30250L)
    val r      = h.scheduler.run(t0, None, () => !h.time.now().isBefore(flagAt))
    assert(h.time.sleeps.nonEmpty && h.time.sleeps.forall(_ <= 500L), s"longest sleep ${h.time.sleeps.maxOption} ms")
    val lateBy = h.time.now().toEpochMilli - flagAt.toEpochMilli
    assert(lateBy >= 0 && lateBy <= 500L, s"stopped $lateBy ms after the request")
    assert(r.ordersPlanned == 0)
  }


  test("preloaded emissions (price changes) are released at their own time") {
    val time     = new FakeTime(t0)
    val released = ArrayBuffer.empty[(Emission, Instant)]
    val change   = PriceChange("SKU-X", "DEL-07", BigDecimal("9.99"), t0.plusMillis(2500))
    val scheduler = new Scheduler(time, at => OrderPlan("o", at, "delivered", Vector.empty), () => 3600000L,
      (e, at) => released += ((e, at)), preloaded = Vector(change))
    scheduler.run(t0, Some(t0.plusSeconds(10)), () => false)
    assert(released.toVector == Vector((change, t0.plusMillis(2500))))
  }
}