package turant.simulator

import org.scalatest.funsuite.AnyFunSuite
import turant.events.EventDraft
import turant.events.EventType._

import java.time.Instant
import java.util.Random

/** The planner's promises, as tests rather than comments.
 *
 * Uses a fixture catalogue (2 SKUs per category) instead of Postgres, so it
 * runs in CI. Every test fixes its seed, so "statistical" checks such as the
 * category mix are deterministic: same result on every run.
 */
class PlannerSpec extends AnyFunSuite {

  private val t0 = Instant.parse("2026-10-07T19:00:00.000Z")

  private val catalogue: Vector[CatalogueItem] =
    (for {
      category <- OrderPlanner.CategoryWeight.keys.toVector.sorted
      n        <- 1 to 2
    } yield CatalogueItem(s"SKU-${category.toUpperCase}-$n", s"$category $n", category,
      BigDecimal(10 * n + category.length).setScale(2))).sortBy(_.sku)

  /** n orders arriving 10 s apart, planned with the given seed. */
  private def plans(seed: Long, n: Int = 1000): Vector[OrderPlan] = {
    val planner = new OrderPlanner(catalogue, "DEL-07", new Random(seed))
    (0 until n).toVector.map(i => planner.plan(t0.plusSeconds(10L * i)))
  }

  private def drafts(p: OrderPlan): Vector[EventDraft] =
    p.emissions.collect { case e: EventEmission => e.draft }

  test("no happy-path gap reaches its alert threshold ") {
    val ps = plans(1)  // Vector(OrderPlan(orderId: String, receivedAt: Instant, outcome: String, emissions: Vector[Emission])
    for (p <- ps) {  //p is one OrderPlan, where its emissions filed will contain all planned event corresponding to the order
      val ds = drafts(p)
      def at(eventType: String): Seq[Long] =
        ds.filter(_.event_type == eventType) //Vector[EventDraft]
          .map(_.event_ts.toEpochMilli)
      def check(gap: String, from: Seq[Long], to: Seq[Long], limitMs: Long): Unit =
        for (a <- from.headOption; b <- to.headOption)
          assert(b - a < limitMs, s"$gap took ${b - a} ms in ${p.orderId}")

      val lastLine = (at(LinePicked) ++ at(LineUnavailable)).maxOption.toSeq
      check("received -> picking_started",  at(OrderReceived),  at(PickingStarted), 2 * 60000L)
      check("picking_started -> last line", at(PickingStarted), lastLine,           5 * 60000L)
      check("packed -> rider_assigned",     at(Packed),         at(RiderAssigned),  3 * 60000L)
      check("rider_assigned -> handover",   at(RiderAssigned),  at(Handover),       4 * 60000L)
    }
    assert(ps.count(_.outcome == "delivered") > 900, "most orders should run the full lifecycle")
  }

  test("each plan starts with order_received, is in time order, and has all three times equal") {
    for (p <- plans(2, 300)) {
      val es = p.emissions.collect { case e: EventEmission => e }
      assert(es.head.draft.event_type == OrderReceived)
      val ms = es.map(_.publishAt.toEpochMilli)
      assert(ms == ms.sorted, s"out of time order in ${p.orderId}")
      assert(es.forall(e => e.trueTime == e.draft.event_ts && e.publishAt == e.draft.event_ts))
    }
  }

  test("delivered orders end with delivered; cancelled ones end with cancelled before handover") {
    val ps = plans(3)
    for (p <- ps) {
      val types = drafts(p).map(_.event_type)
      p.outcome match {
        case "delivered" =>
          assert(types.last == Delivered && !types.contains(Cancelled))
        case "cancelled" =>
          assert(types.last == Cancelled && !types.contains(Handover) && !types.contains(Delivered))
      }
    }
    assert(ps.exists(_.outcome == "cancelled"), "expected some cancellations in 1000 orders")
  }

  test("lines: 1 to 6 distinct catalogue SKUs, numbered L1.., and order_value = sum of price x qty") {
    val priceBySku = catalogue.map(i => i.sku -> i.price).toMap
    for (p <- plans(4)) {
      val received = drafts(p).head
      val lines    = received.payload.lines.get
      assert(lines.nonEmpty && lines.size <= 6)
      assert(lines.map(_.sku).distinct.size == lines.size, "an order holds each SKU once")
      assert(lines.map(_.line_id) == lines.indices.map(i => s"L${i + 1}"))
      val expected = lines.map(l => priceBySku(l.sku) * l.qty).sum.setScale(2) // unknown SKU throws here
      assert(received.payload.order_value.contains(expected))
    }
  }

  test("same seed, same orders; different seed, different orders; ids never repeat") {
    def shape(p: OrderPlan) =
      (p.outcome, drafts(p).map(d => (d.event_type, d.event_ts, d.payload)))
    val a = plans(7, 200)
    val b = plans(7, 200)
    assert(a.map(shape) == b.map(shape), "same seed must give the same SKUs, timings and outcomes")
    assert(a.map(_.orderId) != b.map(_.orderId), "ids are unseeded, so a re-run gets fresh ids")
    assert(plans(8, 200).map(shape) != a.map(shape))
  }

  test("category weights shape the basket: decor lines far outnumber dry fruit lines") {
    val categoryOf = catalogue.map(i => i.sku -> i.category).toMap
    val counts = plans(5)
      .flatMap(p => drafts(p).head.payload.lines.get)
      .groupBy(l => categoryOf(l.sku))
      .view.mapValues(_.size).toMap
    // Weights 5 vs 1 with 2 SKUs each predicts about 5x; 3x leaves headroom.
    assert(counts("decor") > 3 * counts("dry_fruits"), s"line counts by category: $counts")
  }

  test("a catalogue smaller than the drawn line count does not hang") {
    val planner = new OrderPlanner(catalogue.take(2), "DEL-07", new Random(9))
    val ps = (0 until 100).map(i => planner.plan(t0.plusSeconds(i.toLong)))
    assert(ps.forall(p => drafts(p).head.payload.lines.get.size <= 2))
  }


  // ---- prices as of checkout (price_change support)

  test("PriceBook: the price in force at an instant; changes must be recorded in time order") {
    val book = new PriceBook(catalogue)
    val sku  = catalogue.head.sku
    val old  = catalogue.head.price
    book.record(sku, t0, BigDecimal("1.00"))
    assert(book.priceAt(sku, t0.minusMillis(1)) == old)
    assert(book.priceAt(sku, t0) == BigDecimal("1.00"), "valid from the change instant, inclusive")
    assert(book.current(sku) == BigDecimal("1.00"))
    assertThrows[IllegalArgumentException](book.record(sku, t0.minusSeconds(1), BigDecimal("2.00")))
    assertThrows[NoSuchElementException](book.priceAt("SKU-NOPE", t0))
  }

  test("explicit lines and checkout lead; order_value uses the price at checkout_ts, not at planning") {
    val book    = new PriceBook(catalogue)
    val item    = catalogue.head
    val planner = new OrderPlanner(catalogue, "DEL-07", new Random(16), Some(book))
    book.record(item.sku, t0, BigDecimal("1.00")) // the price change, at t0
    val spec = OrderSpec(randomBranches = false, lines = Some(Vector(item.sku -> 2)), checkoutLeadMs = Some(10000L))

    val before = drafts(planner.plan(t0.plusSeconds(5), spec)).head  // checkout t0 - 5 s: old price
    val after  = drafts(planner.plan(t0.plusSeconds(15), spec)).head // checkout t0 + 5 s: new price
    assert(before.payload.checkout_ts.contains(t0.minusSeconds(5)))
    assert(before.payload.lines.get.map(l => (l.sku, l.qty)) == Seq(item.sku -> 2))
    assert(before.payload.order_value.contains((item.price * 2).setScale(2)))
    assert(after.payload.order_value.contains(BigDecimal("2.00")))
  }
}