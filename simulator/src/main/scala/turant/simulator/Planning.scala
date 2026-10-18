package turant.simulator

import turant.events.{EventDraft, EventType, OrderLine}

import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Random
import scala.collection.mutable


object SimClock {
  /** Wall clock, truncated to milliseconds: the precision of the wire format
   * (EventJson). Truncating here keeps the in-memory value and the JSON equal.
   */
  def now(): Instant = Instant.now().truncatedTo(ChronoUnit.MILLIS)
}

/** Something the scheduler releases at `publishAt`: an order event, or a
 * catalogue price change.
 */
sealed trait Emission { def publishAt: Instant }

/** One planned event, with the three times from the switch table.
 * On the happy path all three are equal.
 * @param draft Event draft. `draft.event_ts` : what the device claims (differs under clock_skew)
 * @param trueTime when it really happened
 * @param publishAt  when it goes to Kafka (later under late)
 */
final case class EventEmission(draft: EventDraft, trueTime: Instant, publishAt: Instant) extends Emission

/** A catalogue price change, released by the scheduler like an event. On
 * release, Main runs the UPDATE in Postgres and records the new price in the
 * PriceBook at the release instant.
 */
final case class PriceChange(sku: String, storeId: String, newPrice: BigDecimal, publishAt: Instant) extends Emission

/** Price history per SKU, so an order is priced as of its checkout_ts, not as
 * of when it is planned (handoff 5.3). Starts from the catalogue as loaded,
 * taken to have been the price all along. Mutable; used only from the
 * scheduler's thread.
 */
final class PriceBook(catalogue: Vector[CatalogueItem]) {
  // sku -> versions (valid from, epoch ms; price), in time order
  private val history: mutable.Map[String, Vector[(Long, BigDecimal)]] =
    mutable.Map(catalogue.map(i => i.sku -> Vector((Long.MinValue, i.price))): _*)

  /** The price of the latest version valid from at or before `at`. */
  def priceAt(sku: String, at: Instant): BigDecimal =
    versions(sku).takeWhile(_._1 <= at.toEpochMilli).last._2

  def current(sku: String): BigDecimal = versions(sku).last._2

  def record(sku: String, validFrom: Instant, price: BigDecimal): Unit = {
    val vs = versions(sku)
    require(validFrom.toEpochMilli >= vs.last._1, s"price changes for $sku must be recorded in time order")
    history(sku) = vs :+ ((validFrom.toEpochMilli, price))
  }

  private def versions(sku: String): Vector[(Long, BigDecimal)] =
    history.getOrElse(sku, throw new NoSuchElementException(s"unknown SKU $sku"))
}

/** Everything planned for one order. `outcome` (delivered, cancelled, stalled)
 * and `faults` are recorded in the manifest.
 */
final case class OrderPlan(
                            orderId: String,
                            receivedAt: Instant,
                            outcome: String,
                            emissions: Vector[Emission],
                            faults: Vector[AppliedFault] = Vector.empty
                          )

/** What a scenario pins down about an order. Background orders use the default.
 * `randomBranches = false`: no line_unavailable, no random cancellation, so a
 * fault aimed at a later stage always finds it.
 * `lines`: (sku, qty) instead of a weighted draw.
 * `checkoutLeadMs`: how long before arrival the checkout happened, instead
 * of a random 2 to 10 s; lets a scenario put a price change between the two.
 */
final case class OrderSpec(
                            randomBranches: Boolean = true,
                            lines: Option[Vector[(String, Int)]] = None,
                            checkoutLeadMs: Option[Long] = None
                          )

object OrderSpec {
  val Background: OrderSpec = OrderSpec()
}

/** Turns "an order arrives at receivedAt" into its full, timed lifecycle.
 *
 * Every choice (SKUs, quantities, gaps, branches) comes from the seeded
 * `random`, in a fixed order, so the same seed and catalogue give the same
 * orders. Ids come from `Ids`, which is deliberately unseeded.
 */
final class OrderPlanner(
                          catalogue: Vector[CatalogueItem],
                          storeId: String,
                          random: Random,
                          prices: Option[PriceBook] = None // shared with Main when prices change during a run
                        ) {
  import OrderPlanner._

  require(catalogue.nonEmpty, "planner needs a catalogue")

  private val priceBook = prices.getOrElse(new PriceBook(catalogue))
  private val bySku     = catalogue.map(i => i.sku -> i).toMap

  private val skuWeights: Vector[Double] =
    catalogue.map(item => CategoryWeight.getOrElse(item.category, 1.0))

  def plan(receivedAt: Instant, spec: OrderSpec = OrderSpec.Background): OrderPlan = {
    val checkoutAt = receivedAt.minusMillis(spec.checkoutLeadMs.getOrElse(millisBetween(2, 10)))
    val orderId    = Ids.orderId(checkoutAt.toEpochMilli)
    val picked     = spec.lines.fold(drawLines())(explicitLines)
    val lines      = picked.map(_._2)
    // Priced as of checkout , which may precede a price change.
    val orderValue = picked.map { case (item, line) => priceBook.priceAt(item.sku, checkoutAt) * line.qty }.sum.setScale(2)
    val distanceKm = (5 + random.nextInt(36)) / 10.0 // 0.5 to 4.0 km

    // Build the full lifecycle as stages, each a group of events in time order.
    var t = receivedAt
    val stages = Vector.newBuilder[Vector[EventDraft]]

    stages += Vector(EventDraft.orderReceived(Ids.eventId(), orderId, storeId, t,
      lines, checkoutAt, orderValue, distanceKm))

    t = t.plusMillis(millisBetween(20, 90))
    stages += Vector(EventDraft.pickingStarted(Ids.eventId(), orderId, storeId, t, pick(Pickers)))

    val lineEvents = lines.map { line =>
      t = t.plusMillis(millisBetween(15, 45))
      if (spec.randomBranches && random.nextDouble() < LineUnavailableRate)
        EventDraft.lineUnavailable(Ids.eventId(), orderId, storeId, t, line.line_id, pick(UnavailableReasons))
      else
        EventDraft.linePicked(Ids.eventId(), orderId, storeId, t, line.line_id)
    }
    stages += lineEvents

    t = t.plusMillis(millisBetween(20, 60))
    stages += Vector(EventDraft.packed(Ids.eventId(), orderId, storeId, t))

    t = t.plusMillis(millisBetween(30, 120))
    stages += Vector(EventDraft.riderAssigned(Ids.eventId(), orderId, storeId, t, pick(Riders)))

    t = t.plusMillis(millisBetween(60, 180))
    stages += Vector(EventDraft.handover(Ids.eventId(), orderId, storeId, t))

    t = t.plusMillis(millisBetween(300, 720))
    stages += Vector(EventDraft.delivered(Ids.eventId(), orderId, storeId, t))

    val all = stages.result()

    // Branches. Decided after the full plan so the random draws above happen
    // in the same order whether or not the order is cancelled.
    val allUnavailable = lineEvents.forall(_.event_type == EventType.LineUnavailable)
    val cancelAt: Option[(Int, String, String)] =
      if (allUnavailable) Some((3, "all_items_unavailable", "store"))   // nothing to pack
      else if (spec.randomBranches && random.nextDouble() < CancelRate) {
        val (reason, by) = pick(CancelReasons)
        Some((1 + random.nextInt(5), reason, by))                      // before stage 1..5
      } else None

    val (kept, outcome) = cancelAt match {
      case None => (all.flatten, "delivered")
      case Some((stage, reason, by)) =>
        val before   = all.take(stage).flatten
        val cancelTs = before.last.event_ts.plusMillis(millisBetween(10, 60))
        (before :+ EventDraft.cancelled(Ids.eventId(), orderId, storeId, cancelTs, reason, by), "cancelled")
    }

    // Happy path: true time = event_ts = publish time.
    OrderPlan(orderId, receivedAt, outcome, kept.map(d => EventEmission(d, d.event_ts, d.event_ts)))
  }

  /** 1 to 6 distinct SKUs, drawn by category weight, each with a quantity. */
  private def drawLines(): Vector[(CatalogueItem, OrderLine)] = {
    val count  = math.min(pick(LineCounts), catalogue.size)  // Line count can't be larger than catalogue size
    val chosen = scala.collection.mutable.LinkedHashSet.empty[Int]
    while (chosen.size < count) chosen += weightedIndex(skuWeights) // redraw on repeat
    chosen.toVector.zipWithIndex.map { case (chosenIdx, i) =>
      val item = catalogue(chosenIdx)
      (item, OrderLine(s"L${i + 1}", item.sku, pick(Quantities)))
    }
  }

  private def explicitLines(spec: Vector[(String, Int)]): Vector[(CatalogueItem, OrderLine)] =
    spec.zipWithIndex.map { case ((sku, qty), i) =>
      val item = bySku.getOrElse(sku, throw new IllegalArgumentException(s"scenario SKU $sku is not in the catalogue"))
      (item, OrderLine(s"L${i + 1}", sku, qty))
    }

  private def weightedIndex(weights: Vector[Double]): Int = {
    val r = random.nextDouble() * weights.sum
    var acc = 0.0
    var i = 0
    while (i < weights.size - 1 && { acc += weights(i); acc <= r }) i += 1
    i
  }

  private def pick[A](options: Vector[A]): A = options(random.nextInt(options.size))

  /** Uniform in [lo, hi] seconds, at millisecond resolution. */
  private def millisBetween(loSeconds: Int, hiSeconds: Int): Long = {
    loSeconds * 1000L + random.nextInt((hiSeconds - loSeconds) * 1000 + 1)

  }
}

object OrderPlanner {
  // Normal branches, not faults : low fixed rates, always on.
  val LineUnavailableRate = 0.03
  val CancelRate          = 0.02

  /**
   * Traffic shape, not catalogue data : festive categories dominate Diwali baskets.
   * Heavier weight = more likely to be in an order, so price
   * changes on these SKUs actually hit in-flight orders.
   */
  val CategoryWeight: Map[String, Double] = Map(
    "decor" -> 5.0, "sweets" -> 4.0, "pooja" -> 4.0,
    "dairy" -> 3.0, "staples" -> 3.0, "snacks" -> 3.0,
    "beverages" -> 3.0, "dry_fruits" -> 1.0
  )

  // Repetition sets the odds: 2 and 3 lines are most common.
  val LineCounts: Vector[Int] = Vector(1, 1, 1, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 4, 4, 4, 5, 5, 6, 6)
  val Quantities: Vector[Int] = Vector(1, 1, 2, 2, 2, 2, 2, 3, 3, 3)

  val Pickers: Vector[String] = (1 to 8).map(i => f"EMP-$i%02d").toVector
  val Riders: Vector[String]  = (1 to 15).map(i => f"RDR-$i%02d").toVector

  val UnavailableReasons: Vector[String] = Vector("out_of_stock", "damaged", "expired")
  val CancelReasons: Vector[(String, String)] = Vector(
    "changed_mind"      -> "customer",
    "delivery_too_slow" -> "customer",
    "payment_reversed"  -> "support",
    "suspected_fraud"   -> "fraud_service"
  )
}