package turant.simulator

/** One order a scenario places at a fixed offset from the run's start. It is
 * planned when it arrives (not at run start), like every other order, then
 * its faults are applied.
 */
final case class ScenarioOrder(atOffsetMs: Long, spec: OrderSpec, faults: Seq[Fault])

/** A catalogue price change at a fixed offset from the run's start. The new
 * price is the SKU's price at run start times `factor`, rounded to paise, so
 * a factor of 1 restores it.
 */
final case class ScenarioPriceChange(atOffsetMs: Long, sku: String, factor: BigDecimal)

/** A named, seeded script of orders and faults, run once on top of background
 * traffic (decisions D3). Background keeps the watermark moving, as in a real run.
 *
 * @param durationMs default run length: long enough for every event the
 *                   scenario exists to produce to be released. Later events
 *                   (e.g. delivered) may be truncated; the manifest says so.
 */
final case class Scenario(
                           name: String,
                           description: String,
                           orders: Vector[ScenarioOrder],
                           durationMs: Long,
                           priceChanges: Vector[ScenarioPriceChange] = Vector.empty
                         )

object Scenarios {

  // Scenario orders pin down their branches, so a fault always finds its stage.
  private val Exact = OrderSpec(randomBranches = false)

  private val Min = 60000L

  /** Each of the four alerts once, resuming 2 min past its threshold
   * (alert fires, then resolves), plus one not_started that never resumes
   * (alert fires and stays).
   *
   * Duration 20 min. Worst case is rider_not_collected (arrives at 2 min):
   * picking <= 90 s, 6 lines <= 270 s, packed <= 60 s, rider <= 120 s puts
   * rider_assigned at <= 11 min; handover follows at threshold 4 + extra 2,
   * so <= 17 min. The other three resume earlier.
   */
  val stall: Scenario = Scenario(
    name = "stall",
    description = "one stall per gap, resuming 2 min past the threshold, plus a not_started that never resumes",
    orders = Vector(
      ScenarioOrder(30 * 1000L,  Exact, Seq(Stall(StallGap.NotStarted, Some(2 * Min)))),
      ScenarioOrder(60 * 1000L,  Exact, Seq(Stall(StallGap.SlowPicking, Some(2 * Min)))),
      ScenarioOrder(90 * 1000L,  Exact, Seq(Stall(StallGap.AwaitingRider, Some(2 * Min)))),
      ScenarioOrder(120 * 1000L, Exact, Seq(Stall(StallGap.RiderNotCollected, Some(2 * Min)))),
      ScenarioOrder(150 * 1000L, Exact, Seq(Stall(StallGap.NotStarted, None)))
    ),
    durationMs = 20 * Min
  )

  /** order_received delivered late or never (decisions LIM-1).
   *
   *   +30 s   received after 1 other event (after picking_started)
   *   +60 s   received after 3 other events
   *   +90 s   received never published (awaiting_created)
   *   +120 s  received after 1 other event, and not_started stalls 2 min past
   *           its threshold: nothing for this order reaches the wire until the
   *           stalled picking_started at +4 min, so the pipeline cannot know
   *           the order exists, let alone that it is late to start. A limit
   *           of any event-driven alert, stated rather than hidden.
   *
   * Duration 10 min: the latest delayed order_received lands at about
   * +120 s + 4 min; the missing-received order keeps producing events after
   * the gap it leaves.
   */
  val outOfOrder: Scenario = Scenario(
    name = "out_of_order",
    description = "order_received after its order's later events, or never; one combined with a not_started stall",
    orders = Vector(
      ScenarioOrder(30 * 1000L,  Exact, Seq(OutOfOrder(OutOfOrder.ReceivedAfter(1)))),
      ScenarioOrder(60 * 1000L,  Exact, Seq(OutOfOrder(OutOfOrder.ReceivedAfter(3)))),
      ScenarioOrder(90 * 1000L,  Exact, Seq(OutOfOrder(OutOfOrder.MissingReceived))),
      ScenarioOrder(120 * 1000L, Exact, Seq(OutOfOrder(OutOfOrder.ReceivedAfter(1)),
        Stall(StallGap.NotStarted, Some(2 * Min))))
    ),
    durationMs = 10 * Min
  )

  private val Hour = 60 * Min

  /** Late data either side of the allowances it was first sized for (ops
   * 30 min, finance 24 h). Both are superseded: the ops allowance is 10 s and
   * the finance path is dropped. The magnitudes are revisited with the late
   * increment.
   *   +30 s   handheld offline 25 min, then flushes (inside 30 min)
   *   +60 s   handheld offline 35 min, then flushes (outside 30 min)
   *   +90 s   whole order backdated 23 h (inside 24 h)
   *   +120 s  whole order backdated 25 h (outside 24 h)
   *
   * Duration 40 min: the 35-min outage starts at that order's
   * picking_started (<= 60 s + 90 s) and so reconnects by about 37.5 min.
   */
  val late: Scenario = Scenario(
    name = "late",
    description = "late data either side of the 30 min and 24 h allowances: two handheld outages, two backdated orders",
    orders = Vector(
      ScenarioOrder(30 * 1000L,  Exact, Seq(Late(Late.DeviceOffline(25 * Min)))),
      ScenarioOrder(60 * 1000L,  Exact, Seq(Late(Late.DeviceOffline(35 * Min)))),
      ScenarioOrder(90 * 1000L,  Exact, Seq(Late(Late.Backdated(23 * Hour)))),
      ScenarioOrder(120 * 1000L, Exact, Seq(Late(Late.Backdated(25 * Hour))))
    ),
    durationMs = 40 * Min
  )

  private val Milk = "SKU-MILK-1L"

  /** Mid-order price changes (Stage 2's close-and-open, Stage 3's "an order
   * placed before a discount keeps the old price"). Each scenario order buys
   * only SKU-MILK-1L x 2, so its order_value / 2 is the unit price it paid.
   *
   *   +50 s     order A checks out
   *   +55 s     price x 0.90                      (between A's checkout and arrival)
   *   +60 s     order A arrives: old price
   *   +80/90 s  order B checks out / arrives: discounted price
   *   +120.0 s  price x 1.10   } two changes 200 ms apart: Stage 2's
   *   +120.2 s  price x 1.00   } "two changes to one SKU in one batch";
   *                              the second restores the run-start price
   *   +140/150 s order C checks out / arrives: original price again
   *
   * Restoring leaves the catalogue as it was, so the scenario can be re-run.
   * A run stopped before +120.2 s leaves the discount in place.
   */
  val priceChange: Scenario = Scenario(
    name = "price_change",
    description = "SKU-MILK-1L discounted between an order's checkout and its arrival, then changed twice in 200 ms",
    orders = Vector(60, 90, 150).map { s =>
      ScenarioOrder(s * 1000L, OrderSpec(randomBranches = false, lines = Some(Vector(Milk -> 2)),
        checkoutLeadMs = Some(10 * 1000L)), Seq.empty)
    },
    durationMs = 4 * Min,
    priceChanges = Vector(
      ScenarioPriceChange(55 * 1000L, Milk, BigDecimal("0.90")),
      ScenarioPriceChange(120 * 1000L, Milk, BigDecimal("1.10")),
      ScenarioPriceChange(120 * 1000L + 200L, Milk, BigDecimal("1.00"))
    )
  )

  val All: Map[String, Scenario] = Seq(stall, outOfOrder, late, priceChange).map(s => s.name -> s).toMap

  def named(name: String): Scenario =
    All.getOrElse(name, throw new IllegalArgumentException(
      s"unknown scenario '$name'; known: ${All.keys.toSeq.sorted.mkString(", ")}"))
}