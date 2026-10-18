package turant.simulator

/** One order a scenario places at a fixed offset from the run's start. It is
 * planned when it arrives (not at run start), like every other order, then
 * its faults are applied.
 */
final case class ScenarioOrder(atOffsetMs: Long, spec: OrderSpec, faults: Seq[Fault])

/** A named, seeded script of orders and faults, run once on top of background
 * traffic . Background keeps the watermark moving, as in a real run.
 *
 * @param durationMs default run length: long enough for every event the
 *                   scenario exists to produce to be released. Later events
 *                   (e.g. delivered) may be truncated; the manifest says so.
 */
final case class Scenario(name: String, description: String, orders: Vector[ScenarioOrder], durationMs: Long)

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

  val All: Map[String, Scenario] = Seq(stall).map(s => s.name -> s).toMap

  def named(name: String): Scenario =
    All.getOrElse(name, throw new IllegalArgumentException(
      s"unknown scenario '$name'; known: ${All.keys.toSeq.sorted.mkString(", ")}"))
}