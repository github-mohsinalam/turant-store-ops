package turant.simulator

import java.time.Instant
import scala.collection.mutable

/** Where the scheduler gets time from. The real run uses the wall clock;
 * tests use a fake that jumps forward instantly instead of sleeping.
 */
trait SimTime {
  def now(): Instant
  def sleepUntil(t: Instant): Unit
}

object WallTime extends SimTime {
  def now(): Instant = SimClock.now()
  def sleepUntil(t: Instant): Unit = {
    val ms = t.toEpochMilli - System.currentTimeMillis()
    if (ms > 0) Thread.sleep(ms)
  }
}

/** What a run produced. `unreleased` are emissions still queued at stop:
 * their orders were cut short, and look like stalls to the pipeline, so the
 * manifest records them (handoff D3).
 */
final case class RunResult(ordersPlanned: Int, emissionsReleased: Int, unreleased: Vector[Emission])

/** The release loop: plan orders as they arrive, release emissions when due.
 *
 * @param planOrder  the planner: arrival time to full plan
 * @param nextGapMs  time until the next order arrives (background traffic shape)
 * @param release    sends one emission; second argument is the actual release
 *                   instant, which becomes receive_ts (handoff D3)
 * @param onPlanned  called once per planned order (the manifest hooks in here)
 * @param fixedArrivals scenario orders: (offset from start in ms, planner).
 *                   Planned when due, alongside the background arrivals.
 * @param preloaded  emissions known before the run (scenario price changes),
 *                   queued at start and released at their own publishAt.
 */
final class Scheduler(
                       time: SimTime,
                       planOrder: Instant => OrderPlan,
                       nextGapMs: () => Long,
                       release: (Emission, Instant) => Unit,
                       onPlanned: OrderPlan => Unit = _ => (),
                       fixedArrivals: Vector[(Long, Instant => OrderPlan)] = Vector.empty,
                       preloaded: Vector[Emission] = Vector.empty
                     ) {

  // Longest single sleep, so a stop request (Ctrl+C) is noticed within this.
  private val MaxSleepMs = 500L

  // `seq` breaks ties between equal publish times: first queued, first released.
  // That keeps the release order deterministic.
  private final case class Queued(emission: Emission, seq: Long)

  // mutable.PriorityQueue dequeues its LARGEST element first. Reversing the
  // ordering makes the earliest publish time the "largest".
  private val earliestFirst: Ordering[Queued] =
    Ordering.by[Queued, (Long, Long)](q => (q.emission.publishAt.toEpochMilli, q.seq)).reverse

  private val queue   = mutable.PriorityQueue.empty[Queued](earliestFirst)
  private var nextSeq = 0L

  private def enqueue(e: Emission): Unit = {
    queue.enqueue(Queued(e, nextSeq))
    nextSeq += 1
  }

  /** Runs until `stopAt` (if given) or until `stopRequested()` turns true.
   * At stop, nothing more is planned or released (handoff D3: truncate).
   */
  def run(start: Instant, stopAt: Option[Instant], stopRequested: () => Boolean): RunResult = {
    var nextArrival = start.plusMillis(nextGapMs())
    var fixed       = fixedArrivals.sortBy(_._1).map { case (offsetMs, plan) => (start.plusMillis(offsetMs), plan) }
    var planned     = 0
    var released    = 0

    def accept(plan: OrderPlan): Unit = {
      onPlanned(plan)
      plan.emissions.foreach(enqueue)
      planned += 1
    }

    preloaded.foreach(enqueue)

    def shouldStop(now: Instant): Boolean =
      stopRequested() || stopAt.exists(s => !now.isBefore(s))

    var now = time.now()
    while (!shouldStop(now)) {

      // 1. Plan every order whose arrival time has come: background, then scenario.
      while (!nextArrival.isAfter(now)) {
        accept(planOrder(nextArrival))
        nextArrival = nextArrival.plusMillis(nextGapMs())
      }
      while (fixed.nonEmpty && !fixed.head._1.isAfter(now)) {
        val (at, plan) = fixed.head
        accept(plan(at))
        fixed = fixed.tail
      }

      // 2. Release everything now due, earliest first.
      while (queue.nonEmpty && !queue.head.emission.publishAt.isAfter(now)) {
        release(queue.dequeue().emission, time.now())
        released += 1
      }

      // 3. Sleep until the next thing is due, but never longer than MaxSleepMs.
      val nextDue = Seq(Some(nextArrival), fixed.headOption.map(_._1), queue.headOption.map(_.emission.publishAt), stopAt).flatten
        .minBy(_.toEpochMilli)
      val cap = now.plusMillis(MaxSleepMs)
      time.sleepUntil(if (nextDue.isBefore(cap)) nextDue else cap)
      now = time.now()
    }

    RunResult(planned, released, queue.dequeueAll[Queued].map(_.emission).toVector)
  }
}