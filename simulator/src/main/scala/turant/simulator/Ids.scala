package turant.simulator

import java.security.SecureRandom
import java.util.UUID

/** Identifier generation (decisions ID-1, ID-2).
 *
 * Deliberately NOT seeded. The simulator's seeded random source drives its
 * choices (SKUs, faults, timings), which is what makes a run repeatable.
 * Ids must instead be unique across runs: a seeded event_id
 * would repeat on the next run of the same scenario, and the pipeline's
 * dedupe would silently drop the second run's events as duplicates.
 */
object Ids {

  private val random = new SecureRandom()

  // Crockford Base32: no I, L, O, U (ULID spec).
  private val Crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

  /** `ord_` + ULID: 48-bit millisecond timestamp, then 80 random bits.
   * Lexicographic order = time order, to the millisecond. Within one
   * millisecond the order is unspecified (the spec allows this; we do not
   * implement its optional monotonic mode).
   */
  def orderId(timestampMs: Long): String = "ord_" + ulid(timestampMs, random)

  /** Random UUID (version 4). Assigned when an event is planned, reused if it
   * is re-emitted as a duplicate .
   */
  def eventId(): String = UUID.randomUUID().toString

  /** Canonical 26-character ULID. Visible to tests, which pass a fixed source. */
  private[simulator] def ulid(timestampMs: Long, source: java.util.Random): String = {
    require(timestampMs >= 0L && timestampMs < (1L << 48),
      s"ULID timestamp must fit in 48 bits: $timestampMs")
    val chars = new Array[Char](26)

    // Timestamp: 10 characters x 5 bits = 50 bits, most significant first.
    // 48 bits of value, so the first character is at most '7'.
    var t = timestampMs
    var i = 9
    while (i >= 0) {
      chars(i) = Crockford.charAt((t & 0x1F).toInt)
      t >>>= 5
      i -= 1
    }

    // Randomness: 16 characters x 5 bits = 80 bits.
    var r = 10
    while (r < 26) {
      chars(r) = Crockford.charAt(source.nextInt(32))
      r += 1
    }
    new String(chars)
  }
}
