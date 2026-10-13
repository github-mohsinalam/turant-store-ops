package turant.simulator

import org.scalatest.funsuite.AnyFunSuite

import java.util.Random

/** ULID layout per the spec: 10 timestamp characters, then 16 random ones,
 * Crockford Base32, most significant first .
 */
class IdsSpec extends AnyFunSuite {

  private val Crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ".toSet
  private val MaxTimestamp = (1L << 48) - 1

  test("26 characters, Crockford alphabet only") {
    val id = Ids.ulid(1791009705431L, new Random(42))
    assert(id.length == 26)
    assert(id.forall(Crockford.contains))
  }

  test("timestamp boundaries encode exactly as the spec defines") {
    assert(Ids.ulid(0L, new Random(42)).take(10) == "0000000000")
    assert(Ids.ulid(MaxTimestamp, new Random(42)).take(10) == "7ZZZZZZZZZ")
  }

  test("string order follows time order across milliseconds") {
    val earlier = Ids.ulid(1791009705431L, new Random(1))
    val later   = Ids.ulid(1791009705432L, new Random(2))
    assert(earlier < later)
  }

  test("timestamps outside 48 bits are rejected") {
    assertThrows[IllegalArgumentException](Ids.ulid(-1L, new Random(42)))
    assertThrows[IllegalArgumentException](Ids.ulid(MaxTimestamp + 1, new Random(42)))
  }

  test("order ids carry the ord_ prefix and are unique") {
    val ids = (1 to 1000).map(_ => Ids.orderId(1791009705431L))
    assert(ids.forall(id => id.startsWith("ord_") && id.length == 30))
    assert(ids.distinct.size == ids.size)
  }
}