package turant.simulator

import com.github.plokhotnyuk.jsoniter_scala.core.readFromArray
import org.scalatest.funsuite.AnyFunSuite
import turant.events.{EventDraft, OrderLine}

import java.time.Instant

/** Pins the exact wire format . If a library upgrade or a
 * case-class change alters a single character on the wire, this fails in CI
 * before any pipeline reads the topic.
 */
class EventJsonSpec extends AnyFunSuite {

  private val orderId = "ord_01JAXR3K8Q7ZV4F2M9NBQX8C"
  private def at(s: String): Instant = Instant.parse(s)

  private val orderReceived = EventDraft.orderReceived(
    eventId = "6f1c2a9e-1b4d-4d7a-9a51-2f0c8e7b3d10",
    orderId = orderId,
    storeId = "DEL-07",
    eventTs = at("2026-10-07T19:04:12.300Z"),
    lines = Seq(OrderLine("L1", "SKU-MILK-1L", 2), OrderLine("L2", "SKU-BREAD-WW", 1)),
    checkoutTs = at("2026-10-07T19:04:05.100Z"),
    orderValue = BigDecimal("218.00"),
    deliveryDistanceKm = 2.4
  ).received(at("2026-10-07T19:04:12.410Z"))

  test("order_received: exact wire format") {
    val expected =
      """{"event_id":"6f1c2a9e-1b4d-4d7a-9a51-2f0c8e7b3d10","event_type":"order_received",""" +
        """"order_id":"ord_01JAXR3K8Q7ZV4F2M9NBQX8C","store_id":"DEL-07",""" +
        """"event_ts":"2026-10-07T19:04:12.300Z","receive_ts":"2026-10-07T19:04:12.410Z",""" +
        """"payload":{"lines":[{"line_id":"L1","sku":"SKU-MILK-1L","qty":2},""" +
        """{"line_id":"L2","sku":"SKU-BREAD-WW","qty":1}],""" +
        """"checkout_ts":"2026-10-07T19:04:05.100Z","order_value":218.00,""" +
        """"delivery_distance_km":2.4}}"""
    assert(EventJson.toJson(orderReceived) == expected)
  }

  test("whole seconds keep three fraction digits; absent payload fields are omitted") {
    val linePicked = EventDraft
      .linePicked("0b7d4e21-5c3a-4f8e-9d12-7a6b5c4d3e2f", orderId, "DEL-07",
        at("2026-10-07T19:06:02Z"), "L1")
      .received(at("2026-10-07T19:06:02.120Z"))

    val expected =
      """{"event_id":"0b7d4e21-5c3a-4f8e-9d12-7a6b5c4d3e2f","event_type":"line_picked",""" +
        """"order_id":"ord_01JAXR3K8Q7ZV4F2M9NBQX8C","store_id":"DEL-07",""" +
        """"event_ts":"2026-10-07T19:06:02.000Z","receive_ts":"2026-10-07T19:06:02.120Z",""" +
        """"payload":{"line_id":"L1"}}"""
    assert(EventJson.toJson(linePicked) == expected)
  }

  test("an event type with no payload fields writes an empty payload object") {
    val packed = EventDraft
      .packed("11111111-2222-4333-8444-555555555555", orderId, "DEL-07",
        at("2026-10-07T19:08:00.000Z"))
      .received(at("2026-10-07T19:08:00.050Z"))
    assert(EventJson.toJson(packed).endsWith(""""payload":{}}"""))
  }

  test("round trip: bytes decode back to an equal event") {
    val decoded = readFromArray(EventJson.toBytes(orderReceived))(EventJson.orderEventCodec)
    assert(decoded == orderReceived)
  }
}