package turant.events

import java.time.Instant

// The wire contract between the simulator and the pipeline .
//
// Field names are snake_case on purpose: they ARE the JSON field names and the
// Spark column names, derived from these case classes with no mapping layer.
// One definition, two consumers, nothing to drift.
//
// Deliberately dependency-free. Spark ships its own Jackson; a JSON library
// here would risk a version clash on the cluster. Serialization lives in the
// simulator, schema derivation in the pipeline.

/** Event type names, as they appear in `event_type`. A string, not a sealed
 * trait: Spark can derive an encoder only for product types, and a sum type
 * fails .
 */
object EventType {
  val OrderReceived   = "order_received"
  val PickingStarted  = "picking_started"
  val LinePicked      = "line_picked"
  val LineUnavailable = "line_unavailable"
  val Packed          = "packed"
  val RiderAssigned   = "rider_assigned"
  val Handover        = "handover"
  val Cancelled       = "cancelled"
  val Delivered       = "delivered"

  val All: Set[String] = Set(
    OrderReceived, PickingStarted, LinePicked, LineUnavailable,
    Packed, RiderAssigned, Handover, Cancelled, Delivered
  )
}

/** One line of an order. `line_id` is unique only within its order; the real
 * line key is (order_id, line_id). No price here: the price is
 * resolved from the catalogue at `checkout_ts`.
 */
final case class OrderLine(line_id: String, sku: String, qty: Int)

/** The union of every event's payload fields. For a given event, exactly the
 * fields its type carries are set and the rest are None .
 * In Spark this becomes one struct with nullable fields.
 * Not constructed directly: use the builders in `EventDraft`.
 */
final case class Payload(
                          lines: Option[Seq[OrderLine]]        = None, // order_received
                          checkout_ts: Option[Instant]         = None, // order_received: price join key
                          order_value: Option[BigDecimal]      = None, // order_received: INR, exact decimal
                          delivery_distance_km: Option[Double] = None, // order_received: carried, unused in first build
                          picker_id: Option[String]            = None, // picking_started
                          line_id: Option[String]              = None, // line_picked, line_unavailable
                          reason: Option[String]               = None, // line_unavailable, cancelled
                          rider_id: Option[String]             = None, // rider_assigned
                          cancelled_by: Option[String]         = None  // cancelled
                        )

/** An event as published to `order.events` (Kafka key = order_id).
 *
 * Envelope fields are identical for every type. `store_id` is on every event,
 * not only order_received, because any event for an unknown order creates the
 * skeleton state and that state needs the store .
 *
 *   event_ts    when the event happened, as the device claims (may be wrong:
 *               the clock_skew fault)
 *   receive_ts  when the gateway received it; stamped at release
 */
final case class OrderEvent(
                             event_id: String,
                             event_type: String,
                             order_id: String,
                             store_id: String,
                             event_ts: Instant,
                             receive_ts: Instant,
                             payload: Payload
                           )

/** An event planned but not yet released: everything except `receive_ts`.
 *
 * `event_id` is fixed when the event is
 * planned (so a duplicate re-emission reuses it), `receive_ts` only when it is
 * released. Only `received` produces a publishable OrderEvent.
 */
final case class EventDraft(
                             event_id: String,
                             event_type: String,
                             order_id: String,
                             store_id: String,
                             event_ts: Instant,
                             payload: Payload
                           ) {
  def received(at: Instant): OrderEvent =
    OrderEvent(event_id, event_type, order_id, store_id, event_ts, at, payload)
}

/** One builder per event type, so a payload cannot be malformed.
 *
 * `eventId` is a parameter, not generated here: this module does no
 * randomness. The simulator decides how ids are drawn (seeded),
 * and tests can pass fixed ids.
 */
object EventDraft {

  private def draft(eventType: String, eventId: String, orderId: String, storeId: String,
                    eventTs: Instant, payload: Payload): EventDraft =
    EventDraft(eventId, eventType, orderId, storeId, eventTs, payload)

  def orderReceived(eventId: String, orderId: String, storeId: String, eventTs: Instant,
                    lines: Seq[OrderLine], checkoutTs: Instant, orderValue: BigDecimal,
                    deliveryDistanceKm: Double): EventDraft = {
    require(lines.nonEmpty, "order_received needs at least one line")
    require(lines.map(_.line_id).distinct.size == lines.size,
      "line_id must be unique within an order")
    require(lines.forall(_.qty > 0), "every line needs qty > 0")
    draft(EventType.OrderReceived, eventId, orderId, storeId, eventTs,
      Payload(lines = Some(lines), checkout_ts = Some(checkoutTs),
        order_value = Some(orderValue), delivery_distance_km = Some(deliveryDistanceKm)))
  }

  def pickingStarted(eventId: String, orderId: String, storeId: String, eventTs: Instant,
                     pickerId: String): EventDraft =
    draft(EventType.PickingStarted, eventId, orderId, storeId, eventTs,
      Payload(picker_id = Some(pickerId)))

  def linePicked(eventId: String, orderId: String, storeId: String, eventTs: Instant,
                 lineId: String): EventDraft =
    draft(EventType.LinePicked, eventId, orderId, storeId, eventTs,
      Payload(line_id = Some(lineId)))

  def lineUnavailable(eventId: String, orderId: String, storeId: String, eventTs: Instant,
                      lineId: String, reason: String): EventDraft =
    draft(EventType.LineUnavailable, eventId, orderId, storeId, eventTs,
      Payload(line_id = Some(lineId), reason = Some(reason)))

  def packed(eventId: String, orderId: String, storeId: String, eventTs: Instant): EventDraft =
    draft(EventType.Packed, eventId, orderId, storeId, eventTs, Payload())

  def riderAssigned(eventId: String, orderId: String, storeId: String, eventTs: Instant,
                    riderId: String): EventDraft =
    draft(EventType.RiderAssigned, eventId, orderId, storeId, eventTs,
      Payload(rider_id = Some(riderId)))

  def handover(eventId: String, orderId: String, storeId: String, eventTs: Instant): EventDraft =
    draft(EventType.Handover, eventId, orderId, storeId, eventTs, Payload())

  def cancelled(eventId: String, orderId: String, storeId: String, eventTs: Instant,
                reason: String, cancelledBy: String): EventDraft =
    draft(EventType.Cancelled, eventId, orderId, storeId, eventTs,
      Payload(reason = Some(reason), cancelled_by = Some(cancelledBy)))

  def delivered(eventId: String, orderId: String, storeId: String, eventTs: Instant): EventDraft =
    draft(EventType.Delivered, eventId, orderId, storeId, eventTs, Payload())
}