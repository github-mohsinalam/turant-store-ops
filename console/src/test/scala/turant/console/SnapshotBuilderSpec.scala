package turant.console

import org.scalatest.funsuite.AnyFunSuite

import java.time.{Duration, Instant}

/** Pins the console's rules: durations, clamping, staleness, the resolved
 * window, ordering, names and the JSON shape .
 */
class SnapshotBuilderSpec extends AnyFunSuite {

  private def at(s: String): Instant = Instant.parse(s)
  private val cfg = BuilderConfig()

  private val store = StoreRow("DEL-07", "Lajpat Nagar")
  private val names = Map("SKU-BREAD-WW" -> "Whole wheat bread", "SKU-MILK-1L" -> "Toned milk 1 L")

  // Stuck in picking since 19:05:10; slow_picking breached at 19:10:10.
  private val stuck = OrderRow(
    order_id         = "ord_01JAXR3K8Q7ZV4F2M9NBQX8C",
    stage            = "picking",
    stage_since      = at("2026-11-08T19:05:10.000Z"),
    picker_id        = Some("EMP-22"),
    rider_id         = None,
    pending_lines    = List(PendingLine("L2", "SKU-BREAD-WW", 1)),
    open_alert_type  = Some("slow_picking"),
    open_breached_at = Some(at("2026-11-08T19:10:10.000Z"))
  )

  // Healthy, waiting for a rider since 19:14:00.
  private val healthy = OrderRow(
    order_id         = "ord_01JAXR9ZZZZZZZZZZZZZAAAAAA",
    stage            = "packed",
    stage_since      = at("2026-11-08T19:14:00.000Z"),
    picker_id        = Some("EMP-07"),
    rider_id         = None,
    pending_lines    = Nil,
    open_alert_type  = None,
    open_breached_at = None
  )

  private val openAlert = AlertRow(
    alert_id    = "ord_01JAXR3K8Q7ZV4F2M9NBQX8C:slow_picking",
    order_id    = "ord_01JAXR3K8Q7ZV4F2M9NBQX8C",
    alert_type  = "slow_picking",
    breached_at = at("2026-11-08T19:10:10.000Z"),
    resolved_at = None,
    resolved_by = None,
    detail      = "pending: L2 SKU-BREAD-WW x1"
  )

  private def resolvedAlert(id: String, breached: String, resolved: String) = AlertRow(
    alert_id    = s"$id:not_started",
    order_id    = id,
    alert_type  = "not_started",
    breached_at = at(breached),
    resolved_at = Some(at(resolved)),
    resolved_by = Some("picking_started"),
    detail      = "not started"
  )

  private val health = HealthRow(
    open_orders           = 2,
    at_risk               = 1,
    oldest_open_breach_at = Some(at("2026-11-08T19:10:10.000Z")),
    max_event_at          = at("2026-11-08T19:16:22.000Z")
  )

  private val rows = SnapshotRows(
    store  = store,
    as_of  = at("2026-11-08T19:16:26.120Z"),
    health = Some(health),
    orders = List(healthy, stuck), // deliberately not in display order
    alerts = List(
      openAlert,
      resolvedAlert("ord_AAAAAAAAAAAAAAAAAAAAAAAAAA", "2026-11-08T19:01:00.000Z", "2026-11-08T19:01:41.000Z"),
      resolvedAlert("ord_BBBBBBBBBBBBBBBBBBBBBBBBBB", "2026-11-08T19:05:00.000Z", "2026-11-08T19:06:30.000Z")
    ),
    names = names
  )

  private val snap = SnapshotBuilder.build(rows, cfg)

  test("worked example: for how long and time in stage use max_event_at; data age uses as_of") {
    val a = snap.open_alerts.head
    assert(a.for_s == 372)                  // 19:16:22 - 19:10:10
    assert(snap.header.worst_for_s.contains(372))
    assert(snap.freshness.data_age_s.contains(4)) // 4.12 s, rounded down
    assert(!snap.freshness.stale)
    val o = snap.orders.head
    assert(o.in_stage_s == 672)             // 19:16:22 - 19:05:10
  }

  test("open alert shows the order's current lines, with catalogue names, and who to chase") {
    val a = snap.open_alerts.head
    assert(a.pending_lines == List(LineView("L2", "SKU-BREAD-WW", "Whole wheat bread", 1)))
    assert(a.picker_id.contains("EMP-22"))
    assert(a.stage.contains("picking"))
    assert(a.order_short == "NBQX8C")
  }

  test("a SKU missing from the catalogue shows as the SKU") {
    val r = rows.copy(names = Map.empty)
    val l = SnapshotBuilder.build(r, cfg).orders.find(_.alert_type.nonEmpty).get.pending_lines.head
    assert(l.name == "SKU-BREAD-WW")
  }

  test("orders: at risk first, then longest in stage") {
    assert(snap.orders.map(_.stage) == List("picking", "packed"))
  }

  test("resolved alerts: newest first, lasted_s in event time") {
    assert(snap.recently_resolved.map(_.order_id.take(5)) == List("ord_B", "ord_A"))
    assert(snap.recently_resolved.map(_.lasted_s) == List(90, 41))
  }

  test("negative durations clamp to 0") {
    // max_event_at just below a deadline the watermark has passed (decisions SERVE-7) .
    assert(SnapshotBuilder.seconds(at("2026-11-08T19:10:10.000Z"), at("2026-11-08T19:10:08.500Z")) == 0)
  }

  test("stale: data age above the threshold, not at it") {
    def ageOf(s: Long) = rows.copy(as_of = health.max_event_at.plusSeconds(s))
    assert(!SnapshotBuilder.build(ageOf(30), cfg).freshness.stale)
    assert(SnapshotBuilder.build(ageOf(31), cfg).freshness.stale)
  }

  test("no store_health row yet: stale, zeroed header, empty lists") {
    val empty = SnapshotBuilder.build(SnapshotRows(store, rows.as_of, None, Nil, Nil, names), cfg)
    assert(empty.freshness.stale)
    assert(empty.freshness.max_event_at.isEmpty && empty.freshness.data_age_s.isEmpty)
    assert(empty.header == Header(0, 0, None, None))
    assert(empty.open_alerts.isEmpty && empty.recently_resolved.isEmpty && empty.orders.isEmpty)
  }

  test("resolved window is measured back from max_event_at, not the wall clock") {
    assert(SnapshotBuilder.resolvedCutoff(Some(health.max_event_at), cfg)
      .contains(health.max_event_at.minus(Duration.ofMinutes(15))))
    assert(SnapshotBuilder.resolvedCutoff(None, cfg).isEmpty)
  }

  test("JSON: millisecond UTC times, None as null, empty lists written") {
    val json = SnapshotJson.toJson(snap)
    assert(json.contains("\"as_of\":\"2026-11-08T19:16:26.120Z\""))
    assert(json.contains("\"rider_id\":null"))
    assert(json.contains("\"pending_lines\":[]"))
  }

  test("pending_lines JSONB parses, ignoring fields it does not know") {
    val parsed = SnapshotJson.parsePendingLines(
      """[{"line_id":"L2","sku":"SKU-BREAD-WW","qty":1,"status":"pending"}]""")
    assert(parsed == List(PendingLine("L2", "SKU-BREAD-WW", 1)))
  }
}