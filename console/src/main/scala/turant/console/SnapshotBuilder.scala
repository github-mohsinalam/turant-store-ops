package turant.console

import java.time.{Duration, Instant}

/** Rows to response: every rule the console applies, with no I/O, so all of
 * it is unit-tested (SnapshotBuilderSpec).
 *
 * Clocks (event time rule): every duration the manager reads is measured
 * against max_event_at, the pipeline's latest event_ts for the store. Only
 * data age, which measures the pipeline itself, uses the wall clock (as_of).
 *
 * @param staleAfterS    data age above this marks the snapshot stale: the
 *                       freshness SLA, 30 s at p95
 * @param resolvedWindow how far back, in event time, resolved alerts stay listed
 */
final case class BuilderConfig(
                                staleAfterS: Int = 30,
                                resolvedWindow: Duration = Duration.ofMinutes(15)
                              )

object SnapshotBuilder {

  /** Whole seconds from `from` to `to`, rounded down, never negative.
   *
   * Negative is possible for two reasons, both clamped: max_event_at is
   * max(stage_since) and misses non-last line events, so it can sit just
   * below a deadline the watermark has already passed ; and
   * as_of and event_ts come from different clocks.
   */
  def seconds(from: Instant, to: Instant): Long =
    math.max(0L, Duration.between(from, to).toMillis / 1000L)

  /** Resolved alerts at or after this instant are listed. Measured back from
   * max_event_at, not from the wall clock, so the list depends only on the
   * data: an outage of any length leaves it unchanged. None when the store
   * has no data yet.
   */
  def resolvedCutoff(maxEventAt: Option[Instant], cfg: BuilderConfig): Option[Instant] =
    maxEventAt.map(_.minus(cfg.resolvedWindow))

  /** Last 6 characters: short enough to read aloud . */
  def shortId(orderId: String): String = orderId.takeRight(6)

  def build(rows: SnapshotRows, cfg: BuilderConfig): Snapshot = {
    val maxEventAt: Option[Instant] = rows.health.map(_.max_event_at)

    // Duration from a timestamp to max_event_at. With no data there is no
    // event-time "now", but then there are no orders or alerts either.
    def forS(t: Instant): Long = maxEventAt.map(seconds(t, _)).getOrElse(0L)

    def lines(ls: List[PendingLine]): List[LineView] =
      ls.map(l => LineView(l.line_id, l.sku, rows.names.getOrElse(l.sku, l.sku), l.qty))

    val dataAgeS = maxEventAt.map(seconds(_, rows.as_of))

    val freshness = Freshness(
      as_of         = rows.as_of,
      max_event_at  = maxEventAt,
      data_age_s    = dataAgeS,
      // No data yet counts as stale: nothing on screen is known to be current.
      stale         = dataAgeS.forall(_ > cfg.staleAfterS),
      stale_after_s = cfg.staleAfterS
    )

    // Counts come from store_health, the pipeline's own figures, written in
    // the same transaction as the rows below (decisions SERVE-3), so header and
    // lists agree within one database snapshot.
    val header = rows.health match {
      case Some(h) =>
        Header(h.open_orders, h.at_risk, h.oldest_open_breach_at, h.oldest_open_breach_at.map(forS))
      case None =>
        Header(0, 0, None, None)
    }

    val ordersById = rows.orders.map(o => o.order_id -> o).toMap

    val openAlerts = rows.alerts
      .filter(_.resolved_at.isEmpty)
      .sortBy(a => (a.breached_at, a.alert_id))
      .map { a =>
        val order = ordersById.get(a.order_id)
        OpenAlertView(
          alert_id      = a.alert_id,
          order_id      = a.order_id,
          order_short   = shortId(a.order_id),
          alert_type    = a.alert_type,
          breached_at   = a.breached_at,
          for_s         = forS(a.breached_at),
          stage         = order.map(_.stage),
          picker_id     = order.flatMap(_.picker_id),
          rider_id      = order.flatMap(_.rider_id),
          pending_lines = order.map(o => lines(o.pending_lines)).getOrElse(Nil)
        )
      }

    // Newest first: what just cleared is what the manager looks for.
    val resolved = rows.alerts
      .collect { case a @ AlertRow(_, _, _, _, Some(at), Some(by), _) => (a, at, by) }
      .sortBy { case (a, at, _) => (-at.toEpochMilli, a.alert_id) }
      .map { case (a, at, by) =>
        ResolvedAlertView(
          alert_id    = a.alert_id,
          order_id    = a.order_id,
          order_short = shortId(a.order_id),
          alert_type  = a.alert_type,
          breached_at = a.breached_at,
          resolved_at = at,
          lasted_s    = seconds(a.breached_at, at),
          resolved_by = by,
          detail      = a.detail
        )
      }

    // At-risk orders first, oldest breach first; then the rest, longest in
    // their stage first. order_id breaks ties so the order is deterministic.
    val orders = rows.orders
      .sortBy { o =>
        (o.open_breached_at.isEmpty,
          o.open_breached_at.getOrElse(o.stage_since).toEpochMilli,
          o.stage_since.toEpochMilli,
          o.order_id)
      }
      .map { o =>
        OrderView(
          order_id      = o.order_id,
          order_short   = shortId(o.order_id),
          stage         = o.stage,
          stage_since   = o.stage_since,
          in_stage_s    = forS(o.stage_since),
          picker_id     = o.picker_id,
          rider_id      = o.rider_id,
          pending_lines = lines(o.pending_lines),
          alert_type    = o.open_alert_type,
          breached_at   = o.open_breached_at,
          for_s         = o.open_breached_at.map(forS)
        )
      }

    Snapshot(
      store             = StoreView(rows.store.store_id, rows.store.store_name),
      freshness         = freshness,
      header            = header,
      open_alerts       = openAlerts,
      recently_resolved = resolved,
      orders            = orders
    )
  }
}