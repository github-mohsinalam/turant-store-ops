package turant.console

import com.github.plokhotnyuk.jsoniter_scala.core._
import com.github.plokhotnyuk.jsoniter_scala.macros._

import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneOffset}

// ---------------------------------------------------------------------------
// Input: rows as read from Postgres, one transaction (SnapshotReader).
// Field names follow infra/postgres/init/02-serving.sql.
// ---------------------------------------------------------------------------

/** One element of live_order_state.pending_lines (JSONB). */
final case class PendingLine(line_id: String, sku: String, qty: Int)

/** product_catalogue.store. */
final case class StoreRow(store_id: String, store_name: String)

/** serving.store_health; absent until the pipeline's first batch for the store. */
final case class HealthRow(
                            open_orders: Int,
                            at_risk: Int,
                            oldest_open_breach_at: Option[Instant],
                            max_event_at: Instant
                          )

/** serving.live_order_state, open orders only (stage not terminal). */
final case class OrderRow(
                           order_id: String,
                           stage: String,
                           stage_since: Instant,
                           picker_id: Option[String],
                           rider_id: Option[String],
                           pending_lines: List[PendingLine],
                           open_alert_type: Option[String],
                           open_breached_at: Option[Instant]
                         )

/** serving.alerts: open, or resolved inside the window. */
final case class AlertRow(
                           alert_id: String,
                           order_id: String,
                           alert_type: String,
                           breached_at: Instant,
                           resolved_at: Option[Instant],
                           resolved_by: Option[String],
                           detail: String
                         )

/** Everything one snapshot is built from, read under one database snapshot.
 *
 * @param as_of statement_timestamp() of the first SELECT: the wall-clock
 *              instant closest to the database snapshot. Used only for data
 *              age, which measures the pipeline (event time rule).
 */
final case class SnapshotRows(
                               store: StoreRow,
                               as_of: Instant,
                               health: Option[HealthRow],
                               orders: List[OrderRow],
                               alerts: List[AlertRow],
                               names: Map[String, String] // sku -> product_name, for this store
                             )

// ---------------------------------------------------------------------------
// Output: the JSON body of GET /api/stores/{store_id}/snapshot.
// Durations are whole seconds, rounded down, clamped at 0. Every duration
// shown to the manager is measured against max_event_at (event time); only
// data_age_s uses as_of.
// ---------------------------------------------------------------------------

final case class StoreView(store_id: String, store_name: String)

final case class Freshness(
                            as_of: Instant,
                            max_event_at: Option[Instant],
                            data_age_s: Option[Long],
                            stale: Boolean,
                            stale_after_s: Int
                          )

final case class Header(
                         open_orders: Int,
                         at_risk: Int,
                         oldest_open_breach_at: Option[Instant],
                         worst_for_s: Option[Long]
                       )

/** A pending line with its catalogue name; the SKU stands in when the
 * catalogue has no row for it (no foreign key, 02-serving.sql).
 */
final case class LineView(line_id: String, sku: String, name: String, qty: Int)

final case class OpenAlertView(
                                alert_id: String,
                                order_id: String,
                                order_short: String,
                                alert_type: String,
                                breached_at: Instant,
                                for_s: Long,
                                stage: Option[String],
                                picker_id: Option[String],
                                rider_id: Option[String],
                                pending_lines: List[LineView] // the order's lines now, not as at the breach
                              )

final case class ResolvedAlertView(
                                    alert_id: String,
                                    order_id: String,
                                    order_short: String,
                                    alert_type: String,
                                    breached_at: Instant,
                                    resolved_at: Instant,
                                    lasted_s: Long,
                                    resolved_by: String,
                                    detail: String // as recorded at open: SKUs, no names
                                  )

final case class OrderView(
                            order_id: String,
                            order_short: String,
                            stage: String,
                            stage_since: Instant,
                            in_stage_s: Long,
                            picker_id: Option[String],
                            rider_id: Option[String],
                            pending_lines: List[LineView],
                            alert_type: Option[String],
                            breached_at: Option[Instant],
                            for_s: Option[Long]
                          )

final case class Snapshot(
                           store: StoreView,
                           freshness: Freshness,
                           header: Header,
                           open_alerts: List[OpenAlertView],
                           recently_resolved: List[ResolvedAlertView],
                           orders: List[OrderView]
                         )

/** JSON codecs, generated at compile time from the case classes above. */
object SnapshotJson {

  // Exactly milliseconds, always UTC, the same representation as the wire
  // format (simulator EventJson). Postgres timestamptz carries microseconds,
  // so values are truncated to milliseconds here, on the way out.
  private val Millis: DateTimeFormatter =
    DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC)

  implicit val instantCodec: JsonValueCodec[Instant] = new JsonValueCodec[Instant] {
    override def decodeValue(in: JsonReader, default: Instant): Instant =
      Instant.parse(in.readString(null))
    override def encodeValue(x: Instant, out: JsonWriter): Unit =
      out.writeVal(Millis.format(x))
    override val nullValue: Instant = null
  }

  // Every field is always written: None as null, empty lists as [], so the
  // page and a curl reader see the same keys in every response. The library's
  // defaults omit all three (CodecMakerConfig at v2.40.1).
  implicit val snapshotCodec: JsonValueCodec[Snapshot] = JsonCodecMaker.make(
    CodecMakerConfig
      .withTransientNone(false)
      .withTransientEmpty(false)
      .withTransientDefault(false)
  )

  // Reads live_order_state.pending_lines. Unknown fields are skipped (the
  // library default), so a later extra field in the JSONB does not break it.
  implicit val pendingLinesCodec: JsonValueCodec[List[PendingLine]] = JsonCodecMaker.make

  def toJson(s: Snapshot): String = writeToString(s)

  def parsePendingLines(json: String): List[PendingLine] = readFromString[List[PendingLine]](json)
}