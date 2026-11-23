package turant.pipeline.ops

import org.apache.spark.sql.SparkSession

import java.sql.{Connection, DriverManager, PreparedStatement, ResultSet, Types}
import java.time.{Instant, OffsetDateTime, ZoneOffset}
import scala.util.Using
import scala.util.control.NonFatal


/** Writes one micro-batch to the serving tables in one transaction (decisions SERVE-6).
 *  Every statement is an idempotent upsert (decisions SERVE-4), so writing the same
 * batch twice leaves the tables as one write did.
 */
object ServingWriter {

  /** Stages that end an order, as SQL literals. Constants from code, never data. */
  private val TerminalStages = Seq(Stage.HandedOver, Stage.Cancelled).map(s => s"'$s'").mkString(", ")

  /** Newer seq wins; an equal seq is a replay and is skipped. */
  private val UpsertOrder =
    """INSERT INTO serving.live_order_state AS t
      |  (order_id, store_id, stage, stage_since, picker_id, rider_id,
      |   pending_lines, open_alert_type, open_breached_at, seq)
      |VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?, ?, ?)
      |ON CONFLICT (order_id) DO UPDATE SET
      |  store_id         = EXCLUDED.store_id,
      |  stage            = EXCLUDED.stage,
      |  stage_since      = EXCLUDED.stage_since,
      |  picker_id        = EXCLUDED.picker_id,
      |  rider_id         = EXCLUDED.rider_id,
      |  pending_lines    = EXCLUDED.pending_lines,
      |  open_alert_type  = EXCLUDED.open_alert_type,
      |  open_breached_at = EXCLUDED.open_breached_at,
      |  seq              = EXCLUDED.seq
      |WHERE t.seq < EXCLUDED.seq""".stripMargin

  /** Inserted at open; the resolve fills two columns. A resolved row is final. */
  private val UpsertAlert =
    """INSERT INTO serving.alerts AS t
      |  (alert_id, order_id, store_id, alert_type, breached_at, resolved_at, resolved_by, detail)
      |VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      |ON CONFLICT (alert_id) DO UPDATE SET
      |  resolved_at = EXCLUDED.resolved_at,
      |  resolved_by = EXCLUDED.resolved_by
      |WHERE t.resolved_at IS NULL""".stripMargin

  /** Recomputed from live_order_state inside the same transaction (decisions SERVE-3),
   * so the header always agrees with the list. Runs on every batch, empty ones included.
   * written_at = now(), the transaction's start time: processing time,
   * measurement only. RETURNING hands back each row as written.
   */
  private val RecomputeHealth =
    s"""INSERT INTO serving.store_health AS t
       |  (store_id, open_orders, at_risk, oldest_open_breach_at, max_event_at, written_at)
       |SELECT store_id,
       |       count(*)              FILTER (WHERE stage NOT IN ($TerminalStages)),
       |       count(*)              FILTER (WHERE stage NOT IN ($TerminalStages) AND open_alert_type IS NOT NULL),
       |       min(open_breached_at) FILTER (WHERE stage NOT IN ($TerminalStages)),
       |       max(stage_since),
       |       now()
       |FROM serving.live_order_state
       |GROUP BY store_id
       |ON CONFLICT (store_id) DO UPDATE SET
       |  open_orders           = EXCLUDED.open_orders,
       |  at_risk               = EXCLUDED.at_risk,
       |  oldest_open_breach_at = EXCLUDED.oldest_open_breach_at,
       |  max_event_at          = EXCLUDED.max_event_at,
       |  written_at            = EXCLUDED.written_at
       |RETURNING store_id, open_orders, at_risk, oldest_open_breach_at, max_event_at, written_at""".stripMargin

  def write(db: ServingDb, rows: Seq[ServingRow]): WriteResult = {
    // A batch can hold two rows for one order: a line event that does not finish
    // picking keeps the slow_picking timer (stage_since does not move), and if that
    // deadline is already due, the timer fires after the data in the same batch.
    // Only the newest row is written to live_order_state: the guard would skip the
    // older one anyway, and one statement per order keeps the counts readable.
    // Every row's alert change is kept, in seq order within its order.
    val latest  = rows.groupBy(_.update.order_id).valuesIterator.map(_.maxBy(_.update.seq)).toVector
    val changes = rows.sortBy(r => (r.update.order_id, r.update.seq))
      .flatMap(r => r.update.alert.map(a => (r.update, a)))

    Using.resource(db.connect()) { c =>
      c.setAutoCommit(false)                               // one transaction for the whole batch
      try {
        val ordersWritten = Using.resource(c.prepareStatement(UpsertOrder)) { ps =>
          latest.map { r => bindOrder(ps, r); ps.executeUpdate() }.sum
        }
        val alertsWritten = Using.resource(c.prepareStatement(UpsertAlert)) { ps =>
          changes.map { case (u, a) => bindAlert(ps, u, a); ps.executeUpdate() }.sum
        }
        val health = Using.resource(c.prepareStatement(RecomputeHealth)) { ps =>
          Using.resource(ps.executeQuery()) { rs =>
            // Read every returned row now: the rows are gone once rs is closed.
            Iterator.continually(rs).takeWhile(_.next()).map(readHealth).toVector
          }
        }
        c.commit()
        WriteResult(WriteCounts(latest.size, ordersWritten, changes.size, alertsWritten, health.size), health)
      } catch {
        case NonFatal(e) =>
          try c.rollback() catch { case NonFatal(r) => e.addSuppressed(r) }
          throw e                                          // the query stops; the batch is replayed on restart
      }
    }
  }

  private def bindOrder(ps: PreparedStatement, r: ServingRow): Unit = {
    val u = r.update
    ps.setString(1, u.order_id)
    ps.setString(2, u.store_id)
    ps.setString(3, u.stage)
    ps.setObject(4, utc(u.stage_since_ms))
    text(ps, 5, u.picker_id)
    text(ps, 6, u.rider_id)
    ps.setString(7, r.pendingLinesJson)
    text(ps, 8, u.open_alert.map(_.alert_type))
    time(ps, 9, u.open_alert.map(_.breached_at_ms))
    ps.setLong(10, u.seq)
  }

  private def bindAlert(ps: PreparedStatement, u: OrderUpdate, a: AlertChange): Unit = {
    ps.setString(1, a.alert_id)
    ps.setString(2, u.order_id)
    ps.setString(3, u.store_id)
    ps.setString(4, a.alert_type)
    ps.setObject(5, utc(a.breached_at_ms))
    time(ps, 6, a.resolved_at_ms)
    text(ps, 7, a.resolved_by)
    ps.setString(8, a.detail)
  }

  private def readHealth(rs: ResultSet): StoreHealth = StoreHealth(
    store_id                 = rs.getString("store_id"),
    open_orders              = rs.getInt("open_orders"),
    at_risk                  = rs.getInt("at_risk"),
    oldest_open_breach_at_ms = Option(rs.getObject("oldest_open_breach_at", classOf[OffsetDateTime])).map(ms),
    max_event_at_ms          = ms(rs.getObject("max_event_at", classOf[OffsetDateTime])),
    written_at_ms            = ms(rs.getObject("written_at", classOf[OffsetDateTime])))

  /** pgjdbc maps timestamptz to OffsetDateTime, which must be UTC; Instant is not supported. */
  private def utc(ms: Long): OffsetDateTime = OffsetDateTime.ofInstant(Instant.ofEpochMilli(ms), ZoneOffset.UTC)

  /** Back to epoch ms. written_at carries microseconds; they are truncated. */
  private def ms(t: OffsetDateTime): Long = t.toInstant.toEpochMilli

  private def text(ps: PreparedStatement, i: Int, v: Option[String]): Unit = v match {
    case Some(s) => ps.setString(i, s)
    case None    => ps.setNull(i, Types.VARCHAR)
  }

  private def time(ps: PreparedStatement, i: Int, v: Option[Long]): Unit = v match {
    case Some(ms) => ps.setObject(i, utc(ms))
    case None     => ps.setNull(i, Types.TIMESTAMP_WITH_TIMEZONE)
  }
}


/**  Where the serving tables live (decisions SERVE-1, D5): JDBC URL and credentials
 * from Spark configuration. Separate from Settings so that jobs which never
 * touch serving (TopicInspectDemo, ManifestCheckDemo) need no database keys.
 */
final case class ServingDb(url: String, user: String, password: String) {
  def connect(): Connection = DriverManager.getConnection(url, user, password)

  /** A case class prints every field; keep the password out of logs. */
  override def toString: String = s"ServingDb($url, $user, ***)"
}

object ServingDb {
  val UrlKey      = "spark.turant.jdbcUrl"
  val UserKey     = "spark.turant.jdbcUser"
  val PasswordKey = "spark.turant.jdbcPassword"

  def from(spark: SparkSession): ServingDb = {
    val conf = spark.sparkContext.getConf
    def required(key: String): String = conf.getOption(key).getOrElse(
      throw new IllegalArgumentException(
        s"$key is not set. Pass --conf $key=<value> to spark-submit, " +
          "or run through `sbt pipeline/run`, which sets it for the local profile."))
    ServingDb(required(UrlKey), required(UserKey), required(PasswordKey))
  }
}

/** One output row ready for Postgres: the update, plus its pending lines as
 * JSON text built by Spark's to_json in the batch's single action (OpsQuery).
 */
final case class ServingRow(update: OrderUpdate, pendingLinesJson: String)

/** What one batch's transaction did. `*Rows` = statements run; `*Written` =
 * rows Postgres actually inserted or updated. A row skipped by a guard counts
 * 0, so a replayed batch shows ordersWritten = 0.
 */
final case class WriteCounts(orderRows: Int, ordersWritten: Int,
                             alertRows: Int, alertsWritten: Int, storesWritten: Int)

/** A store_health row as committed, times in epoch ms. Test harness reads it
 * from the trace to measure the data age the console would display.
 */
final case class StoreHealth(store_id: String, open_orders: Int, at_risk: Int,
                             oldest_open_breach_at_ms: Option[Long], max_event_at_ms: Long,
                             written_at_ms: Long)

final case class WriteResult(counts: WriteCounts, health: Seq[StoreHealth])