package turant.console

import java.sql.{Connection, DriverManager, PreparedStatement, ResultSet, Types}
import java.time.{Instant, OffsetDateTime, ZoneOffset}
import java.util.Properties
import scala.util.Using

/** Reads everything one snapshot needs in ONE read-only Repeatable Read
 * transaction, so all four SELECTs see the same committed batch (PostgreSQL 16,
 * "Transaction Isolation": a repeatable read transaction sees a snapshot as of
 * its first non-transaction-control statement). Under the default Read
 * Committed, each SELECT would take its own snapshot and the header could
 * come from a different batch than the lists.
 *
 * One connection per request, no pool: one request every 5 s per open page.
 */
final class SnapshotReader(jdbcUrl: String, user: String, password: String, cfg: BuilderConfig) {

  private val props: Properties = {
    val p = new Properties()
    p.setProperty("user", user)
    p.setProperty("password", password)
    // Seconds (pgjdbc "Connection Parameters"). socketTimeout defaults to 0,
    // no limit: without it a stalled database would hang the request instead
    // of failing it, and the page would never learn it is offline.
    p.setProperty("connectTimeout", "5")
    p.setProperty("loginTimeout", "5")
    p.setProperty("socketTimeout", "10")
    p.setProperty("ApplicationName", "turant-console")
    p
  }

  /** None when the store is not in the catalogue (the API answers 404). */
  def read(storeId: String): Option[SnapshotRows] =
    Using.resource(DriverManager.getConnection(jdbcUrl, props)) { conn =>
      conn.setAutoCommit(false)
      try {
        val result = readIn(conn, storeId)
        conn.commit() // read-only: ends the transaction, changes nothing
        result
      } catch {
        case e: Throwable =>
          conn.rollback()
          throw e
      }
    }

  private def readIn(conn: Connection, storeId: String): Option[SnapshotRows] = {
    // Must precede the first query of the transaction (PostgreSQL 16,
    // SET TRANSACTION). It sets the mode; it does not take the snapshot.
    Using.resource(conn.createStatement())(
      _.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))

    // 1. Store, health and the clock: the FIRST query, so its
    //    statement_timestamp() is the instant the snapshot was taken.
    //    The two current_setting columns prove the mode actually applied.
    val first = query(conn,
      """SELECT s.store_id, s.store_name,
        |       statement_timestamp()                   AS as_of,
        |       current_setting('transaction_isolation') AS iso,
        |       current_setting('transaction_read_only') AS read_only,
        |       h.open_orders, h.at_risk, h.oldest_open_breach_at, h.max_event_at
        |FROM product_catalogue.store s
        |LEFT JOIN serving.store_health h ON h.store_id = s.store_id
        |WHERE s.store_id = ?""".stripMargin,
      _.setString(1, storeId)
    ) { rs =>
      val iso = rs.getString("iso")
      val ro  = rs.getString("read_only")
      if (iso != "repeatable read" || ro != "on")
        throw new IllegalStateException(
          s"snapshot read is not consistent: transaction_isolation=$iso, transaction_read_only=$ro")
      val store  = StoreRow(rs.getString("store_id"), rs.getString("store_name"))
      val asOf   = instant(rs, "as_of").get
      val health = instant(rs, "max_event_at").map { maxEventAt =>
        HealthRow(rs.getInt("open_orders"), rs.getInt("at_risk"),
          instant(rs, "oldest_open_breach_at"), maxEventAt)
      }
      (store, asOf, health)
    }.headOption

    first.map { case (store, asOf, health) =>
      // 2. Open orders. Terminal rows stay in the table for the upsert guard
      //    but are never shown.
      val orders = query(conn,
        """SELECT order_id, stage, stage_since, picker_id, rider_id,
          |       pending_lines::text AS pending_lines, open_alert_type, open_breached_at
          |FROM serving.live_order_state
          |WHERE store_id = ? AND stage NOT IN ('handed_over', 'cancelled')""".stripMargin,
        _.setString(1, storeId)
      ) { rs =>
        OrderRow(
          order_id         = rs.getString("order_id"),
          stage            = rs.getString("stage"),
          stage_since      = instant(rs, "stage_since").get,
          picker_id        = Option(rs.getString("picker_id")),
          rider_id         = Option(rs.getString("rider_id")),
          pending_lines    = SnapshotJson.parsePendingLines(rs.getString("pending_lines")),
          open_alert_type  = Option(rs.getString("open_alert_type")),
          open_breached_at = instant(rs, "open_breached_at")
        )
      }

      // 3. Alerts: every open one, plus those resolved inside the window,
      //    measured back from max_event_at (SnapshotBuilder.resolvedCutoff).
      //    With no data yet the cutoff is null, and `resolved_at >= NULL` is
      //    never true, so only open alerts (there are none) qualify.
      val cutoff = SnapshotBuilder.resolvedCutoff(health.map(_.max_event_at), cfg)
      val alerts = query(conn,
        """SELECT alert_id, order_id, alert_type, breached_at, resolved_at, resolved_by, detail
          |FROM serving.alerts
          |WHERE store_id = ? AND (resolved_at IS NULL OR resolved_at >= ?)""".stripMargin,
        { ps =>
          ps.setString(1, storeId)
          cutoff match {
            case Some(t) => ps.setObject(2, OffsetDateTime.ofInstant(t, ZoneOffset.UTC))
            case None    => ps.setNull(2, Types.TIMESTAMP_WITH_TIMEZONE)
          }
        }
      ) { rs =>
        AlertRow(
          alert_id    = rs.getString("alert_id"),
          order_id    = rs.getString("order_id"),
          alert_type  = rs.getString("alert_type"),
          breached_at = instant(rs, "breached_at").get,
          resolved_at = instant(rs, "resolved_at"),
          resolved_by = Option(rs.getString("resolved_by")),
          detail      = rs.getString("detail")
        )
      }

      // 4. Product names for the store's SKUs (about 50 rows), joined in
      //    SnapshotBuilder. Same snapshot as the rows they name.
      val names = query(conn,
        "SELECT sku, product_name FROM product_catalogue.product_price WHERE store_id = ?",
        _.setString(1, storeId)
      )(rs => rs.getString("sku") -> rs.getString("product_name")).toMap

      SnapshotRows(store, asOf, health, orders, alerts, names)
    }
  }

  /** Runs one prepared statement and maps every row. */
  private def query[A](conn: Connection, sql: String, bind: PreparedStatement => Unit)(
    row: ResultSet => A): List[A] =
    Using.resource(conn.prepareStatement(sql)) { ps =>
      bind(ps)
      Using.resource(ps.executeQuery()) { rs =>
        val out = List.newBuilder[A]
        while (rs.next()) out += row(rs)
        out.result()
      }
    }

  /** timestamptz to Instant. pgjdbc reads timestamptz as OffsetDateTime; it
   * does not support Instant (decisions SERVE-2). SQL NULL becomes None.
   */
  private def instant(rs: ResultSet, col: String): Option[Instant] =
    Option(rs.getObject(col, classOf[OffsetDateTime])).map(_.toInstant)
}