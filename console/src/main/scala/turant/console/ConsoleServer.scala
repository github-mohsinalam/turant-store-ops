package turant.console

import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import scala.io.{Codec, Source}

/** The console: one JSON endpoint and the page's static files.
 *
 *   GET /                                 the page
 *   GET /static/...                       console.css, console.js
 *   GET /api/stores/{store_id}/snapshot   one consistent snapshot (JSON)
 *
 * Reads only Postgres (decisions ARCH-4, CON-1) . Settings come from turant.console.*
 * system properties (build.sbt run profile).
 */
object ConsoleServer extends cask.MainRoutes {

  private def setting(key: String): String =
    sys.props.getOrElse(s"turant.console.$key",
      throw new IllegalArgumentException(s"missing system property turant.console.$key"))

  private val builderConfig = BuilderConfig(
    staleAfterS    = sys.props.get("turant.console.staleAfterS").map(_.toInt).getOrElse(30),
    resolvedWindow = Duration.ofMinutes(
      sys.props.get("turant.console.resolvedWindowMin").map(_.toLong).getOrElse(15L))
  )

  private val reader = new SnapshotReader(
    setting("jdbcUrl"), setting("jdbcUser"), setting("jdbcPassword"), builderConfig)

  // Cask defaults: port 8080 (taken by the Spark master UI, compose.yaml) and
  // debugMode on, which puts error details in the response body.
  override def port: Int = setting("port").toInt
  // Bind address. localhost by default; the local run profile sets 0.0.0.0,
  // because under WSL2 a Windows browser could not reach the loopback-only
  // socket (observed: the JVM bound [::ffff:127.0.0.1], connection refused).
  override def host: String = sys.props.getOrElse("turant.console.host", "localhost")
  override def debugMode: Boolean = false

  private val indexHtml: String =
    Source.fromResource("static/index.html")(Codec.UTF8).mkString

  private val noStore = "Cache-Control" -> "no-store" // always fetch a fresh snapshot

  @cask.get("/")
  def index(): cask.Response[String] =
    cask.Response(indexHtml, 200, Seq("Content-Type" -> "text/html; charset=utf-8", noStore))

  // Serves resources under static/ in the jar: /static/console.css maps to
  // console/src/main/resources/static/console.css.
  @cask.staticResources("/static")
  def staticFiles(): String = "static"

  @cask.get("/api/stores/:storeId/snapshot")
  def snapshot(storeId: String): cask.Response[String] = {
    val json = Seq("Content-Type" -> "application/json; charset=utf-8", noStore)
    try {
      reader.read(storeId) match {
        case None =>
          cask.Response(s"""{"error":"unknown store"}""", 404, json)
        case Some(rows) =>
          val snap = SnapshotBuilder.build(rows, builderConfig)
          checkConsistency(snap)
          logFirstServed(snap)
          cask.Response(SnapshotJson.toJson(snap), 200, json)
      }
    } catch {
      case e: Exception =>
        // The page treats any non-200 as offline; the reason goes to the log only.
        System.err.println(s"[console] snapshot $storeId failed: $e")
        cask.Response("""{"error":"snapshot unavailable"}""", 500, json)
    }
  }

  // ---- checks (exit criteria; cheap, so always on) ----

  /** The header counts come from store_health, the lists from
   * live_order_state, both read in one database snapshot. They must agree;
   * a mismatch would mean the read was not consistent.
   */
  private def checkConsistency(s: Snapshot): Unit = {
    val listedAtRisk = s.orders.count(_.alert_type.nonEmpty)
    if (s.header.open_orders != s.orders.size || s.header.at_risk != listedAtRisk)
      System.err.println(
        s"[console] WARN header/list mismatch: header open=${s.header.open_orders} " +
          s"at_risk=${s.header.at_risk}, lists open=${s.orders.size} at_risk=$listedAtRisk")
  }

  private val served = ConcurrentHashMap.newKeySet[String]()

  /** One line the first time each open alert is served: breach to served.
   * as_of (wall clock) minus breached_at (event time) is valid only without
   * clock skew, as in the pipeline's breach-to-row measurement (decisions TIME-1).
   * The browser's render time and the wait of up to one refresh period come
   * on top.
   */
  private def logFirstServed(s: Snapshot): Unit =
    s.open_alerts.foreach { a =>
      if (served.add(a.alert_id)) {
        val ms = Duration.between(a.breached_at, s.freshness.as_of).toMillis
        println(f"[console] first served ${a.alert_id} breached_at=${a.breached_at} " +
          f"as_of=${s.freshness.as_of} breach_to_served_s=${ms / 1000.0}%.1f")
      }
    }

  initialize()
}