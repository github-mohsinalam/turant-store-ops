package turant.simulator

import java.sql.DriverManager
import scala.util.Using

/** One sellable product at the simulated store, as the catalogue holds it. */
final case class CatalogueItem(
                                sku: String,
                                productName: String,
                                category: String,
                                price: BigDecimal // INR, NUMERIC(10,2) in Postgres
                              )

/** Reads the store's product catalogue from Postgres (decisions D6).
 *
 * Used to pick real SKUs for order lines and to compute order_value at the
 * price in force at checkout. Doubles as the startup check "catalogue
 * populated" .
 */
object Catalogue {

  // ORDER BY sku matters: the planner draws SKUs with the seeded random source,
  // and a draw by index only repeats across runs if the list order does.
  // Without ORDER BY, Postgres may return rows in any order.
  private val Query =
    """SELECT sku, product_name, category, price
      |FROM product_catalogue.product_price
      |WHERE store_id = ?
      |ORDER BY sku""".stripMargin

  def load(config: SimConfig): Vector[CatalogueItem] = {
    val items =
      Using.resource(DriverManager.getConnection(config.jdbcUrl, config.jdbcUser, config.jdbcPassword)) { conn =>
        Using.resource(conn.prepareStatement(Query)) { statement =>
          statement.setString(1, config.storeId)
          Using.resource(statement.executeQuery()) { rows =>
            val out = Vector.newBuilder[CatalogueItem]
            while (rows.next()) {
              out += CatalogueItem(
                sku         = rows.getString("sku"),
                productName = rows.getString("product_name"),
                category    = rows.getString("category"),
                price       = BigDecimal(rows.getBigDecimal("price"))
              )
            }
            out.result()
          }
        }
      }

    require(items.nonEmpty,
      s"No catalogue rows for store ${config.storeId} at ${config.jdbcUrl}. " +
        "Is the stack up (docker compose up -d), and did the Postgres init script run?")
    items
  }
}