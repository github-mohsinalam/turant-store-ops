package turant.pipeline

import org.apache.spark.sql.Encoders
import org.apache.spark.sql.functions.{col, explode, from_json}
import turant.events.OrderEvent

/** Build step 4 check: the Spark schema derived from the shared case classes,
 * and whether Spark's JSON reader parses the agreed wire format with it.
 *
 * Proves:
 *   - the schema comes from turant.events.OrderEvent with no hand-written
 *     StructType (handoff D4: one definition, two consumers)
 *   - payload.lines is an array of structs
 *   - the decimal width Spark derives for a Scala BigDecimal (choice F)
 *   - ISO-8601 UTC timestamps with milliseconds parse with Spark's default
 *     JSON timestamp handling (choice E)
 *
 * Does NOT prove: anything about Kafka. The two samples are hand-written
 * strings in the agreed shape; the simulator produces real ones in step 5.
 */
object EventSchemaDemo {

  // The two examples from the step-4 design, verbatim in shape.
  private val orderReceived =
    """{"event_id":"6f1c2a9e-1b4d-4d7a-9a51-2f0c8e7b3d10","event_type":"order_received",
      |"order_id":"ord_01JAXR3K8Q7ZV4F2M9NBQX8C","store_id":"DEL-07",
      |"event_ts":"2026-10-07T19:04:12.300Z","receive_ts":"2026-10-07T19:04:12.410Z",
      |"payload":{"lines":[{"line_id":"L1","sku":"SKU-MILK-1L","qty":2},
      |{"line_id":"L2","sku":"SKU-BREAD-WW","qty":1}],
      |"checkout_ts":"2026-10-07T19:04:05.100Z","order_value":218.00,
      |"delivery_distance_km":2.4}}""".stripMargin.replace("\n", "")

  private val linePicked =
    """{"event_id":"0b7d4e21-5c3a-4f8e-9d12-7a6b5c4d3e2f","event_type":"line_picked",
      |"order_id":"ord_01JAXR3K8Q7ZV4F2M9NBQX8C","store_id":"DEL-07",
      |"event_ts":"2026-10-07T19:06:02.000Z","receive_ts":"2026-10-07T19:06:02.120Z",
      |"payload":{"line_id":"L1"}}""".stripMargin.replace("\n", "")

  def main(args: Array[String]): Unit = {
    // Derived from the case class. No SparkSession needed for this part.
    val schema = Encoders.product[OrderEvent].schema
    println("[demo] schema derived from turant.events.OrderEvent:")
    println(schema.treeString)

    val spark = TurantSpark.session("EventSchemaDemo")
    import spark.implicits._

    println(s"[demo] session time zone = ${spark.conf.get("spark.sql.session.timeZone")}")
    println("[demo] (show() renders timestamps in this zone; the stored instant is unchanged)")

    // Exactly what the bronze-to-silver parse will do in Stage 1: JSON text in a
    // `value` column, parsed against the derived schema. A field that fails to
    // parse comes back null, so a null below is the failure signal.
    val events = Seq(orderReceived, linePicked).toDF("value")
      .select(from_json(col("value"), schema).as("e"))
      .select("e.*")

    println("[demo] envelope + selected payload fields:")
    events
      .select(
        col("event_type"), col("event_ts"), col("receive_ts"),
        col("payload.checkout_ts"), col("payload.order_value"),
        col("payload.delivery_distance_km"), col("payload.line_id"))
      .show(truncate = false)

    println("[demo] order_received exploded to one row per line:")
    events
      .where(col("event_type") === "order_received")
      .select(col("order_id"), explode(col("payload.lines")).as("line"))
      .select(col("order_id"), col("line.*"))
      .show(truncate = false)

    spark.stop()
  }
}