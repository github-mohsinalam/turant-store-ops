package turant.simulator

import com.github.plokhotnyuk.jsoniter_scala.core._
import com.github.plokhotnyuk.jsoniter_scala.macros._
import turant.events.OrderEvent

import java.nio.charset.StandardCharsets
import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneOffset}

/** The wire format: OrderEvent to JSON bytes for `order.events`.
 *
 * The codec is generated at compile time from the `events` case classes, so
 * field names and nesting cannot drift from them (decisions D4). Two things are
 * pinned explicitly rather than left to library defaults:
 *
 *   - Instant: always three fraction digits with a `Z`, e.g.
 *     2026-10-07T19:04:12.300Z (step-4 choice E). The library writes
 *     "ISO-8601", which does not say whether trailing zeros are kept.
 *   - None fields are omitted (the library default), so a line_picked payload
 *     shows only line_id. Spark's from_json reads a missing field as null,
 *     the same as an explicit null.
 *
 * The exact output is pinned by EventJsonSpec.
 */
object EventJson {

  // Exactly milliseconds, always in UTC. Instants are truncated to
  // milliseconds where they are created (SimClock), so this formatter never
  // has sub-millisecond digits to drop.
  private val Millis: DateTimeFormatter =
    DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC)

  // A codec for Instant in implicit scope replaces the library's own when the
  // OrderEvent codec below is generated (jsoniter-scala README: implicit
  // codecs can be injected "for altering representation in JSON").
  implicit val instantCodec: JsonValueCodec[Instant] = new JsonValueCodec[Instant] {
    override def decodeValue(in: JsonReader, default: Instant): Instant =
      Instant.parse(in.readString(null))
    override def encodeValue(x: Instant, out: JsonWriter): Unit =
      out.writeVal(Millis.format(x))
    override val nullValue: Instant = null
  }

  implicit val orderEventCodec: JsonValueCodec[OrderEvent] = JsonCodecMaker.make

  def toBytes(event: OrderEvent): Array[Byte] = writeToArray(event)

  /** For logs and tests; Kafka gets the bytes. */
  def toJson(event: OrderEvent): String = new String(toBytes(event), StandardCharsets.UTF_8)
}