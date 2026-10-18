package turant.simulator

import java.nio.file.{Path, Paths}

/** Everything that varies between runs or environments .
 *
 * Supplied as `--key=value` command-line arguments, defaults suit the local
 * WSL profile. Arguments, not -D properties: the simulator runs in a forked
 * JVM, and -D flags given to sbt configure sbt's JVM, not the fork.
 *
 *   sbt "simulator/run --seed=7 --orders-per-minute=12 --run-seconds=300"
 *   sbt "simulator/run --scenario=stall"      (runs for the scenario's duration)
 *
 * `--kafka.<name>=<value>` passes any producer setting straight through
 * (e.g. security settings for a managed Kafka), so moving environments needs
 * no code change.
 */
final case class SimConfig(
                            bootstrapServers: String,
                            topic: String,
                            expectedPartitions: Int,
                            jdbcUrl: String,
                            jdbcUser: String,
                            jdbcPassword: String,
                            storeId: String,
                            seed: Long,
                            ordersPerMinute: Double,
                            runSeconds: Option[Long],     // None: the scenario's duration, else until stopped (Ctrl+C)
                            scenario: Option[String],     // a name in Scenarios.All, run on top of background
                            runsDir: Path,                // one subdirectory per run, holding its manifest
                            kafkaOverrides: Map[String, String]
                          )

object SimConfig {

  val Defaults: SimConfig = SimConfig(
    bootstrapServers   = "localhost:9092",
    topic              = "order.events",
    expectedPartitions = 3,                 // handoff D1
    jdbcUrl            = "jdbc:postgresql://localhost:5433/turant",
    jdbcUser           = "turant",
    jdbcPassword       = "turant",
    storeId            = "DEL-07",
    seed               = 42L,
    ordersPerMinute    = 6.0,
    runSeconds         = None,
    scenario           = None,
    runsDir            = Paths.get("sim-runs"),
    kafkaOverrides     = Map.empty
  )

  private val KafkaPrefix = "kafka."

  /** Fails fast on anything it does not recognise: a mistyped key silently
   * ignored would run the simulator with a default the user did not intend.
   */
  def parse(args: Seq[String]): SimConfig =
    args.foldLeft(Defaults) { (c, arg) =>
      val (key, value) = arg.stripPrefix("--").split("=", 2) match {
        case Array(k, v) if arg.startsWith("--") && v.nonEmpty => (k, v)
        case _ => throw new IllegalArgumentException(s"expected --key=value, got: $arg")
      }
      key match {
        case "bootstrap-servers"   => c.copy(bootstrapServers = value)
        case "topic"               => c.copy(topic = value)
        case "expected-partitions" => c.copy(expectedPartitions = value.toInt)
        case "jdbc-url"            => c.copy(jdbcUrl = value)
        case "jdbc-user"           => c.copy(jdbcUser = value)
        case "jdbc-password"       => c.copy(jdbcPassword = value)
        case "store-id"            => c.copy(storeId = value)
        case "seed"                => c.copy(seed = value.toLong)
        case "orders-per-minute"   => c.copy(ordersPerMinute = positive(key, value.toDouble))
        case "run-seconds"         => c.copy(runSeconds = Some(positive(key, value.toLong)))
        case "scenario"            => c.copy(scenario = Some(Scenarios.named(value).name)) // fails on unknown names
        case "runs-dir"            => c.copy(runsDir = Paths.get(value))
        case k if k.startsWith(KafkaPrefix) =>
          c.copy(kafkaOverrides = c.kafkaOverrides + (k.stripPrefix(KafkaPrefix) -> value))
        case other =>
          throw new IllegalArgumentException(s"unknown setting --$other")
      }
    }

  private def positive[N](key: String, n: N)(implicit num: Numeric[N]): N = {
    require(num.gt(n, num.zero), s"--$key must be > 0, got $n")
    n
  }
}