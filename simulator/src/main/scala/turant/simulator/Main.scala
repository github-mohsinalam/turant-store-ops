package turant.simulator

import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig}
import org.apache.kafka.clients.producer.{Callback, KafkaProducer, ProducerConfig, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException
import org.apache.kafka.common.serialization.{ByteArraySerializer, StringSerializer}

import java.sql.DriverManager
import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneOffset}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}
import java.util.{Collections, Properties, Random}
import scala.util.Using

/** Background traffic for one store at a set order rate, seeded, with an
 * optional named scenario on top (decisions D3).
 *
 *   sbt "simulator/run --run-seconds=300"
 *   sbt "simulator/run --seed=7 --orders-per-minute=12"     (Ctrl+C to stop)
 *   sbt "simulator/run --scenario=stall"
 *
 * Scenarios: stall, out_of_order, late, price_change (Scenarios.All).
 */
object Main {

  private val RunIdFormat = DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)

  def main(args: Array[String]): Unit = {
    val config = SimConfig.parse(args.toIndexedSeq)

    // ---- Startup checks. Fail before anything is sent.
    val catalogue  = Catalogue.load(config) // fails on an empty catalogue
    val partitions = checkTopic(config)

    // ---- Seeds. One master seed, split into independent streams, so a
    // change in how many draws one stream makes cannot shift another. New
    // streams are only ever appended, so existing ones keep their values.
    // One PriceBook shared by both planners and the release of price changes,
    // so every order is priced as of its checkout_ts.
    val priceBook       = new PriceBook(catalogue)
    val seeds           = new Random(config.seed)
    val planner         = new OrderPlanner(catalogue, config.storeId, new Random(seeds.nextLong()), Some(priceBook))
    val arrivalRandom   = new Random(seeds.nextLong())
    val scenarioPlanner = new OrderPlanner(catalogue, config.storeId, new Random(seeds.nextLong()), Some(priceBook))

    // ---- Scenario orders: planned when they arrive, then their faults applied.
    val scenario = config.scenario.map(Scenarios.named)
    val fixedArrivals: Vector[(Long, Instant => OrderPlan)] =
      scenario.toVector.flatMap(_.orders.map { o =>
        val planIt: Instant => OrderPlan = at => Fault.applyAll(scenarioPlanner.plan(at, o.spec), o.faults)
        (o.atOffsetMs, planIt)
      })

    // ---- Arrivals: exponential gaps, i.e. a Poisson process at the set rate.
    val ratePerMs = config.ordersPerMinute / 60000.0
    val nextGapMs: () => Long = () =>
      math.max(1L, math.round(-math.log(1.0 - arrivalRandom.nextDouble()) / ratePerMs))

    // ---- Stop signals: Ctrl+C (shutdown hook) or a failed send.
    val stopRequested = new AtomicBoolean(false)
    val sendError     = new AtomicReference[Exception](null)
    val mainThread    = Thread.currentThread()
    val onShutdown: Runnable = () => {
      stopRequested.set(true)
      mainThread.join(15000L) // let main finish the manifest and flush Kafka
    }
    Runtime.getRuntime.addShutdownHook(new Thread(onShutdown, "simulator-shutdown"))

    val start = WallTime.now()  // current Instant truncated to milliseconds
    val runId = s"${RunIdFormat.format(start)}-seed${config.seed}"

    // ---- Scenario price changes: known before the run, released at their offsets.
    val priceAtStart = catalogue.map(i => i.sku -> i.price).toMap
    val priceChanges: Vector[Emission] = scenario.toVector.flatMap(_.priceChanges.map { c =>
      val base = priceAtStart.getOrElse(c.sku, throw new IllegalArgumentException(s"scenario SKU ${c.sku} not in catalogue"))
      PriceChange(c.sku, config.storeId, (base * c.factor).setScale(2, BigDecimal.RoundingMode.HALF_UP),
        start.plusMillis(c.atOffsetMs))
    })
    var priceChangesApplied = 0

    Using.resource(Manifest.create(config.runsDir, runId)) { manifest =>
      Using.resource(newProducer(config, runId)) { producer =>
        Using.resource(DriverManager.getConnection(config.jdbcUrl, config.jdbcUser, config.jdbcPassword)) { db =>
          val updatePrice = db.prepareStatement(
            "UPDATE product_catalogue.product_price SET price = ? WHERE sku = ? AND store_id = ?")

          val onSent: Callback = (_: RecordMetadata, e: Exception) =>
            if (e != null) sendError.compareAndSet(null, e)

          // receive_ts is stamped here, at release (decisions D3).
          val release: (Emission, Instant) => Unit = (emission, at) =>
            emission match {
              case e: EventEmission =>
                val event = e.draft.received(at)
                producer.send(new ProducerRecord[String, Array[Byte]](config.topic, event.order_id,
                  EventJson.toBytes(event)), onSent)

              case c: PriceChange =>
                val old = priceBook.current(c.sku)
                updatePrice.setBigDecimal(1, c.newPrice.bigDecimal)
                updatePrice.setString(2, c.sku)
                updatePrice.setString(3, c.storeId)
                val rows = updatePrice.executeUpdate() // autocommit: committed on return
                require(rows == 1, s"price UPDATE for ${c.sku} at ${c.storeId} touched $rows rows")
                priceBook.record(c.sku, at, c.newPrice)
                manifest.priceChanged(c, old, at)
                priceChangesApplied += 1
                println(s"price   ${c.sku} $old -> ${c.newPrice} at $at")
            }

          val onPlanned: OrderPlan => Unit = plan => {
            manifest.orderPlanned(plan)
            val faults = plan.faults.map(f => s" [${f.name} ${f.params.getOrElse("gap", f.params.getOrElse("mode", ""))}]").mkString
            println(f"planned ${plan.orderId} ${plan.outcome}%-9s ${plan.emissions.size}%2d events, received ${plan.receivedAt}$faults")
          }

          // --run-seconds wins; otherwise a scenario runs for its own duration.
          val stopAt = config.runSeconds.map(s => start.plusSeconds(s))
            .orElse(scenario.map(s => start.plusMillis(s.durationMs)))
          manifest.runStarted(Manifest.RunStarted("run_started", runId, start, config.seed,
            config.ordersPerMinute, config.runSeconds, config.scenario, config.storeId, config.topic, catalogue.size))

          println(s"run $runId: ${catalogue.size} SKUs, topic ${config.topic} ($partitions partitions), " +
            s"${config.ordersPerMinute} orders/min, " +
            scenario.fold("no scenario")(s => s"scenario ${s.name} (${s.orders.size} orders)") + ", " +
            stopAt.fold("until Ctrl+C")(t => s"until $t"))
          println(s"manifest: ${manifest.path.toAbsolutePath}")

          val scheduler = new Scheduler(WallTime, planner.plan(_), nextGapMs, release, onPlanned, fixedArrivals,
            priceChanges)
          val run       = scheduler.run(start, stopAt, () => stopRequested.get() || sendError.get() != null)
          // The manifest and the console count events (what is on the topic), not price changes.
          val result    = run.copy(emissionsReleased = run.emissionsReleased - priceChangesApplied)

          producer.flush() // every released event acknowledged (or failed) before we report
          val reason =
            if (sendError.get() != null) "send_failed"
            else if (stopRequested.get()) "stop_requested"
            else if (config.runSeconds.isDefined) "run_seconds"
            else "scenario_duration"
          manifest.runEnded(runId, WallTime.now(), reason, result)

          println(s"stopped ($reason): ${result.ordersPlanned} orders planned, ${result.emissionsReleased} events sent, " +
            s"${result.unreleased.size} events unreleased")
          Option(sendError.get()).foreach(e => System.err.println(s"first send failure: $e"))
        }
      }
    }
  }

  /** The topic exists and has the expected partition count .
   * Returns the partition count (decisions D1).
   */
  private def checkTopic(config: SimConfig): Int = {
    val props = new Properties()
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers)
    config.kafkaOverrides.foreach { case (k, v) => props.put(k, v) } // e.g. security settings
    Using.resource(AdminClient.create(props)) { admin =>
      val description =
        try admin.describeTopics(Collections.singletonList(config.topic))
          .allTopicNames().get(30, TimeUnit.SECONDS).get(config.topic)
        catch {
          case e: ExecutionException if e.getCause.isInstanceOf[UnknownTopicOrPartitionException] =>
            throw new IllegalStateException(s"Topic ${config.topic} does not exist at ${config.bootstrapServers}. " +
              "Auto-creation is off; kafka-init creates it (docker compose up -d).", e)
          case e: TimeoutException =>
            throw new IllegalStateException(s"No answer from Kafka at ${config.bootstrapServers} within 30 s. " +
              "Is the stack up?", e)
        }
      val n = description.partitions().size()
      require(n == config.expectedPartitions,
        s"Topic ${config.topic} has $n partitions, expected ${config.expectedPartitions} .")
      n
    }
  }

  /** Library defaults (acks=all, idempotence on) plus any --kafka.* overrides. */
  private def newProducer(config: SimConfig, runId: String): KafkaProducer[String, Array[Byte]] = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers)
    props.put(ProducerConfig.CLIENT_ID_CONFIG, s"turant-simulator-$runId")
    config.kafkaOverrides.foreach { case (k, v) => props.put(k, v) }
    new KafkaProducer[String, Array[Byte]](props, new StringSerializer, new ByteArraySerializer)
  }
}