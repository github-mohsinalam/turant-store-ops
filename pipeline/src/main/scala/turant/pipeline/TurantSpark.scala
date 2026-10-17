package turant.pipeline

import org.apache.spark.sql.SparkSession

/** The single place a SparkSession is built .
  *
  * What is deliberately absent: `.master(...)`. The master comes from
  * `spark-submit --master` on a cluster, or from `-Dspark.master` in the
  * local `sbt run` profile. Code that sets it cannot be submitted anywhere else.
  *
  * Delta's two settings are set here because Delta is a hard dependency of
  * every job in this pipeline, in every environment. They are not
  * environment-specific, so they do not belong in per-environment config.
  */
object TurantSpark {

  def session(appName: String): SparkSession =
    SparkSession
      .builder()
      .appName(appName)
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .getOrCreate()
}

/** Environment-specific settings, read from Spark configuration.
  *
  * Keys use the `spark.turant.` prefix so they survive `spark-submit --conf`
  * and are picked up from `-D` system properties in the local profile.
  */
final case class Settings(storageRoot: String, kafkaBootstrap: String) {
  /** Every table and checkpoint path is built from the storage root. */
  def path(relative: String): String = s"${storageRoot.stripSuffix("/")}/$relative"
}

object Settings {
  val StorageRootKey    = "spark.turant.storageRoot"
  // Differs by profile: localhost:9092 from WSL, kafka:29092 from a container
  // (compose.yaml, "Network contract").
  val KafkaBootstrapKey = "spark.turant.kafkaBootstrap"

  def from(spark: SparkSession): Settings = {
    val conf = spark.sparkContext.getConf
    def required(key: String): String = conf.getOption(key).getOrElse(
      throw new IllegalArgumentException(
        s"$key is not set. Pass --conf $key=<value> to spark-submit, " +
          "or run through `sbt pipeline/run`, which sets it for the local profile."
      )
    )
    Settings(required(StorageRootKey), required(KafkaBootstrapKey))
  }
}