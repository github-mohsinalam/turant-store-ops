package turant.pipeline

import org.apache.spark.sql.SparkSession

/** The single place a SparkSession is built (handoff D5).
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
final case class Settings(storageRoot: String) {
  /** Every table and checkpoint path is built from the storage root. */
  def path(relative: String): String = s"${storageRoot.stripSuffix("/")}/$relative"
}

object Settings {
  val StorageRootKey = "spark.turant.storageRoot"

  def from(spark: SparkSession): Settings = {
    val conf = spark.sparkContext.getConf
    val root = conf.getOption(StorageRootKey).getOrElse(
      throw new IllegalArgumentException(
        s"$StorageRootKey is not set. Pass --conf $StorageRootKey=<path> to spark-submit, " +
          "or run through `sbt pipeline/run`, which sets it for the local profile."
      )
    )
    Settings(root)
  }
}
