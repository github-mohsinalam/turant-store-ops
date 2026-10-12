package turant.pipeline

import org.apache.spark.sql.functions.{col, input_file_name, spark_partition_id}

/** Build step 1 check: the same code runs on both profiles.
  *
  * Proves, per profile:
  *   - local[*] via `sbt pipeline/run`: Provided deps are back on the run
  *     classpath, and the JDK 17 module options are in place.
  *   - cluster via spark-submit of the fat jar: Delta is bundled, and the
  *     storage root is visible to every executor and to the driver.
  *
  * Does NOT prove: the Kafka connector works (needs a topic; that is the
  * TopicInspectDemo in step 5).
  *
  * Why the cluster half is a real test of shared storage: the write is split
  * across 4 tasks, so on a 2-worker cluster both executors write data files,
  * while the Delta log is committed by the driver. If the storage root were
  * container-local, the driver's read-back would find a log pointing at files
  * it cannot see, and fail.
  */
object DeltaRoundTripDemo {

  def main(args: Array[String]): Unit = {
    val spark    = TurantSpark.session("DeltaRoundTripDemo")
    val settings = Settings.from(spark)
    val table    = settings.path("smoke/delta_round_trip")

    println(s"[demo] master      = ${spark.sparkContext.master}")
    println(s"[demo] storageRoot = ${settings.storageRoot}")
    println(s"[demo] table       = $table")

    // 1000 rows over 4 partitions; each row records the task that wrote it.
    spark
      .range(0, 1000)
      .repartition(4)
      .withColumn("written_by_partition", spark_partition_id())
      .write
      .format("delta")
      .mode("overwrite") // re-runnable: each run is a new table version
      .save(table)

    val readBack = spark.read.format("delta").load(table)

    println(s"[demo] rows read back = ${readBack.count()} (expect 1000)")
    println("[demo] rows per data file:")
    readBack
      .groupBy(input_file_name().as("file"))
      .count()
      .orderBy(col("file"))
      .show(truncate = false)

    spark.sql(s"DESCRIBE HISTORY delta.`$table`")
      .select("version", "operation", "operationMetrics")
      .show(truncate = false)

    spark.stop()
  }
}
