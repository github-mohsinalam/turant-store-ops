package turant.pipeline.ops

import org.apache.spark.sql.streaming.StreamingQueryListener.{
  QueryProgressEvent, QueryStartedEvent, QueryTerminatedEvent}
import org.apache.spark.sql.streaming.StreamingQueryListener
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

/** Writes the engine's progress record for every batch of one query, one file
 * per batch id (a replayed batch overwrites its own file). Runs on the driver,
 * on the listener bus thread, after the batch has finished.
 *
 * Measurement only (decisions TIME-1) : durationMs.triggerExecution is B,
 * numInputRows over time gives r, eventTime.watermark
 * shows when each deadline became due.
 */
final class ProgressRecorder(queryName: String, dir: Path) extends StreamingQueryListener {

  override def onQueryStarted(event: QueryStartedEvent): Unit = ()

  override def onQueryProgress(event: QueryProgressEvent): Unit = {
    val p = event.progress
    if (p.name == queryName)
      Files.write(dir.resolve(f"progress-${p.batchId}%08d.json"),
        (p.json + "\n").getBytes(StandardCharsets.UTF_8))
  }

  override def onQueryTerminated(event: QueryTerminatedEvent): Unit = ()
}