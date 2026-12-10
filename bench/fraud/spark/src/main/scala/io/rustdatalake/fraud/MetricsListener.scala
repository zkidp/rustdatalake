package io.rustdatalake.fraud

import java.io.{BufferedWriter, FileWriter}
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicLong
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.streaming.StreamingQueryListener._
import org.slf4j.LoggerFactory

/** Records per-micro-batch StreamingQueryProgress metrics to CSV (T35 §3) and publishes
  * cumulative watermark-dropped counts to Redis (`rdl:late_dropped:<workload>`).
  */
final class MetricsListener(
  group: String,
  workload: String,
  metricsDir: Path,
  redisHost: String,
  redisPort: Int
) extends StreamingQueryListener {

  private val log = LoggerFactory.getLogger(getClass)
  private val lock = new AnyRef
  private val lateDropped = new AtomicLong(0L)
  private val primaryQueryName: String =
    if (workload == "w2") "w2_bucket" else "w1_bucket"

  private val csvPath: Path = {
    Files.createDirectories(metricsDir)
    val ts = System.currentTimeMillis()
    metricsDir.resolve(s"spark_microbatches_${group}_${workload}_${ts}.csv")
  }

  private val writer: BufferedWriter = {
    val w = new BufferedWriter(new FileWriter(csvPath.toFile, true))
    w.write(
      "ts_ms,group,workload,query_name,batch_id,num_input_rows,input_rows_per_sec," +
        "processed_rows_per_sec,batch_duration_ms,trigger_execution_ms,add_batch_ms," +
        "get_batch_ms,commit_offsets_ms,state_rows_total,state_rows_updated," +
        "state_rows_removed,state_mem_bytes,rows_dropped_by_watermark,event_time_watermark\n"
    )
    w.flush()
    log.info("Writing Spark micro-batch progress to {}", csvPath)
    w
  }

  override def onQueryStarted(event: QueryStartedEvent): Unit = {
    log.info("Streaming query started: name={} id={}", event.name, event.id)
  }

  override def onQueryProgress(event: QueryProgressEvent): Unit = {
    val p = event.progress
    val qName = Option(p.name).getOrElse("unnamed")
    val dur = Option(p.durationMs)
    def durMs(k: String): Long =
      dur.flatMap(m => Option(m.get(k))).map(_.longValue()).getOrElse(0L)

    val ops = Option(p.stateOperators).getOrElse(Array.empty)
    var rowsTotal = 0L
    var rowsUpdated = 0L
    var rowsRemoved = 0L
    var memBytes = 0L
    var dropped = 0L
    var i = 0
    while (i < ops.length) {
      val op = ops(i)
      rowsTotal += op.numRowsTotal
      rowsUpdated += op.numRowsUpdated
      rowsRemoved += op.numRowsRemoved
      memBytes += op.memoryUsedBytes
      dropped += op.numRowsDroppedByWatermark
      i += 1
    }

    val wm = Option(p.eventTime).flatMap(m => Option(m.get("watermark"))).getOrElse("")
    val inRate = if (p.inputRowsPerSecond.isNaN || p.inputRowsPerSecond.isInfinite) 0.0 else p.inputRowsPerSecond
    val procRate = if (p.processedRowsPerSecond.isNaN || p.processedRowsPerSecond.isInfinite) 0.0 else p.processedRowsPerSecond

    val line =
      s"${System.currentTimeMillis()},$group,$workload,$qName,${p.batchId},${p.numInputRows}," +
        f"$inRate%.2f,$procRate%.2f,${p.batchDuration},${durMs("triggerExecution")}," +
        s"${durMs("addBatch")},${durMs("getBatch")},${durMs("commitOffsets")}," +
        s"$rowsTotal,$rowsUpdated,$rowsRemoved,$memBytes,$dropped,$wm\n"

    lock.synchronized {
      try {
        writer.write(line)
        writer.flush()
      } catch {
        case e: Throwable =>
          log.warn("Failed to write micro-batch metrics: {}", e.getMessage)
      }
    }

    if (qName == primaryQueryName && dropped > 0L) {
      // w2_bucket explodes every transfer into 2 rows (out + in).
      val eventsDropped = if (workload == "w2") dropped / 2L else dropped
      if (eventsDropped > 0L) {
        val total = lateDropped.addAndGet(eventsDropped)
        try {
          RedisSink.setString(
            redisHost,
            redisPort,
            Contract.lateDroppedKey(workload),
            total.toString,
            Contract.TtlW1DaySecs
          )
        } catch {
          case e: Throwable =>
            log.warn("Failed to publish late_dropped counter to Redis: {}", e.getMessage)
        }
      }
    }
  }

  override def onQueryTerminated(event: QueryTerminatedEvent): Unit = {
    if (event.exception.isDefined) {
      log.error("Streaming query terminated with error: id={} err={}", event.id, event.exception.get)
    } else {
      log.info("Streaming query terminated cleanly: id={}", event.id)
    }
  }

  def close(): Unit = lock.synchronized {
    try writer.close()
    catch { case _: Throwable => () }
  }
}
