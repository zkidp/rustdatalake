package io.rustdatalake.fraud

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit
import org.apache.spark.sql.{DataFrame, Dataset, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout, OutputMode, StreamingQuery, Trigger}
import org.apache.spark.sql.types._
import org.slf4j.LoggerFactory

object FraudStreamingApp {
  private val log = LoggerFactory.getLogger(getClass)

  private val TxnSchema: StructType = StructType(Seq(
    StructField("txn_id", LongType, nullable = false),
    StructField("event_time", LongType, nullable = false),
    StructField("account_id", LongType, nullable = false),
    StructField("merchant_id", LongType, nullable = false),
    StructField("category", StringType, nullable = true),
    StructField("amount_cents", LongType, nullable = false),
    StructField("city_id", LongType, nullable = false),
    StructField("device_id", LongType, nullable = false),
    StructField("channel", StringType, nullable = true)
  ))

  private val DecisionSchema: StructType = StructType(Seq(
    StructField("txn_id", LongType, nullable = false),
    StructField("event_time", LongType, nullable = false),
    StructField("account_id", LongType, nullable = false),
    StructField("decision", StringType, nullable = true),
    StructField("rules", ArrayType(StringType), nullable = true),
    StructField("score", DoubleType, nullable = true),
    StructField("decided_at", LongType, nullable = false)
  ))

  private val TransferSchema: StructType = StructType(Seq(
    StructField("transfer_id", LongType, nullable = false),
    StructField("event_time", LongType, nullable = false),
    StructField("from_account", LongType, nullable = false),
    StructField("to_account", LongType, nullable = false),
    StructField("from_bank", LongType, nullable = false),
    StructField("to_bank", LongType, nullable = false),
    StructField("amount_cents", LongType, nullable = false),
    StructField("currency", StringType, nullable = true),
    StructField("payment_format", StringType, nullable = true)
  ))

  private def env(name: String, default: String): String =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty).getOrElse(default)

  private def envOpt(name: String): Option[String] =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty)

  private def envLong(name: String, default: Long): Long =
    envOpt(name).map(_.toLong).getOrElse(default)

  def main(args: Array[String]): Unit = {
    val group = env("RDL_FRAUD_GROUP", "j-default")
    val workload = env("RDL_FRAUD_WORKLOAD", "w1").toLowerCase
    val broker = env("RDL_FRAUD_BROKER", "broker:29092")
    val redisHost = env("RDL_FRAUD_REDIS_HOST", "redis")
    val redisPort = envLong("RDL_FRAUD_REDIS_PORT", 6379L).toInt
    val checkpointBase = env("RDL_SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints")
    val metricsDir = Paths.get(env("RDL_SPARK_METRICS_DIR", "/var/log/rdl-spark"))
    val startSignal = Paths.get(env("RDL_SPARK_START_SIGNAL", "/tmp/start-spark"))
    val sessionReady = Paths.get(env("RDL_SPARK_SESSION_READY", "/tmp/spark-session-ready"))
    val readyFile = Paths.get(env("RDL_SPARK_READY_FILE", "/tmp/spark-ready"))

    val triggerMsOpt = envOpt("RDL_SPARK_TRIGGER_MS").map(_.toLong)
    val maxOffsetsOpt = envOpt("RDL_SPARK_MAX_OFFSETS_PER_TRIGGER")
    val lakeEnabled = env("RDL_SPARK_LAKE_ENABLED", "true").equalsIgnoreCase("true")
    val lakeTriggerSecs = envLong("RDL_SPARK_LAKE_TRIGGER_SECS", 10L)

    val thresholds = AlertThresholds(
      fanInMinSenders = envLong("RDL_FRAUD_FAN_IN_MIN_SENDERS", 10L),
      fanOutMinReceivers = envLong("RDL_FRAUD_FAN_OUT_MIN_RECEIVERS", 10L),
      structuringMinCents = envLong("RDL_FRAUD_STRUCTURING_MIN_CENTS", 900000L),
      structuringMaxCents = envLong("RDL_FRAUD_STRUCTURING_MAX_CENTS", 1000000L),
      structuringMinCount = envLong("RDL_FRAUD_STRUCTURING_MIN_COUNT", 3L)
    )

    log.info(
      "Starting FraudStreamingApp group={} workload={} broker={} redis={}:{} triggerMs={} maxOffsets={} lake={}",
      group, workload, broker, redisHost, Int.box(redisPort), triggerMsOpt, maxOffsetsOpt, Boolean.box(lakeEnabled)
    )

    val spark = SparkSession.builder()
      .appName(s"rdl-fraud-$group-$workload")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    val listener = new MetricsListener(group, workload, metricsDir, redisHost, redisPort)
    spark.streams.addListener(listener)

    try {
      if (lakeEnabled) {
        initIcebergTables(spark, workload)
      }

      // Initialize engine-reported late counter to 0 so Redis always has the key.
      RedisSink.setString(redisHost, redisPort, Contract.lateDroppedKey(workload), "0", Contract.TtlW1DaySecs)

      writeMarker(sessionReady, "session-ready\n")
      log.info("SparkSession ready; waiting for start signal at {}", startSignal)
      waitForFile(startSignal)
      log.info("Start signal received; launching streaming queries for workload={}", workload)

      val queries: Seq[StreamingQuery] = workload match {
        case "w1" =>
          startW1(spark, broker, redisHost, redisPort, checkpointBase, triggerMsOpt, maxOffsetsOpt, lakeEnabled, lakeTriggerSecs)
        case "w2" =>
          startW2(spark, broker, redisHost, redisPort, checkpointBase, triggerMsOpt, maxOffsetsOpt, lakeEnabled, lakeTriggerSecs, thresholds)
        case other =>
          throw new IllegalArgumentException(s"Unsupported RDL_FRAUD_WORKLOAD: $other")
      }

      waitForQueriesInitialized(queries)
      writeMarker(readyFile, "ready\n")
      log.info("All {} streaming queries initialized and active", queries.size)

      spark.streams.awaitAnyTermination()

      // If any query ended with an exception, surface it as a non-zero exit.
      queries.foreach { q =>
        q.exception.foreach { ex =>
          log.error("Query {} failed: {}", q.name, ex.getMessage, ex)
          throw ex
        }
      }
    } finally {
      listener.close()
      AlertProducer.closeAll()
      RedisSink.closeAll()
      spark.stop()
    }
  }

  private def initIcebergTables(spark: SparkSession, workload: String): Unit = {
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hms.fraud")
    if (workload == "w1") {
      spark.sql(
        """CREATE TABLE IF NOT EXISTS hms.fraud.txn (
          |  txn_id BIGINT,
          |  event_time BIGINT,
          |  account_id BIGINT,
          |  merchant_id BIGINT,
          |  category STRING,
          |  amount_cents BIGINT,
          |  city_id BIGINT,
          |  device_id BIGINT,
          |  channel STRING
          |) USING iceberg""".stripMargin
      )
      spark.sql(
        """CREATE TABLE IF NOT EXISTS hms.fraud.decisions (
          |  txn_id BIGINT,
          |  event_time BIGINT,
          |  account_id BIGINT,
          |  decision STRING,
          |  rules ARRAY<STRING>,
          |  score DOUBLE,
          |  decided_at BIGINT
          |) USING iceberg""".stripMargin
      )
    } else if (workload == "w2") {
      spark.sql(
        """CREATE TABLE IF NOT EXISTS hms.fraud.transfer (
          |  transfer_id BIGINT,
          |  event_time BIGINT,
          |  from_account BIGINT,
          |  to_account BIGINT,
          |  from_bank BIGINT,
          |  to_bank BIGINT,
          |  amount_cents BIGINT,
          |  currency STRING,
          |  payment_format STRING
          |) USING iceberg""".stripMargin
      )
    }
    log.info("Iceberg tables initialized in catalog hms.fraud for workload={}", workload)
  }

  private def readKafka(
    spark: SparkSession,
    broker: String,
    topic: String,
    maxOffsetsOpt: Option[String]
  ): DataFrame = {
    var reader = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", broker)
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .option("failOnDataLoss", "false")
    maxOffsetsOpt.foreach { v =>
      reader = reader.option("maxOffsetsPerTrigger", v)
    }
    reader.load()
  }

  private def applyTrigger[T](
    writer: org.apache.spark.sql.streaming.DataStreamWriter[T],
    triggerMsOpt: Option[Long]
  ): org.apache.spark.sql.streaming.DataStreamWriter[T] =
    triggerMsOpt match {
      case Some(ms) => writer.trigger(Trigger.ProcessingTime(ms, TimeUnit.MILLISECONDS))
      case None     => writer // Spark default trigger
    }

  private def startW1(
    spark: SparkSession,
    broker: String,
    redisHost: String,
    redisPort: Int,
    checkpointBase: String,
    triggerMsOpt: Option[Long],
    maxOffsetsOpt: Option[String],
    lakeEnabled: Boolean,
    lakeTriggerSecs: Long
  ): Seq[StreamingQuery] = {
    import spark.implicits._

    def parsedTxnStream(): DataFrame =
      readKafka(spark, broker, Contract.TopicTxn, maxOffsetsOpt)
        .select(from_json(col("value").cast(StringType), TxnSchema).alias("d"))
        .select("d.*")
        .where(col("txn_id").isNotNull && col("event_time").isNotNull && col("account_id").isNotNull)
        .withColumn("event_ts", timestamp_millis(col("event_time")))

    // Query 1: w1_bucket (10s event-time buckets, update mode -> Redis pipelined SET EX 4200)
    val w1Buckets = parsedTxnStream()
      .withWatermark("event_ts", "2 seconds")
      .groupBy(col("account_id"), window(col("event_ts"), "10 seconds"))
      .agg(
        count(lit(1)).alias("cnt"),
        sum(col("amount_cents")).cast(LongType).alias("sum_cents"),
        max(col("amount_cents")).alias("max_cents"),
        sum(when(col("amount_cents") <= Contract.SmallAmountCents, lit(1L)).otherwise(lit(0L)))
          .cast(LongType)
          .alias("small_cnt"),
        max(col("event_time")).alias("last_event_time"),
        max(struct(col("event_time"), col("txn_id"), col("city_id")))
          .getField("city_id")
          .alias("last_city_id")
      )
      .select(
        col("account_id"),
        unix_millis(col("window.start")).alias("bucket_start"),
        col("cnt"),
        col("sum_cents"),
        col("max_cents"),
        col("small_cnt"),
        col("last_event_time"),
        col("last_city_id")
      )

    val qBucketWriter = applyTrigger(
      w1Buckets.writeStream
        .queryName("w1_bucket")
        .outputMode(OutputMode.Update())
        .option("checkpointLocation", s"$checkpointBase/w1_bucket")
        .foreachBatch { (batchDf: DataFrame, _: Long) =>
          val rHost = redisHost
          val rPort = redisPort
          batchDf.foreachPartition { (iter: Iterator[Row]) =>
            val entries = iter.map { r =>
              val accountId = r.getLong(0)
              val bucketStart = r.getLong(1)
              val key = Contract.w1BucketKey(accountId, bucketStart)
              val json = Contract.w1BucketJson(
                accountId = accountId,
                bucketStart = bucketStart,
                cnt = r.getLong(2),
                sumCents = r.getLong(3),
                maxCents = r.getLong(4),
                smallCnt = r.getLong(5),
                lastEventTime = r.getLong(6),
                lastCityId = r.getLong(7)
              )
              (key, json, Contract.TtlW1BucketSecs)
            }
            RedisSink.writeBatch(rHost, rPort, entries)
          }
        },
      triggerMsOpt
    )
    val qBucket = qBucketWriter.start()

    // Query 2: w1_day_merchants (exact distinct merchants per (account_id, day) via flatMapGroupsWithState)
    val w1DayInput = parsedTxnStream()
      .withWatermark("event_ts", "2 seconds")
      .select(
        col("account_id"),
        (col("event_time") - pmod(col("event_time"), lit(Contract.DayMs))).alias("day"),
        col("merchant_id"),
        col("event_ts")
      )
      .as[W1DayInput]

    val w1DayDs = w1DayInput
      .groupByKey(r => (r.account_id, r.day))
      .flatMapGroupsWithState[W1DayState, W1DayOutput](
        OutputMode.Update(),
        GroupStateTimeout.EventTimeTimeout()
      ) { (key: (Long, Long), values: Iterator[W1DayInput], state: GroupState[W1DayState]) =>
        if (state.hasTimedOut) {
          state.remove()
          Iterator.empty
        } else if (!values.hasNext) {
          Iterator.empty
        } else {
          val (accountId, day) = key
          val prev = if (state.exists) Some(state.get) else None
          val next = Contract.updateW1Day(prev, values.map(_.merchant_id))
          state.update(next)
          val wm = state.getCurrentWatermarkMs()
          val timeout = math.max(day + 2L * Contract.DayMs, if (wm > 0L) wm + Contract.DayMs else day + 2L * Contract.DayMs)
          state.setTimeoutTimestamp(timeout)
          Iterator.single(W1DayOutput(accountId, day, next.merchants.length.toLong))
        }
      }

    val qDayWriter = applyTrigger(
      w1DayDs.writeStream
        .queryName("w1_day_merchants")
        .outputMode(OutputMode.Update())
        .option("checkpointLocation", s"$checkpointBase/w1_day_merchants")
        .foreachBatch { (batchDs: Dataset[W1DayOutput], _: Long) =>
          val rHost = redisHost
          val rPort = redisPort
          batchDs.foreachPartition { (iter: Iterator[W1DayOutput]) =>
            val entries = iter.map { r =>
              (
                Contract.w1DayKey(r.account_id, r.day),
                Contract.w1DayJson(r.account_id, r.day, r.distinct_merchants),
                Contract.TtlW1DaySecs
              )
            }
            RedisSink.writeBatch(rHost, rPort, entries)
          }
        },
      triggerMsOpt
    )
    val qDay = qDayWriter.start()

    val lakeQueries: Seq[StreamingQuery] =
      if (!lakeEnabled) Seq.empty
      else {
        val qLakeTxn = readKafka(spark, broker, Contract.TopicTxn, None)
          .select(from_json(col("value").cast(StringType), TxnSchema).alias("d"))
          .select("d.*")
          .where(col("txn_id").isNotNull)
          .writeStream
          .queryName("lake_txn")
          .format("iceberg")
          .outputMode("append")
          .trigger(Trigger.ProcessingTime(lakeTriggerSecs, TimeUnit.SECONDS))
          .option("checkpointLocation", s"$checkpointBase/lake_txn")
          .toTable("hms.fraud.txn")

        val qLakeDecisions = readKafka(spark, broker, Contract.TopicDecisions, None)
          .select(from_json(col("value").cast(StringType), DecisionSchema).alias("d"))
          .select("d.*")
          .where(col("txn_id").isNotNull)
          .writeStream
          .queryName("lake_decisions")
          .format("iceberg")
          .outputMode("append")
          .trigger(Trigger.ProcessingTime(lakeTriggerSecs, TimeUnit.SECONDS))
          .option("checkpointLocation", s"$checkpointBase/lake_decisions")
          .toTable("hms.fraud.decisions")

        Seq(qLakeTxn, qLakeDecisions)
      }

    Seq(qBucket, qDay) ++ lakeQueries
  }

  private def startW2(
    spark: SparkSession,
    broker: String,
    redisHost: String,
    redisPort: Int,
    checkpointBase: String,
    triggerMsOpt: Option[Long],
    maxOffsetsOpt: Option[String],
    lakeEnabled: Boolean,
    lakeTriggerSecs: Long,
    thresholds: AlertThresholds
  ): Seq[StreamingQuery] = {
    import spark.implicits._

    def parsedTransferStream(): DataFrame =
      readKafka(spark, broker, Contract.TopicTransfer, maxOffsetsOpt)
        .select(
          col("offset"),
          from_json(col("value").cast(StringType), TransferSchema).alias("d")
        )
        .select(col("offset"), col("d.*"))
        .where(col("transfer_id").isNotNull && col("event_time").isNotNull)
        .withColumn("event_ts", timestamp_millis(col("event_time")))

    // Query 1: w2_bucket (1-hour buckets for both from_account and to_account -> Redis EX 90000)
    val expandedBuckets = parsedTransferStream()
      .select(
        col("event_ts"),
        explode(
          array(
            struct(
              col("from_account").alias("account_id"),
              lit(1L).alias("out_cnt"),
              col("amount_cents").alias("out_cents"),
              lit(0L).alias("in_cnt"),
              lit(0L).alias("in_cents")
            ),
            struct(
              col("to_account").alias("account_id"),
              lit(0L).alias("out_cnt"),
              lit(0L).alias("out_cents"),
              lit(1L).alias("in_cnt"),
              col("amount_cents").alias("in_cents")
            )
          )
        ).alias("side")
      )
      .select(
        col("event_ts"),
        col("side.account_id").alias("account_id"),
        col("side.out_cnt").alias("out_cnt"),
        col("side.out_cents").alias("out_cents"),
        col("side.in_cnt").alias("in_cnt"),
        col("side.in_cents").alias("in_cents")
      )

    val w2Buckets = expandedBuckets
      .withWatermark("event_ts", "2 seconds")
      .groupBy(col("account_id"), window(col("event_ts"), "1 hour"))
      .agg(
        sum(col("out_cnt")).cast(LongType).alias("out_cnt"),
        sum(col("out_cents")).cast(LongType).alias("out_cents"),
        sum(col("in_cnt")).cast(LongType).alias("in_cnt"),
        sum(col("in_cents")).cast(LongType).alias("in_cents")
      )
      .select(
        col("account_id"),
        unix_millis(col("window.start")).alias("hour_start"),
        col("out_cnt"),
        col("out_cents"),
        col("in_cnt"),
        col("in_cents")
      )

    val qBucketWriter = applyTrigger(
      w2Buckets.writeStream
        .queryName("w2_bucket")
        .outputMode(OutputMode.Update())
        .option("checkpointLocation", s"$checkpointBase/w2_bucket")
        .foreachBatch { (batchDf: DataFrame, _: Long) =>
          val rHost = redisHost
          val rPort = redisPort
          batchDf.foreachPartition { (iter: Iterator[Row]) =>
            val entries = iter.map { r =>
              val accountId = r.getLong(0)
              val hourStart = r.getLong(1)
              val key = Contract.w2BucketKey(accountId, hourStart)
              val json = Contract.w2BucketJson(
                accountId = accountId,
                hourStart = hourStart,
                outCnt = r.getLong(2),
                outCents = r.getLong(3),
                inCnt = r.getLong(4),
                inCents = r.getLong(5)
              )
              (key, json, Contract.TtlW2BucketSecs)
            }
            RedisSink.writeBatch(rHost, rPort, entries)
          }
        },
      triggerMsOpt
    )
    val qBucket = qBucketWriter.start()

    // Query 2: w2_day_counterparties + exact-once offset-ordered alerts in one stateful operator
    val expandedDayEvents = parsedTransferStream()
      .withColumn("day", col("event_time") - pmod(col("event_time"), lit(Contract.DayMs)))
      .select(
        col("day"),
        col("amount_cents"),
        col("event_time"),
        col("transfer_id"),
        col("offset"),
        col("event_ts"),
        explode(
          array(
            struct(
              col("from_account").alias("account_id"),
              lit(Contract.DirOut).alias("dir"),
              col("to_account").alias("counterparty")
            ),
            struct(
              col("to_account").alias("account_id"),
              lit(Contract.DirIn).alias("dir"),
              col("from_account").alias("counterparty")
            )
          )
        ).alias("side")
      )
      .select(
        col("side.account_id").alias("account_id"),
        col("day"),
        col("side.dir").alias("dir"),
        col("side.counterparty").alias("counterparty"),
        col("amount_cents"),
        col("event_time"),
        col("transfer_id"),
        col("offset"),
        col("event_ts")
      )
      .withWatermark("event_ts", "2 seconds")
      .as[W2DirEvent]

    val th = thresholds
    val w2DayAndAlerts = expandedDayEvents
      .groupByKey(r => (r.account_id, r.day))
      .flatMapGroupsWithState[W2DayState, W2DayOutput](
        OutputMode.Update(),
        GroupStateTimeout.EventTimeTimeout()
      ) { (key: (Long, Long), values: Iterator[W2DirEvent], state: GroupState[W2DayState]) =>
        if (state.hasTimedOut) {
          state.remove()
          Iterator.empty
        } else if (!values.hasNext) {
          Iterator.empty
        } else {
          val (accountId, day) = key
          val prev = if (state.exists) Some(state.get) else None
          val (nextState, outputs) = Contract.updateW2Day(accountId, day, prev, values.toSeq, th)
          state.update(nextState)
          val wm = state.getCurrentWatermarkMs()
          val timeout = math.max(day + 2L * Contract.DayMs, if (wm > 0L) wm + Contract.DayMs else day + 2L * Contract.DayMs)
          state.setTimeoutTimestamp(timeout)
          outputs.iterator
        }
      }

    val qDayAlertsWriter = applyTrigger(
      w2DayAndAlerts.writeStream
        .queryName("w2_day_alerts")
        .outputMode(OutputMode.Update())
        .option("checkpointLocation", s"$checkpointBase/w2_day_alerts")
        .foreachBatch { (batchDs: Dataset[W2DayOutput], _: Long) =>
          val rHost = redisHost
          val rPort = redisPort
          val kBroker = broker
          batchDs.foreachPartition { (iter: Iterator[W2DayOutput]) =>
            val dayEntries = scala.collection.mutable.ArrayBuffer.empty[(String, String, Long)]
            val alertEntries = scala.collection.mutable.ArrayBuffer.empty[(String, String)]
            while (iter.hasNext) {
              val r = iter.next()
              if (r.kind == "day") {
                dayEntries += (
                  (
                    Contract.w2DayKey(r.account_id, r.day),
                    Contract.w2DayJson(r.account_id, r.day, r.distinct_senders, r.distinct_receivers),
                    Contract.TtlW2DaySecs
                  )
                )
              } else if (r.kind == "alert") {
                alertEntries += (
                  (
                    r.account_id.toString,
                    Contract.alertJson(
                      r.account_id,
                      r.day,
                      r.rule,
                      r.trigger_event_time,
                      r.trigger_transfer_id
                    )
                  )
                )
              }
            }
            if (alertEntries.nonEmpty) {
              AlertProducer.sendBatch(kBroker, Contract.TopicAlerts, alertEntries.iterator)
            }
            if (dayEntries.nonEmpty) {
              RedisSink.writeBatch(rHost, rPort, dayEntries.iterator)
            }
          }
        },
      triggerMsOpt
    )
    val qDayAlerts = qDayAlertsWriter.start()

    val lakeQueries: Seq[StreamingQuery] =
      if (!lakeEnabled) Seq.empty
      else {
        val qLakeTransfer = readKafka(spark, broker, Contract.TopicTransfer, None)
          .select(from_json(col("value").cast(StringType), TransferSchema).alias("d"))
          .select("d.*")
          .where(col("transfer_id").isNotNull)
          .writeStream
          .queryName("lake_transfer")
          .format("iceberg")
          .outputMode("append")
          .trigger(Trigger.ProcessingTime(lakeTriggerSecs, TimeUnit.SECONDS))
          .option("checkpointLocation", s"$checkpointBase/lake_transfer")
          .toTable("hms.fraud.transfer")

        Seq(qLakeTransfer)
      }

    Seq(qBucket, qDayAlerts) ++ lakeQueries
  }

  private def writeMarker(path: Path, content: String): Unit = {
    Option(path.getParent).foreach(Files.createDirectories(_))
    Files.write(path, content.getBytes(StandardCharsets.UTF_8))
  }

  private def waitForFile(path: Path): Unit = {
    while (!Files.exists(path)) {
      Thread.sleep(200L)
    }
  }

  private def waitForQueriesInitialized(queries: Seq[StreamingQuery]): Unit = {
    val deadline = System.currentTimeMillis() + 120000L
    var ready = false
    while (!ready && System.currentTimeMillis() < deadline) {
      queries.foreach { q =>
        q.exception.foreach(ex => throw ex)
        if (!q.isActive) {
          throw new IllegalStateException(s"Query ${q.name} terminated before becoming ready")
        }
      }
      ready = queries.forall { q =>
        val msg = Option(q.status).map(_.message).getOrElse("")
        msg != "Initializing sources" && msg.nonEmpty
      }
      if (!ready) Thread.sleep(200L)
    }
    if (!ready) {
      throw new IllegalStateException("Timed out waiting for Spark streaming queries to initialize")
    }
  }
}
