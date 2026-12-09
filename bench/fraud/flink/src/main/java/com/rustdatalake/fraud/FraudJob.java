package com.rustdatalake.fraud;

import com.rustdatalake.fraud.Events.AccountDayKey;
import com.rustdatalake.fraud.Events.Alert;
import com.rustdatalake.fraud.Events.Decision;
import com.rustdatalake.fraud.Events.JsonDeserializationSchema;
import com.rustdatalake.fraud.Events.Transfer;
import com.rustdatalake.fraud.Events.TransferLeg;
import com.rustdatalake.fraud.Events.Txn;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Unified Flink 2.3.1 fraud benchmark job (T36).
 *
 * <p>Architecture:
 * <ul>
 *   <li>Sources: Kafka connector 5.1.0-2.3 reading single-partition topics from earliest offset
 *       with 2-second bounded-out-of-orderness event-time watermarks.</li>
 *   <li>Lateness gate: parallelism-1 {@link LateEventFilter} enforcing exact CONTRACT.md §4.2
 *       lateness admission and publishing {@code rdl:late_dropped:<w1|w2>}.</li>
 *   <li>Feature tables ({@code w1_bucket}, {@code w1_day_merchants}, {@code w2_bucket},
 *       {@code w2_day_counterparties}): Flink SQL (with UDAF {@link LastCityAggregateFunction}
 *       for {@code last_city_id} and exact {@code COUNT(DISTINCT ...)}) converted via
 *       {@code toChangelogStream} to full-row JSON upserts into custom Lettuce {@link RedisSink}.</li>
 *   <li>W2 alerts: DataStream {@link AlertProcessFunction} keyed by {@code (account_id, day)}
 *       emitting each {@code (account_id, day, rule)} once in strict offset order to {@code alerts}.</li>
 *   <li>Lakehouse persistence: {@link IcebergLakehouse} sinking raw {@code txn} and
 *       {@code decisions} (W1) or {@code transfer} (W2) to HMS-managed Iceberg tables on MinIO.</li>
 * </ul>
 */
public final class FraudJob {
    private FraudJob() {}

    public static void main(String[] args) throws Exception {
        JobConfig cfg = JobConfig.fromEnvAndArgs(args);
        System.out.println("Starting FraudJob: " + cfg);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        if (cfg.parallelism > 0) {
            env.setParallelism(cfg.parallelism);
        }
        if (cfg.checkpointIntervalMs > 0) {
            env.enableCheckpointing(cfg.checkpointIntervalMs);
        }
        if (cfg.bufferTimeoutMs >= 0) {
            env.setBufferTimeout(cfg.bufferTimeoutMs);
        }

        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
        if (cfg.stateTtlHours > 0) {
            tableEnv.getConfig().setIdleStateRetention(Duration.ofHours(cfg.stateTtlHours));
        }

        switch (cfg.workload) {
            case "w1" -> buildW1(env, tableEnv, cfg);
            case "w2" -> buildW2(env, tableEnv, cfg);
            default -> throw new IllegalArgumentException("Unknown workload: " + cfg.workload);
        }

        env.execute("rdl-fraud-" + cfg.workload);
    }

    private static void buildW1(
            StreamExecutionEnvironment env, StreamTableEnvironment tableEnv, JobConfig cfg) {
        KafkaSource<Txn> txnSource = KafkaSource.<Txn>builder()
                .setBootstrapServers(cfg.broker)
                .setTopics("txn")
                .setGroupId("rdl-flink-w1-txn")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new JsonDeserializationSchema<>(Txn.class))
                .setProperty("allow.auto.create.topics", "false")
                .build();

        WatermarkStrategy<Txn> txnWatermarks = WatermarkStrategy
                .<Txn>forBoundedOutOfOrderness(Duration.ofMillis(Events.LATENESS_MS))
                .withTimestampAssigner((e, ts) -> e.event_time);

        DataStream<Txn> rawTxn = env.fromSource(txnSource, txnWatermarks, "kafka-txn")
                .setParallelism(1);

        SingleOutputStreamOperator<Txn> admittedTxn = rawTxn
                .process(new LateEventFilter<>("w1", t -> t.event_time))
                .name("w1-late-filter")
                .setParallelism(1);

        RedisSink redisSink = new RedisSink(cfg.redisUrl, cfg.redisBatchSize, cfg.redisFlushIntervalMs);
        admittedTxn
                .getSideOutput(LateEventFilter.LATE_COUNT_TAG)
                .sinkTo(redisSink)
                .name("redis-w1-late")
                .setParallelism(1);

        tableEnv.createTemporarySystemFunction("LAST_CITY_BY_TIME_ID", LastCityAggregateFunction.class);
        tableEnv.createTemporaryView("txn_admitted", admittedTxn);

        // W1.1: w1_bucket (CONTRACT.md §5.1)
        Table w1BucketTable = tableEnv.sqlQuery(
                "SELECT "
                        + "  account_id, "
                        + "  event_time - MOD(event_time, CAST(10000 AS BIGINT)) AS bucket_start, "
                        + "  COUNT(*) AS cnt, "
                        + "  CAST(SUM(amount_cents) AS BIGINT) AS sum_cents, "
                        + "  MAX(amount_cents) AS max_cents, "
                        + "  COUNT(*) FILTER (WHERE amount_cents <= 100) AS small_cnt, "
                        + "  MAX(event_time) AS last_event_time, "
                        + "  LAST_CITY_BY_TIME_ID(event_time, txn_id, city_id) AS last_city_id "
                        + "FROM txn_admitted "
                        + "GROUP BY account_id, event_time - MOD(event_time, CAST(10000 AS BIGINT))");

        tableEnv.toChangelogStream(w1BucketTable)
                .filter(row -> row.getKind() == RowKind.INSERT || row.getKind() == RowKind.UPDATE_AFTER)
                .name("w1-bucket-upserts")
                .map(FraudJob::formatW1Bucket)
                .name("w1-bucket-json")
                .sinkTo(redisSink)
                .name("redis-w1-bucket");

        // W1.2: w1_day_merchants (CONTRACT.md §5.2 — exact COUNT DISTINCT)
        Table w1DayTable = tableEnv.sqlQuery(
                "SELECT "
                        + "  account_id, "
                        + "  event_time - MOD(event_time, CAST(86400000 AS BIGINT)) AS day_start, "
                        + "  COUNT(DISTINCT merchant_id) AS distinct_merchants "
                        + "FROM txn_admitted "
                        + "GROUP BY account_id, event_time - MOD(event_time, CAST(86400000 AS BIGINT))");

        tableEnv.toChangelogStream(w1DayTable)
                .filter(row -> row.getKind() == RowKind.INSERT || row.getKind() == RowKind.UPDATE_AFTER)
                .name("w1-day-upserts")
                .map(FraudJob::formatW1Day)
                .name("w1-day-json")
                .sinkTo(redisSink)
                .name("redis-w1-day");

        // Lakehouse sinks: txn + decisions -> HMS Iceberg on MinIO
        if (cfg.icebergEnabled) {
            IcebergLakehouse.attachTxnSink(cfg, rawTxn);

            KafkaSource<Decision> decisionsSource = KafkaSource.<Decision>builder()
                    .setBootstrapServers(cfg.broker)
                    .setTopics("decisions")
                    .setGroupId("rdl-flink-w1-decisions")
                    .setStartingOffsets(OffsetsInitializer.earliest())
                    .setValueOnlyDeserializer(new JsonDeserializationSchema<>(Decision.class))
                    .setProperty("allow.auto.create.topics", "false")
                    .build();

            DataStream<Decision> rawDecisions = env.fromSource(
                            decisionsSource, WatermarkStrategy.noWatermarks(), "kafka-decisions")
                    .setParallelism(1);

            IcebergLakehouse.attachDecisionsSink(cfg, rawDecisions);
        }
    }

    private static void buildW2(
            StreamExecutionEnvironment env, StreamTableEnvironment tableEnv, JobConfig cfg) {
        KafkaSource<Transfer> transferSource = KafkaSource.<Transfer>builder()
                .setBootstrapServers(cfg.broker)
                .setTopics("transfer")
                .setGroupId("rdl-flink-w2-transfer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new JsonDeserializationSchema<>(Transfer.class))
                .setProperty("allow.auto.create.topics", "false")
                .build();

        WatermarkStrategy<Transfer> transferWatermarks = WatermarkStrategy
                .<Transfer>forBoundedOutOfOrderness(Duration.ofMillis(Events.LATENESS_MS))
                .withTimestampAssigner((e, ts) -> e.event_time);

        DataStream<Transfer> rawTransfer = env.fromSource(
                        transferSource, transferWatermarks, "kafka-transfer")
                .setParallelism(1);

        SingleOutputStreamOperator<Transfer> admittedTransfer = rawTransfer
                .process(new LateEventFilter<>("w2", t -> t.event_time))
                .name("w2-late-filter")
                .setParallelism(1);

        RedisSink redisSink = new RedisSink(cfg.redisUrl, cfg.redisBatchSize, cfg.redisFlushIntervalMs);
        admittedTransfer
                .getSideOutput(LateEventFilter.LATE_COUNT_TAG)
                .sinkTo(redisSink)
                .name("redis-w2-late")
                .setParallelism(1);

        tableEnv.createTemporaryView("transfer_admitted", admittedTransfer);

        // W2.1: w2_bucket (CONTRACT.md §6.1)
        Table w2BucketTable = tableEnv.sqlQuery(
                "SELECT "
                        + "  account_id, "
                        + "  event_time - MOD(event_time, CAST(3600000 AS BIGINT)) AS hour_start, "
                        + "  COUNT(*) FILTER (WHERE dir = 'out') AS out_cnt, "
                        + "  COALESCE(CAST(SUM(amount_cents) FILTER (WHERE dir = 'out') AS BIGINT), CAST(0 AS BIGINT)) AS out_cents, "
                        + "  COUNT(*) FILTER (WHERE dir = 'in') AS in_cnt, "
                        + "  COALESCE(CAST(SUM(amount_cents) FILTER (WHERE dir = 'in') AS BIGINT), CAST(0 AS BIGINT)) AS in_cents "
                        + "FROM ("
                        + "  SELECT from_account AS account_id, event_time, 'out' AS dir, amount_cents FROM transfer_admitted "
                        + "  UNION ALL "
                        + "  SELECT to_account AS account_id, event_time, 'in' AS dir, amount_cents FROM transfer_admitted "
                        + ") "
                        + "GROUP BY account_id, event_time - MOD(event_time, CAST(3600000 AS BIGINT))");

        tableEnv.toChangelogStream(w2BucketTable)
                .filter(row -> row.getKind() == RowKind.INSERT || row.getKind() == RowKind.UPDATE_AFTER)
                .name("w2-bucket-upserts")
                .map(FraudJob::formatW2Bucket)
                .name("w2-bucket-json")
                .sinkTo(redisSink)
                .name("redis-w2-bucket");

        // W2.2: w2_day_counterparties (CONTRACT.md §6.2 — exact COUNT DISTINCT)
        Table w2DayTable = tableEnv.sqlQuery(
                "SELECT "
                        + "  account_id, "
                        + "  event_time - MOD(event_time, CAST(86400000 AS BIGINT)) AS day_start, "
                        + "  COUNT(DISTINCT sender_id) AS distinct_senders, "
                        + "  COUNT(DISTINCT receiver_id) AS distinct_receivers "
                        + "FROM ("
                        + "  SELECT from_account AS account_id, event_time, CAST(NULL AS BIGINT) AS sender_id, to_account AS receiver_id FROM transfer_admitted "
                        + "  UNION ALL "
                        + "  SELECT to_account AS account_id, event_time, from_account AS sender_id, CAST(NULL AS BIGINT) AS receiver_id FROM transfer_admitted "
                        + ") "
                        + "GROUP BY account_id, event_time - MOD(event_time, CAST(86400000 AS BIGINT))");

        tableEnv.toChangelogStream(w2DayTable)
                .filter(row -> row.getKind() == RowKind.INSERT || row.getKind() == RowKind.UPDATE_AFTER)
                .name("w2-day-upserts")
                .map(FraudJob::formatW2Day)
                .name("w2-day-json")
                .sinkTo(redisSink)
                .name("redis-w2-day");

        // W2.3: Alerts via DataStream KeyedProcessFunction (CONTRACT.md §6.3)
        // Parallelism 1 expansion preserves exact Kafka offset order into FIFO keyBy channels.
        DataStream<TransferLeg> legs = admittedTransfer
                .flatMap(new FlatMapFunction<Transfer, TransferLeg>() {
                    @Override
                    public void flatMap(Transfer t, Collector<TransferLeg> out) {
                        long day = Events.dayStart(t.event_time);
                        out.collect(new TransferLeg(
                                t.from_account, day, true, t.to_account, t.amount_cents, t.event_time, t.transfer_id));
                        out.collect(new TransferLeg(
                                t.to_account, day, false, t.from_account, t.amount_cents, t.event_time, t.transfer_id));
                    }
                })
                .name("w2-expand-legs")
                .setParallelism(1);

        DataStream<Alert> alerts = legs
                .keyBy(leg -> new AccountDayKey(leg.accountId, leg.day))
                .process(new AlertProcessFunction(cfg))
                .name("w2-alert-eval");

        KafkaSink<Alert> alertSink = KafkaSink.<Alert>builder()
                .setBootstrapServers(cfg.broker)
                .setRecordSerializer(KafkaRecordSerializationSchema.<Alert>builder()
                        .setTopic("alerts")
                        .setKeySerializationSchema(new AlertKeySerializer())
                        .setValueSerializationSchema(new AlertValueSerializer())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        alerts.sinkTo(alertSink).name("kafka-alerts");

        if (cfg.icebergEnabled) {
            IcebergLakehouse.attachTransferSink(cfg, rawTransfer);
        }
    }

    static RedisRecord formatW1Bucket(Row row) {
        long accountId = asLong(row.getField(0));
        long bucketStart = asLong(row.getField(1));
        long cnt = asLong(row.getField(2));
        long sumCents = asLong(row.getField(3));
        long maxCents = asLong(row.getField(4));
        long smallCnt = asLong(row.getField(5));
        long lastEventTime = asLong(row.getField(6));
        long lastCityId = asLong(row.getField(7));
        String key = "w1:" + accountId + ":" + bucketStart;
        String val = "{\"account_id\":" + accountId
                + ",\"bucket_start\":" + bucketStart
                + ",\"cnt\":" + cnt
                + ",\"sum_cents\":" + sumCents
                + ",\"max_cents\":" + maxCents
                + ",\"small_cnt\":" + smallCnt
                + ",\"last_event_time\":" + lastEventTime
                + ",\"last_city_id\":" + lastCityId
                + "}";
        return new RedisRecord(key, val, Events.TTL_W1_BUCKET_SECS);
    }

    static RedisRecord formatW1Day(Row row) {
        long accountId = asLong(row.getField(0));
        long day = asLong(row.getField(1));
        long distinctMerchants = asLong(row.getField(2));
        String key = "w1d:" + accountId + ":" + day;
        String val = "{\"account_id\":" + accountId
                + ",\"day\":" + day
                + ",\"distinct_merchants\":" + distinctMerchants
                + "}";
        return new RedisRecord(key, val, Events.TTL_W1_DAY_SECS);
    }

    static RedisRecord formatW2Bucket(Row row) {
        long accountId = asLong(row.getField(0));
        long hourStart = asLong(row.getField(1));
        long outCnt = asLong(row.getField(2));
        long outCents = asLong(row.getField(3));
        long inCnt = asLong(row.getField(4));
        long inCents = asLong(row.getField(5));
        String key = "w2:" + accountId + ":" + hourStart;
        String val = "{\"account_id\":" + accountId
                + ",\"hour_start\":" + hourStart
                + ",\"out_cnt\":" + outCnt
                + ",\"out_cents\":" + outCents
                + ",\"in_cnt\":" + inCnt
                + ",\"in_cents\":" + inCents
                + "}";
        return new RedisRecord(key, val, Events.TTL_W2_BUCKET_SECS);
    }

    static RedisRecord formatW2Day(Row row) {
        long accountId = asLong(row.getField(0));
        long day = asLong(row.getField(1));
        long distinctSenders = asLong(row.getField(2));
        long distinctReceivers = asLong(row.getField(3));
        String key = "w2d:" + accountId + ":" + day;
        String val = "{\"account_id\":" + accountId
                + ",\"day\":" + day
                + ",\"distinct_senders\":" + distinctSenders
                + ",\"distinct_receivers\":" + distinctReceivers
                + "}";
        return new RedisRecord(key, val, Events.TTL_W2_DAY_SECS);
    }

    private static long asLong(Object o) {
        if (o == null) {
            return 0L;
        }
        return ((Number) o).longValue();
    }

    private static final class AlertKeySerializer implements SerializationSchema<Alert> {
        private static final long serialVersionUID = 1L;

        @Override
        public byte[] serialize(Alert a) {
            return Long.toString(a.account_id).getBytes(StandardCharsets.UTF_8);
        }
    }

    private static final class AlertValueSerializer implements SerializationSchema<Alert> {
        private static final long serialVersionUID = 1L;

        @Override
        public byte[] serialize(Alert a) {
            return a.toJson().getBytes(StandardCharsets.UTF_8);
        }
    }
}
