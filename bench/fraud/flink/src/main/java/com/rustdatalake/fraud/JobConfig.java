package com.rustdatalake.fraud;

import java.io.Serializable;
import java.util.Map;

/**
 * Runtime configuration for the Flink fraud benchmark job, sourced from environment
 * variables (exported by {@code rdl bench fraud run} and {@code group.toml}) with
 * optional CLI overrides.
 */
public final class JobConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    public final String workload;
    public final String broker;
    public final String redisUrl;
    public final int redisBatchSize;
    public final long redisFlushIntervalMs;
    public final String hmsUri;
    public final String s3Endpoint;
    public final String warehouse;
    public final long checkpointIntervalMs;
    public final long stateTtlHours;
    public final long bufferTimeoutMs;
    public final int parallelism;
    public final boolean icebergEnabled;

    // W2 alert thresholds (CONTRACT.md §6.3)
    public final long fanInMinSenders;
    public final long fanOutMinReceivers;
    public final long structuringMinCents;
    public final long structuringMaxCents;
    public final long structuringMinCount;

    private JobConfig(
            String workload,
            String broker,
            String redisUrl,
            int redisBatchSize,
            long redisFlushIntervalMs,
            String hmsUri,
            String s3Endpoint,
            String warehouse,
            long checkpointIntervalMs,
            long stateTtlHours,
            long bufferTimeoutMs,
            int parallelism,
            boolean icebergEnabled,
            long fanInMinSenders,
            long fanOutMinReceivers,
            long structuringMinCents,
            long structuringMaxCents,
            long structuringMinCount) {
        this.workload = workload;
        this.broker = broker;
        this.redisUrl = redisUrl;
        this.redisBatchSize = redisBatchSize;
        this.redisFlushIntervalMs = redisFlushIntervalMs;
        this.hmsUri = hmsUri;
        this.s3Endpoint = s3Endpoint;
        this.warehouse = warehouse;
        this.checkpointIntervalMs = checkpointIntervalMs;
        this.stateTtlHours = stateTtlHours;
        this.bufferTimeoutMs = bufferTimeoutMs;
        this.parallelism = parallelism;
        this.icebergEnabled = icebergEnabled;
        this.fanInMinSenders = fanInMinSenders;
        this.fanOutMinReceivers = fanOutMinReceivers;
        this.structuringMinCents = structuringMinCents;
        this.structuringMaxCents = structuringMaxCents;
        this.structuringMinCount = structuringMinCount;
    }

    public static JobConfig fromEnvAndArgs(String[] args) {
        Map<String, String> env = System.getenv();
        String workload = envOrDefault(env, "RDL_FRAUD_WORKLOAD", "w1");
        String broker = envOrDefault(env, "RDL_FRAUD_BROKER", "broker:29092");
        String redisUrl = envOrDefault(env, "RDL_FRAUD_REDIS_URL", "redis://redis:6379");
        int redisBatchSize = parseInt(envOrDefault(env, "RDL_FLINK_REDIS_BATCH_SIZE", "200"), 200);
        long redisFlushMs = parseLong(envOrDefault(env, "RDL_FLINK_REDIS_FLUSH_MS", "100"), 100L);
        String hmsUri = envOrDefault(env, "RDL_FLINK_HMS_URI", "thrift://hive-metastore:9083");
        String s3Endpoint = envOrDefault(env, "RDL_FLINK_S3_ENDPOINT", "http://minio:9000");
        String warehouse = envOrDefault(env, "RDL_FLINK_WAREHOUSE", "s3://lake/warehouse");
        long checkpointIntervalMs =
                parseLong(envOrDefault(env, "RDL_FLINK_CHECKPOINT_INTERVAL_MS", "60000"), 60000L);
        long stateTtlHours = parseLong(envOrDefault(env, "RDL_FLINK_STATE_TTL_HOURS", "0"), 0L);
        long bufferTimeoutMs =
                parseLong(envOrDefault(env, "RDL_FLINK_BUFFER_TIMEOUT_MS", "-1"), -1L);
        int parallelism = parseParallelism(env.get("RDL_FLINK_PARALLELISM"), env.get("RDL_FRAUD_STACK_CPUS"));
        boolean icebergEnabled =
                Boolean.parseBoolean(envOrDefault(env, "RDL_FLINK_ICEBERG_ENABLED", "true"));

        long fanIn = parseLong(envOrDefault(env, "RDL_FRAUD_FAN_IN_MIN_SENDERS", "10"), 10L);
        long fanOut = parseLong(envOrDefault(env, "RDL_FRAUD_FAN_OUT_MIN_RECEIVERS", "10"), 10L);
        long structMin = parseLong(envOrDefault(env, "RDL_FRAUD_STRUCTURING_MIN_CENTS", "900000"), 900_000L);
        long structMax = parseLong(envOrDefault(env, "RDL_FRAUD_STRUCTURING_MAX_CENTS", "1000000"), 1_000_000L);
        long structCnt = parseLong(envOrDefault(env, "RDL_FRAUD_STRUCTURING_MIN_COUNT", "3"), 3L);

        // Simple --key value overrides for local CLI testing
        for (int i = 0; i + 1 < args.length; i += 2) {
            switch (args[i]) {
                case "--workload" -> workload = args[i + 1];
                case "--broker" -> broker = args[i + 1];
                case "--redis-url" -> redisUrl = args[i + 1];
                case "--redis-batch-size" -> redisBatchSize = parseInt(args[i + 1], redisBatchSize);
                case "--redis-flush-ms" -> redisFlushMs = parseLong(args[i + 1], redisFlushMs);
                case "--hms-uri" -> hmsUri = args[i + 1];
                case "--s3-endpoint" -> s3Endpoint = args[i + 1];
                case "--warehouse" -> warehouse = args[i + 1];
                case "--checkpoint-interval-ms" -> checkpointIntervalMs = parseLong(args[i + 1], checkpointIntervalMs);
                case "--state-ttl-hours" -> stateTtlHours = parseLong(args[i + 1], stateTtlHours);
                case "--buffer-timeout-ms" -> bufferTimeoutMs = parseLong(args[i + 1], bufferTimeoutMs);
                case "--parallelism" -> parallelism = parseParallelism(args[i + 1], env.get("RDL_FRAUD_STACK_CPUS"));
                case "--iceberg-enabled" -> icebergEnabled = Boolean.parseBoolean(args[i + 1]);
                default -> {
                    // ignore unknown args
                }
            }
        }

        return new JobConfig(
                workload.toLowerCase(),
                broker,
                redisUrl,
                redisBatchSize,
                redisFlushMs,
                hmsUri,
                s3Endpoint,
                warehouse,
                checkpointIntervalMs,
                stateTtlHours,
                bufferTimeoutMs,
                parallelism,
                icebergEnabled,
                fanIn,
                fanOut,
                structMin,
                structMax,
                structCnt);
    }

    static int parseParallelism(String raw, String stackCpus) {
        if (raw == null || raw.isBlank()) {
            return -1; // keep cluster default
        }
        if ("auto".equalsIgnoreCase(raw.trim())) {
            int cpus = countCpus(stackCpus);
            return Math.max(1, cpus);
        }
        return parseInt(raw.trim(), -1);
    }

    static int countCpus(String cpuset) {
        if (cpuset == null || cpuset.isBlank()) {
            return 2;
        }
        int total = 0;
        for (String part : cpuset.split(",")) {
            String trimmed = part.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int dash = trimmed.indexOf('-');
            if (dash > 0) {
                int start = parseInt(trimmed.substring(0, dash), 0);
                int end = parseInt(trimmed.substring(dash + 1), start);
                total += Math.max(0, end - start + 1);
            } else {
                total += 1;
            }
        }
        return Math.max(1, total);
    }

    private static String envOrDefault(Map<String, String> env, String key, String fallback) {
        String v = env.get(key);
        return (v == null || v.isBlank()) ? fallback : v.trim();
    }

    private static int parseInt(String s, int fallback) {
        try {
            return Integer.parseInt(s);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private static long parseLong(String s, long fallback) {
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    @Override
    public String toString() {
        return "JobConfig{"
                + "workload='" + workload + '\''
                + ", broker='" + broker + '\''
                + ", redisUrl='" + redisUrl + '\''
                + ", redisBatchSize=" + redisBatchSize
                + ", redisFlushIntervalMs=" + redisFlushIntervalMs
                + ", checkpointIntervalMs=" + checkpointIntervalMs
                + ", stateTtlHours=" + stateTtlHours
                + ", bufferTimeoutMs=" + bufferTimeoutMs
                + ", parallelism=" + parallelism
                + ", icebergEnabled=" + icebergEnabled
                + ", fanIn=" + fanInMinSenders
                + ", fanOut=" + fanOutMinReceivers
                + ", structuring=[" + structuringMinCents + "," + structuringMaxCents + ")/" + structuringMinCount
                + '}';
    }
}
