package com.rustdatalake.fraud;

import io.lettuce.core.LettuceFutures;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import org.apache.flink.api.common.operators.ProcessingTimeService;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Custom Flink 2.x SinkV2 writing full-row JSON upserts to Redis via Lettuce pipelining
 * ({@code SET key value EX ttl}).
 *
 * <p>Records are coalesced by key in a bounded map buffer and flushed when:
 * <ol>
 *   <li>the number of distinct pending keys reaches {@code batchSize},</li>
 *   <li>a processing-time timer fires after {@code flushIntervalMs} on the task mailbox thread, or</li>
 *   <li>Flink invokes {@link SinkWriter#flush(boolean)} on checkpoint barriers or end-of-input.</li>
 * </ol>
 */
public final class RedisSink implements Sink<RedisRecord> {
    private static final long serialVersionUID = 1L;

    private final String redisUrl;
    private final int batchSize;
    private final long flushIntervalMs;

    public RedisSink(String redisUrl, int batchSize, long flushIntervalMs) {
        this.redisUrl = redisUrl;
        this.batchSize = Math.max(1, batchSize);
        this.flushIntervalMs = Math.max(0L, flushIntervalMs);
    }

    @Override
    public SinkWriter<RedisRecord> createWriter(WriterInitContext context) throws IOException {
        return new RedisSinkWriter(
                redisUrl, batchSize, flushIntervalMs, context.getProcessingTimeService());
    }

    private static final class RedisSinkWriter implements SinkWriter<RedisRecord> {
        private final int batchSize;
        private final long flushIntervalMs;
        private final ProcessingTimeService processingTimeService;
        private final RedisClient client;
        private final StatefulRedisConnection<String, String> connection;
        private final RedisAsyncCommands<String, String> async;
        private final Map<String, RedisRecord> pending;
        private boolean timerScheduled = false;

        RedisSinkWriter(
                String redisUrl,
                int batchSize,
                long flushIntervalMs,
                ProcessingTimeService processingTimeService) {
            this.batchSize = batchSize;
            this.flushIntervalMs = flushIntervalMs;
            this.processingTimeService = processingTimeService;
            this.client = RedisClient.create(redisUrl);
            this.connection = client.connect();
            this.connection.setAutoFlushCommands(false);
            this.async = connection.async();
            this.pending = new LinkedHashMap<>(Math.min(batchSize * 2, 1024));
        }

        @Override
        public void write(RedisRecord element, Context context) throws IOException {
            pending.put(element.key, element);
            if (pending.size() >= batchSize || flushIntervalMs <= 0L) {
                doFlush();
            } else if (!timerScheduled) {
                timerScheduled = true;
                long now = processingTimeService.getCurrentProcessingTime();
                processingTimeService.registerTimer(now + flushIntervalMs, ts -> {
                    timerScheduled = false;
                    doFlush();
                });
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException {
            doFlush();
        }

        private void doFlush() throws IOException {
            if (pending.isEmpty()) {
                return;
            }
            List<RedisFuture<String>> futures = new ArrayList<>(pending.size());
            for (RedisRecord r : pending.values()) {
                futures.add(async.setex(r.key, r.ttlSeconds, r.value));
            }
            pending.clear();
            connection.flushCommands();
            boolean ok = LettuceFutures.awaitAll(
                    30, TimeUnit.SECONDS, futures.toArray(new RedisFuture[0]));
            if (!ok) {
                throw new IOException("Timed out awaiting Redis pipeline flush (" + futures.size() + " commands)");
            }
            for (RedisFuture<String> f : futures) {
                if (f.isCompletedExceptionally()) {
                    try {
                        f.get();
                    } catch (Exception e) {
                        throw new IOException("Redis SETEX failed", e);
                    }
                }
            }
        }

        @Override
        public void close() throws Exception {
            try {
                doFlush();
            } finally {
                try {
                    connection.close();
                } finally {
                    client.shutdown();
                }
            }
        }
    }
}
