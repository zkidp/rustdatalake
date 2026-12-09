package com.rustdatalake.fraud;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.io.Serializable;
import java.util.Iterator;

/**
 * Exact CONTRACT.md §4.2 lateness filter running at parallelism 1 directly after the
 * single-partition Kafka source: an event {@code e} is late iff
 * {@code e.event_time < max_seen_before(e) - 2000}. Exactly 2000 ms behind is kept.
 * Late events are dropped, counted in checkpointed operator state, and published to
 * {@code rdl:late_dropped:<workload>} via {@link #LATE_COUNT_TAG}.
 */
public final class LateEventFilter<T> extends ProcessFunction<T, T> implements CheckpointedFunction {
    private static final long serialVersionUID = 1L;

    public static final OutputTag<RedisRecord> LATE_COUNT_TAG =
            new OutputTag<>("late-dropped-count") {};

    @FunctionalInterface
    public interface EventTimeExtractor<T> extends Serializable {
        long extract(T value);
    }

    private final String workload;
    private final EventTimeExtractor<T> timeExtractor;

    private boolean hasMaxSeen = false;
    private long maxSeen = Long.MIN_VALUE;
    private long lateCount = 0L;
    private boolean reportedOnce = false;

    private transient ListState<Long> state;

    public LateEventFilter(String workload, EventTimeExtractor<T> timeExtractor) {
        this.workload = workload;
        this.timeExtractor = timeExtractor;
    }

    /** Pure admission check (also used directly in unit tests). */
    public boolean admit(long eventTime) {
        if (hasMaxSeen && eventTime < maxSeen - Events.LATENESS_MS) {
            lateCount++;
            return false;
        }
        if (!hasMaxSeen || eventTime > maxSeen) {
            maxSeen = eventTime;
            hasMaxSeen = true;
        }
        return true;
    }

    public long getLateCount() {
        return lateCount;
    }

    @Override
    public void processElement(T value, Context ctx, Collector<T> out) {
        long et = timeExtractor.extract(value);
        if (!admit(et)) {
            reportedOnce = true;
            ctx.output(
                    LATE_COUNT_TAG,
                    new RedisRecord(
                            "rdl:late_dropped:" + workload,
                            Long.toString(lateCount),
                            Events.TTL_W1_DAY_SECS));
            return;
        }
        if (!reportedOnce) {
            reportedOnce = true;
            ctx.output(
                    LATE_COUNT_TAG,
                    new RedisRecord(
                            "rdl:late_dropped:" + workload,
                            Long.toString(lateCount),
                            Events.TTL_W1_DAY_SECS));
        }
        out.collect(value);
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        state.clear();
        state.add(hasMaxSeen ? 1L : 0L);
        state.add(maxSeen);
        state.add(lateCount);
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        state = context.getOperatorStateStore()
                .getListState(new ListStateDescriptor<>("late-filter-state", Types.LONG));
        if (context.isRestored()) {
            Iterator<Long> it = state.get().iterator();
            if (it.hasNext()) {
                hasMaxSeen = it.next() != 0L;
            }
            if (it.hasNext()) {
                maxSeen = it.next();
            }
            if (it.hasNext()) {
                lateCount = it.next();
            }
        }
    }
}
