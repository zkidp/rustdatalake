package com.rustdatalake.fraud;

import com.rustdatalake.fraud.Events.AccountDayKey;
import com.rustdatalake.fraud.Events.Alert;
import com.rustdatalake.fraud.Events.TransferLeg;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Exact W2 alert evaluator (CONTRACT.md §6.3):
 * <ul>
 *   <li>{@code fan_in}: {@code to_account} reaches {@code fanInMinSenders} distinct senders today</li>
 *   <li>{@code fan_out}: {@code from_account} reaches {@code fanOutMinReceivers} distinct receivers today</li>
 *   <li>{@code structuring}: {@code from_account} reaches {@code structuringMinCount} outbound
 *       transfers today with {@code amount_cents in [min, max)}</li>
 * </ul>
 * Because the single-partition Kafka source and parallelism-1 leg expansion deliver legs in strict
 * Kafka offset order over FIFO channels per {@link AccountDayKey}, each rule fires immediately on
 * the exact first satisfying event and at most once per {@code (account_id, day, rule)}.
 */
public final class AlertProcessFunction
        extends KeyedProcessFunction<AccountDayKey, TransferLeg, Alert> {
    private static final long serialVersionUID = 1L;

    private final long fanInMinSenders;
    private final long fanOutMinReceivers;
    private final long structuringMinCents;
    private final long structuringMaxCents;
    private final long structuringMinCount;
    private final long stateTtlHours;

    private transient MapState<Long, Boolean> senders;
    private transient ValueState<Long> senderCount;
    private transient MapState<Long, Boolean> receivers;
    private transient ValueState<Long> receiverCount;
    private transient ValueState<Long> structuringCount;
    private transient ValueState<Boolean> fanInEmitted;
    private transient ValueState<Boolean> fanOutEmitted;
    private transient ValueState<Boolean> structuringEmitted;

    public AlertProcessFunction(JobConfig cfg) {
        this.fanInMinSenders = cfg.fanInMinSenders;
        this.fanOutMinReceivers = cfg.fanOutMinReceivers;
        this.structuringMinCents = cfg.structuringMinCents;
        this.structuringMaxCents = cfg.structuringMaxCents;
        this.structuringMinCount = cfg.structuringMinCount;
        this.stateTtlHours = cfg.stateTtlHours;
    }

    @Override
    public void open(OpenContext openContext) {
        StateTtlConfig ttl = stateTtlHours > 0
                ? StateTtlConfig.newBuilder(Duration.ofHours(stateTtlHours))
                        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                        .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                        .build()
                : null;

        MapStateDescriptor<Long, Boolean> sendersDesc =
                new MapStateDescriptor<>("w2-senders", Types.LONG, Types.BOOLEAN);
        ValueStateDescriptor<Long> senderCntDesc =
                new ValueStateDescriptor<>("w2-sender-cnt", Types.LONG);
        MapStateDescriptor<Long, Boolean> receiversDesc =
                new MapStateDescriptor<>("w2-receivers", Types.LONG, Types.BOOLEAN);
        ValueStateDescriptor<Long> receiverCntDesc =
                new ValueStateDescriptor<>("w2-receiver-cnt", Types.LONG);
        ValueStateDescriptor<Long> structCntDesc =
                new ValueStateDescriptor<>("w2-struct-cnt", Types.LONG);
        ValueStateDescriptor<Boolean> fanInDesc =
                new ValueStateDescriptor<>("w2-fan-in-emitted", Types.BOOLEAN);
        ValueStateDescriptor<Boolean> fanOutDesc =
                new ValueStateDescriptor<>("w2-fan-out-emitted", Types.BOOLEAN);
        ValueStateDescriptor<Boolean> structDesc =
                new ValueStateDescriptor<>("w2-struct-emitted", Types.BOOLEAN);

        if (ttl != null) {
            sendersDesc.enableTimeToLive(ttl);
            senderCntDesc.enableTimeToLive(ttl);
            receiversDesc.enableTimeToLive(ttl);
            receiverCntDesc.enableTimeToLive(ttl);
            structCntDesc.enableTimeToLive(ttl);
            fanInDesc.enableTimeToLive(ttl);
            fanOutDesc.enableTimeToLive(ttl);
            structDesc.enableTimeToLive(ttl);
        }

        senders = getRuntimeContext().getMapState(sendersDesc);
        senderCount = getRuntimeContext().getState(senderCntDesc);
        receivers = getRuntimeContext().getMapState(receiversDesc);
        receiverCount = getRuntimeContext().getState(receiverCntDesc);
        structuringCount = getRuntimeContext().getState(structCntDesc);
        fanInEmitted = getRuntimeContext().getState(fanInDesc);
        fanOutEmitted = getRuntimeContext().getState(fanOutDesc);
        structuringEmitted = getRuntimeContext().getState(structDesc);
    }

    @Override
    public void processElement(TransferLeg leg, Context ctx, Collector<Alert> out) throws Exception {
        if (leg.isOut) {
            // Structuring: outbound transfer with amount_cents in [min, max)
            if (leg.amountCents >= structuringMinCents && leg.amountCents < structuringMaxCents) {
                long prev = structuringCount.value() == null ? 0L : structuringCount.value();
                long next = prev + 1L;
                structuringCount.update(next);
                if (next >= structuringMinCount && !Boolean.TRUE.equals(structuringEmitted.value())) {
                    structuringEmitted.update(true);
                    out.collect(new Alert(
                            leg.accountId,
                            leg.day,
                            "structuring",
                            leg.eventTime,
                            leg.transferId));
                }
            }

            // Fan-out: distinct outbound receivers
            if (!Boolean.TRUE.equals(fanOutEmitted.value()) && !receivers.contains(leg.counterparty)) {
                receivers.put(leg.counterparty, Boolean.TRUE);
                long prev = receiverCount.value() == null ? 0L : receiverCount.value();
                long next = prev + 1L;
                receiverCount.update(next);
                if (next >= fanOutMinReceivers) {
                    fanOutEmitted.update(true);
                    out.collect(new Alert(
                            leg.accountId,
                            leg.day,
                            "fan_out",
                            leg.eventTime,
                            leg.transferId));
                }
            }
        } else {
            // Fan-in: distinct inbound senders
            if (!Boolean.TRUE.equals(fanInEmitted.value()) && !senders.contains(leg.counterparty)) {
                senders.put(leg.counterparty, Boolean.TRUE);
                long prev = senderCount.value() == null ? 0L : senderCount.value();
                long next = prev + 1L;
                senderCount.update(next);
                if (next >= fanInMinSenders) {
                    fanInEmitted.update(true);
                    out.collect(new Alert(
                            leg.accountId,
                            leg.day,
                            "fan_in",
                            leg.eventTime,
                            leg.transferId));
                }
            }
        }
    }
}
