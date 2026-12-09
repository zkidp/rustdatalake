package com.rustdatalake.fraud;

import org.apache.flink.table.functions.AggregateFunction;

/**
 * Flink SQL UDAF implementing {@code last_city_id} per CONTRACT.md §5.1:
 * returns {@code city_id} of the row in the bucket with the largest lexicographic
 * {@code (event_time, txn_id)} pair, completely independent of arrival order.
 */
public class LastCityAggregateFunction
        extends AggregateFunction<Long, LastCityAggregateFunction.Acc> {
    private static final long serialVersionUID = 1L;

    public static class Acc {
        public long maxEventTime = Long.MIN_VALUE;
        public long maxTxnId = Long.MIN_VALUE;
        public long cityId = 0L;
        public boolean hasValue = false;
    }

    @Override
    public Acc createAccumulator() {
        return new Acc();
    }

    public void accumulate(Acc acc, Long eventTime, Long txnId, Long cityId) {
        if (eventTime == null || txnId == null || cityId == null) {
            return;
        }
        if (!acc.hasValue
                || eventTime > acc.maxEventTime
                || (eventTime == acc.maxEventTime && txnId > acc.maxTxnId)) {
            acc.maxEventTime = eventTime;
            acc.maxTxnId = txnId;
            acc.cityId = cityId;
            acc.hasValue = true;
        }
    }

    public void merge(Acc acc, Iterable<Acc> others) {
        for (Acc o : others) {
            if (o.hasValue) {
                accumulate(acc, o.maxEventTime, o.maxTxnId, o.cityId);
            }
        }
    }

    @Override
    public Long getValue(Acc acc) {
        return acc.hasValue ? acc.cityId : 0L;
    }
}
