package com.rustdatalake.fraud;

import com.rustdatalake.fraud.Events.Alert;
import com.rustdatalake.fraud.Events.JsonDeserializationSchema;
import com.rustdatalake.fraud.Events.Txn;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests matching CONTRACT.md §2, §4.2, and §11 examples. */
class ContractLogicTest {
    private static final long T0 = 1_765_238_400_000L;

    @Test
    void jsonParses64BitAccountIdWithoutFloatPrecisionLoss() throws Exception {
        JsonDeserializationSchema<Txn> schema = new JsonDeserializationSchema<>(Txn.class);
        String json = "{\"txn_id\":1,\"event_time\":1765238400100,"
                + "\"account_id\":4992346398065154184,\"merchant_id\":42,"
                + "\"category\":\"grocery_pos\",\"amount_cents\":1234,"
                + "\"city_id\":10,\"device_id\":-7,\"channel\":\"pos\",\"extra_field\":\"ignored\"}";
        Txn t = schema.deserialize(json.getBytes(StandardCharsets.UTF_8));
        assertEquals(4_992_346_398_065_154_184L, t.account_id);
        assertEquals(-7L, t.device_id);
        assertEquals(1234L, t.amount_cents);
    }

    @Test
    void lateFilterMatchesExactTwoSecondBoundary() {
        LateEventFilter<Txn> filter = new LateEventFilter<>("w1", t -> t.event_time);
        assertTrue(filter.admit(T0 + 5_000));
        // Exactly 2000 ms behind max_seen: kept
        assertTrue(filter.admit(T0 + 3_000));
        // 2001 ms behind max_seen: dropped
        assertFalse(filter.admit(T0 + 2_999));
        assertEquals(1L, filter.getLateCount());
    }

    @Test
    void lastCityTieBreakMatchesContractExample() {
        LastCityAggregateFunction fn = new LastCityAggregateFunction();
        LastCityAggregateFunction.Acc acc = fn.createAccumulator();
        // CONTRACT.md §11 W1 example
        fn.accumulate(acc, T0 + 100, 1L, 10L);
        fn.accumulate(acc, T0 + 900, 5L, 11L);
        fn.accumulate(acc, T0 + 900, 3L, 12L);
        fn.accumulate(acc, T0 + 50, 9L, 13L);
        assertEquals(11L, fn.getValue(acc));

        // Reverse order must produce identical result
        LastCityAggregateFunction.Acc accRev = fn.createAccumulator();
        fn.accumulate(accRev, T0 + 50, 9L, 13L);
        fn.accumulate(accRev, T0 + 900, 3L, 12L);
        fn.accumulate(accRev, T0 + 900, 5L, 11L);
        fn.accumulate(accRev, T0 + 100, 1L, 10L);
        assertEquals(11L, fn.getValue(accRev));
    }

    @Test
    void bucketAndDayFormulasMatchContract() {
        assertEquals(T0, Events.bucketStart(T0 + 9_999));
        assertEquals(T0 + 10_000, Events.bucketStart(T0 + 10_000));
        assertEquals(T0, Events.hourStart(T0 + 3_599_999));
        assertEquals(T0, Events.dayStart(T0 + 86_399_999));
    }

    @Test
    void alertJsonIncludesTriggerTransferId() {
        Alert a = new Alert(9L, T0, "fan_in", T0 + 10_000, 11L);
        assertEquals(
                "{\"account_id\":9,\"day\":1765238400000,\"rule\":\"fan_in\","
                        + "\"trigger_event_time\":1765238410000,\"trigger_transfer_id\":11}",
                a.toJson());
    }

    @Test
    void cpusetParallelismParserHandlesListsAndRanges() {
        assertEquals(2, JobConfig.countCpus("0,2"));
        assertEquals(4, JobConfig.countCpus("0,1,4,5"));
        assertEquals(4, JobConfig.countCpus("0-3"));
    }
}
