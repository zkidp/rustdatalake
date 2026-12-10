package com.rustdatalake.fraud;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;
import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Contract event POJOs (CONTRACT.md §2 & §6.3) and strict 64-bit integer JSON deserializers.
 * All classes follow Flink POJO rules (public no-arg constructor + public fields) to avoid Kryo.
 */
public final class Events {
    private Events() {}

    public static final long BUCKET_MS = 10_000L;
    public static final long HOUR_MS = 3_600_000L;
    public static final long DAY_MS = 86_400_000L;
    public static final long LATENESS_MS = 2_000L;

    public static final long TTL_W1_BUCKET_SECS = 4_200L;
    public static final long TTL_W1_DAY_SECS = 172_800L;
    public static final long TTL_W2_BUCKET_SECS = 90_000L;
    public static final long TTL_W2_DAY_SECS = 172_800L;

    public static long bucketStart(long eventTime) {
        return eventTime - Math.floorMod(eventTime, BUCKET_MS);
    }

    public static long hourStart(long eventTime) {
        return eventTime - Math.floorMod(eventTime, HOUR_MS);
    }

    public static long dayStart(long eventTime) {
        return eventTime - Math.floorMod(eventTime, DAY_MS);
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Txn implements Serializable {
        private static final long serialVersionUID = 1L;
        public long txn_id;
        public long event_time;
        public long account_id;
        public long merchant_id;
        public String category = "";
        public long amount_cents;
        public long city_id;
        public long device_id;
        public String channel = "";

        public Txn() {}
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Transfer implements Serializable {
        private static final long serialVersionUID = 1L;
        public long transfer_id;
        public long event_time;
        public long from_account;
        public long to_account;
        public long from_bank;
        public long to_bank;
        public long amount_cents;
        public String currency = "";
        public String payment_format = "";

        public Transfer() {}
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Decision implements Serializable {
        private static final long serialVersionUID = 1L;
        public long txn_id;
        public long event_time;
        public long account_id;
        public String decision = "";
        public List<String> rules = Collections.emptyList();
        public double score;
        public long decided_at;

        public Decision() {}
    }

    public static class Alert implements Serializable {
        private static final long serialVersionUID = 1L;
        public long account_id;
        public long day;
        public String rule = "";
        public long trigger_event_time;
        public long trigger_transfer_id;

        public Alert() {}

        public Alert(
                long accountId,
                long day,
                String rule,
                long triggerEventTime,
                long triggerTransferId) {
            this.account_id = accountId;
            this.day = day;
            this.rule = rule;
            this.trigger_event_time = triggerEventTime;
            this.trigger_transfer_id = triggerTransferId;
        }

        public String toJson() {
            return "{\"account_id\":" + account_id
                    + ",\"day\":" + day
                    + ",\"rule\":\"" + rule + "\""
                    + ",\"trigger_event_time\":" + trigger_event_time
                    + ",\"trigger_transfer_id\":" + trigger_transfer_id
                    + "}";
        }
    }

    public static class TransferLeg implements Serializable {
        private static final long serialVersionUID = 1L;
        public long accountId;
        public long day;
        public boolean isOut;
        public long counterparty;
        public long amountCents;
        public long eventTime;
        public long transferId;

        public TransferLeg() {}

        public TransferLeg(
                long accountId,
                long day,
                boolean isOut,
                long counterparty,
                long amountCents,
                long eventTime,
                long transferId) {
            this.accountId = accountId;
            this.day = day;
            this.isOut = isOut;
            this.counterparty = counterparty;
            this.amountCents = amountCents;
            this.eventTime = eventTime;
            this.transferId = transferId;
        }
    }

    public static class AccountDayKey implements Serializable {
        private static final long serialVersionUID = 1L;
        public long accountId;
        public long day;

        public AccountDayKey() {}

        public AccountDayKey(long accountId, long day) {
            this.accountId = accountId;
            this.day = day;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof AccountDayKey that)) return false;
            return accountId == that.accountId && day == that.day;
        }

        @Override
        public int hashCode() {
            return Objects.hash(accountId, day);
        }
    }

    /**
     * Jackson JSON deserializer that parses 64-bit JSON integers directly as Java {@code long}
     * (never through double-precision float) and ignores unknown fields per CONTRACT.md §2.
     */
    public static final class JsonDeserializationSchema<T> implements DeserializationSchema<T> {
        private static final long serialVersionUID = 1L;
        private final Class<T> clazz;
        private transient ObjectMapper mapper;

        public JsonDeserializationSchema(Class<T> clazz) {
            this.clazz = clazz;
        }

        @Override
        public void open(InitializationContext context) {
            this.mapper = createMapper();
        }

        static ObjectMapper createMapper() {
            ObjectMapper m = new ObjectMapper();
            m.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
            return m;
        }

        @Override
        public T deserialize(byte[] message) throws IOException {
            if (mapper == null) {
                mapper = createMapper();
            }
            return mapper.readValue(message, clazz);
        }

        @Override
        public boolean isEndOfStream(T nextElement) {
            return false;
        }

        @Override
        public TypeInformation<T> getProducedType() {
            return TypeInformation.of(clazz);
        }
    }
}
