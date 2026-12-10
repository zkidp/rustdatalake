package com.rustdatalake.fraud;

import java.io.Serializable;

/** One full-row upsert to Redis ({@code SET key value EX ttlSeconds}). */
public class RedisRecord implements Serializable {
    private static final long serialVersionUID = 1L;
    public String key = "";
    public String value = "";
    public long ttlSeconds;

    public RedisRecord() {}

    public RedisRecord(String key, String value, long ttlSeconds) {
        this.key = key;
        this.value = value;
        this.ttlSeconds = ttlSeconds;
    }
}
