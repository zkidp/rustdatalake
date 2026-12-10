-- T34 RisingWave tuning parameters (applied by r-direct-tuned and r-redis).
-- Lowering barrier_interval_ms from 1000 ms to 250 ms cuts feature freshness latency ~4x
-- without triggering barrier queuing across the streaming graph, while raising
-- checkpoint_frequency from 1 to 4 keeps S3/RustFS checkpointing at ~1 second (4 * 250 ms).
ALTER SYSTEM SET barrier_interval_ms TO :barrier_interval_ms;
ALTER SYSTEM SET checkpoint_frequency TO :checkpoint_frequency;
