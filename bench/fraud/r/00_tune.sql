-- T34 RisingWave tuning parameters (applied by r-direct-tuned and r-redis).
-- Lowering barrier_interval_ms from 1000 ms to 100 ms cuts feature freshness latency by ~10x,
-- while raising checkpoint_frequency from 1 to 10 keeps the S3/RustFS checkpoint cadence at
-- ~1 second (10 * 100 ms) so object-store flush overhead does not increase.
ALTER SYSTEM SET barrier_interval_ms TO :barrier_interval_ms;
ALTER SYSTEM SET checkpoint_frequency TO :checkpoint_frequency;
