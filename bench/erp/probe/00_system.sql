-- T46 ERP probe: run first, before any streaming job.
-- RisingWave v3.1.2 keeps every state-store object that time travel may still need for
-- time_travel_retention_ms (default 600000 = 10 min). At 10 M rows on 4 vCPU, Hummock
-- compaction rewrites tens of GB within that window: the stream-state bucket reached 45 GB
-- (about 6 GB of live state) and filled the disk. The probe never uses time travel.
ALTER SYSTEM SET time_travel_retention_ms = 0;
