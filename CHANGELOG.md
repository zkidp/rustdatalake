# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.1.0] - 2026-12-11

### Added

- `rdl migrate`: move Iceberg tables from Hive Metastore to rustdatalake without a JVM. `plan` discovers tables and classifies them, `run` copies every referenced file to RustFS and registers the table in Lakekeeper with its snapshot history unchanged, `validate` compares metadata, row counts and column fingerprints (plus your own queries) between source and target, and `status` reports progress read-only. Runs are resumable and `resync` copies only new files ([docs/MIGRATION.md](docs/MIGRATION.md); T27 [#31](https://github.com/zkidp/rustdatalake/pull/31), T28 [#34](https://github.com/zkidp/rustdatalake/pull/34)).
  - S3-compatible sources, including `s3a://` / `s3n://` tables via `--allow-alternative-schemes` (T27, T28).
  - `--map-prefix SRC=DST` to move tables to another bucket or prefix: metadata, manifest lists, manifests and position delete files are rewritten with iceberg-rust's public writers and read back against the source before registration (T31 [#38](https://github.com/zkidp/rustdatalake/pull/38)).
  - HDFS sources through the pure-Rust `hdfs-native` client: HA nameservices with failover, `--source-hdfs-conf-dir`, streaming multipart copies, and Hadoop delegation tokens via `HADOOP_TOKEN_FILE_LOCATION` (T32 [#47](https://github.com/zkidp/rustdatalake/pull/47)).
- External Iceberg REST catalogs: `RDL_CATALOG_KIND=rest` connects `rdl sql` and `rdl seed` to any Iceberg REST catalog with OAuth2 client credentials, a bearer token or custom headers, uses vended credentials without rewriting storage endpoints, and reads `s3://`, `abfss://` and `gs://` locations. Verified locally against Apache Polaris; the default `local` mode is unchanged (T39 [#35](https://github.com/zkidp/rustdatalake/pull/35)).

### Changed

- `ParallelIcebergScanExec` now reports table and per-partition statistics (row counts, byte sizes, and column min/max/null counts from Parquet footers). DataFusion uses them to put the smaller side of a hash join on the build side and to answer unfiltered `COUNT(*)` from metadata. TPC-H SF1 stays 22/22 correct and its warm run improved from 15.8 s to 14.8 s (T38 [#36](https://github.com/zkidp/rustdatalake/pull/36)).

### Fixed

- `rdl migrate` reads gzip-compressed `*.gz.metadata.json` files, as written by iceberg-rust (T28).
- Join-heavy queries no longer run out of memory at scale because of a wrong hash-join build side (see Changed; T38).

### Benchmarks

- Bank daily P&L batch workload (`--workload bank`, simulated general ledger, 12 statements including join-heavy, outer, semi and anti joins). At SF10 on the 4-core dev server, Stack R completes all 84/84 checks in a 155.1 s warm job versus 481.7 s for `j/tuned` (0.32× the time, 0.23× the CPU, 0.28× the peak memory) (T29 [#32](https://github.com/zkidp/rustdatalake/pull/32), [#33](https://github.com/zkidp/rustdatalake/pull/33), T38 [#36](https://github.com/zkidp/rustdatalake/pull/36)).
- Real-time fraud (synchronous decision) and AML (asynchronous alerts) benchmark: open-loop load generator, decision service with pure-Rust XGBoost inference, feature contract, consistency checks, Sparkov and IBM AML dataset replay, and RisingWave, Spark Structured Streaming and Flink groups. Formal cross-engine results are still running (T33 [#37](https://github.com/zkidp/rustdatalake/pull/37), [#43](https://github.com/zkidp/rustdatalake/pull/43), T34 [#44](https://github.com/zkidp/rustdatalake/pull/44), T35 [#42](https://github.com/zkidp/rustdatalake/pull/42), T36 [#40](https://github.com/zkidp/rustdatalake/pull/40)).

### Known Limitations

- `rdl migrate` with Kerberos: the delegation-token path is covered by unit tests but has not been verified end to end against a real KDC; the README gives manual verification steps (T32).
- External catalogs that require AWS SigV4 (AWS Glue, S3 Tables) are not supported yet, pending upstream iceberg-rust support; Azure (`abfss://`) has not been verified against a real account (T39).
- The Arroyo streaming profile remains deferred until an Arroyo release includes the Iceberg sink credential fixes (upstream [ArroyoSystems/arroyo#1247](https://github.com/ArroyoSystems/arroyo/pull/1247)).

## [1.0.0] - 2026-12-08

### Added

- Cargo workspace (`rustdatalake` CLI and `rdl` alias), CI workflow, Apache-2.0 license, and pinned image/crate manifest (`versions.lock`) (T01 [#1](https://github.com/zkidp/rustdatalake/pull/1), T02 [#2](https://github.com/zkidp/rustdatalake/pull/2)).
- Base Docker Compose stack (`deploy/compose.yaml`) running RustFS, Postgres 16, and Lakekeeper bound to `127.0.0.1` (T03 [#3](https://github.com/zkidp/rustdatalake/pull/3)).
- Idempotent `rdl init` bootstrap (`rdl-init`) creating buckets, bootstrapping Lakekeeper, provisioning the `lake` warehouse with STS enabled, and creating the `demo` namespace (T04 [#4](https://github.com/zkidp/rustdatalake/pull/4)).
- Stack lifecycle commands (`rdl up`, `rdl down`, `rdl status`) with CSPRNG random credential generation into `deploy/.env` and automatic project root discovery (T05 [#9](https://github.com/zkidp/rustdatalake/pull/9)).
- Embedded DataFusion + Iceberg REST SQL engine and interactive shell (`rdl sql`, `rdl-sql`) with table/CSV/JSON output, query timing, and Lakekeeper vended credentials (T06 [#5](https://github.com/zkidp/rustdatalake/pull/5)).
- Parallel Iceberg row-group scanner (`ParallelIcebergScanExec`) with Parquet footer caching and 131,072-row group sizing in `rdl-loader` (T18 [#10](https://github.com/zkidp/rustdatalake/pull/10)).
- Pure-Rust TPC-H data generator and Iceberg loader (`rdl-loader`, `rdl seed tpch-sf1` / `tpch-sf0.1`) plus the 22-query TPC-H v3.0.1 correctness suite with SHA-256 verified reference answers (T07 [#6](https://github.com/zkidp/rustdatalake/pull/6), T08 [#8](https://github.com/zkidp/rustdatalake/pull/8)).
- RisingWave streaming ingestion profile (`--stream risingwave`) writing continuous synthetic orders to `demo.orders_rw` with S3 state in RustFS (T09 [#12](https://github.com/zkidp/rustdatalake/pull/12)).
- Standalone `iceberg-compaction` service (`compactor/`, `--compaction`, and `rdl compact`) with RisingWave built-in compaction conflict guard (T11 [#14](https://github.com/zkidp/rustdatalake/pull/14)).
- End-to-end `rdl up` orchestration with step-8 smoke checks (`demo.lineitem` row count, streaming snapshot freshness, compactor liveness) and GitHub Actions integration smoke tests (T12 [#15](https://github.com/zkidp/rustdatalake/pull/15)).
- Bilingual v1.0 documentation (`README.md`, `README_ZH.md`, `CHANGELOG.md`) and workspace version `1.0.0` (T26).

### Benchmarks

- Baseline comparison stacks M (MinIO + Lakekeeper + DataFusion) and J (MinIO + Hive Metastore 3.1.3 + Spark 4.1.4 + Iceberg 1.12.0, `default` and `tuned`) reading identical `rdl-loader` Iceberg tables (T13 [#7](https://github.com/zkidp/rustdatalake/pull/7)).
- Reproducible `rdl bench` harness (`rdl-bench`) with cgroup v2 resource sampling, containerized DataFusion workers, explicit `BEGIN`/`END` `spark-sql` output framing, and raw failure output archival (T14 [#13](https://github.com/zkidp/rustdatalake/pull/13), T19 [#16](https://github.com/zkidp/rustdatalake/pull/16)).
- Storage-driver-independent compressed download image volume accounting (`linux/amd64` OCI manifests, deduplicated by blob digest) and `rdl bench backfill-image-sizes` (T22 [#20](https://github.com/zkidp/rustdatalake/pull/20)).
- Pure-Rust SVG chart and Markdown report generator (`rdl bench report --compare`) and Google Cloud `c3-standard-8` benchmark scripts (`deploy/gcp/`) (T16 [#21](https://github.com/zkidp/rustdatalake/pull/21), T17 [#18](https://github.com/zkidp/rustdatalake/pull/18)).
- Published two independent cloud benchmark runs (`SF1` and `SF10`) in `results/README.md`: Stack R runs `4.78×` (SF1) and `2.77×` (SF10) faster than `j/tuned` with `1,466.82 s` vs `6,224.45 s` SF10 CPU time, and 7/7 comparable warm-round medians repeat within ±15% (T15 [docs/reports/T15.md](docs/reports/T15.md), T16 [#21](https://github.com/zkidp/rustdatalake/pull/21), T17 [#22](https://github.com/zkidp/rustdatalake/pull/22)).
- Root-cause investigation of RustFS vs MinIO range GET performance (`1.22×–1.38×` slower on RustFS `1.0.7`) and upstream issue submissions across RustFS, `iceberg-rust`, `datafusion-iceberg`, and Arroyo (T20 [#17](https://github.com/zkidp/rustdatalake/pull/17), T21 [#19](https://github.com/zkidp/rustdatalake/pull/19), T23 [#23](https://github.com/zkidp/rustdatalake/pull/23), T24 [#24](https://github.com/zkidp/rustdatalake/pull/24)).

### Known Limitations

- Development-only stack with authentication disabled and all host ports bound to `127.0.0.1`; HA, multi-tenancy, Kerberos, Hadoop API, and Helm/Kubernetes are out of scope for v1 (T05 [#9](https://github.com/zkidp/rustdatalake/pull/9), [docs/DESIGN.md](docs/DESIGN.md)).
- Arroyo streaming profile is deferred to v1.1 because Arroyo `v0.16.0` lacks `s3.session-token` mapping for Lakekeeper STS credentials; `rdl up --stream arroyo|both` exits with code `2` (T10 [#11](https://github.com/zkidp/rustdatalake/pull/11), T12 [#15](https://github.com/zkidp/rustdatalake/pull/15)).
- RustFS `1.0.7` incurs `2.4×–3.25×` higher kernel CPU than MinIO on cached 1–4 MiB range GETs due to `purge_delay = 0`, making Stack R `1.22×–1.38×` slower than Stack M; upstream fixed this in `rustfs/rustfs#10124`, pending a new RustFS release for re-benchmarking (T20 [#17](https://github.com/zkidp/rustdatalake/pull/17), T23 [#23](https://github.com/zkidp/rustdatalake/pull/23), T24 [#24](https://github.com/zkidp/rustdatalake/pull/24)).
- Stack J (`default`, 1 GB Spark driver heap) hits `OutOfMemoryError` at SF10 (`14` failures in primary run, `20` in repeat run), while `j/tuned` passes `132/0/0` in both runs (T17 [#22](https://github.com/zkidp/rustdatalake/pull/22)).
- `rdl sql` (`iceberg-datafusion 0.11.0`) enumerates tables at session startup and does not refresh externally created tables within an open session (T06 [#5](https://github.com/zkidp/rustdatalake/pull/5)).
- `ParallelIcebergScanExec` falls back to upstream `IcebergTableScan` for delete files, non-Parquet formats, nested types, or field-id schema evolution, and keeps `with_row_selection_enabled` disabled due to an `iceberg 0.11.0` page-index bug (T18 [#10](https://github.com/zkidp/rustdatalake/pull/10), T21 [#19](https://github.com/zkidp/rustdatalake/pull/19)).
- The first `rdl up` downloads about 13 GB of container images (once extracted; RisingWave is about 11 GB). On a fresh 4-vCPU / 16 GB cloud VM, the first `rdl up --stream risingwave --compaction --seed tpch-sf1` was ready in `350 s`, above the 5-minute target; with images cached it was ready in `94 s`.
- Automated GCP scripts (`deploy/gcp/`) were verified with `--dry-run` only; both published cloud runs executed on manually provisioned `c3-standard-8` VMs (T16 [#21](https://github.com/zkidp/rustdatalake/pull/21)).
