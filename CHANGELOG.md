# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `rdl migrate` (T27, T28): move Iceberg tables from Hive Metastore + S3 to rustdatalake with `plan`, `run`, `validate` (metadata, count and sample levels) and `status`, including `--allow-alternative-schemes` for `s3a://` / `s3n://` tables ([docs/MIGRATION.md](docs/MIGRATION.md)).
- `rdl migrate plan --map-prefix SRC=DST` (T31): move tables to another bucket or prefix. Metadata, manifest lists, manifests and position delete files are rewritten through iceberg-rust's public writers and read back against the source before registration; rewritten objects carry resume markers, and `resync` rewrites only new files.
- Added: HDFS sources for `rdl migrate` (T32) — pure-Rust `hdfs-native` `SourceStore` and read-only `iceberg::io::Storage` with `--source-hdfs-conf-dir`, HA nameservice failover, streaming 16 MiB multipart copies, and `HADOOP_TOKEN_FILE_LOCATION` delegation token support.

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
