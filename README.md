# RustDataLake

English | [中文](README_ZH.md)

A zero-JVM lakehouse in a box: a single Rust CLI (`rustdatalake` / `rdl`) brings up RustFS (object store), Lakekeeper (Iceberg REST catalog), DataFusion (batch SQL), RisingWave (streaming ingestion), and `iceberg-compaction` (small-file compaction), automates warehouse bootstrap and TPC-H seeding, and includes a reproducible benchmark suite against MinIO + Hive Metastore + Spark.

> **Security notice:** By default, **authentication is disabled — development only**. All host ports bind to `127.0.0.1`, and random credentials are generated on first run into `deploy/.env` (gitignored). Do not expose this stack to public networks or use it in production.

## Architecture

```mermaid
flowchart LR
    subgraph sources["Sources"]
        K["Kafka / Redpanda topics"]
        HMS["Existing Hive Metastore<br/>+ S3 / HDFS tables"]
    end

    subgraph rdl["rdl CLI (single Rust binary)"]
        UP["rdl up / init / seed"]
        SQL["rdl sql<br/>(DataFusion)"]
        MIG["rdl migrate"]
        CMP["rdl compact"]
    end

    subgraph lake["Lakehouse (Docker Compose)"]
        RW["RisingWave<br/>streaming ingestion"]
        LK["Lakekeeper<br/>Iceberg REST catalog"]
        PG[("Postgres<br/>catalog metadata")]
        FS[("RustFS<br/>S3 object store")]
        IC["iceberg-compaction<br/>small-file compaction"]
    end

    K --> RW
    RW -- "Iceberg sink" --> LK
    HMS -- "plan / run / validate" --> MIG
    MIG --> LK
    UP -. "bootstrap + TPC-H seed" .-> LK
    SQL -- "REST catalog" --> LK
    LK --- PG
    LK -- "STS credentials" --> FS
    SQL -- "Parquet reads" --> FS
    RW -- "data files + state" --> FS
    CMP --> IC
    IC --> LK
```

Every service is written in Rust except Postgres; no JVM is required. `rdl sql` can also point at any external Iceberg REST catalog (see [Connecting to an External Iceberg REST Catalog](#connecting-to-an-external-iceberg-rest-catalog)).

### Where RustDataLake fits

| Workload | Fit | Evidence |
| --- | --- | --- |
| Batch analytics on the lake (daily jobs, TPC-H style) | **Strong**: 2.8–4.8× faster than Spark with about a quarter of the CPU | [Benchmark Summary](#benchmark-summary) |
| Near-real-time ingestion into the lake (seconds to minutes) | Supported; a dedicated benchmark is in progress ([docs/INGEST.md](docs/INGEST.md)) | — |
| Millisecond-level streaming decisions (card fraud) | **Weaker than Flink**: lower memory, but about 3× the engine CPU and higher feature latency | [Real-time Fraud & AML Benchmark](#real-time-fraud--aml-benchmark) |
| Moving existing Hive + Spark tables onto Iceberg REST | Supported (`rdl migrate`) | [Migrating from Hive Metastore + Spark](#migrating-from-hive-metastore--spark) |

## Benchmark Summary

Figures below come from the primary Google Cloud `c3-standard-8` (8 vCPU, 32 GiB RAM; 8.00 CPUs / 28 GiB per-stack cgroup budget) run (`gcp-manual-20261206`, commit `87c04d5`, 1 cold + 5 warm rounds, 22 TPC-H queries). Reproducibility was checked against a second independent VM (`20261207t000351z-repeat`): 7/7 comparable warm-round medians are within ±15%. Full tables, SVG charts, raw CSVs, and methodology are published in [results/README.md](results/README.md).

| Metric | Stack R (RustFS + Lakekeeper + DataFusion) | Stack M (MinIO + Lakekeeper + DataFusion) | Stack J `tuned` (MinIO + HMS + Spark) | Stack J `default` (MinIO + HMS + Spark) |
| --- | --- | --- | --- | --- |
| SF1 warm-round median (22 queries) | `6.06 s` (**`4.78×`** faster than `j/tuned`) | `4.59 s` | `28.95 s` | `34.97 s` |
| SF10 warm-round median (22 queries) | `68.65 s` (**`2.77×`** faster than `j/tuned`) | `50.23 s` | `190.30 s` | `—` (`14` OOM `FAIL`) |
| SF10 full-stack CPU time (1 cold + 5 warm) | `1,466.82 s` | `1,298.90 s` | `6,224.45 s` (`4.24×` Stack R) | `10,809.15 s` |
| Cold start time (SF1 / SF10) | `18.15 s` / `13.10 s` | `13.07 s` / `13.08 s` | `55.23 s` / `49.82 s` | `49.62 s` / `47.69 s` |
| Compressed container images (`linux/amd64`) | `398.1 MiB` (`601.9 MiB` with `203.8 MiB` `rdl` binary) | `326.4 MiB` (`530.2 MiB` with `203.8 MiB` `rdl` binary) | `1,605.5 MiB` | `1,605.5 MiB` |
| SF10 peak memory median | `14,093.4 MiB` (`13.76 GiB`) | `14,451.7 MiB` (`14.11 GiB`) | `13,999.5 MiB` (`13.67 GiB`) | `8,268.9 MiB` (`14` OOM `FAIL`) |
| SF1 peak memory median | `1,083.8 MiB` | `1,345.6 MiB` | `9,443.6 MiB` | `3,457.8 MiB` |
| Correctness SF1 / SF10 (`MATCH/MISMATCH/FAIL`) | `132/0/0` / `132/0/0` | `132/0/0` / `132/0/0` | `132/0/0` / `132/0/0` | `132/0/0` / `118/0/14` |

![TPC-H SF10 per-query latency](results/charts/tpch_latency_sf10.svg)

| Peak memory | Cold start |
| --- | --- |
| ![Peak memory by stack](results/charts/memory.svg) | ![Cold start time by stack](results/charts/cold_start.svg) |

Key caveats from [results/README.md](results/README.md):

- **Stack R is `1.22×–1.38×` slower than Stack M:** On warm-round medians, Stack R (RustFS `1.0.7`) is `1.32×` (primary) / `1.22×` (repeat) slower than Stack M (MinIO) at SF1 (`6.06 s` vs `4.59 s`; `6.08 s` vs `4.97 s`) and `1.37×` (primary) / `1.38×` (repeat) slower at SF10 (`68.65 s` vs `50.23 s`; `68.30 s` vs `49.39 s`). Investigation ([docs/reports/T20.md](docs/reports/T20.md), [docs/reports/T23.md](docs/reports/T23.md), [docs/reports/T24.md](docs/reports/T24.md)) traced the extra `2.4×–3.25×` kernel CPU on cached 1–4 MiB range GETs to RustFS forcing mimalloc `purge_delay = 0` on Linux, reported in [rustfs/rustfs#10059](https://github.com/rustfs/rustfs/issues/10059). Upstream fixed this in [rustfs/rustfs#10124](https://github.com/rustfs/rustfs/pull/10124); re-benchmarking awaits a new RustFS release.
- **SF10 peak memory is similar across completed stacks (`~13.7–14.1 GiB`):** At SF10, median peak memory for Stack R (`13.76 GiB`), Stack M (`14.11 GiB`), and `j/tuned` (`13.67 GiB`) is close; Stack R's lower memory footprint shows primarily at SF1 (`1,083.8 MiB` vs `9,443.6 MiB` for `j/tuned`) and at idle (`487.3 MiB` vs `1,082.0 MiB` at SF1; `3,117.0 MiB` vs `3,738.0 MiB` at SF10).
- **Artifact volume accounting:** Container image volumes use `linux/amd64` compressed download sizes from OCI/Docker manifests (deduplicated by blob digest per stack; Stack J sums 4 pinned base images plus 3 pinned Maven JARs). Total artifact size for Stacks R and M additionally counts the uncompressed `203.8 MiB` host `rdl` release binary, which is conservative against R and M ([docs/reports/T22.md](docs/reports/T22.md)).

## Real-time Fraud & AML Benchmark

Two streaming workloads from banking, each checked row by row against a reference implementation:

- **W1, card fraud (synchronous):** per-account features in 10-second buckets; a decision service reads them for every transaction. Targets: decision p99 ≤ 100 ms, feature freshness p99 ≤ 2 s.
- **W2, anti-money laundering (asynchronous):** fan-in, fan-out and structuring alerts. Target: alert p99 ≤ 10 s.

Nine groups compare RisingWave v3.1.2, Flink 2.3.1 and Spark 4.1.4 Structured Streaming, each in default and tuned variants, with Redpanda or Kafka. Every system under test is pinned to the same **2 physical cores** of an 8 vCPU cloud VM. Each rate tier runs 300 s of warm-up and 600 s of measurement, and the rate steps up until a tier fails. Full results: [results/fraud/README.md](results/fraud/README.md); report (Chinese): [docs/reports/T37.md](docs/reports/T37.md).

| Max sustainable rate | RisingWave + Redis | Flink tuned | Spark tuned |
| --- | ---: | ---: | ---: |
| W1 card fraud (tx/s) | 500 | **2,000** | 1,000 |
| W2 AML (events/s) | 1,000 | **5,000** | **5,000** |

| At 1,000 events/s | RisingWave + Redis | Flink tuned | Spark tuned |
| --- | ---: | ---: | ---: |
| W1 feature freshness p99 | 2,114 ms | **33 ms** | 1,606 ms |
| W1 CPU, whole stack | 3.41 cores | **1.54 cores** | 3.59 cores |
| W1 memory, whole stack (median) | **3.1 GiB** | 4.5 GiB | 4.6 GiB |
| Idle memory, whole stack | **0.7–0.8 GiB** | 2.1–2.6 GiB | 1.6–2.0 GiB |

| W1 max sustainable throughput | W2 max sustainable throughput |
| --- | --- |
| ![W1 max sustainable throughput](results/fraud/charts/max_sustainable_throughput_w1.svg) | ![W2 max sustainable throughput](results/fraud/charts/max_sustainable_throughput_w2.svg) |

![CPU and memory per 1,000 TPS](results/fraud/charts/resource_per_1k_tps.svg)

What we learned:

- **Flink is the better choice for millisecond-level streaming decisions.** RisingWave keeps its state in object storage, which costs about 3× the engine CPU on this small budget. A larger state cache cut object-store reads by 88% but did not remove the backlog.
- **RisingWave uses less memory and is simpler to run**: the whole pipeline is about 390 lines of SQL, and results are served over a Postgres endpoint and landed in Iceberg row for row.
- **Part of the gap was our object store**: RustFS was OOM-killed at 768 MiB. Giving it 1,152 MiB within the same total budget let RisingWave sustain W1 at 1,000 tx/s with freshness p99 392 ms (sensitivity run, not part of the main table).
- We shared these results with the RisingWave team in [risingwavelabs discussion #28407](https://github.com/orgs/risingwavelabs/discussions/28407).

## Components

| Component | Role | Host ports (`127.0.0.1` only) | Status |
| --- | --- | --- | --- |
| RustFS | S3-compatible object store (`lake`, `stream-state` buckets) | `9000` API, `9001` console | Always on |
| Postgres 16 | Metadata database for Lakekeeper and RisingWave meta | `5432` | Always on |
| Lakekeeper | Iceberg REST catalog (STS temporary credentials enabled) | `8181` | Always on |
| `rdl sql` (DataFusion) | Batch query engine and interactive SQL shell embedded in the CLI | None | Built in |
| RisingWave | Streaming ingestion into `demo.orders_rw` | `4566` | `--stream risingwave` |
| `iceberg-compaction` | Standalone small-file compaction daemon and `rdl compact` | None | `--compaction` |
| Arroyo | Streaming ingestion into `demo.orders_arroyo` | `5115` | **Deferred to v1.1**, see [docs/reports/T10.md](docs/reports/T10.md) |

Note: Running `rdl up --stream arroyo` or `rdl up --stream both` exits immediately with code `2` explaining that Arroyo is deferred to v1.1, without starting any containers.

## Prerequisites

- **Docker** (with the Compose v2 plugin; `docker compose version` must work)
- **16 GB RAM** and about **20 GB of free disk** (container images take about 13 GB once extracted, plus TPC-H data)
- **Rust toolchain** (only required if installing from source; version pinned in [`rust-toolchain.toml`](rust-toolchain.toml))

## Quick Start

### 1. Install the CLI

#### Option 1: Download a prebuilt archive (Recommended)

Download `rustdatalake-<version>-<target>.tar.gz` (`.zip` on Windows) and `SHA256SUMS` from [GitHub Releases](https://github.com/zkidp/rustdatalake/releases). Prebuilt archives are provided for:

- `x86_64-unknown-linux-gnu`
- `aarch64-unknown-linux-gnu`
- `x86_64-pc-windows-msvc`
- `aarch64-apple-darwin`
- `x86_64-apple-darwin`

Verify the SHA-256 checksum, extract the archive, and enter `rustdatalake-<version>/` (the archive includes both `rustdatalake` and `rdl` binaries along with `deploy/`, `versions.lock`, and `bench/`, so no git clone is required):

**bash** (Linux; on macOS, replace `sha256sum -c SHA256SUMS --ignore-missing` with `shasum -a 256 -c SHA256SUMS --ignore-missing`)

```bash
sha256sum -c SHA256SUMS --ignore-missing
tar -xzf rustdatalake-1.1.0-x86_64-unknown-linux-gnu.tar.gz
cd rustdatalake-1.1.0
```

**PowerShell**

```powershell
$archive = "rustdatalake-1.1.0-x86_64-pc-windows-msvc.zip"
$expected = (Select-String -Path SHA256SUMS -Pattern ([regex]::Escape($archive))).Line.Split()[0]
$actual = (Get-FileHash -Algorithm SHA256 $archive).Hash.ToLowerInvariant()
if ($actual -ne $expected.ToLowerInvariant()) { throw "Checksum mismatch: $actual != $expected" }
Expand-Archive -Path $archive -DestinationPath .
Set-Location rustdatalake-1.1.0
```

Run commands below as `./rdl ...` (or `.\rdl.exe ...` on Windows), or add the extracted directory to your `PATH`.

#### Option 2: Install from source

Installs both `rustdatalake` and the short alias `rdl`:

**bash**

```bash
git clone https://github.com/zkidp/rustdatalake.git
cd rustdatalake
cargo install --path crates/rdl-cli
```

**PowerShell**

```powershell
git clone https://github.com/zkidp/rustdatalake.git
Set-Location rustdatalake
cargo install --path crates/rdl-cli
```

### 2. Start, Initialize, Stream, and Seed

From the extracted release directory or repository root, run the full command (starts base services + RisingWave streaming + compaction daemon + seeds TPC-H SF1 + runs smoke checks before printing ready):

**bash**

```bash
rdl up --stream risingwave --compaction --seed tpch-sf1
```

**PowerShell**

```powershell
rdl up --stream risingwave --compaction --seed tpch-sf1
```

> Note: When `--compaction` is enabled, the compactor image is pulled from `ghcr.io/zkidp/rdl-compactor`. Set `RDL_COMPACTOR_BUILD=local` to build the image locally from `compactor/` instead.

> **First run takes longer:** The first `rdl up` downloads all container images (about 13 GB once extracted; the RisingWave image alone is about 11 GB). On a fresh 4-vCPU / 16 GB cloud VM, the first full command above was ready in about 6 minutes (`350 s`, of which `256 s` went to starting RisingWave, mostly the image pull); with images already cached, the same command was ready in `94 s`. Download time depends on your network.

For a smaller quick trial (using the SF0.1 dataset without compaction):

**bash**

```bash
rdl up --stream risingwave --seed tpch-sf0.1
```

**PowerShell**

```powershell
rdl up --stream risingwave --seed tpch-sf0.1
```

Check service health and table counts:

**bash**

```bash
rdl status
```

**PowerShell**

```powershell
rdl status
```

### 3. Example SQL Queries

Query both the batch TPC-H tables and the RisingWave streaming table via DataFusion (`rdl sql`; omit `-e` for an interactive SQL shell):

**bash**

```bash
# 1. Verify TPC-H SF1 demo.lineitem row count (expected: 6,001,215)
rdl sql -e "SELECT count(*) AS lineitem_rows FROM demo.lineitem"

# 2. Aggregate revenue by return flag and line status (TPC-H batch analytics)
rdl sql -e "SELECT l_returnflag, l_linestatus, count(*) AS cnt, round(sum(l_extendedprice * (1 - l_discount)), 2) AS revenue FROM demo.lineitem GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus"

# 3. Query the streaming orders table continuously written by RisingWave
rdl sql -e "SELECT count(*) AS order_cnt, round(sum(amount), 2) AS total_amount FROM demo.orders_rw"
```

**PowerShell**

```powershell
# 1. Verify TPC-H SF1 demo.lineitem row count (expected: 6,001,215)
rdl sql -e "SELECT count(*) AS lineitem_rows FROM demo.lineitem"

# 2. Aggregate revenue by return flag and line status (TPC-H batch analytics)
rdl sql -e "SELECT l_returnflag, l_linestatus, count(*) AS cnt, round(sum(l_extendedprice * (1 - l_discount)), 2) AS revenue FROM demo.lineitem GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus"

# 3. Query the streaming orders table continuously written by RisingWave
rdl sql -e "SELECT count(*) AS order_cnt, round(sum(amount), 2) AS total_amount FROM demo.orders_rw"
```

To trigger one-off small-file compaction on a table immediately, run `rdl compact demo.orders_rw`.

### 4. Clean Up

Stop containers while keeping volumes, or stop and remove all data volumes:

**bash**

```bash
# Stop containers, keep data
rdl down

# Stop containers and remove all data volumes
rdl down --volumes --yes
```

**PowerShell**

```powershell
# Stop containers, keep data
rdl down

# Stop containers and remove all data volumes
rdl down --volumes --yes
```

## Migrating from Hive Metastore + Spark

`rdl migrate` moves Iceberg tables registered in a Hive Metastore (HMS) and stored on S3-compatible storage (MinIO or any S3 endpoint) or HDFS (including HA nameservices, without JVM or libhdfs) into rustdatalake: it copies every file a table references to RustFS (rewriting metadata, manifests, and position delete files when paths change), registers the table in Lakekeeper with its snapshot history unchanged, and validates the result. It never writes to the source metastore or storage. The design is [docs/MIGRATION.md](docs/MIGRATION.md).

**Not migrated:** non-Iceberg Hive tables (Parquet/ORC/text), Hive views and Iceberg views. `rdl migrate plan` lists each of them with the reason, and convert-to-Iceberg hints for tables; see [docs/MIGRATION.md](docs/MIGRATION.md) for the full list of blocked reasons.

**Source credentials** are read only from environment variables, never from the command line, and are never written to the plan or journal:

| Variable | Meaning |
| --- | --- |
| `RDL_MIGRATE_SOURCE_ACCESS_KEY_ID` | Source S3 access key (required for S3 sources) |
| `RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY` | Source S3 secret key (required for S3 sources) |
| `RDL_MIGRATE_SOURCE_SESSION_TOKEN` | Source S3 session token (optional) |
| `HADOOP_USER_NAME` | Effective user name for simple-auth HDFS clusters (optional) |
| `HADOOP_TOKEN_FILE_LOCATION` | Path to a Hadoop delegation token file for Kerberos-enabled HDFS clusters (read by `hdfs-native`, never logged or copied by `rdl`) |

Tables whose paths use `s3a://` or `s3n://` need `--allow-alternative-schemes` on both `plan` and `run`; `run` then sets `allow-alternative-protocols: true` on the target warehouse. Lakekeeper only accepts that change together with the storage credential, so `rdl` re-sends its own RustFS credential from `deploy/.env`, and only for a warehouse on the configured RustFS endpoint.

**Changing the bucket or prefix.** By default every file keeps its bucket and key. To move tables, give `--map-prefix SRC=DST` to `plan` (repeatable; the longest matching `SRC` wins, matched by whole path segment, so `s3://lake/wh` does not cover `s3://lake/wh2`). `SRC` may be `s3://`, `s3a://`, `s3n://`, or `hdfs://`; `DST` must be an `s3://` prefix. The mappings are stored in the plan, so `run`, `validate` and `status` need no extra option.

```bash
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 \
  --map-prefix s3://lake/hms-warehouse=s3://lake2/migrated --out migrate-plan.json
```

```powershell
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 `
  --map-prefix s3://lake/hms-warehouse=s3://lake2/migrated --out migrate-plan.json
```

Tables whose paths change get `action: rewrite`: metadata.json files, manifest lists, manifests and position delete files are rewritten with the new paths (and read back and compared with the source before anything is registered), while data files, equality delete files and statistics files are copied byte-for-byte to the new keys. A target bucket other than `lake` is created together with a Lakekeeper warehouse of the same name (query it with `RDL_WAREHOUSE=lake2 rdl sql ...`). With any mapping, every path a table references must be under some `SRC`, or the table is `blocked: unmapped-path`; add an identity rule such as `--map-prefix s3://lake/other=s3://lake/other` to copy such a table unchanged. Rewriting format-version 3 tables and position delete files that store deleted rows (`row` column) is not supported (`blocked: rewrite-unsupported:...`). An interrupted run resumes: rewritten objects carry `x-amz-meta-rdl-migrate-source` and `x-amz-meta-rdl-migrate-table-uuid`, and only an object with this table's markers is reused; anything else at that key blocks the table as `target-object-conflict` and is never overwritten. A `resync` rewrites only the new metadata files, manifest lists and manifests.

**HDFS sources.** HDFS tables must be mapped to an `s3://` destination with `--map-prefix` (without a mapping, `plan` still reads HDFS metadata and classifies each table as `blocked: rewrite-required`). `--source-s3-endpoint` and S3 source credentials are not required when migrating only from HDFS. Hadoop configuration (`core-site.xml` and `hdfs-site.xml`) is loaded in precedence order: `--source-hdfs-conf-dir`, `HADOOP_CONF_DIR`, then `HADOOP_HOME/etc/hadoop`, and `--source-hdfs-conf-dir` is stored in the plan for `run` and `validate`.

**bash**

```bash
export HADOOP_USER_NAME=hadoop
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-hdfs-conf-dir /etc/hadoop/conf \
  --map-prefix hdfs://ns1/warehouse=s3://lake/hdfs-migrated --out migrate-plan.json
rdl migrate run migrate-plan.json
rdl migrate validate migrate-plan.json
```

**PowerShell**

```powershell
$env:HADOOP_USER_NAME = 'hadoop'
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-hdfs-conf-dir C:\hadoop\conf `
  --map-prefix hdfs://ns1/warehouse=s3://lake/hdfs-migrated --out migrate-plan.json
rdl migrate run migrate-plan.json
rdl migrate validate migrate-plan.json
```

- **HA configuration:** place your cluster's `core-site.xml` and `hdfs-site.xml` (containing `dfs.nameservices`, `dfs.ha.namenodes.<ns>`, `dfs.namenode.rpc-address.<ns>.*`, and `dfs.client.failover.proxy.provider.<ns>`) in `--source-hdfs-conf-dir` (or `HADOOP_CONF_DIR`). `hdfs-native` fails over automatically across configured NameNodes. Each URI authority is matched literally: if a table mixes `hdfs://ns1/warehouse/...` and `hdfs://nn1:8020/warehouse/...`, pass a `--map-prefix` for each authority.
- **Network requirements:** the host running `rdl migrate` must be able to open TCP connections directly to the NameNode RPC port(s) and to every DataNode's data-transfer port. If DataNodes advertise internal container/private hostnames instead of reachable IPs, set `dfs.client.use.datanode.hostname=true` in `hdfs-site.xml` and ensure those hostnames resolve from the migration host.
- **Kerberos-enabled clusters (delegation token + `--tables-file`):** `rdl` does not link GSSAPI or handle keytabs (see [docs/MIGRATION.md](docs/MIGRATION.md), D10). Instead, fetch an HDFS delegation token on a cluster gateway where `kinit` is already available, point `HADOOP_TOKEN_FILE_LOCATION` to that file, and use `--tables-file` instead of `--hms-uri` when HMS requires SASL GSSAPI. Delegation tokens have a limited lifetime (typically 24 hours, max 7 days); if a long migration expires, re-run `hdfs fetchdt` and resume `rdl migrate run` (`rdl` reports `source-unreadable:hdfs-auth` without retrying).

  **bash**

  ```bash
  # On a cluster gateway with an active Kerberos ticket:
  hdfs fetchdt --renewer "$USER" /tmp/hdfs.token
  export HADOOP_TOKEN_FILE_LOCATION=/tmp/hdfs.token

  rdl migrate plan --tables-file tables.txt --source-hdfs-conf-dir /etc/hadoop/conf \
    --map-prefix hdfs://ns1/warehouse=s3://lake/hdfs-migrated --out migrate-plan.json
  rdl migrate run migrate-plan.json
  rdl migrate validate migrate-plan.json
  ```

  **PowerShell**

  ```powershell
  # Copy /tmp/hdfs.token generated on the cluster gateway with `hdfs fetchdt`:
  $env:HADOOP_TOKEN_FILE_LOCATION = 'C:\path\to\hdfs.token'

  rdl migrate plan --tables-file tables.txt --source-hdfs-conf-dir C:\hadoop\conf `
    --map-prefix hdfs://ns1/warehouse=s3://lake/hdfs-migrated --out migrate-plan.json
  rdl migrate run migrate-plan.json
  rdl migrate validate migrate-plan.json
  ```

  Two ways to generate `tables.txt` (one `db.table <metadata-location>` per line):

  1. **Spark SQL** (run on the gateway against your HiveCatalog `hms`):

     ```bash
     spark-sql -S -e "SHOW TABLES IN mydb" | awk '{print "mydb."$2}' | while read -r tbl; do
       loc=$(spark-sql -S -e "SELECT file FROM hms.${tbl}.metadata_log_entries ORDER BY timestamp DESC LIMIT 1" | tail -n1)
       [ -n "$loc" ] && echo "${tbl} ${loc}"
     done > tables.txt
     ```

  2. **HMS backend database SQL** (PostgreSQL / MySQL query on `DBS`, `TBLS`, `TABLE_PARAMS`):

     ```sql
     SELECT d."NAME" || '.' || t."TBL_NAME" || ' ' || p."PARAM_VALUE"
     FROM "TBLS" t
     JOIN "DBS" d ON t."DB_ID" = d."DB_ID"
     JOIN "TABLE_PARAMS" tp ON t."TBL_ID" = tp."TBL_ID"
       AND LOWER(tp."PARAM_KEY") = 'table_type' AND UPPER(tp."PARAM_VALUE") = 'ICEBERG'
     JOIN "TABLE_PARAMS" p ON t."TBL_ID" = p."TBL_ID"
       AND p."PARAM_KEY" = 'metadata_location'
     ORDER BY d."NAME", t."TBL_NAME";
     ```

**Cutover** (the source keeps serving until step 8; replace the host names with yours):

1. Start rustdatalake (no `--seed` needed).
2. Provide source access: for S3 set the source credential env vars; for HDFS prepare `core-site.xml` / `hdfs-site.xml` (and for Kerberos clusters run `hdfs fetchdt` + prepare `--tables-file`).
3. Plan: review the non-Iceberg list, every `blocked` reason, and path mappings (HDFS sources require `--map-prefix`). `plan` is read-only on both sides.
4. Copy and register. The source can keep running; most data is copied now.
5. Stop every writer on the source (Spark jobs, streaming jobs, maintenance).
6. Plan and run again: only new files are copied and tables move forward (`resync`). Re-fetch the HDFS delegation token first if it has expired.
7. Validate (`--level metadata|count|sample`, default `sample`; `--queries FILE.sql` is repeatable) and check the status of every table.
8. Switch reads and writes to rustdatalake. Keep the source until you decide to delete it; `rdl migrate` never deletes source data.

**bash**

```bash
# 1
rdl up
# 2
export RDL_MIGRATE_SOURCE_ACCESS_KEY_ID='<source access key>'
export RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY='<source secret key>'
# 3
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 --out migrate-plan.json
# 4
rdl migrate run migrate-plan.json
# 5: stop all writers on the source
# 6
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 --out migrate-plan.json
rdl migrate run migrate-plan.json
# 7
rdl migrate validate migrate-plan.json --queries my-check.sql
rdl migrate status migrate-plan.json
```

**PowerShell**

```powershell
# 1
rdl up
# 2
$env:RDL_MIGRATE_SOURCE_ACCESS_KEY_ID = '<source access key>'
$env:RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY = '<source secret key>'
# 3
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 --out migrate-plan.json
# 4
rdl migrate run migrate-plan.json
# 5: stop all writers on the source
# 6
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 --out migrate-plan.json
rdl migrate run migrate-plan.json
# 7
rdl migrate validate migrate-plan.json --queries my-check.sql
rdl migrate status migrate-plan.json
```

`run` appends progress to `migrate-plan.json.journal.jsonl`; `validate` writes `migrate-plan.json.validation.json`. Use `--tables-file` instead of `--hms-uri` when the metastore requires Kerberos ([docs/MIGRATION.md](docs/MIGRATION.md), D2 and D10). Rollback: until step 8 the source is untouched, so you can return to it at any time; after step 8, new commits on rustdatalake are not written back to the source.

**Exit codes:**

| Command | `0` | `1` | `2` |
| --- | --- | --- | --- |
| `rdl migrate plan` | Plan written | Error | `--fail-on-skipped` and some table is non-Iceberg or a view |
| `rdl migrate run` | Every `ready` / `resync` table completed | Error, or a rewritten file failed its read-back check (that table is `failed` and not registered) | Some table is `blocked`, `stale` or `diverged`; the others completed |
| `rdl migrate validate` | Every migrated table and query matches | Any difference or read failure, or an error | — |
| `rdl migrate status` | Status printed (read-only) | Error | — |

## Connecting to an External Iceberg REST Catalog

By default (`RDL_CATALOG_KIND=local`), `rdl` manages and connects to the local RustFS + Lakekeeper stack. To query (`rdl sql`, including `INSERT INTO`), load (`rdl seed`), or check (`rdl status`) an external Iceberg REST catalog, set `RDL_CATALOG_KIND=rest`. Local stack lifecycle commands (`rdl up`, `rdl down`, `rdl init`, `rdl compact`) refuse to run when `RDL_CATALOG_KIND=rest`.

### Configuration Variables

| Variable | Values / Format | Description |
| --- | --- | --- |
| `RDL_CATALOG_KIND` | `local` (default) or `rest` | `local` preserves the local Lakekeeper + RustFS behavior unchanged |
| `RDL_CATALOG_URI` | `http(s)://...` | Required in `rest` mode; root REST catalog URL (no `/catalog` suffix is appended) |
| `RDL_WAREHOUSE` | String (default `lake`) | Warehouse or catalog identifier passed to the REST catalog |
| `RDL_NAMESPACE` | String (default `demo`) | Default namespace for `rdl sql`, `rdl seed`, and `rdl status` |
| `RDL_CATALOG_AUTH` | `none` (default), `token`, `oauth2` | Authentication mode in `rest` mode |
| `RDL_CATALOG_TOKEN` | String | Static bearer token when `RDL_CATALOG_AUTH=token` |
| `RDL_CATALOG_CREDENTIAL` | `client_id:client_secret` | OAuth2 client credentials when `RDL_CATALOG_AUTH=oauth2` |
| `RDL_CATALOG_OAUTH2_URI` | `http(s)://...` | Optional OAuth2 token endpoint; defaults to `<RDL_CATALOG_URI>/v1/oauth/tokens` |
| `RDL_CATALOG_SCOPE` | String (default `catalog`) | Optional OAuth2 scope (e.g. `PRINCIPAL_ROLE:ALL` for Polaris / Snowflake Open Catalog) |
| `RDL_CATALOG_HEADER_<NAME>` | String | Extra HTTP header forwarded as `header.<name>`. Conversion rule: `__` decodes to `_`, single `_` decodes to `-`, ASCII letters are lowercased (e.g. `RDL_CATALOG_HEADER_POLARIS_REALM=POLARIS` -> `polaris-realm`). Use `RDL_CATALOG_ACCESS_DELEGATION` instead of setting `X-Iceberg-Access-Delegation` manually |
| `RDL_CATALOG_ACCESS_DELEGATION` | `vended-credentials` (default), `none` | `vended-credentials` sends `X-Iceberg-Access-Delegation: vended-credentials`; `none` omits the header and relies on local cloud credentials |

All credentials (`RDL_CATALOG_TOKEN`, `RDL_CATALOG_CREDENTIAL`, custom header values, and storage keys) are redacted from `Debug` output, logs, error messages, and `rdl status`.

### Storage Selection and Credentials

In `rest` mode, `rdl` does **not** rewrite storage endpoints or force `path-style` / region overrides; it uses the catalog-returned table properties and selects the OpenDAL backend from each table location URI:

- **S3 (`s3://`, `s3a://`):** uses catalog-vended credentials (`s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`) when returned; otherwise falls back to the standard AWS chain (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION` / `AWS_DEFAULT_REGION`, `AWS_ENDPOINT_URL`, `AWS_PROFILE` / `~/.aws/credentials`, Web Identity, and ECS/EC2 instance metadata).
- **ADLS Gen2 (`abfss://`, `abfs://`, `wasbs://`, `wasb://`):** uses catalog-returned `adls.*` properties (`adls.account-name`, `adls.account-key`, `adls.sas-token`, or service principal `adls.tenant-id`/`adls.client-id`/`adls.client-secret`) when present; otherwise uses OpenDAL's Azure credential chain (`AZURE_STORAGE_ACCOUNT_NAME` + `AZURE_STORAGE_ACCOUNT_KEY`, `AZURE_STORAGE_SAS_TOKEN`, `AZURE_STORAGE_BEARER_TOKEN`, Azure CLI `az login`, service principal `AZURE_TENANT_ID`/`AZURE_CLIENT_ID`/`AZURE_CLIENT_SECRET` or `AZURE_CLIENT_CERTIFICATE_PATH`, Azure Pipelines / Workload Identity, and Azure VM Managed Identity).
- **GCS (`gs://`, `gcs://`):** uses catalog-returned `gcs.*` properties (`gcs.oauth2.token`, `gcs.credentials-json`) when present; otherwise uses OpenDAL's Google Cloud credential chain (`GOOGLE_APPLICATION_CREDENTIALS`, Application Default Credentials from `gcloud auth application-default login`, and GCE VM metadata).

### Examples

#### Local Apache Polaris (verified via `it_catalog_rest`)

Start the test stack with `deploy/compose.polaris.yaml`, create a catalog, then connect with OAuth2:

```bash
export RDL_CATALOG_KIND=rest
export RDL_CATALOG_URI="http://127.0.0.1:18181/api/catalog"
export RDL_WAREHOUSE="polaris_wh"
export RDL_NAMESPACE="demo"
export RDL_CATALOG_AUTH=oauth2
export RDL_CATALOG_CREDENTIAL="<client_id>:<client_secret>"
export RDL_CATALOG_SCOPE="PRINCIPAL_ROLE:ALL"
export RDL_CATALOG_HEADER_POLARIS_REALM="POLARIS"
# Use `none` + AWS_* env vars when local S3-compatible storage has no STS endpoint:
export RDL_CATALOG_ACCESS_DELEGATION=none
export AWS_ACCESS_KEY_ID="<s3_access_key>"
export AWS_SECRET_ACCESS_KEY="<s3_secret_key>"
export AWS_REGION="us-east-1"
export AWS_ENDPOINT_URL="http://127.0.0.1:19000"

rdl status
rdl seed tpch-sf0.1
rdl sql -e "SELECT count(*) FROM demo.lineitem"
```

#### Databricks Unity Catalog *(not verified on a real account; planned for T40)*

```bash
export RDL_CATALOG_KIND=rest
export RDL_CATALOG_URI="https://<workspace-host>/api/2.1/unity-catalog/iceberg-rest"
export RDL_WAREHOUSE="<unity_catalog_name>"
export RDL_NAMESPACE="<schema_name>"
# Option A: Personal access token
export RDL_CATALOG_AUTH=token
export RDL_CATALOG_TOKEN="<databricks_pat>"
# Option B: OAuth2 service principal (replace AUTH/TOKEN above)
# export RDL_CATALOG_AUTH=oauth2
# export RDL_CATALOG_CREDENTIAL="<client_id>:<client_secret>"
# export RDL_CATALOG_OAUTH2_URI="https://<workspace-host>/oidc/v1/token"
# export RDL_CATALOG_SCOPE="all-apis"

rdl status
rdl sql -e "SHOW TABLES"
```

#### Snowflake Open Catalog and Horizon *(not verified on a real account; planned for T40)*

```bash
# Snowflake Open Catalog (Polaris-based)
export RDL_CATALOG_KIND=rest
export RDL_CATALOG_URI="https://<account-identifier>.snowflakecomputing.com/polaris/api/catalog"
export RDL_WAREHOUSE="<catalog_name>"
export RDL_NAMESPACE="<namespace>"
export RDL_CATALOG_AUTH=oauth2
export RDL_CATALOG_CREDENTIAL="<client_id>:<client_secret>"
export RDL_CATALOG_SCOPE="PRINCIPAL_ROLE:<role_name>"

# Snowflake Horizon Iceberg REST
# export RDL_CATALOG_URI="https://<account-identifier>.snowflakecomputing.com/polaris/api/catalog"
# export RDL_WAREHOUSE="<database_name>"
# export RDL_CATALOG_AUTH=token
# export RDL_CATALOG_TOKEN="<programmatic_access_token_or_oauth_token>"

rdl status
rdl sql -e "SHOW TABLES"
```

### Currently Unsupported (External Catalogs)

- **AWS SigV4 signing (`glue`, `s3tables`):** `iceberg-catalog-rest 0.11.0` does not ship SigV4 catalog authentication, so AWS Glue Data Catalog and AWS S3 Tables REST endpoints cannot be connected yet (tracked upstream in [apache/iceberg-rust#1236](https://github.com/apache/iceberg-rust/issues/1236), [#3092](https://github.com/apache/iceberg-rust/pull/3092), [#2660](https://github.com/apache/iceberg-rust/pull/2660); see [docs/reports/T39.md](docs/reports/T39.md)).
- **Remote S3 signing (`s3.remote-signing-enabled=true`):** `iceberg-rust 0.11.0` does not support remote signing; `rdl` fails explicitly instead of silently falling back.
- **ADLS Gen2 (`abfss://`) end-to-end emulator verification:** `opendal-azdls` is enabled and covered by URI-selection unit tests, but Azurite lacks full ADLS Gen2 DFS API compatibility; live Azure verification is deferred to T40.

## Known Limitations

- **Development only (authentication disabled):** No service authentication is enabled; host ports bind only to `127.0.0.1` and credentials are written to `deploy/.env`. High availability, multi-tenancy, Kerberos, Hadoop API compatibility, and Helm/Kubernetes are out of scope for v1 ([docs/DESIGN.md](docs/DESIGN.md), [docs/reports/T05.md](docs/reports/T05.md)).
- **Arroyo deferred to v1.1:** Arroyo `v0.16.0` cannot write to Lakekeeper when STS temporary credentials are enabled because `s3.session-token` is not mapped in its Iceberg sink and static credentials collide with vended STS tokens. `rdl up --stream arroyo` and `--stream both` exit with code `2` ([docs/reports/T10.md](docs/reports/T10.md), [ArroyoSystems/arroyo#1244](https://github.com/ArroyoSystems/arroyo/issues/1244)).
- **RustFS range GET overhead (fixed upstream, pending release):** RustFS `1.0.7` is `1.22×–1.38×` slower than MinIO in our TPC-H benchmarks due to `purge_delay = 0` causing `2.4×–3.25×` kernel CPU on cached 1–4 MiB range GETs ([results/README.md](results/README.md), [docs/reports/T20.md](docs/reports/T20.md), [docs/reports/T23.md](docs/reports/T23.md), [docs/reports/T24.md](docs/reports/T24.md), [rustfs/rustfs#10059](https://github.com/rustfs/rustfs/issues/10059)). Upstream fixed the default in [rustfs/rustfs#10124](https://github.com/rustfs/rustfs/pull/10124); re-benchmarking waits on a new RustFS release.
- **Stack J (`default`) OOM at SF10:** With Spark's default 1 GB driver heap, `j/default` fails with `OutOfMemoryError` on SF10 (`14` failures in the primary run, `20` in the repeat run); `j/tuned` passes `132/0/0` in both runs ([results/README.md](results/README.md)).
- **Session-scoped catalog enumeration in `rdl sql`:** Upstream `IcebergCatalogProvider` (`iceberg-datafusion 0.11.0`) lists tables once at session creation; tables created externally require opening a new `rdl sql` session ([docs/reports/T06.md](docs/reports/T06.md), [apache/datafusion-iceberg#166](https://github.com/apache/datafusion-iceberg/pull/166)).
- **Parallel scan fallback and disabled page-index row selection:** `ParallelIcebergScanExec` falls back to upstream `IcebergTableScan` for tables with delete files, non-Parquet formats, nested types, or schema evolution requiring field-id mapping, and keeps `with_row_selection_enabled` disabled to avoid a `0`-row bug in `iceberg 0.11.0` ([docs/reports/T18.md](docs/reports/T18.md), [docs/reports/T21.md](docs/reports/T21.md), fixed on upstream `main` in [apache/iceberg-rust#3314](https://github.com/apache/iceberg-rust/pull/3314)).
- **Benchmark scope and GCP scripts:** Published benchmarks cover single-node, read-only TPC-H queries at SF1 and SF10 only; R/M DataFusion workers use `--network host` while Spark uses a Compose bridge network ([results/README.md](results/README.md)). The GCP provisioning scripts under `deploy/gcp/` were verified with `--dry-run` only; both published cloud runs executed on manually provisioned `c3-standard-8` VMs ([docs/reports/T16.md](docs/reports/T16.md)).

## Reproducing Benchmarks

Running `rdl bench` requires Linux with Docker and cgroup v2 (`rdl bench report` and `rdl bench backfill-image-sizes` also run on Windows/macOS).

**bash**

```bash
# Run all stacks locally (SF1, 4 CPUs / 12 GiB cgroup profile)
rdl bench all --profile local

# Run the full cloud profile (SF1 + SF10, 8 CPUs / 28 GiB cgroup profile)
rdl bench all --profile cloud --seed 20261206

# Generate SVG charts, summary README, and reproducibility comparison
rdl bench report results/cloud/gcp-manual-20261206 --compare results/cloud/20261207t000351z-repeat --output results
```

**PowerShell** (offline report regeneration on Windows)

```powershell
# Regenerate SVG charts, summary README, and reproducibility comparison from archived results
rdl bench report results/cloud/gcp-manual-20261206 --compare results/cloud/20261207t000351z-repeat --output results
```

See [results/README.md](results/README.md) for the exact commit, pinned image digests, and full reproducibility steps; see [docs/DESIGN.md](docs/DESIGN.md), [bench/stacks/README.md](bench/stacks/README.md), [deploy/gcp/README.md](deploy/gcp/README.md), [docs/reports/T16.md](docs/reports/T16.md), [docs/reports/T17.md](docs/reports/T17.md), and [docs/reports/T22.md](docs/reports/T22.md) for stack setup, cloud scripts, and metric definitions.

## Upstream Contributions

Public issues, pull requests and comments submitted upstream during development (tracked in [docs/upstream/README.md](docs/upstream/README.md) and [docs/PLAN.md](docs/PLAN.md)):

| Upstream repository | Issue / Comment | Summary | Status |
| --- | --- | --- | --- |
| `rustfs/rustfs` | [#10309](https://github.com/rustfs/rustfs/pull/10309) | Pull request: accept standard six-part KMS key ARNs in session policies, and keep KMS resources from granting S3 access in bucket policies | Merged (2026-12-12) |
| `ArroyoSystems/arroyo` | [#1247](https://github.com/ArroyoSystems/arroyo/pull/1247) | Pull request: Iceberg sink path-style lookup and static-credential STS token handling (fixes #1244) | PR opened (2026-12-10), awaiting review |
| `risingwavelabs/risingwave` | [Discussion #28407](https://github.com/orgs/risingwavelabs/discussions/28407) | Real-time fraud & AML benchmark against Flink and Spark on a 2-core budget, with questions for the RisingWave team | Posted (2026-12-13) |
| `rustfs/rustfs` | [#10059](https://github.com/rustfs/rustfs/issues/10059) | 2.4×–3.25× higher kernel CPU and ~2.3× higher TTFB than MinIO on cached 1–4 MiB range GETs, with follow-up T23 mimalloc `purge_delay` A/B data | Submitted (2026-12-07; follow-up 2026-12-08); fixed upstream in [#10124](https://github.com/rustfs/rustfs/pull/10124), TTFB follow-up in [#10126](https://github.com/rustfs/rustfs/pull/10126) |
| `apache/iceberg-rust` | [#3847](https://github.com/apache/iceberg-rust/issues/3847) | `ArrowReader` unconditionally enables Parquet `RowFilter` (doubling S3 range GETs per row group) and lacks Parquet footer caching | Submitted (2026-12-07) |
| `apache/iceberg-rust` | [#3868](https://github.com/apache/iceberg-rust/pull/3868) | Pull request: opt-in `ArrowReaderOptions::row_filter_enabled`, so callers that re-apply the predicate avoid the second range GET per row group (part of #3847) | PR opened (2026-12-09), awaiting review |
| `ArroyoSystems/arroyo` | [#1244](https://github.com/ArroyoSystems/arroyo/issues/1244) | Iceberg sink missing `s3.session-token` mapping in `v0.16.0` and `our_config.remove("s3.path-style-access")` / STS credential conflict | Submitted (2026-12-07) |
| `rustfs/rustfs` | [#10124 comment](https://github.com/rustfs/rustfs/pull/10124#issuecomment-7497476549) | Native x86_64 release-build A/B for the purge-delay fix: minor faults per `4 MiB` range GET 4,105 → 0–1, kernel CPU about −75%, idle memory 3–4 MiB above immediate purging | Commented (2026-12-08); PR merged |
| `apache/iceberg-rust` | [#3784 comment](https://github.com/apache/iceberg-rust/pull/3784#issuecomment-7467597776) | Supporting report on `RestCatalog::update_table` dropping `s3.endpoint` on the returned `Table` | Commented (2026-12-07) |
| `apache/datafusion-iceberg` | [#166 comment](https://github.com/apache/datafusion-iceberg/pull/166#issuecomment-7467598208) | Supporting report on `IcebergCatalogProvider` not seeing externally created tables in an open session | Commented (2026-12-07) |

## Documentation and License

- Design summary: [docs/DESIGN.md](docs/DESIGN.md)
- Development plan and task progress: [docs/PLAN.md](docs/PLAN.md)
- Cloud benchmark report: [results/README.md](results/README.md)
- Changelog: [CHANGELOG.md](CHANGELOG.md)
- Upstream issue tracker: [docs/upstream/README.md](docs/upstream/README.md)
- Developer agent guide: [AGENTS.md](AGENTS.md)
- License: Apache-2.0 (see [LICENSE](LICENSE))
