# T32 迁移工具：HDFS 源

- **里程碑：** M8（v1.1 迁移工具）
- **前置任务：** T31（路径改写已合并）
- **范围：**
  - `crates/rdl-migrate/`：`SourceStore` 的 HDFS 实现；`iceberg::io::Storage` / `StorageFactory` 的 HDFS 实现，接入 T28 的源侧 FileIO 分派函数；
  - `crates/rdl-cli/src/migrate.rs`：`--source-hdfs-conf-dir` 参数；
  - `crates/rdl-migrate/Cargo.toml`、`Cargo.lock`；`versions.lock` 的 `[crates]` 段新增 `hdfs-native` 一行，镜像段新增测试用 Hadoop 镜像一行（注明“仅测试源”）；
  - `crates/rdl-cli/tests/stacks/hdfs/`（新增）：仅测试用的 compose 和 Hadoop、Hive、Spark 配置文件；
  - `crates/rdl-cli/tests/it_migrate_hdfs.rs`（新增）；
  - `AGENTS.md` 中“仅在 `rdl-dev` 上手动运行的集成测试”列表：加一行 `it_migrate_hdfs`；
  - `README.md`、`README_ZH.md` 迁移一节：补充 HDFS 源、HA 配置、开启 Kerberos 的集群的做法（token 文件和 `--tables-file` 配方）；`CHANGELOG.md` 的 `[Unreleased]` 加一条；
  - `docs/upstream/`（如有新发现）、`docs/reports/T32.md`。
- **性质：** 新功能。不改动 `deploy/` 和 `bench/stacks/`；测试用的 HDFS 栈只放在 `crates/rdl-cli/tests/stacks/hdfs/` 下，不进入 `rdl up`。

## 背景

开工前先读：

- `docs/MIGRATION.md`，特别是 D9、D10、“切换流程”和“风险”；
- `docs/research.md` 的 M10–M12；
- `docs/reports/T31.md`。

开发者 2026-12-08 确定：

- v1.1 必须能迁移 HDFS 上的 Iceberg 表；
- 迁移工具不能依赖 JVM 或 libhdfs；
- Kerberos 只走 token：开启 Kerberos 的 HDFS 用 Hadoop delegation token 文件（`HADOOP_TOKEN_FILE_LOCATION`），开启 GSSAPI 的 HMS 用 `--tables-file`。**本卡不写任何 GSSAPI 代码**，不打开 `hdfs-native` 的 Kerberos 路径，不引入 `hive_metastore_kerberos`；
- 测试用的 HDFS 源可以用 JVM 镜像。

## 第 1 步：HDFS 客户端

- 直接依赖 `hdfs-native`，用 crates.io 上最新的 0.15.x。不要经过 OpenDAL 的 `services-hdfs-native`，它锁定 `^0.13`。不打开 `kms`、`generate-protobuf` 等 feature。
- 编译检查要覆盖：
  - 开发者本机的 `x86_64-pc-windows-gnu`；
  - `rdl-dev` 上的 Linux；
  - 在报告中说明 macOS 和 Windows MSVC 的情况：用 `cargo check --target` 交叉检查；做不到就写“未验证”。
- 配置来源依次是：`--source-hdfs-conf-dir`、`HADOOP_CONF_DIR`、`HADOOP_HOME/etc/hadoop`。读取其中的 `core-site.xml` 和 `hdfs-site.xml`，交给 `hdfs-native` 的 `ClientBuilder`。
- 普通认证下的用户名取 `HADOOP_USER_NAME`。token 文件由 `hdfs-native` 按 `HADOOP_TOKEN_FILE_LOCATION` 读取，rdl 不解析、不打印、不复制 token 内容。
- 每个 authority（nameservice 或 `host:port`）一个客户端，缓存复用。
- 认证失败时报 `source-unreadable:hdfs-auth`，提示检查 token 文件是否过期，不重试。

## 第 2 步：接入

- **`SourceStore` 的 HDFS 实现**：list、head（大小）、按范围读。HDFS 没有 ETag，“同 key、同大小”的判断只用于目标侧，不受影响。
- **`iceberg::io::Storage` 的 HDFS 实现**：只需要读相关的方法；写和删除方法返回错误，以保证对源只读。把它接入 T28 的源侧 FileIO 分派函数，让 `StaticTable::from_metadata_file("hdfs://...")` 和 `validate` 能读源表。
- **计划**：`hdfs://` 路径的表不再按 scheme 直接分类为 `rewrite-required`，而是真的读取 metadata、枚举可达文件，然后：
  - 给了覆盖它的 `--map-prefix` → `ready`、`action: rewrite`；
  - 没给 → `rewrite-required`；
  - 部分路径不在映射下 → `unmapped-path`。
- **大文件**：从 HDFS 读、向 RustFS 分片上传时，读写都按 16 MiB 分块流式进行，不把整个文件读进内存。

## 第 3 步：单元测试

- 配置加载：`--source-hdfs-conf-dir` 优先于 `HADOOP_CONF_DIR`；HA nameservice 配置被正确解析；
- `hdfs://ns1/a/b` 与 `hdfs://nn1:8020/a/b` 是两个不同的 authority，各自需要映射；
- 源侧 `Storage` 的写和删除方法返回错误；
- token：构造一个 Hadoop 凭据文件（格式见 `hdfs-native` 的 `read_token_file` 测试），设 `HADOOP_TOKEN_FILE_LOCATION` 后，客户端构造不报错；日志和错误信息中不出现 token 的 identifier 和 password。

## 第 4 步：测试用 HDFS 栈

新增 `crates/rdl-cli/tests/stacks/hdfs/compose.yaml` 及配置，只供 `it_migrate_hdfs` 使用：

- **镜像：**
  - Hadoop 用 `apache/hadoop` 官方镜像，取实施时最新的 3.x 版本，在 `versions.lock` 中按 digest 固定；
  - HMS 和 Spark 复用 J 栈的镜像 `rdl-bench-hms:3.1.3` 和 `rdl-bench-spark:4.1.4-iceberg-1.12.0`。镜像不存在时，按 `bench/stacks/j/` 的 Dockerfile 构建，不修改它们；
  - HMS 后端库复用 J 栈用的 Postgres 镜像。
- **服务：** 一个 namenode、一个 datanode、HMS（及其 Postgres）、Spark。
- **nameservice：** 所有容器内的 `hdfs-site.xml` 都配置 nameservice `rdlns`，有两个 namenode：
  - `nn1` 指向一个不存在的地址；
  - `nn2` 指向真实的 namenode。

  这样 Spark 写出的路径都是 `hdfs://rdlns/...`，与真实 HA 集群的写法一致，客户端每次连接都要经过一次故障切换。
- **端口：** 只绑定 `127.0.0.1`，端口不得与 R 栈（9000、9001、8181）和 J 栈（29000、29001、29083、24040、28181）冲突。namenode RPC 用 `127.0.0.1:28020`，HMS 用 `127.0.0.1:29084`。
- **宿主机侧配置：** 测试为宿主机上的 `rdl` 生成 `hdfs-site.xml`：`rdlns` 的 `nn1` 指向 `127.0.0.1:28021`（无服务），`nn2` 指向 `127.0.0.1:28020`。
- **datanode 地址：** namenode 返回的是 datanode 的容器 IP。`rdl-dev` 是 Linux，宿主机可以直接访问 Docker bridge 网络中的 IP，不需要改宿主机配置。如果做不到，停止汇报，不要改 `/etc/hosts`，也不要用 `network_mode: host`。
- **HMS 访问 HDFS：** HMS 建库建表时会访问 HDFS，需要挂载同一份 `core-site.xml` 和 `hdfs-site.xml`。
- **普通认证：** 不开 Kerberos。

## 第 5 步：集成测试 `it_migrate_hdfs`

新增 `crates/rdl-cli/tests/it_migrate_hdfs.rs`，标 `#[ignore]`，只在 `rdl-dev` 上 `/tmp/rdl-docker.lock` 锁内运行（CI 跳过）。锁内最后一步清理 HDFS 测试栈（`docker compose -f crates/rdl-cli/tests/stacks/hdfs/compose.yaml down -v --remove-orphans`）和 R 栈（`rdl down --volumes --yes`）。

**准备源（Spark 写 HDFS，注册在 HMS）：** Spark 使用 HiveCatalog，warehouse 为 `hdfs://rdlns/warehouse`。

- `hmig.events`：不分区，3 个快照；
- `hmig.orders_p`：按 `days(ts)` 分区，写 2 次，中间做一次 schema 演进，再建 tag `t1`；
- `hmig.orders_mor`：v2，merge-on-read，执行一次 `DELETE` 和一次 `UPDATE`；
- `hmig.big`：用 Spark 的 `range` 生成足够多的行（带一列随机字符串），`coalesce(1)` 并调大 `write.target-file-size-bytes`，写成单个超过 64 MiB 的数据文件，覆盖分片上传和流式读取。测试中断言该文件确实超过 64 MiB；
- `hmig.outside`：`LOCATION 'hdfs://rdlns/other/outside'`，写 1 次；
- `hmig.legacy_hive`：非 Iceberg 的 Hive 表（Parquet），location 在 `hdfs://rdlns/warehouse/legacy` 下。

记下每张表在 Spark 中的 `count(*)` 和快照 id 列表。

用 namenode 容器执行 `hdfs dfs -ls -R /`，记下全部文件的路径、大小和修改时间，作为源的只读基线。

**目标（R 栈）：** `rdl up`（不带 seed 和流）。

映射：`--map-prefix hdfs://rdlns/warehouse=s3://lake/hdfs-migrated`。

**断言：**

| # | 步骤 | 通过条件 |
| --- | --- | --- |
| 1 | 不带 `--map-prefix` 运行 `plan --hms-uri thrift://127.0.0.1:29084 --source-hdfs-conf-dir <宿主机侧配置>` | 全部 Iceberg 表为 `rewrite-required`；`legacy_hive` 为 `skipped-non-iceberg` |
| 2 | 带映射运行 `plan` | `events`、`orders_p`、`orders_mor`、`big` 为 `ready`、`action: rewrite`；`outside` 为 `blocked: unmapped-path`；RustFS 和 Lakekeeper 没有被写入 |
| 3 | HA：日志中可以看到客户端先尝试 `nn1` 失败、再切到 `nn2` | 有切换记录，且计划成功 |
| 4 | HA 反例：把宿主机侧配置中的 `nn2` 也改成无服务的地址，再运行 `plan` | 在 `ipc.client.connect.timeout` 量级的时间内以退出码 1 结束，报错指出连不上 nameservice `rdlns`，不挂起 |
| 5 | `RDL_MIGRATE_FAIL_AFTER_OBJECTS=N run --concurrency 1`，然后再次 `run` | 第一次退出码 1，Lakekeeper 中没有 `hmig.*` 表；第二次退出码 2（只有 `outside`），没有 `target-object-conflict` |
| 6 | 对每张迁移表用 Lakekeeper `loadTable` | `location`、`metadata-location` 以 `s3://lake/hdfs-migrated/` 开头且等于源值经映射；UUID、快照 id、序列号、schema id、规格 id、refs（含 `t1`）与源相同 |
| 7 | `rdl migrate validate plan.json --level sample`（源侧经 HDFS `Storage` 读取） | 全部通过 |
| 8 | `rdl sql` 对每张表 `count(*)`；同时用 T31 断言 8 的方法，让 Spark（Java）以路径方式读取映射后的 metadata | 两者都等于 Spark 在源上记下的行数 |
| 9 | 在源 `hmig.events` 上再 `INSERT` 一次，旧计划 `run` 得到 `stale`；重新 `plan`、`run` | `events` 为 `resync`；只改写新的 metadata 文件；第 6–8 项对这张表重新检查并通过 |
| 10 | 测试结束时再执行一次 `hdfs dfs -ls -R /`，与基线比较。第 9 步新写入的文件除外，按 Spark 的写入记录排除 | 其余文件的路径、大小、修改时间完全相同，没有多出 `rdl` 写入的文件（源只读） |
| 11 | 全程日志和计划文件 | 不出现 RustFS 凭据和 `HADOOP_TOKEN_FILE_LOCATION` 指向的文件内容 |

在报告中写明：各步耗时、HDFS 读取吞吐、改写统计、总占锁时长。

**不在本测试中验证的内容：** 开启 Kerberos 的集群（没有 KDC），也就是 token 路径。只有单元测试覆盖它。报告中要写明“token 路径未经 e2e 验证”，并给出开发者在真实集群上手动验证的步骤：

1. 在网关上执行 `hdfs fetchdt`；
2. 设置 `HADOOP_TOKEN_FILE_LOCATION`；
3. 用 `--tables-file` 只迁一张小表；
4. 运行 `validate`。

## 第 6 步：文档

- README 迁移一节补充 HDFS 源，中英一致，命令给出 bash 和 PowerShell 两种写法：
  - `--source-hdfs-conf-dir` 和 `--map-prefix` 的用法；
  - HA 配置；
  - 开启 Kerberos 的集群：`hdfs fetchdt` 和 `HADOOP_TOKEN_FILE_LOCATION`，token 的有效期限制；用 `--tables-file` 代替 HMS 发现，以及两种生成配方（Spark SQL；直接查 HMS 后端库）；
  - 网络要求：客户端能直连 namenode RPC 端口和每个 datanode 的数据端口。
- `CHANGELOG.md` 的 `[Unreleased]` 加一条 “Added: HDFS sources for `rdl migrate` (T32)”。

## 验收

| 验收项 | 命令或方法 | 通过条件 |
| --- | --- | --- |
| HDFS 客户端编译 | 第 1 步 | 报告写明 `hdfs-native` 版本、各平台编译结果 |
| 单元测试 | `cargo test -p rdl-migrate -p rdl-cli` | 通过，覆盖第 3 步全部内容 |
| 集成测试 | 在 `rdl-dev` 上，锁内运行 `CARGO_PROFILE_DEV_DEBUG=0 cargo test -p rdl-cli --test it_migrate_hdfs -- --ignored --nocapture` | 第 5 步 11 项断言全部通过 |
| 回归 | 锁内运行 `it_migrate`、`it_migrate_validate`、`it_migrate_rewrite` | 通过 |
| 文档一致 | 逐节对照 `README.md` 与 `README_ZH.md` | 命令和内容一致 |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过 |
| 改动范围 | `git diff --stat main` | 只改动本卡“范围”中列出的文件 |

## 停止规则

- `hdfs-native` 在发布平台（Linux x86_64/arm64、Windows MSVC、macOS）中任一平台上编译失败，或者连不上测试用的 HDFS：停止汇报，写明版本和错误。不要改用 WebHDFS、libhdfs、OpenDAL 的 `services-hdfs`，也不要把 HDFS 做成可选 feature 来绕过，由开发者决定。
- 需要 GSSAPI、keytab 或 KDC 才能完成某一步：超出本卡范围（设计 D10），停止汇报。
- 宿主机访问不到 datanode：停止汇报，不要改宿主机的系统配置。
- 断言 8 或 10 失败：停止汇报。不要放宽比较；断言 10 也不要排除 Spark 写入记录之外的文件。
- 需要对源 HDFS 或 HMS 做任何写操作才能完成某一步：停止。
- 不许为了通过测试加重试来掩盖失败。
- `rdl-dev` 剩余空间不足 25 GB：停止汇报。Hadoop 镜像较大，拉取前先看 `df -h ~`。

## 交付

- PR：分支 `task/T32-migrate-hdfs`。
- 报告：`docs/reports/T32.md`，按 `docs/tasks/_REPORT_TEMPLATE.md` 编写。包括：`hdfs-native` 版本与各平台编译结果、新增依赖和镜像及理由、11 项断言结果、HDFS 读取吞吐、占锁时长、token 路径的手动验证步骤、新增的上游 issue 草稿。
