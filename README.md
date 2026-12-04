# RustDataLake

A zero-JVM lakehouse in a box: one command brings up RustFS, Lakekeeper, DataFusion, RisingWave/Arroyo and iceberg-compaction, initializes everything, loads sample data, and benchmarks it against a classic MinIO + Hive Metastore + Spark stack.

零 JVM 的湖仓一键脚手架：一条命令（`rdl up`）拉起 RustFS + Lakekeeper + DataFusion + RisingWave/Arroyo + iceberg-compaction，自动完成初始化和灌数，并与传统 MinIO + Hive Metastore + Spark 栈做可复现的资源对比。

> **Status:** design phase — nothing runnable yet. See [docs/PLAN.md](docs/PLAN.md).
> **状态：** 设计阶段，尚无可运行代码。开发规划见 [docs/PLAN.md](docs/PLAN.md)。

- Design / 设计：[docs/DESIGN.md](docs/DESIGN.md)
- Agent guide / 代理须知：[AGENTS.md](AGENTS.md)
- License / 许可证：Apache-2.0

## 构建

```sh
cargo build --workspace
```
