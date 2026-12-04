# T07 加载器与 `rdl seed tpch-sf1`

- **里程碑：** M2
- **前置任务：** T04
- **范围：** `crates/rdl-loader`，以及 `crates/rdl-cli` 中 `seed` 子命令的接线。

## 目标

用纯 Rust 生成 TPC-H 数据，并写成 `demo.*` 下的 8 张 Iceberg 表。这个写入程序同时也是基准测试的数据来源（T13 和 T14 会用它给三套栈生成同一份数据）。

## 要求

1. 用 T02 选定的 Rust TPC-H 生成器，直接产出 Arrow RecordBatch，不经过 CSV 中转。
2. 建表：8 张表的 Iceberg schema 与 TPC-H 规范一致（decimal 精度、date 类型）。分区策略统一为不分区，以保证三套栈的基准公平。
3. 写入：
   - 用 iceberg-rust 的 Parquet writer 加 Transaction 追加写入；
   - 目标文件大小可配置，默认 128 MB；
   - 压缩方式为 zstd，可配置。
   这些参数要记录下来，写入表属性 `rdl.loader.*`。
4. 支持 `--scale 1|10|100` 和 `--namespace <ns>`（基准测试需要写到不同的 namespace）。
5. 幂等：表已存在且行数正确时跳过；表存在但行数不对时报错，并提示加 `--replace`。`--replace` 会先删表再重建。
6. 显示进度：逐表输出已写行数和耗时。
7. 提供一个库 API `rdl_loader::write_tpch(&Config, scale, ns, opts)`，供 T13 和 T14 调用。另外提供 `rdl_loader::export_parquet(scale, dir)`，用来给不能直接读 Iceberg 的场景导出 Parquet。T13 是否需要它，由 T13 决定。

## 验收

- `rdl seed tpch-sf1` 在本机完成，记录耗时和峰值内存。
- 8 张表的行数与 SF1 规范一致（lineitem 为 6,001,215 行，其余各表按规范核对）。
- 再执行一次会全部跳过；加 `--replace` 后会重建。
- 用 `rdl sql -e` 查询各表行数，结果与规范一致。前提是 T06 已经合并；如果还没有，就用 iceberg-rust 的 scan 来核对。

## 停止规则

- 生成器的输出与官方 dbgen 不一致，并且会影响到 T08 的参考答案：停下上报。不要自己写一个生成器替代。
- 写入 RustFS 时 multipart upload 失败：停下，附复现步骤，交给 T03 或上游处理。
