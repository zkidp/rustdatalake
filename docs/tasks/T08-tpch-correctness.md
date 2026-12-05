# T08 TPC-H 正确性套件（闸门 G1）

- **里程碑：** M2
- **前置任务：** T06、T07
- **范围：** `bench/queries/tpch/`（22 个 `.sql` 文件与参考答案）、`crates/rdl-bench` 中的结果比对模块、`crates/rdl-cli/tests/it_tpch.rs`。

## 目标

在 SF1 数据上，用 DataFusion 跑通 TPC-H 的 22 条查询，并逐行和参考答案比对。比对模块要写成库，供 T14 复用。

## 要求

1. 查询文本：使用 TPC-H 规范中的标准查询，代入规范给定的默认参数（validation 参数）。每个文件开头注明出处。**不要为了让 DataFusion 跑通而改写查询语义。** 允许的改动只有方言层面的，例如 `interval` 的写法，并且要在文件头注释里说明。
2. 参考答案：使用 TPC-H 官方 kit 附带的 SF1 答案文件。如果许可证不允许把这些文件放进仓库，就在 `bench/queries/tpch/answers/README.md` 里写明获取方式，再由测试在运行时下载并校验 sha256。
3. 比对规则：
   - 先排序再比较，有 `ORDER BY` 的查询按查询自身的顺序比较；
   - 数值容差为 1e-6（相对误差）或 0.01（绝对误差，用于金额舍入），两者满足其一即可；
   - 字符串去掉末尾空格后再比较。
4. 比对结果分为三种：`MATCH`、`MISMATCH { first_diff_row, expected, actual }`、`FAIL { error }`。
5. 每条查询的超时为 600 秒。

## 验收

- 集成测试 `it_tpch`（标 `#[ignore]`）输出一张 22 行的结果表，每行包括查询编号、结果和执行耗时。
- **G1 通过条件：** 22 条全部为 MATCH。

## 停止规则

- 有查询结果为 MISMATCH 或 FAIL：不要修改查询文本，也不要放宽容差。列出这些查询，判断问题出在 DataFusion、iceberg-rust 还是数据生成器，然后停下上报。
