# T19 J 栈 `spark-sql` 输出解析修复

- **里程碑：** M5
- **前置任务：** T14
- **范围：** `crates/rdl-bench/src/spark.rs`、`crates/rdl-bench/src/runner.rs` 中保存原始输出的部分，以及相关单元测试。
- **来源：** T15 第 1 次试跑（`docs/reports/T15.md`）。

## 背景

T15 中 j/default 第 4 轮的 Q21 记为 FAIL，诊断信息是 `malformed result row 0: expected 2 columns, got 1`。同一条查询在其余 11 次运行中都是 MATCH，执行时间也正常，所以更像是解析出了问题，而不是 Spark 算错了。

现在的实现在一个长驻的 `spark-sql` 交互进程里依次执行查询，靠逐行匹配回显的提示符（`spark-sql (<db>)> ...` 和续行 `> ...`）把非数据行剔除，再用 `SELECT '__RDL_QUERY_DONE_<n>__'` 作为结束标记。Q21 是长的多行 SQL，回显可能与预期错位，也可能有日志行混进 stdout。当时没有保存原始输出，所以无法确证。

## 要求

1. **先定位根因，再修。**
   - 在 `rdl-dev` 的 Docker 锁内，用 j/default 配置在同一个 Spark 会话里重复执行 Q21，至少 50 次（也可以混入其他多行查询），直到复现。
   - 把复现时的原始 stdout 和 stderr 附进报告。
   - 复现不了也要如实写明，并说明为什么认为下面的修复覆盖了这个问题。
2. **改成显式分帧。** 每条查询前加 `SELECT '__RDL_BEGIN_<n>__';`，查询后保留结束标记。只把 BEGIN 和 END 标记之间的 stdout 行当作结果，不再依赖回显匹配来判断哪些是数据行。分帧之后，仍然出现的非数据行（日志、提示符残留）要能识别出来，并记录到诊断信息里。
3. **不许悄悄丢行。** 列数与预期不符的行如果不能明确识别为提示符或日志，就照旧记为 FAIL，不许跳过。不许为了通过而重试查询。
4. **保存原始输出。** 任一查询出现 FAIL 或 MISMATCH 时（三套栈都适用），把该查询的原始输出存到 `results/<profile>/<timestamp>/raw/` 下。J 栈存 stdout 和 stderr；R/M 栈存 worker 的事件行。这个目录已被 `.gitignore` 忽略。在 `manifest.json` 中列出这些文件。
5. **单元测试：**
   - 复现到的真实错误输出，或者按根因构造的输出；
   - 多行 SQL 回显错位；
   - 结果区内混入日志行；
   - 结果为空。

## 验收

- `cargo test --workspace` 通过，新增的单元测试覆盖上面四种情况。
- 在 `rdl-dev` 锁内执行 `rdl bench j --profile local --idle-wait-secs 5`，j/tuned 和 j/default 都是 132/132 MATCH。
- 报告中写明根因，或者复现不了的情况，并附上 50 次以上 Q21 循环的结果统计。

## 停止规则

- 查明是 Spark 真的返回了错误的结果，而不是解析问题：停下上报，附上原始输出。
- 修复需要改用 Spark Thrift Server 或 JDBC 一类新组件：停下上报，由开发者决定。
- 编译和测试遵守 AGENTS.md 中 `rdl-dev` 的规则：同时开工的代理不超过 2 个，基准运行期间不要编译。
