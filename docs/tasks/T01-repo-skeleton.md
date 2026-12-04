# T01 仓库骨架

- **里程碑：** M0
- **前置任务：** 无
- **范围：** 仓库根目录的配置文件，`crates/` 下的空 crate，`.github/workflows/ci.yml`。不写业务逻辑。

## 目标

建立 Cargo workspace、CI 和许可证，让后续任务卡可以直接往里填代码。

## 要求

1. `Cargo.toml`：workspace（resolver 3），成员为 `crates/rdl-cli`、`rdl-common`、`rdl-init`、`rdl-sql`、`rdl-loader`、`rdl-bench`。统一用 `[workspace.package]`（edition 2024、license `Apache-2.0`）和 `[workspace.dependencies]`。
2. `rust-toolchain.toml`：固定一个最新稳定版，并带上 `rustfmt` 和 `clippy` 组件。
3. `rdl-cli`：用 clap derive 定义好所有子命令的空壳（`up`、`init`、`seed`、`sql`、`compact`、`status`、`down`、`bench`，参数与 DESIGN.md 中的 CLI 表一致），每个子命令先返回"not implemented"错误，退出码为 2。
4. 同一个 `main.rs` 编译出两个二进制 `rustdatalake` 和 `rdl`（两个 `[[bin]]` 指向同一路径）。
5. 其他 crate 只放 `lib.rs` 和一个占位的测试。
6. `LICENSE`：Apache-2.0 全文。`NOTICE` 只写项目名和版权行。
7. `.gitignore`（含 `target/`、`.env`、`results/**/raw/`）；`.gitattributes` 设置 `* text=auto eol=lf`。
8. CI（GitHub Actions，ubuntu-latest）分两个 job：
   - `check`：执行 fmt --check、clippy -D warnings、test；
   - `it`：执行 `cargo test -- --ignored`，需要 Docker，先只放一个空的占位测试。
   - 两个 job 都启用 cargo 缓存。
9. 根目录已有 `README.md`，保留原文，只追加一节"构建"（`cargo build --workspace`）。

## 验收

- `cargo build --workspace` 成功，`target/debug/` 下同时有 `rdl` 和 `rustdatalake`。
- `rdl --help` 列出 8 个子命令；`rdl up` 的退出码为 2。
- `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings` 和 `cargo test --workspace` 全部通过。
- 在 Windows 和 Linux 上都执行过上面的命令；只能在一个平台上跑的话，在报告里写明。

## 停止规则

- edition 2024 与某个必需依赖不兼容：停下，报告具体是哪个依赖，不要自行降级 edition。
