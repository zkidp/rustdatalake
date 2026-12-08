# iceberg-rust PR 草稿：`ArrowReaderOptions` 新增 `row_filter_enabled`（对应 #3847）

- **分支：** `zkidp/iceberg-rust` 的 `reader-row-filter-option`。2026-12-09 本地已 rebase 到上游 `main` `ee961641`，无冲突，新提交为 `10451c2d`。
- **对应 issue：** [apache/iceberg-rust#3847](https://github.com/apache/iceberg-rust/issues/3847)（zkidp 于 2026-12-07 提交，截至 2026-12-09 仍无评论、无 assignee，也没有其他 PR 覆盖）
- **范围：** 只做 issue 里的第 1 项（`RowFilter` 可关闭）。footer 缓存（第 2 项）需要新增可插拔缓存接口、缓存键与失效语义的设计讨论，体量和争议都大得多，留待维护者对 issue 表态后单独提 PR。PR 正文里写明了这一点。
- **改动：**
  - `crates/iceberg/src/arrow/reader/options.rs`：新增 `row_filter_enabled`（默认 `true`，行为不变）及 getter / builder setter / serde 字段。
  - `crates/iceberg/src/arrow/reader/pipeline.rs`：关闭时不再为扫描谓词安装 `RowFilter`，但谓词仍用于行组统计裁剪、bloom filter、page index；等值删除（equality delete）谓词仍以 `RowFilter` 应用，保证删除语义正确。原来的谓词规范化代码抽成 `resolve_predicate` 以便复用。
  - `crates/iceberg/src/arrow/reader/row_filter.rs`：新增单测 `test_row_filter_disabled_prunes_but_keeps_rows`。
  - `crates/iceberg/src/scan/mod.rs`（序列化测试的期望 JSON）、`crates/iceberg/public-api.txt`（新 getter）。
- **提交：** rebase 后为 `10451c2d`（作者 `zkidp`，noreply 邮箱）。2026-12-09 已 force-push 到 `origin/reader-row-filter-option`（替换旧的 `95df7b07`）。PR 链接：https://github.com/apache/iceberg-rust/compare/main...zkidp:iceberg-rust:reader-row-filter-option
- **本地环境说明：** 本机没有 MSVC 链接器，用 `nightly-2026-04-16-x86_64-pc-windows-gnu`（与仓库 `rust-toolchain.toml` 同一天的 nightly，GNU 目标）构建和测试。
- **验证结果：**
  - `fmt --check`、`clippy -p iceberg --all-targets --all-features -D warnings`：通过。
  - 新单测：在上游 `pipeline.rs` 上失败（`left: [11, 12]`，`right: [10, 11, 12]`），在本改动上通过。
  - `cargo test -p iceberg --lib`：上游 `main` 与本分支在 Windows 上都有同样的 118 个失败（分别是 2264 通过和 2265 通过，失败列表 `diff` 完全相同）。原因都是测试 fixture 把 Windows 路径写进 JSON 模板或正则，与本改动无关。本地临时修了 `test_utils/scan.rs` 的模板渲染（未提交）之后，`scan::` 的 120 个测试全部通过，剩下 28 个失败在 catalog、cow_rewrite、object_cache、transaction。
  - **Linux（开发服务器，2026-12-09，代码树与 `10451c2d` 完全一致，tree hash 已核对）：** 工具链为仓库固定的 `nightly-2026-04-16`，设置了 `CARGO_PROFILE_DEV_DEBUG=0`。
    - `cargo fmt --all -- --check`：通过
    - `cargo clippy -p iceberg --all-targets --all-features -- -D warnings`：通过
    - `cargo test -p iceberg --lib`：2386 通过，0 失败，4 忽略（Windows 上那 118 个路径相关失败在 Linux 上都不出现）
    - `cargo test -p iceberg --lib row_filter_disabled`：新单测通过
    - `cargo test -p iceberg --doc --all-features`：91 通过，0 失败
    - `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps -p iceberg --all-features`：通过
    - `make check-public-api` 没能跑：`cargo-public-api@0.51.0` 编译时需要系统 OpenSSL 头文件，服务器上没有，装它要 `sudo apt`，没动。`public-api.txt` 是手工改的，交给 CI 核对。
    - 没有用到 Docker 的测试。
- **注意：** 提交信息里写了 `Part of #3847`。GitHub 可能会因为这条 fork 上的提交，在 #3847 的时间线上显示一条“引用了此 issue”的记录。
- **状态：** 开发者已于 2026-12-09 提交 PR [apache/iceberg-rust#3868](https://github.com/apache/iceberg-rust/pull/3868)（`10451c2d`，正文即下文），待维护者评审；首次贡献者的 CI 需维护者批准后才运行。

标题：

```
feat(reader): add ArrowReaderOptions::row_filter_enabled
```

正文：

````markdown
## Which issue does this PR close?

- Part of #3847.

## What changes are included in this PR?

`ArrowReader` always installs the scan predicate as a Parquet `RowFilter`. With a row filter, parquet-rs fetches the predicate columns of a row group, evaluates them, and then fetches the remaining projected columns. On object storage this is two sequential range-request rounds per row group. When most row groups contain matches (unsorted or low-selectivity filter columns), callers that apply the predicate again anyway, such as a query engine with its own filter operator, pay for the second round without benefit.

This PR adds `row_filter_enabled` to `ArrowReaderOptions`:

- Defaults to `true`, so existing behavior and results are unchanged.
- When `false`, the scan predicate is still used for row-group statistics pruning, bloom filters and page-index row selection (each under its existing option), but it is not installed as a `RowFilter`. Rows in the surviving row groups/pages are returned unfiltered and the caller must apply the predicate. The getter docs say this.
- Equality deletes are always applied through a `RowFilter`, regardless of the option, so delete semantics do not change.

The NOT-rewrite / field-id / residual preparation that was inline in `process` moves into a small `resolve_predicate` helper, because the delete-only row filter needs the same preparation.

#3847 also asks for Parquet footer caching. I left that out on purpose: it needs a new public cache interface and decisions about keys and invalidation, which are better discussed on the issue first. This PR is the small, opt-in half.

This is complementary to the closed footer-cache attempt in #2100. Its author found that caching did not help when each data file maps to roughly one `FileScanTask`, because there is little metadata to reuse. This change targets a different cost: it removes the second range request per row group, which happens on every scan whether or not footers are reused.

Measurements from #3847 (TPC-H SF1 `lineitem`, S3-compatible store, iceberg 0.11.0):

| Layout | Scan | Parquet GETs per Q6 query |
| --- | --- | ---: |
| 733 row groups | with `RowFilter` (current) | 1,471 |
| 733 row groups | without `RowFilter` | 733 |
| 6 row groups | with `RowFilter` (current) | 14 |
| 6 row groups | without `RowFilter` | 6 |

`Table::scan().to_arrow()` with the Q6 predicate was 1.62x–2.00x slower than the same projection without a predicate, all from the extra round per row group. The "without `RowFilter`" rows come from a reader that skips the row filter and applies the predicate itself, which is what this option allows.

## Are these changes tested?

Yes. New unit test `test_row_filter_disabled_prunes_but_keeps_rows` in `arrow/reader/row_filter.rs` writes a file with two row groups (`a` = 1..3 and 10..12) and reads it with `a > 10`:

- row filter enabled: `[11, 12]`
- row filter disabled: `[10, 11, 12]` (first row group still pruned by statistics, second returned unfiltered)
- with an equality delete on `a = 12`, enabled: `[11]`; disabled: `[10, 11]` (delete still applied)

With the pipeline change reverted, the disabled cases return the filtered rows and the test fails. The existing serialization test in `scan/mod.rs` now expects the new field.

Checks run:

- `cargo fmt --all -- --check`: clean
- `cargo clippy -p iceberg --all-targets --all-features -- -D warnings`: clean
- `cargo test -p iceberg --lib`: 2386 passed, 0 failed
- `cargo test -p iceberg --doc --all-features`: 91 passed, 0 failed
- `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps -p iceberg --all-features`: clean

All of the above were run on Linux x86_64 with the pinned `nightly-2026-04-16` toolchain. I updated `crates/iceberg/public-api.txt` by hand for the new getter because I could not run `cargo public-api` in that environment; CI's `check-public-api` will confirm it.

## AI Disclosure

I used an AI coding assistant to help draft the change, the test and this description. I reviewed the code, ran the checks above, and can answer for the design. Assumption worth a reviewer's look: when the row filter is disabled and equality deletes are present, the delete predicate gets its own `RowFilter`, so that case still makes two rounds per row group; only scans without equality deletes avoid it.
````
