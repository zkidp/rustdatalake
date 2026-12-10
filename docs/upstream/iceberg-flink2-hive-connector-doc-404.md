# Upstream Issue Draft: `apache/iceberg`

> Status: Draft ready for developer review (do NOT submit automatically).
> Deduplication check (2026-12-10): `gh search issues --repo apache/iceberg "flink-sql-connector-hive"` and `gh search prs --repo apache/iceberg "flink-sql-connector-hive"` returned no open issue or PR for the broken Flink 2.x `flink-sql-connector-hive` download URL in `docs/docs/flink.md`. Verified still present on `main` (`70e9412315cc3cd21d6d2a350d644513849bdb74`).

---

**Title:** Docs: Flink Getting Started links to nonexistent `flink-sql-connector-hive-2.3.9_2.12` JAR for Flink 2.x (HTTP 404)

**Summary:**
The Flink Getting Started documentation (`https://iceberg.apache.org/docs/latest/flink/`) instructs users who want to use Iceberg's `HiveCatalog` on Flink 2.3 to download `flink-sql-connector-hive-2.3.9_2.12-2.3.0.jar` from Maven Central. That artifact does not exist (HTTP 404), because `flink-sql-connector-hive-2.3.9_2.12` stopped publishing at Flink `1.19.3` and Flink's Hive connector has not been released for Flink 2.x.

**Environment:**
- Apache Iceberg `1.12.0` (`org.apache.iceberg:iceberg-flink-runtime-2.3:1.12.0`)
- Apache Flink `2.3.1` (`flink:2.3.1-java21`, Linux x86_64)
- Hive Metastore `3.1.3`

**Minimal reproduction:**
```sh
curl -sI https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-hive-2.3.9_2.12/2.3.0/flink-sql-connector-hive-2.3.9_2.12-2.3.0.jar
# HTTP/1.1 404 Not Found

curl -s https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-hive-2.3.9_2.12/maven-metadata.xml | grep -oE '<version>[^<]+</version>' | tail -n 5
# <version>1.18.0</version>
# <version>1.18.1</version>
# <version>1.19.0</version>
# <version>1.19.1</version>
# <version>1.19.2</version>
# <version>1.19.3</version>

curl -s https://repo1.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-hive-3.1.3_2.12/maven-metadata.xml | grep -oE '<version>[^<]+</version>' | tail -n 5
# <version>1.20.4</version>
# <version>1.20.5</version>
# <version>1.20.6</version>
# <version>3.0.0-1.20</version>
```

**Expected behavior:**
The Flink 2.x Getting Started documentation should provide working, verifiable dependency instructions for using `HiveCatalog` with `iceberg-flink-runtime-2.3` (or note the required Hive Metastore / Hadoop client JARs and warn against copying legacy Hive transitive dependencies such as `commons-cli-1.2` into Flink 2.x's `lib/` directory).

**Actual behavior:**
Following the documented `wget` snippet fails immediately with HTTP 404 on Maven Central. Users who fall back to resolving `org.apache.hive:hive-metastore:3.1.3` with full transitive dependencies into `/opt/flink/lib/` also hit a startup crash (`NoSuchMethodError: org.apache.commons.cli.Option.builder(java.lang.String)`) because `hive-metastore` transitively pulls in `commons-cli:1.2`, shadowing Flink 2.3's `commons-cli`.

**Suspected cause:**
In [`docs/docs/flink.md` lines 88 and 101–106](https://github.com/apache/iceberg/blob/70e9412315cc3cd21d6d2a350d644513849bdb74/docs/docs/flink.md#L88-L106), the template unconditionally interpolates `{{ flinkVersion }}` into the old `flink-sql-connector-hive-2.3.9_2.12` Maven coordinate:

```markdown
Fortunately, Flink has provided a [bundled hive jar](https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-hive-2.3.9_2.12/{{ flinkVersion }}/flink-sql-connector-hive-2.3.9_2.12-{{ flinkVersion }}.jar) for the SQL client.
```

That coordinate only existed through Flink 1.19.3 (`flink-sql-connector-hive-3.1.3_2.12` was moved to external release `3.0.0-1.20` for Flink 1.20 and has no Flink 2.x artifact).

**Suggested fix:**
1. Update `docs/docs/flink.md` so the `flink-sql-connector-hive` download snippet is scoped to Flink 1.x versions where that artifact actually exists.
2. For Flink 2.x (`2.2` / `2.3`) with `HiveCatalog`, document providing the minimal Hadoop (`hadoop-client-api`, `hadoop-client-runtime`) and Hive Metastore Thrift client JARs (`hive-metastore`, `hive-standalone-metastore`, `hive-common`, `hive-serde`, `hive-storage-api`, `hive-service-rpc`, `hive-shims*`, `libthrift`, `libfb303`, `commons-lang`, `jdo-api`) without legacy transitive conflicts (or recommend `RESTCatalog` / `HadoopCatalog` where HMS is not required).

---

## PR 准备（T45，2026-12-11）

改为直接提文档 PR，不再单独提 issue。PR 描述草稿：[iceberg-flink-doc-pr.md](iceberg-flink-doc-pr.md)。

- **复核：** 在 `apache/iceberg` `main`（`fed6f30e`，2026-12-10）上问题仍在。`site/mkdocs.yml` 定义 `flinkVersion: '2.3.0'`，`docs/docs/flink.md` 第 88、101–106 行仍拼接 `flink-sql-connector-hive-2.3.9_2.12/2.3.0`。2026-12-11 用 `curl` 复核：`repo1.maven.org` 和 `repo.maven.apache.org` 均返回 404，`1.19.3` 返回 200。查重无相关 issue 或 PR（[#18460](https://github.com/apache/iceberg/pull/18460) 修了同一文件的其他链接，没有修这一处）。
- **本草稿原结论的更正：** `flink-sql-connector-hive-2.3.9_2.12` 只发布到 `1.19.3`。Iceberg 目前支持的唯一 1.x 版本是 Flink 1.20，对应的构件是 `flink-sql-connector-hive-2.3.10_2.12`（`1.20.0`–`1.20.6`、`3.0.0-1.20`），所以 Flink 1.x 的示例也要改成 `2.3.10`。另外，`3.1.3` 的最后一个版本是 `3.0.0-1.20`，不是 Flink 2.x 的构件。
- **`commons-cli:1.2` 冲突已复现（`rdl-dev2`）：** 把 `commons-cli-1.2.jar` 放进官方镜像 `flink:2.3.0`（`sha256:43c18970…f2ce3529`）的 `/opt/flink/lib/` 后，`flink --version`、`sql-client.sh embedded` 和 `jobmanager` 启动时都报 `NoSuchMethodError: org.apache.commons.cli.Option.builder(java.lang.String)`。不放这个 JAR 时，`flink --version` 正常输出 `Version: 2.3.0`。
- **上游本地分支：** `docs-flink-hive-connector-2x`，提交 `5db1aca7`，未推送。
