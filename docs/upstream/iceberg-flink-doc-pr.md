# Upstream PR Draft: `apache/iceberg`

> Status: Opened 2026-12-11 as [apache/iceberg#19451](https://github.com/apache/iceberg/pull/19451) from `zkidp/iceberg:docs-flink-hive-connector-2x`, with the developer's approval.
> Source issue draft: [iceberg-flink2-hive-connector-doc-404.md](iceberg-flink2-hive-connector-doc-404.md) (tracker row 14). Task: T45.
> Local branch: `docs-flink-hive-connector-2x`, commit `5db1aca7ab951a6d8d9b57d667ae4a299b318512`, based on `apache/iceberg` `main` at `fed6f30e19275a32f6619ed66bcf00d884c9662b` (2026-12-10). Only `docs/docs/flink.md` changes (+14 / −7).
> Duplicate check (2026-12-11): `gh search issues` / `gh search prs` in `apache/iceberg` for `flink-sql-connector-hive`, `flink-sql-connector-hive-2.3.9`, `flink hive connector 404` and `Flink 2 hive catalog docs`, plus open PRs touching `docs/docs/flink.md`, found no issue or PR about this link. [#18460](https://github.com/apache/iceberg/pull/18460) (merged) fixed other broken links in the same file but not this one.

The upstream `AGENTS.md` asks for a one-paragraph PR description under 120 words, then the issue link and test plan, with no headings, no file-by-file walkthrough and no emoji. The text below follows that format. There is no upstream issue, so the description has no `Closes #...` line.

---

**Title:** `Docs: Fix Flink Hive connector download for Flink 2.x`

**Body:**

The Flink Getting Started page builds the `flink-sql-connector-hive-2.3.9_2.12` URL from `flinkVersion` (now 2.3.0), which returns 404. Flink publishes no Hive connector for 2.x, and the 2.3.9 artifact stops at 1.19.3 because Flink 1.20 ships `hive-2.3.10`. This change limits the bundled connector download to Flink 1.x and says that Flink 2.x users must add the Hive Metastore client jars themselves, without the full transitive closure of `hive-metastore`. The Flink 2.x guidance is stated as a principle rather than a jar list, because the list depends on the Hive and Hadoop versions. I verified one combination (Flink 2.3.1 DataStream job, HMS 3.1.3, Hadoop 3.3.6 client jars). I did not verify it through the SQL client.

Test plan: `make lint` passes. A dev-mode site build (`mkdocs-dev.yml`) succeeds with the same warnings as `main`. Every Maven link on the rendered page returns 200. Adding `commons-cli-1.2.jar` to `lib/` of the `flink:2.3.0` image reproduces the `NoSuchMethodError` at startup of `flink`, `sql-client.sh` and `jobmanager`.

---

## Notes for the developer (not part of the PR)

- **Reproduction (for reviewers asking):**
  ```sh
  curl -sI https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-hive-2.3.9_2.12/2.3.0/flink-sql-connector-hive-2.3.9_2.12-2.3.0.jar | head -1
  # HTTP/1.1 404 Not Found
  curl -s https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-hive-2.3.9_2.12/maven-metadata.xml | grep -oE '<version>[^<]+' | tail -1
  # <version>1.19.3
  curl -s https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-hive-2.3.10_2.12/maven-metadata.xml | grep -oE '<version>[^<]+' | tr '\n' ' '
  # 1.20.0 ... 1.20.6 3.0.0-1.20   (no 2.x)
  ```
- **Why hard-code `FLINK_VERSION=1.20.1` in the 1.x snippet:** `{{ flinkVersion }}` is defined once in `site/mkdocs.yml` (`2.3.0`), and there is no 1.x variable. Adding one would change the site build config, which T45's stop rule forbids. `1.20.1` is the version Iceberg builds `flink/v1.20` against (`gradle/libs.versions.toml`, `flink120`), and `hive-2.3.10` matches Iceberg's `hive2` version.
- **Small change in the same snippet:** the Hive jar `wget` now has `-P lib/`, the same as the runtime jar line above it. Without it the jar lands in the current directory, and `sql-client.sh embedded shell` (no `-j`) does not load it.
- **Possible reviewer feedback:** if maintainers want a concrete jar list for Flink 2.x, the set T36 verified is in `bench/fraud/flink/hive-client-pom.xml` (Hadoop 3.3.6 `hadoop-client-api`/`-runtime`; Hive 3.1.3 `hive-metastore`, `hive-standalone-metastore`, `hive-common`, `hive-serde`, `hive-service-rpc`, `hive-shims`, `hive-shims-common`, `hive-shims-0.23`, `hive-classification`; `hive-storage-api` 2.7.0; `libthrift`/`libfb303` 0.9.3; `commons-lang` 2.6; `jdo-api` 3.0.1; `guava` 32.1.3-jre + `failureaccess` 1.0.1; `jcl-over-slf4j` 1.7.36, all copied with `excludeTransitive=true`). It was verified in a DataStream job (`CatalogLoader.hive`) on Flink 2.3.1, Java 21, not through the SQL client.
- **AI disclosure:** the commit carries `Generated-by: Claude Code (Claude Opus 5.5)`, as the upstream `AGENTS.md` asks. Per the upstream contribution guide, the person opening the PR must be able to explain the change end to end. If a reviewer asks, the uncertainty to call out is the one in the body: the SQL client path for Flink 2.x was not run.
- **To open it:** push the branch to your fork from the local clone and open the PR against `apache/iceberg:main` with the title and body above.
