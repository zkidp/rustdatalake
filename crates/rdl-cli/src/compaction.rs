use std::{env, path::Path, process::Command as Process, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use rdl_common::{VersionsLock, ensure_env};
use tokio_postgres::NoTls;

const DEFAULT_RISINGWAVE_ADDR: &str = "127.0.0.1:4566";
pub(crate) const DEFAULT_TABLE_PATTERN: &str = "demo.orders_*";
pub(crate) const LOCAL_COMPACTOR_IMAGE: &str = "rdl-compactor:local";
pub(crate) const COMPACTOR_BUILD_ENV: &str = "RDL_COMPACTOR_BUILD";

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum CompactorImageSource {
    /// Pull a digest-pinned prebuilt image from `versions.lock` (`[images].rdl_compactor`).
    Prebuilt(String),
    /// Use or build the local `rdl-compactor:local` image from `compactor/Dockerfile`.
    LocalBuild,
}

impl CompactorImageSource {
    pub(crate) fn image(&self) -> &str {
        match self {
            Self::Prebuilt(image) => image,
            Self::LocalBuild => LOCAL_COMPACTOR_IMAGE,
        }
    }

    pub(crate) fn is_prebuilt(&self) -> bool {
        matches!(self, Self::Prebuilt(_))
    }
}

pub(crate) fn resolve_compactor_image(versions: &VersionsLock) -> Result<CompactorImageSource> {
    let build_override = match env::var(COMPACTOR_BUILD_ENV) {
        Ok(value) => Some(value),
        Err(env::VarError::NotPresent) => None,
        Err(env::VarError::NotUnicode(_)) => {
            bail!("{COMPACTOR_BUILD_ENV} must be valid Unicode")
        }
    };
    resolve_compactor_image_with_override(versions, build_override.as_deref())
}

pub(crate) fn resolve_compactor_image_with_override(
    versions: &VersionsLock,
    build_override: Option<&str>,
) -> Result<CompactorImageSource> {
    if let Some(raw) = build_override {
        let mode = raw.trim();
        if mode.eq_ignore_ascii_case("local") {
            return Ok(CompactorImageSource::LocalBuild);
        }
        if !mode.is_empty() {
            bail!("unsupported {COMPACTOR_BUILD_ENV} value '{mode}'; expected 'local' or unset");
        }
    }
    match versions.optional_image("rdl_compactor")? {
        Some(image) => Ok(CompactorImageSource::Prebuilt(image.to_owned())),
        None => Ok(CompactorImageSource::LocalBuild),
    }
}

/// Make the compactor image usable before compose starts: pull a prebuilt image, or check
/// that a local build has a source context (or an already built `rdl-compactor:local`).
pub(crate) fn prepare_compactor_image(root: &Path, source: &CompactorImageSource) -> Result<()> {
    match source {
        CompactorImageSource::Prebuilt(image) => ensure_prebuilt_image_pulled(image),
        CompactorImageSource::LocalBuild => {
            let context_override = env::var_os("RDL_COMPACTOR_CONTEXT");
            if !local_build_context_missing(root, context_override.as_deref()) {
                return Ok(());
            }
            let cached = Process::new("docker")
                .args(["image", "inspect", LOCAL_COMPACTOR_IMAGE])
                .output()
                .context("cannot execute docker image inspect for compactor image")?;
            ensure!(
                cached.status.success(),
                "building {LOCAL_COMPACTOR_IMAGE} needs the compactor/ source directory, \
                 which release archives do not include; clone the repository to build locally, \
                 or unset {COMPACTOR_BUILD_ENV} to use the prebuilt image from versions.lock"
            );
            Ok(())
        }
    }
}

/// True when no explicit build context is set and `<root>/compactor/Dockerfile` is absent.
pub(crate) fn local_build_context_missing(
    root: &Path,
    context_override: Option<&std::ffi::OsStr>,
) -> bool {
    context_override.is_none() && !root.join("compactor/Dockerfile").is_file()
}

/// Ensure a digest-pinned prebuilt compactor image is cached locally, pulling by digest if absent.
pub(crate) fn ensure_prebuilt_image_pulled(image: &str) -> Result<()> {
    let inspect = Process::new("docker")
        .args(["image", "inspect", image])
        .output()
        .context("cannot execute docker image inspect for compactor image")?;
    if inspect.status.success() {
        return Ok(());
    }

    let pull = Process::new("docker")
        .args(["pull", image])
        .output()
        .with_context(|| format!("cannot execute docker pull for compactor image '{image}'"))?;
    if !pull.status.success() {
        let stderr = String::from_utf8_lossy(&pull.stderr);
        let detail = stderr.trim();
        if detail.is_empty() {
            bail!(
                "failed to pull prebuilt compactor image '{image}' ({}); \
                 set {COMPACTOR_BUILD_ENV}=local to build from source instead",
                pull.status
            );
        }
        bail!(
            "failed to pull prebuilt compactor image '{image}' ({}): {detail}; \
             set {COMPACTOR_BUILD_ENV}=local to build from source instead",
            pull.status
        );
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RisingWaveIcebergSink {
    pub(crate) name: String,
    pub(crate) database: String,
    pub(crate) table: String,
    pub(crate) enable_compaction: bool,
}

impl RisingWaveIcebergSink {
    pub(crate) fn full_table(&self) -> String {
        format!("{}.{}", self.database, self.table)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CompactionSwitchOutcome {
    AlreadyDisabled,
    Disabled,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SinkCompactionReport {
    pub(crate) sink_name: String,
    pub(crate) table: String,
    pub(crate) outcome: CompactionSwitchOutcome,
}

pub(crate) fn validate_table_ident(table: &str) -> Result<()> {
    let trimmed = table.trim();
    ensure!(
        !trimmed.is_empty() && !trimmed.chars().any(char::is_whitespace),
        "table name must be in '<namespace>.<table>' format without whitespace"
    );
    let parts: Vec<&str> = trimmed.split('.').collect();
    ensure!(
        parts.len() >= 2 && parts.iter().all(|part| !part.is_empty()),
        "table name '{table}' must be in '<namespace>.<table>' format"
    );
    Ok(())
}

pub(crate) fn validate_target_file_size(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    ensure!(!trimmed.is_empty(), "--target-file-size must not be empty");
    let split = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (digits, unit) = trimmed.split_at(split);
    ensure!(
        !digits.is_empty(),
        "invalid --target-file-size '{raw}': missing numeric value"
    );
    let value: u64 = digits
        .parse()
        .with_context(|| format!("invalid --target-file-size '{raw}'"))?;
    ensure!(value > 0, "--target-file-size must be greater than zero");
    let multiplier: u64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        "t" | "tb" | "tib" => 1024 * 1024 * 1024 * 1024,
        other => bail!("unsupported unit '{other}' in --target-file-size '{raw}'"),
    };
    value
        .checked_mul(multiplier)
        .with_context(|| format!("--target-file-size '{raw}' overflows u64"))
}

pub(crate) fn compaction_table_pattern() -> Result<String> {
    match env::var("RDL_COMPACTION_TABLE_PATTERN") {
        Ok(value) if !value.trim().is_empty() => Ok(value.trim().to_owned()),
        Ok(_) | Err(env::VarError::NotPresent) => Ok(DEFAULT_TABLE_PATTERN.to_owned()),
        Err(env::VarError::NotUnicode(_)) => {
            bail!("RDL_COMPACTION_TABLE_PATTERN must be valid Unicode")
        }
    }
}

pub(crate) fn matches_any_pattern(patterns: &str, candidate: &str) -> bool {
    patterns
        .split(',')
        .map(str::trim)
        .filter(|pattern| !pattern.is_empty())
        .any(|pattern| matches_glob(pattern, candidate))
}

fn matches_glob(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti: usize = 0;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(saved_pi) = star_pi {
            pi = saved_pi + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

pub(crate) fn parse_risingwave_iceberg_sink(
    name: &str,
    definition: &str,
) -> Option<RisingWaveIcebergSink> {
    let with_body = extract_with_clause(definition)?;
    let props = parse_with_options(with_body);

    let connector = props.get("connector")?;
    if !connector.eq_ignore_ascii_case("iceberg") {
        return None;
    }
    let database = props.get("database.name")?.trim();
    let table = props.get("table.name")?.trim();
    if database.is_empty() || table.is_empty() {
        return None;
    }
    let enable_compaction = props.get("enable_compaction").is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "true" | "1" | "yes"
        )
    });

    Some(RisingWaveIcebergSink {
        name: name.to_owned(),
        database: database.to_owned(),
        table: table.to_owned(),
        enable_compaction,
    })
}

fn extract_with_clause(sql: &str) -> Option<&str> {
    let bytes = sql.as_bytes();
    let mut in_single = false;
    let mut i = 0;
    let mut with_open: Option<usize> = None;

    while i < bytes.len() {
        let ch = bytes[i] as char;
        if in_single {
            if ch == '\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if ch == '\'' {
            in_single = true;
            i += 1;
            continue;
        }
        if i + 4 <= bytes.len() && sql[i..i + 4].eq_ignore_ascii_case("with") {
            let prev_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
            let mut j = i + 4;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if prev_ok && j < bytes.len() && bytes[j] == b'(' {
                with_open = Some(j + 1);
                break;
            }
        }
        i += 1;
    }

    let start = with_open?;
    let mut depth = 1usize;
    let mut in_single = false;
    let mut idx = start;
    while idx < bytes.len() {
        let ch = bytes[idx] as char;
        if in_single {
            if ch == '\'' {
                if idx + 1 < bytes.len() && bytes[idx + 1] == b'\'' {
                    idx += 2;
                    continue;
                }
                in_single = false;
            }
            idx += 1;
            continue;
        }
        match ch {
            '\'' => in_single = true,
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(&sql[start..idx]);
                }
            }
            _ => {}
        }
        idx += 1;
    }
    None
}

fn parse_with_options(body: &str) -> std::collections::HashMap<String, String> {
    let mut map = std::collections::HashMap::new();
    let mut entries = Vec::new();
    let mut current = String::new();
    let mut in_single = false;
    let mut chars = body.chars().peekable();

    while let Some(ch) = chars.next() {
        if in_single {
            current.push(ch);
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    if let Some(escaped) = chars.next() {
                        current.push(escaped);
                    }
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if ch == '\'' {
            in_single = true;
            current.push(ch);
        } else if ch == ',' {
            entries.push(std::mem::take(&mut current));
        } else {
            current.push(ch);
        }
    }
    if !current.trim().is_empty() {
        entries.push(current);
    }

    for entry in entries {
        if let Some((raw_key, raw_val)) = entry.split_once('=') {
            let key = unquote_option(raw_key).to_ascii_lowercase();
            let val = unquote_option(raw_val);
            if !key.is_empty() {
                map.insert(key, val);
            }
        }
    }
    map
}

fn unquote_option(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() >= 2 && trimmed.starts_with('\'') && trimmed.ends_with('\'') {
        trimmed[1..trimmed.len() - 1].replace("''", "'")
    } else if trimmed.len() >= 2 && trimmed.starts_with('"') && trimmed.ends_with('"') {
        trimmed[1..trimmed.len() - 1].replace("\"\"", "\"")
    } else {
        trimmed.to_owned()
    }
}

fn resolve_risingwave_addr() -> Result<(String, u16)> {
    let raw = match env::var("RDL_RISINGWAVE_ADDR") {
        Ok(value) if !value.trim().is_empty() => value,
        Ok(_) | Err(env::VarError::NotPresent) => DEFAULT_RISINGWAVE_ADDR.to_owned(),
        Err(env::VarError::NotUnicode(_)) => bail!("RDL_RISINGWAVE_ADDR must be valid Unicode"),
    };
    let trimmed = raw.trim();
    let (host, port_str) = trimmed
        .rsplit_once(':')
        .with_context(|| format!("invalid RisingWave address '{trimmed}'"))?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    ensure!(
        !host.is_empty(),
        "missing host in RisingWave address '{trimmed}'"
    );
    let port: u16 = port_str
        .parse()
        .with_context(|| format!("invalid port in RisingWave address '{trimmed}'"))?;
    ensure!(port > 0, "RisingWave port must be non-zero");
    Ok((host.to_owned(), port))
}

fn quote_pg_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Confirm (and disable if needed) RisingWave's built-in Iceberg compaction for all
/// Iceberg sinks matching the compaction table pattern.
pub(crate) async fn ensure_risingwave_compaction_disabled(
    rw_expected: bool,
) -> Result<Vec<SinkCompactionReport>> {
    let pattern = compaction_table_pattern()?;
    let (host, port) = resolve_risingwave_addr()?;

    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&host)
        .port(port)
        .user("root")
        .dbname("dev")
        .connect_timeout(Duration::from_secs(3));

    let (client, connection) = match cfg.connect(NoTls).await {
        Ok(pair) => pair,
        Err(_error) if !rw_expected => {
            tracing::info!(
                addr = %format!("{host}:{port}"),
                pattern = %pattern,
                "RisingWave is not running; skipping built-in Iceberg compaction check"
            );
            println!("• RisingWave 未运行，跳过内置 compaction 检查（匹配模式：{pattern}）");
            return Ok(Vec::new());
        }
        Err(error) => {
            return Err(error).with_context(|| {
                format!(
                    "cannot connect to RisingWave at {host}:{port} to confirm built-in compaction is disabled"
                )
            });
        }
    };

    tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::debug!(error = %error, "RisingWave connection closed");
        }
    });

    let rows = client
        .query(
            "SELECT name, definition FROM rw_catalog.rw_sinks ORDER BY name",
            &[],
        )
        .await
        .context("failed to query rw_catalog.rw_sinks in RisingWave")?;

    let mut reports = Vec::new();
    for row in rows {
        let name: String = row.get(0);
        let definition: String = row.get(1);
        let Some(sink) = parse_risingwave_iceberg_sink(&name, &definition) else {
            continue;
        };
        let full_table = sink.full_table();
        if !matches_any_pattern(&pattern, &full_table) {
            continue;
        }

        if sink.enable_compaction {
            let alter_sql = format!(
                "ALTER SINK {} SET (enable_compaction = 'false')",
                quote_pg_ident(&sink.name)
            );
            client.batch_execute(&alter_sql).await.with_context(|| {
                format!(
                    "failed to disable RisingWave built-in compaction on sink '{}' (table '{}'); \
                     recreate the sink with enable_compaction = 'false'",
                    sink.name, full_table
                )
            })?;
            tracing::info!(
                sink = %sink.name,
                table = %full_table,
                enable_compaction = false,
                "disabled RisingWave built-in Iceberg compaction"
            );
            println!(
                "✓ 已关闭 RisingWave 表 {full_table}（sink {}）的内置 compaction（enable_compaction = 'false'）",
                sink.name
            );
            reports.push(SinkCompactionReport {
                sink_name: sink.name,
                table: full_table,
                outcome: CompactionSwitchOutcome::Disabled,
            });
        } else {
            tracing::info!(
                sink = %sink.name,
                table = %full_table,
                enable_compaction = false,
                "confirmed RisingWave built-in Iceberg compaction is disabled"
            );
            println!(
                "✓ 确认 RisingWave 表 {full_table}（sink {}）已关闭内置 compaction（enable_compaction = 'false'）",
                sink.name
            );
            reports.push(SinkCompactionReport {
                sink_name: sink.name,
                table: full_table,
                outcome: CompactionSwitchOutcome::AlreadyDisabled,
            });
        }
    }

    if reports.is_empty() {
        tracing::info!(
            pattern = %pattern,
            "no RisingWave Iceberg sinks matched compaction table pattern"
        );
        println!("• RisingWave 中暂无匹配 {pattern} 的 Iceberg sink");
    }

    Ok(reports)
}

pub(crate) fn inject_compactor_env(
    command: &mut Process,
    root: &Path,
    versions: &VersionsLock,
    source: &CompactorImageSource,
) -> Result<()> {
    command.env("RDL_COMPACTOR_IMAGE", source.image());
    if !source.is_prebuilt() {
        command.env(
            "COMPACTOR_BUILDER_IMAGE",
            versions.image("compactor_builder")?,
        );
        command.env(
            "COMPACTOR_RUNTIME_IMAGE",
            versions.image("compactor_runtime")?,
        );
        if env::var_os("RDL_COMPACTOR_CONTEXT").is_none() {
            command.env("RDL_COMPACTOR_CONTEXT", root.join("compactor"));
        }
    }
    Ok(())
}

pub(crate) fn run_compact(
    root: &Path,
    table: &str,
    target_file_size: &str,
    min_files: Option<u32>,
) -> Result<()> {
    validate_table_ident(table)?;
    validate_target_file_size(target_file_size)?;

    let compaction_compose = root.join("deploy/compose.compaction.yaml");
    ensure!(
        compaction_compose.is_file(),
        "missing deploy/compose.compaction.yaml"
    );

    let versions = VersionsLock::read(root)?;
    let _ = ensure_env(&root.join("deploy/.env"), &versions)?;
    let compactor_source = resolve_compactor_image(&versions)?;
    prepare_compactor_image(root, &compactor_source)?;

    let compose_files: Vec<_> = [
        "compose.yaml",
        "compose.risingwave.yaml",
        "compose.arroyo.yaml",
        "compose.compaction.yaml",
    ]
    .into_iter()
    .map(|name| root.join("deploy").join(name))
    .filter(|path| path.is_file())
    .collect();

    let mut command = Process::new("docker");
    command
        .current_dir(root)
        .args(["compose", "--project-directory"])
        .arg(root)
        .arg("--env-file")
        .arg(root.join("deploy/.env"));
    for file in &compose_files {
        command.arg("-f").arg(file);
    }
    command.args(["--profile", "compaction", "run", "--rm", "--no-deps"]);
    if compactor_source.is_prebuilt() {
        // Image was verified/pulled above; never fall back to building from compactor/Dockerfile.
        command.args(["--pull", "never"]);
    }
    command.args([
        "compactor",
        "run-once",
        "--table",
        table.trim(),
        "--target-file-size",
        target_file_size.trim(),
    ]);
    if let Some(min_files) = min_files {
        command.args(["--min-files", &min_files.to_string()]);
    }
    inject_compactor_env(&mut command, root, &versions, &compactor_source)?;

    let output = command
        .output()
        .context("cannot execute docker compose run compactor")?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    if !stdout.trim().is_empty() {
        print!("{stdout}");
    }
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if !stderr.trim().is_empty() {
            eprint!("{stderr}");
        }
        bail!("rdl compact failed ({})", output.status);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_table_and_size() {
        assert!(validate_table_ident("demo.orders_rw").is_ok());
        assert!(validate_table_ident("a.b.orders_rw").is_ok());
        assert!(validate_table_ident("orders_rw").is_err());
        assert!(validate_table_ident("demo.").is_err());
        assert!(validate_table_ident("demo.orders rw").is_err());

        assert_eq!(
            validate_target_file_size("128MB").unwrap(),
            128 * 1024 * 1024
        );
        assert_eq!(
            validate_target_file_size("1GB").unwrap(),
            1024 * 1024 * 1024
        );
        assert!(validate_target_file_size("0MB").is_err());
        assert!(validate_target_file_size("bad").is_err());
    }

    #[test]
    fn parses_risingwave_sink_definition() {
        let sql = include_str!("../../../deploy/sql/risingwave/orders.sql");
        let sink_sql = sql
            .split_once("CREATE SINK")
            .map(|(_, rest)| format!("CREATE SINK{rest}"))
            .unwrap();
        let sink = parse_risingwave_iceberg_sink("orders_rw_sink", &sink_sql).unwrap();
        assert_eq!(sink.name, "orders_rw_sink");
        assert_eq!(sink.database, "demo");
        assert_eq!(sink.table, "orders_rw");
        assert!(!sink.enable_compaction);
        assert!(matches_any_pattern(
            DEFAULT_TABLE_PATTERN,
            &sink.full_table()
        ));

        let enabled_sql =
            sink_sql.replace("enable_compaction = 'false'", "enable_compaction = 'true'");
        let enabled = parse_risingwave_iceberg_sink("orders_rw_sink", &enabled_sql).unwrap();
        assert!(enabled.enable_compaction);

        let omitted_sql = sink_sql.replace("enable_compaction = 'false'", "");
        let omitted = parse_risingwave_iceberg_sink("orders_rw_sink", &omitted_sql).unwrap();
        assert!(!omitted.enable_compaction);
    }

    #[test]
    fn ignores_non_iceberg_sinks() {
        let kafka_sql = "CREATE SINK s FROM src WITH (connector = 'kafka', topic = 'orders')";
        assert!(parse_risingwave_iceberg_sink("s", kafka_sql).is_none());
    }

    #[test]
    fn local_build_context_detection() {
        let dir = std::env::temp_dir().join(format!("rdl-t25-ctx-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // Release archive layout: no compactor/ directory.
        assert!(local_build_context_missing(&dir, None));
        // An explicit RDL_COMPACTOR_CONTEXT is trusted as-is.
        assert!(!local_build_context_missing(
            &dir,
            Some(std::ffi::OsStr::new("/elsewhere/compactor"))
        ));
        // Source checkout layout: compactor/Dockerfile exists.
        std::fs::create_dir_all(dir.join("compactor")).unwrap();
        std::fs::write(dir.join("compactor/Dockerfile"), "FROM scratch\n").unwrap();
        assert!(!local_build_context_missing(&dir, None));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn resolves_compactor_image_from_versions_lock_and_env_override() {
        let digest = "a".repeat(64);
        let prebuilt = format!("ghcr.io/zkidp/rdl-compactor:1.0.0@sha256:{digest}");
        let builder = format!("rust:1-slim-bookworm@sha256:{}", "b".repeat(64));
        let runtime = format!("debian:bookworm-slim@sha256:{}", "c".repeat(64));

        // 1. Entry present in versions.lock -> use prebuilt GHCR image by digest.
        let with_entry = VersionsLock::parse(&format!(
            "[images]\ncompactor_builder = '{builder}'\ncompactor_runtime = '{runtime}'\nrdl_compactor = '{prebuilt}'\n"
        ))
        .unwrap();
        let resolved = resolve_compactor_image_with_override(&with_entry, None).unwrap();
        assert_eq!(resolved, CompactorImageSource::Prebuilt(prebuilt.clone()));
        assert_eq!(resolved.image(), prebuilt);
        assert!(resolved.is_prebuilt());

        // Empty override behaves the same as unset.
        assert_eq!(
            resolve_compactor_image_with_override(&with_entry, Some("  ")).unwrap(),
            CompactorImageSource::Prebuilt(prebuilt.clone())
        );

        // 2. Entry absent in versions.lock -> fall back to local build.
        let without_entry = VersionsLock::parse(&format!(
            "[images]\ncompactor_builder = '{builder}'\ncompactor_runtime = '{runtime}'\n"
        ))
        .unwrap();
        let resolved = resolve_compactor_image_with_override(&without_entry, None).unwrap();
        assert_eq!(resolved, CompactorImageSource::LocalBuild);
        assert_eq!(resolved.image(), LOCAL_COMPACTOR_IMAGE);
        assert!(!resolved.is_prebuilt());

        // 3. RDL_COMPACTOR_BUILD=local overrides even when versions.lock has rdl_compactor.
        for override_val in ["local", "LOCAL", " local "] {
            let resolved =
                resolve_compactor_image_with_override(&with_entry, Some(override_val)).unwrap();
            assert_eq!(resolved, CompactorImageSource::LocalBuild);
            assert_eq!(resolved.image(), LOCAL_COMPACTOR_IMAGE);
        }

        // Unsupported override values fail explicitly.
        assert!(resolve_compactor_image_with_override(&with_entry, Some("remote")).is_err());

        // Unpinned rdl_compactor entry fails when prebuilt mode is active.
        let unpinned =
            VersionsLock::parse("[images]\nrdl_compactor = 'ghcr.io/zkidp/rdl-compactor:1.0.0'\n")
                .unwrap();
        assert!(resolve_compactor_image_with_override(&unpinned, None).is_err());
        assert_eq!(
            resolve_compactor_image_with_override(&unpinned, Some("local")).unwrap(),
            CompactorImageSource::LocalBuild
        );

        // The repository versions.lock pins the published GHCR image -> Prebuilt by default.
        let repo_lock = VersionsLock::parse(include_str!("../../../versions.lock")).unwrap();
        match resolve_compactor_image_with_override(&repo_lock, None).unwrap() {
            CompactorImageSource::Prebuilt(image) => {
                assert!(image.starts_with("ghcr.io/zkidp/rdl-compactor:"), "{image}");
                assert!(image.contains("@sha256:"), "{image}");
            }
            other => panic!("expected the pinned GHCR compactor image, got {other:?}"),
        }
    }

    #[test]
    fn inject_compactor_env_sets_expected_variables() {
        let digest = "d".repeat(64);
        let prebuilt = format!("ghcr.io/zkidp/rdl-compactor:1.0.0@sha256:{digest}");
        let builder = format!("rust:1-slim-bookworm@sha256:{}", "e".repeat(64));
        let runtime = format!("debian:bookworm-slim@sha256:{}", "f".repeat(64));
        let lock = VersionsLock::parse(&format!(
            "[images]\ncompactor_builder = '{builder}'\ncompactor_runtime = '{runtime}'\nrdl_compactor = '{prebuilt}'\n"
        ))
        .unwrap();

        let mut prebuilt_cmd = Process::new("docker");
        inject_compactor_env(
            &mut prebuilt_cmd,
            Path::new("/tmp/project"),
            &lock,
            &CompactorImageSource::Prebuilt(prebuilt.clone()),
        )
        .unwrap();
        let prebuilt_envs: std::collections::HashMap<_, _> = prebuilt_cmd
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_str()?.to_owned())))
            .collect();
        assert_eq!(
            prebuilt_envs.get("RDL_COMPACTOR_IMAGE").map(String::as_str),
            Some(prebuilt.as_str())
        );
        assert!(!prebuilt_envs.contains_key("COMPACTOR_BUILDER_IMAGE"));
        assert!(!prebuilt_envs.contains_key("COMPACTOR_RUNTIME_IMAGE"));

        let mut local_cmd = Process::new("docker");
        inject_compactor_env(
            &mut local_cmd,
            Path::new("/tmp/project"),
            &lock,
            &CompactorImageSource::LocalBuild,
        )
        .unwrap();
        let local_envs: std::collections::HashMap<_, _> = local_cmd
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_str()?.to_owned())))
            .collect();
        assert_eq!(
            local_envs.get("RDL_COMPACTOR_IMAGE").map(String::as_str),
            Some(LOCAL_COMPACTOR_IMAGE)
        );
        assert_eq!(
            local_envs
                .get("COMPACTOR_BUILDER_IMAGE")
                .map(String::as_str),
            Some(builder.as_str())
        );
        assert_eq!(
            local_envs
                .get("COMPACTOR_RUNTIME_IMAGE")
                .map(String::as_str),
            Some(runtime.as_str())
        );
    }
}
