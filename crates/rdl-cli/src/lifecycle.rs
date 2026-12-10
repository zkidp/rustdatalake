use std::{
    collections::HashSet,
    io::{self, Write},
    path::{Path, PathBuf},
    process::{Command as Process, ExitCode},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use iceberg::{Catalog, NamespaceIdent};
use rdl_catalog::LocalStorageMode;
use rdl_common::{CatalogKind, Config, VersionsLock, ensure_env, redact_secrets};
use rdl_init::{CompactionCheck, DEFAULT_MAX_SNAPSHOT_AGE, SmokeCheckOptions, SmokeCheckReport};
use serde::Deserialize;

use crate::{Command, Stream, compaction, run_init, run_stream_risingwave};

pub(crate) fn project_root(explicit: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(root) = explicit {
        let root = root.canonicalize().context("cannot open --project-dir")?;
        ensure!(
            root.join("deploy/compose.yaml").is_file(),
            "--project-dir must contain deploy/compose.yaml"
        );
        return Ok(root);
    }
    let cwd = std::env::current_dir()?;
    cwd.ancestors()
        .find(|path| path.join("deploy/compose.yaml").is_file())
        .map(Path::to_owned)
        .context("cannot find deploy/compose.yaml; use --project-dir <root>")
}

fn check_docker() -> Result<()> {
    let result = Process::new("docker")
        .args(["compose", "version"])
        .output()
        .context("Docker Compose unavailable; install Docker with the Compose v2 plugin")?;
    ensure!(
        result.status.success(),
        "Docker Compose unavailable; install Docker with the Compose v2 plugin"
    );
    Ok(())
}

fn compose(root: &Path, files: &[PathBuf], all_profiles: bool) -> Process {
    let mut command = Process::new("docker");
    command
        .current_dir(root)
        .args(["compose", "--project-directory"])
        .arg(root)
        .arg("--env-file")
        .arg(root.join("deploy/.env"));
    for file in files {
        command.arg("-f").arg(file);
    }
    if all_profiles {
        command.args(["--profile", "*"]);
    }
    command
}

fn all_files(root: &Path) -> Vec<PathBuf> {
    [
        "compose.yaml",
        "compose.risingwave.yaml",
        "compose.arroyo.yaml",
        "compose.compaction.yaml",
    ]
    .into_iter()
    .map(|name| root.join("deploy").join(name))
    .filter(|path| path.is_file())
    .collect()
}

fn up_files(
    root: &Path,
    stream: Option<Stream>,
    compaction: bool,
) -> Result<(Vec<PathBuf>, Vec<&'static str>)> {
    if matches!(stream, Some(Stream::Arroyo | Stream::Both)) {
        bail!("Arroyo 推迟到 v1.1，见 docs/reports/T10.md");
    }
    let mut names = vec!["compose.yaml"];
    let mut profiles = Vec::new();
    if matches!(stream, Some(Stream::Risingwave)) {
        names.push("compose.risingwave.yaml");
        profiles.push("risingwave");
    }
    if compaction {
        names.push("compose.compaction.yaml");
        profiles.push("compaction");
    }
    let mut files = Vec::new();
    for name in names {
        let file = root.join("deploy").join(name);
        ensure!(
            file.is_file(),
            "missing deploy/{name}; requested compose extension is not implemented yet"
        );
        files.push(file);
    }
    Ok((files, profiles))
}

fn execute(command: &mut Process, operation: &str) -> Result<()> {
    // Capture diagnostics: Compose may interpolate secrets in its error output.
    let output = command
        .output()
        .with_context(|| format!("cannot execute {operation}"))?;
    ensure!(
        output.status.success(),
        "{operation} failed ({}); inspect the service state with rdl status",
        output.status
    );
    Ok(())
}

fn require_local_stack(root: &Path) -> Result<()> {
    if rdl_common::detect_catalog_kind(root)? == CatalogKind::Rest {
        bail!("该命令只用于本地栈（当前 RDL_CATALOG_KIND=rest）");
    }
    Ok(())
}

pub(crate) async fn run(root: &Path, command: Command) -> Result<()> {
    match command {
        Command::Up {
            stream,
            compaction,
            seed,
            timeout,
        } => {
            require_local_stack(root)?;
            let (files, profiles) = up_files(root, stream.clone(), compaction)?;
            check_docker()?;
            let started = Instant::now();
            let mut step_timings: Vec<(&'static str, f64)> = Vec::new();
            let versions = VersionsLock::read(root)?;
            let added = ensure_env(&root.join("deploy/.env"), &versions)?;
            if !added.is_empty() {
                println!("deploy/.env added keys: {}", added.join(", "));
            }
            if !profiles.is_empty() {
                // Start base storage/catalog first and run init so buckets (stream-state)
                // and warehouse/namespace exist before stream or compaction profiles start.
                let phase = Instant::now();
                let mut base = compose(root, &files[..1], false);
                base.args(["up", "-d", "--wait", "--wait-timeout"])
                    .arg(timeout.to_string());
                execute(&mut base, "docker compose up")?;
                step_timings.push(("base-compose", phase.elapsed().as_secs_f64()));

                let phase = Instant::now();
                ensure!(
                    run_init(root, timeout).await == ExitCode::SUCCESS,
                    "initialization failed"
                );
                step_timings.push(("init", phase.elapsed().as_secs_f64()));
            }
            let stream_profiles: Vec<&'static str> = profiles
                .iter()
                .copied()
                .filter(|profile| *profile != "compaction")
                .collect();
            let stream_files: Vec<PathBuf> = files
                .iter()
                .filter(|file| {
                    file.file_name().and_then(|name| name.to_str())
                        != Some("compose.compaction.yaml")
                })
                .cloned()
                .collect();

            if profiles.is_empty() {
                let phase = Instant::now();
                let mut command = compose(root, &files, false);
                command
                    .args(["up", "-d", "--wait", "--wait-timeout"])
                    .arg(timeout.to_string());
                execute(&mut command, "docker compose up")?;
                step_timings.push(("base-compose", phase.elapsed().as_secs_f64()));

                let phase = Instant::now();
                ensure!(
                    run_init(root, timeout).await == ExitCode::SUCCESS,
                    "initialization failed"
                );
                step_timings.push(("init", phase.elapsed().as_secs_f64()));
            } else if !stream_profiles.is_empty() {
                let phase = Instant::now();
                let mut command = compose(root, &stream_files, false);
                if matches!(stream, Some(Stream::Risingwave)) {
                    command.env("RISINGWAVE_IMAGE", versions.image("risingwave")?);
                }
                for profile in &stream_profiles {
                    command.args(["--profile", profile]);
                }
                command
                    .args(["up", "-d", "--wait", "--wait-timeout"])
                    .arg(timeout.to_string());
                execute(&mut command, "docker compose up")?;
                step_timings.push(("stream-compose", phase.elapsed().as_secs_f64()));
            }
            let rw_enabled = matches!(stream, Some(Stream::Risingwave));
            if rw_enabled {
                let phase = Instant::now();
                ensure!(
                    run_stream_risingwave(root, timeout).await == ExitCode::SUCCESS,
                    "RisingWave stream initialization failed"
                );
                step_timings.push(("stream-init", phase.elapsed().as_secs_f64()));
            }
            if compaction {
                let phase = Instant::now();
                // Confirm/disable RisingWave built-in Iceberg compaction before starting
                // the external compactor daemon so the two never contend on the same table.
                compaction::ensure_risingwave_compaction_disabled(rw_enabled).await?;
                let compactor_source = compaction::resolve_compactor_image(&versions)?;
                compaction::prepare_compactor_image(root, &compactor_source)?;
                let mut command = compose(root, &files, false);
                if rw_enabled {
                    command.env("RISINGWAVE_IMAGE", versions.image("risingwave")?);
                }
                compaction::inject_compactor_env(&mut command, root, &versions, &compactor_source)?;
                command.args(["--profile", "compaction", "up", "-d"]);
                if compactor_source.is_prebuilt() {
                    command.arg("--no-build");
                }
                command
                    .args(["--wait", "--wait-timeout"])
                    .arg(timeout.to_string());
                execute(&mut command, "docker compose up")?;
                step_timings.push(("compaction-compose", phase.elapsed().as_secs_f64()));
            }
            if let Some(dataset) = seed {
                let phase = Instant::now();
                crate::seed::run(root, crate::seed::SeedArgs::for_dataset(dataset)).await?;
                step_timings.push(("seed", phase.elapsed().as_secs_f64()));
            }
            let mut config = Config::from_project(root)?;
            config.health_timeout = Duration::from_secs(timeout);
            let smoke_options = SmokeCheckOptions {
                expected_lineitem_rows: seed.map(crate::seed::Dataset::expected_lineitem_rows),
                stream_tables: if rw_enabled {
                    vec!["orders_rw".to_owned()]
                } else {
                    Vec::new()
                },
                max_snapshot_age: DEFAULT_MAX_SNAPSHOT_AGE,
                compaction: if compaction {
                    CompactionCheck::ComposeProject(root.to_path_buf())
                } else {
                    CompactionCheck::Disabled
                },
            };
            if !smoke_options.is_empty() {
                let phase = Instant::now();
                let report = rdl_init::step_smoke_check(&config, &smoke_options)
                    .await
                    .context("冒烟检查未通过")?;
                step_timings.push(("smoke-check", phase.elapsed().as_secs_f64()));
                print_smoke_report(&config.namespace, &report);
            }
            print_step_timings(&step_timings);
            endpoints(&config);
            println!("就绪（Ready in {:.1}s）", started.elapsed().as_secs_f64());
        }
        Command::Compact {
            table,
            target_file_size,
            min_files,
        } => {
            require_local_stack(root)?;
            check_docker()?;
            compaction::run_compact(root, &table, &target_file_size, min_files)?;
        }
        Command::Status => {
            if rdl_common::detect_catalog_kind(root)? == CatalogKind::Rest {
                let config =
                    Config::from_project(root).context("read REST catalog configuration")?;
                return rest_catalog_status(&config).await;
            }
            check_docker()?;
            let output = compose(root, &all_files(root), true)
                .args(["ps", "--all", "--format", "json"])
                .output()?;
            ensure!(
                output.status.success(),
                "docker compose ps failed ({})",
                output.status
            );
            let services = parse_services(&String::from_utf8(output.stdout)?)?;
            println!("SERVICE\tSTATE\tHEALTH\tEXIT");
            for service in services {
                println!(
                    "{}\t{}\t{}\t{}",
                    service.service, service.state, service.health, service.exit_code
                );
            }
            let config = Config::from_project(root)?;
            endpoints(&config);
            catalog_status(&config).await?;
        }
        Command::Down { volumes, yes } => {
            require_local_stack(root)?;
            if volumes && !yes {
                print!("Delete all lakehouse data volumes? Enter y to confirm: ");
                io::stdout().flush()?;
                let mut answer = String::new();
                io::stdin().read_line(&mut answer)?;
                if answer.trim() != "y" {
                    println!("Cancelled");
                    return Ok(());
                }
            }
            check_docker()?;
            let mut command = compose(root, &all_files(root), true);
            command.args(["down", "--remove-orphans"]);
            if volumes {
                command.arg("--volumes");
            }
            execute(&mut command, "docker compose down")?;
            println!(
                "Services stopped{}",
                if volumes {
                    "; data volumes removed"
                } else {
                    ""
                }
            );
        }
        _ => bail!("not implemented"),
    }
    Ok(())
}

fn print_smoke_report(namespace: &str, report: &SmokeCheckReport) {
    let mut details = Vec::new();
    if let Some(rows) = report.lineitem_rows {
        details.push(format!("{namespace}.lineitem={rows} rows"));
    }
    for snap in &report.stream_snapshots {
        details.push(format!("{} snapshot={}", snap.table, snap.snapshot_id));
    }
    if report.compaction_alive == Some(true) {
        details.push("compactor=running".to_owned());
    }
    println!("✓ 冒烟检查：Verified（{}）", details.join(", "));
}

fn print_step_timings(timings: &[(&'static str, f64)]) {
    if timings.is_empty() {
        return;
    }
    let summary = timings
        .iter()
        .map(|(name, secs)| format!("{name}={secs:.1}s"))
        .collect::<Vec<_>>()
        .join(" ");
    println!("• 阶段耗时：{summary}");
}

fn endpoints(config: &Config) {
    println!(
        "ENDPOINT\tURL\nRustFS S3\t{}\nRustFS console\thttp://127.0.0.1:9001\nLakekeeper\t{}",
        config.s3_endpoint, config.lakekeeper_url
    );
}

#[derive(Deserialize)]
struct Service {
    #[serde(rename = "Service")]
    service: String,
    #[serde(rename = "State")]
    state: String,
    #[serde(rename = "Health", default)]
    health: String,
    #[serde(rename = "ExitCode", default)]
    exit_code: i64,
}

fn parse_services(text: &str) -> Result<Vec<Service>> {
    if text.trim_start().starts_with('[') {
        return Ok(serde_json::from_str(text)?);
    }
    serde_json::Deserializer::from_str(text)
        .into_iter::<Service>()
        .map(|entry| entry.map_err(Into::into))
        .collect()
}

fn api_url(config: &Config, path: &[&str]) -> Result<String> {
    let mut url = config.lakekeeper_url.clone();
    url.path_segments_mut()
        .map_err(|_| anyhow::anyhow!("invalid Lakekeeper URL"))?
        .pop_if_empty()
        .extend(path.iter().copied());
    Ok(url.to_string())
}

#[derive(Deserialize)]
struct Warehouses {
    warehouses: Vec<Warehouse>,
}
#[derive(Deserialize)]
struct Warehouse {
    name: String,
    #[serde(rename = "warehouse-id")]
    id: String,
}
#[derive(Deserialize)]
struct Tables {
    identifiers: Vec<serde_json::Value>,
    #[serde(rename = "next-page-token")]
    next: Option<String>,
}

async fn catalog_status(config: &Config) -> Result<()> {
    let response = config
        .http()
        .get(api_url(config, &["management", "v1", "warehouse"])?)
        .send()
        .await
        .map_err(|error| error.without_url())
        .context("warehouse status unavailable")?;
    ensure!(
        response.status().is_success(),
        "warehouse status unavailable: HTTP {}",
        response.status()
    );
    let list: Warehouses = response.json().await.map_err(|error| error.without_url())?;
    let Some(warehouse) = list
        .warehouses
        .into_iter()
        .find(|warehouse| warehouse.name == config.warehouse)
    else {
        println!(
            "Warehouse {}: absent\n{}.{} tables: unavailable",
            config.warehouse, config.warehouse, config.namespace
        );
        return Ok(());
    };
    println!("Warehouse {}: exists", warehouse.name);
    let url = api_url(
        config,
        &[
            "catalog",
            "v1",
            &warehouse.id,
            "namespaces",
            &config.namespace,
            "tables",
        ],
    )?;
    let mut count = 0;
    let mut next = None;
    let mut seen = HashSet::new();
    loop {
        let mut request = config.http().get(&url);
        if let Some(token) = &next {
            request = request.query(&[("pageToken", token)]);
        }
        let response = request.send().await.map_err(|error| error.without_url())?;
        if response.status().as_u16() == 404 {
            println!(
                "Namespace {}: absent; table count unavailable",
                config.namespace
            );
            return Ok(());
        }
        ensure!(
            response.status().is_success(),
            "table status unavailable: HTTP {}",
            response.status()
        );
        let page: Tables = response.json().await.map_err(|error| error.without_url())?;
        count += page.identifiers.len();
        next = page.next.filter(|token| !token.is_empty());
        if let Some(token) = &next {
            ensure!(
                seen.insert(token.clone()),
                "catalog repeated a pagination token"
            );
        } else {
            break;
        }
    }
    println!("{}.{} tables: {count}", config.warehouse, config.namespace);
    Ok(())
}

async fn rest_catalog_status(config: &Config) -> Result<()> {
    let rest = config
        .rest_catalog()
        .context("missing REST catalog configuration")?;
    let secrets = config.secret_values();
    let scrub =
        |err: iceberg::Error| anyhow::anyhow!("{}", redact_secrets(&err.to_string(), &secrets));

    let catalog = rdl_catalog::connect_catalog(config, LocalStorageMode::VendedWithLocalRewrite)
        .await
        .map_err(&scrub)
        .context("connect to the Iceberg REST catalog")?;
    // `RestCatalog` initializes lazily; listing namespaces verifies connectivity,
    // authentication, and warehouse availability via `/v1/config` + `/v1/namespaces`.
    let _namespaces = catalog
        .list_namespaces(None)
        .await
        .map_err(&scrub)
        .context("verify REST catalog warehouse")?;

    println!("CATALOG\trest");
    println!("ENDPOINT\tURL");
    println!("REST catalog\t{}", rest.uri);
    println!("Auth\t{}", rest.auth.kind_label());
    println!("Access delegation\t{}", rest.access_delegation);
    println!("Warehouse {}: exists", config.warehouse);

    let ns_parts: Vec<String> = config
        .namespace
        .split('.')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::to_owned)
        .collect();
    if ns_parts.is_empty() {
        println!(
            "Namespace {}: invalid; table count unavailable",
            config.namespace
        );
        return Ok(());
    }
    let ns_ident = NamespaceIdent::from_vec(ns_parts)
        .map_err(&scrub)
        .context("invalid namespace")?;
    if !catalog
        .namespace_exists(&ns_ident)
        .await
        .map_err(&scrub)
        .context("check namespace existence")?
    {
        println!(
            "Namespace {}: absent; table count unavailable",
            config.namespace
        );
        return Ok(());
    }
    let tables = catalog
        .list_tables(&ns_ident)
        .await
        .map_err(&scrub)
        .context("list tables in namespace")?;
    println!(
        "{}.{} tables: {}",
        config.warehouse,
        config.namespace,
        tables.len()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn compose_json_formats() {
        let object = r#"{"Service":"rustfs","State":"running","Health":"healthy","ExitCode":0}"#;
        assert_eq!(parse_services(object).unwrap().len(), 1);
        assert_eq!(parse_services(&format!("[{object}]")).unwrap().len(), 1);
        assert_eq!(
            parse_services(&format!("{object}\n{object}\n"))
                .unwrap()
                .len(),
            2
        );
        assert!(parse_services("").unwrap().is_empty());
        assert!(parse_services("invalid").is_err());
    }
}
