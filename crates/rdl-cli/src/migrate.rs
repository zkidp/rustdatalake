//! `rdl migrate plan` / `run` / `validate` / `status` (docs/MIGRATION.md; task cards T27, T28, T31).

use std::{
    fmt::Write as _,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
};

use anyhow::{Context as _, Result};
use clap::{ArgGroup, Args, Subcommand, ValueEnum};
use rdl_common::Config;
use rdl_migrate::{
    Plan, PlanOptions, RunOptions, RunReport, RunStatus, TableStatus,
    filter::{Filters, parse_namespace_map},
    hdfs::{HdfsSource, SourceHdfsSettings, init_logging, validate_conf_dir},
    mapping::parse_map_prefixes,
    plan::{Action, Context, TablePlan, build_plan},
    run::{MULTIPART_THRESHOLD, PART_SIZE, journal_path, run_plan},
    source::{SourceSpec, TableSource},
    status::{StatusContext, StatusReport, plan_status},
    store::{RoutingSource, S3Source, S3Target, SourceCredentials, SourceS3Settings},
    target::Lakekeeper,
    validate::{
        CheckStatus, Level, UserQuery, ValidateContext, ValidateOptions, ValidationReport,
        engine::SourceAccess, validate_plan, write_report,
    },
};

#[derive(Args)]
pub(crate) struct MigrateArgs {
    #[command(subcommand)]
    command: MigrateCommand,
}

#[derive(Subcommand)]
enum MigrateCommand {
    /// Discover Iceberg tables and write a migration plan (read-only on source and target).
    Plan(PlanArgs),
    /// Copy the planned tables to RustFS and register them in Lakekeeper.
    Run(RunArgs),
    /// Compare the migrated tables with the source (read-only); exit code 1 on any difference.
    Validate(ValidateArgs),
    /// Show plan, run, target, source and validation state of every planned table (read-only).
    Status(StatusArgs),
}

#[derive(Args)]
#[command(group(ArgGroup::new("input").required(true).args(["hms_uri", "tables_file"])))]
struct PlanArgs {
    /// Hive Metastore URI; a comma-separated list is tried in order (failover).
    #[arg(long, value_name = "thrift://HOST:9083[,thrift://HOST2:9083]")]
    hms_uri: Option<String>,
    /// File with one `db.table <metadata-location>` per line (`#` starts a comment),
    /// instead of --hms-uri (e.g. for a Kerberos-only metastore).
    #[arg(long, value_name = "FILE")]
    tables_file: Option<PathBuf>,
    /// Source S3 endpoint (required for s3:// / s3a:// / s3n:// sources). Credentials are
    /// read only from RDL_MIGRATE_SOURCE_ACCESS_KEY_ID, RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY
    /// and the optional RDL_MIGRATE_SOURCE_SESSION_TOKEN.
    #[arg(long, value_name = "URL")]
    source_s3_endpoint: Option<String>,
    /// Source S3 region.
    #[arg(long, value_name = "REGION", default_value = "us-east-1")]
    source_region: String,
    /// Use virtual-hosted-style requests for the source (default: path-style).
    #[arg(long)]
    source_virtual_host_style: bool,
    /// Directory containing Hadoop core-site.xml and hdfs-site.xml for hdfs:// sources
    /// (overrides HADOOP_CONF_DIR and HADOOP_HOME/etc/hadoop).
    #[arg(long, value_name = "DIR")]
    source_hdfs_conf_dir: Option<PathBuf>,
    /// Only plan tables matching this `db.table` wildcard (`*`, `?`); repeatable.
    #[arg(long, value_name = "PATTERN")]
    include: Vec<String>,
    /// Skip tables matching this `db.table` wildcard; repeatable.
    #[arg(long, value_name = "PATTERN")]
    exclude: Vec<String>,
    /// Put tables of Hive database DB into Lakekeeper namespace NS; repeatable.
    #[arg(long, value_name = "DB=NS")]
    namespace_map: Vec<String>,
    /// Map paths under SRC (s3://, s3a://, s3n:// or hdfs://) to DST (s3://BUCKET[/PREFIX]),
    /// rewriting metadata, manifests and position deletes; repeatable, longest SRC wins.
    /// With any mapping, every path of a table must be under some SRC.
    #[arg(long, value_name = "SRC=DST")]
    map_prefix: Vec<String>,
    /// Where to write the plan.
    #[arg(long, value_name = "FILE", default_value = "migrate-plan.json")]
    out: PathBuf,
    /// Print the plan as JSON on stdout (and nothing else).
    #[arg(long)]
    json: bool,
    /// Exit with code 2 when some table is skipped (non-Iceberg table or view).
    #[arg(long)]
    fail_on_skipped: bool,
    /// Migrate tables with s3a:// or s3n:// paths; `run` then sets
    /// allow-alternative-protocols on the target warehouse.
    #[arg(long)]
    allow_alternative_schemes: bool,
}

#[derive(Args)]
struct RunArgs {
    /// Plan file written by `rdl migrate plan`.
    plan: PathBuf,
    /// Re-check source and target and print what would be done, without writing anything.
    #[arg(long)]
    dry_run: bool,
    /// Objects copied in parallel.
    #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u16).range(1..=256))]
    concurrency: u16,
    /// Also compare SHA-256 of objects that already exist on the target with the same size.
    #[arg(long)]
    verify_checksums: bool,
    /// Migrate s3a:// and s3n:// tables and set allow-alternative-protocols on their
    /// warehouse (re-sending the rdl RustFS credential, which Lakekeeper requires).
    #[arg(long)]
    allow_alternative_schemes: bool,
    /// Print the run report as JSON on stdout (and nothing else).
    #[arg(long)]
    json: bool,
}

#[derive(Clone, Copy, ValueEnum)]
enum LevelArg {
    Metadata,
    Count,
    Sample,
}

impl From<LevelArg> for Level {
    fn from(level: LevelArg) -> Self {
        match level {
            LevelArg::Metadata => Self::Metadata,
            LevelArg::Count => Self::Count,
            LevelArg::Sample => Self::Sample,
        }
    }
}

#[derive(Args)]
struct ValidateArgs {
    /// Plan file written by `rdl migrate plan`.
    plan: PathBuf,
    /// metadata: catalog view and file sets; count: also count(*) per snapshot;
    /// sample: also column fingerprints and --queries.
    #[arg(long, value_enum, default_value = "sample")]
    level: LevelArg,
    /// Also count(*) the N most recent snapshots (count and sample levels).
    #[arg(long, value_name = "N", default_value_t = 3)]
    snapshots: usize,
    /// A file with one SQL query, run on both sides and compared; repeatable.
    /// Unqualified table names resolve as in `rdl sql` (RDL_WAREHOUSE, RDL_NAMESPACE).
    #[arg(long = "queries", value_name = "FILE.sql")]
    queries: Vec<PathBuf>,
    /// Print the validation report as JSON on stdout (and nothing else).
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct StatusArgs {
    /// Plan file written by `rdl migrate plan`.
    plan: PathBuf,
    /// Print the status as JSON on stdout (and nothing else).
    #[arg(long)]
    json: bool,
}

pub(crate) fn run(root: &Path, args: MigrateArgs) -> ExitCode {
    init_logging();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("error: cannot start the async runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    let result = runtime.block_on(async {
        match args.command {
            MigrateCommand::Plan(args) => plan(root, args).await,
            MigrateCommand::Run(args) => execute(root, args).await,
            MigrateCommand::Validate(args) => validate(root, args).await,
            MigrateCommand::Status(args) => status(root, args).await,
        }
    });
    match result {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn plan(root: &Path, args: PlanArgs) -> Result<u8> {
    let source = match (args.hms_uri, args.tables_file) {
        (Some(uri), None) => SourceSpec::Hms {
            uris: uri
                .split(',')
                .map(str::trim)
                .filter(|uri| !uri.is_empty())
                .map(str::to_owned)
                .collect(),
        },
        (None, Some(path)) => SourceSpec::TablesFile {
            path: std::path::absolute(&path)
                .with_context(|| format!("resolve {}", path.display()))?,
        },
        _ => anyhow::bail!("give exactly one of --hms-uri and --tables-file"),
    };
    let source_s3 = match args.source_s3_endpoint.as_deref() {
        Some(endpoint) => Some(SourceS3Settings::new(
            endpoint,
            &args.source_region,
            args.source_virtual_host_style,
        )?),
        None => None,
    };
    let source_hdfs_conf_dir = match args.source_hdfs_conf_dir.as_deref() {
        Some(dir) => Some(validate_conf_dir(dir)?),
        None => None,
    };
    let source_hdfs = source_hdfs_conf_dir
        .clone()
        .map(|conf_dir| SourceHdfsSettings {
            conf_dir: Some(conf_dir),
        });
    let options = PlanOptions {
        source,
        source_s3: source_s3.clone(),
        source_hdfs,
        filters: Filters {
            include: args.include,
            exclude: args.exclude,
        },
        namespace_map: parse_namespace_map(&args.namespace_map)?,
        allow_alternative_schemes: args.allow_alternative_schemes,
        mappings: parse_map_prefixes(&args.map_prefix).map_err(anyhow::Error::msg)?,
    };
    let s3_source = match &source_s3 {
        Some(settings) => {
            let credentials = SourceCredentials::from_env()?;
            Some(S3Source::new(settings, &credentials))
        }
        None => None,
    };
    let hdfs_source = Arc::new(HdfsSource::new(source_hdfs_conf_dir.as_deref())?);
    let config = Config::from_project(root).context("read lakehouse configuration")?;
    let tables = TableSource::open(&options.source).await?;
    let store = RoutingSource::new(s3_source, hdfs_source);
    let target_store = S3Target::new(&config);
    let catalog = Lakekeeper::new(config);
    let ctx = Context {
        source: &tables,
        store: &store,
        target_store: &target_store,
        catalog: &catalog,
    };
    let plan = build_plan(&ctx, options).await?;

    let json = serde_json::to_string_pretty(&plan)?;
    std::fs::write(&args.out, format!("{json}\n"))
        .with_context(|| format!("write {}", args.out.display()))?;
    if args.json {
        println!("{json}");
    } else {
        print!("{}", render_plan(&plan, &args.out));
    }
    let skipped = plan.tables.iter().any(|table| {
        matches!(
            table.status,
            TableStatus::SkippedNonIceberg | TableStatus::SkippedView
        )
    });
    Ok(if args.fail_on_skipped && skipped {
        2
    } else {
        0
    })
}

async fn execute(root: &Path, args: RunArgs) -> Result<u8> {
    let bytes =
        std::fs::read(&args.plan).with_context(|| format!("read {}", args.plan.display()))?;
    let plan = Plan::from_json(&bytes)
        .map_err(|message| anyhow::anyhow!("plan file {}: {message}", args.plan.display()))?;
    let options = RunOptions {
        dry_run: args.dry_run,
        concurrency: usize::from(args.concurrency),
        verify_checksums: args.verify_checksums,
        fail_after_objects: RunOptions::fail_after_from_env()?,
        journal: Some(journal_path(&args.plan)),
        multipart_threshold: MULTIPART_THRESHOLD,
        part_size: PART_SIZE,
        allow_alternative_schemes: args.allow_alternative_schemes,
    };
    let s3_source = match &plan.source_s3 {
        Some(settings) => {
            let credentials = SourceCredentials::from_env()?;
            Some(S3Source::new(settings, &credentials))
        }
        None => None,
    };
    let hdfs_conf_dir = plan
        .source_hdfs
        .as_ref()
        .and_then(|hdfs| hdfs.conf_dir.as_deref());
    let hdfs_source = Arc::new(HdfsSource::new(hdfs_conf_dir)?);
    let config = Config::from_project(root).context("read lakehouse configuration")?;
    let tables = TableSource::open(&plan.source).await?;
    let store = RoutingSource::new(s3_source, hdfs_source);
    let target_store = S3Target::new(&config);
    let catalog = Lakekeeper::new(config);
    let ctx = Context {
        source: &tables,
        store: &store,
        target_store: &target_store,
        catalog: &catalog,
    };
    let report = run_plan(&ctx, &plan, &options).await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print!("{}", render_report(&report));
    }
    Ok(report.exit_code())
}

fn read_plan(path: &Path) -> Result<Plan> {
    let bytes = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
    Plan::from_json(&bytes)
        .map_err(|message| anyhow::anyhow!("plan file {}: {message}", path.display()))
}

async fn validate(root: &Path, args: ValidateArgs) -> Result<u8> {
    let plan = read_plan(&args.plan)?;
    let mut queries = Vec::with_capacity(args.queries.len());
    for path in &args.queries {
        let sql =
            std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        queries.push(UserQuery {
            name: path.display().to_string(),
            sql,
        });
    }
    let options = ValidateOptions {
        level: args.level.into(),
        snapshots: args.snapshots,
        queries,
    };
    let credentials = match &plan.source_s3 {
        Some(_) => Some(SourceCredentials::from_env()?),
        None => None,
    };
    let s3_source = match (&plan.source_s3, &credentials) {
        (Some(settings), Some(creds)) => Some(S3Source::new(settings, creds)),
        _ => None,
    };
    let hdfs_conf_dir = plan
        .source_hdfs
        .as_ref()
        .and_then(|hdfs| hdfs.conf_dir.as_deref());
    let hdfs_source = Arc::new(HdfsSource::new(hdfs_conf_dir)?);
    let config = Config::from_project(root).context("read lakehouse configuration")?;
    let (default_warehouse, default_namespace) =
        (config.warehouse.clone(), config.namespace.clone());
    let store = RoutingSource::new(s3_source, Arc::clone(&hdfs_source));
    let target_store = S3Target::new(&config);
    let catalog = Lakekeeper::new(Config::from_project(root)?);
    let config_for = |warehouse: &str| -> std::result::Result<Config, String> {
        let mut config = Config::from_project(root).map_err(|error| error.to_string())?;
        config.warehouse = warehouse.to_owned();
        Ok(config)
    };
    let ctx = ValidateContext {
        source_store: &store,
        source_access: SourceAccess {
            s3: plan.source_s3.as_ref(),
            credentials: credentials.as_ref(),
            hdfs_conf_dir,
            hdfs_source: Some(hdfs_source),
        },
        target_store: &target_store,
        catalog: &catalog,
        config_for: &config_for,
        default_warehouse,
        default_namespace,
    };
    let report = validate_plan(&ctx, &plan, &args.plan, &options).await?;
    let written = write_report(&report, &args.plan)?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print!("{}", render_validation(&report));
        println!("Validation report written to {}", written.display());
    }
    Ok(report.exit_code())
}

async fn status(root: &Path, args: StatusArgs) -> Result<u8> {
    let plan = read_plan(&args.plan)?;
    let config = Config::from_project(root).context("read lakehouse configuration")?;
    let source = TableSource::open(&plan.source).await;
    let target_store = S3Target::new(&config);
    let catalog = Lakekeeper::new(config);
    let ctx = StatusContext {
        source: source
            .as_ref()
            .map_err(|error| format!("source catalog: {error}")),
        target_store: &target_store,
        catalog: &catalog,
    };
    let report = plan_status(&ctx, &plan, &args.plan).await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print!("{}", render_status(&report));
    }
    Ok(0)
}

fn render_validation(report: &ValidationReport) -> String {
    let mut text = String::new();
    let width = report
        .tables
        .iter()
        .map(|table| table.qualified_name().len())
        .max()
        .unwrap_or(0);
    for table in &report.tables {
        if !table.validated {
            let _ = writeln!(
                text,
                "  {:<width$}  not validated ({}{})",
                table.qualified_name(),
                table.plan_status,
                table
                    .reason
                    .as_deref()
                    .map(|reason| format!(": {reason}"))
                    .unwrap_or_default()
            );
            continue;
        }
        let levels: Vec<String> = table
            .levels
            .iter()
            .map(|level| {
                format!(
                    "{} {} ({:.1}s)",
                    level.level.as_str(),
                    level.status.as_str().to_uppercase(),
                    level.elapsed_ms as f64 / 1000.0
                )
            })
            .collect();
        let _ = writeln!(
            text,
            "  {:<width$}  {}",
            table.qualified_name(),
            levels.join(", ")
        );
        for level in &table.levels {
            for mismatch in &level.mismatches {
                let _ = writeln!(
                    text,
                    "      {} {}: source {} | target {}",
                    level.level.as_str(),
                    mismatch.item,
                    mismatch.source,
                    mismatch.target
                );
            }
            for error in &level.errors {
                let _ = writeln!(text, "      {} read failure: {error}", level.level.as_str());
            }
            for note in level.notes.iter().filter(|note| note.starts_with("nested")) {
                let _ = writeln!(text, "      {} note: {note}", level.level.as_str());
            }
        }
    }
    if !report.queries.is_empty() {
        let _ = writeln!(text, "\nQueries");
        for query in &report.queries {
            let _ = writeln!(
                text,
                "  {:<5} {} ({}, {} rows, {:.1}s){}",
                query.status.as_str().to_uppercase(),
                query.name,
                query.order,
                query
                    .source_rows
                    .map_or_else(|| "-".to_owned(), |rows| rows.to_string()),
                query.elapsed_ms as f64 / 1000.0,
                query
                    .detail
                    .as_deref()
                    .map(|detail| format!("\n        {detail}"))
                    .unwrap_or_default()
            );
        }
    }
    let validated = report.tables.iter().filter(|table| table.validated).count();
    let failed = report
        .tables
        .iter()
        .filter(|table| table.validated && !table.passed())
        .count()
        + report
            .queries
            .iter()
            .filter(|query| query.status != CheckStatus::Pass)
            .count();
    let timing: Vec<String> = report
        .level_elapsed_ms
        .iter()
        .map(|(level, ms)| format!("{level} {:.1}s", *ms as f64 / 1000.0))
        .collect();
    let _ = writeln!(
        text,
        "\n{}: {validated} tables validated at level {}, {failed} failed; {:.1}s ({})",
        if report.passed { "PASSED" } else { "FAILED" },
        report.level.as_str(),
        report.elapsed_ms as f64 / 1000.0,
        timing.join(", ")
    );
    text
}

fn render_status(report: &StatusReport) -> String {
    let mut text = String::new();
    for table in &report.tables {
        let _ = writeln!(
            text,
            "{}  plan: {}{}",
            table.qualified_name(),
            table.plan_status,
            table
                .plan_reason
                .as_deref()
                .map(|reason| format!(" ({reason})"))
                .unwrap_or_default()
        );
        if let Some(journal) = &table.journal {
            let _ = writeln!(
                text,
                "    run:        {}{}; register: {}; copied {} objects ({})",
                journal.last_status.as_deref().unwrap_or("-"),
                journal
                    .last_reason
                    .as_deref()
                    .map(|reason| format!(" ({reason})"))
                    .unwrap_or_default(),
                journal.last_register.as_deref().unwrap_or("-"),
                journal.objects_copied,
                human_bytes(journal.bytes_copied)
            );
        }
        if let Some(target) = &table.target {
            let state = match (&target.error, target.registered, target.matches_plan) {
                (Some(error), _, _) => format!("error: {error}"),
                (None, false, _) => "not registered".to_owned(),
                (None, true, Some(true)) => {
                    "registered at the planned metadata location".to_owned()
                }
                (None, true, _) => format!(
                    "registered at {} (differs from the plan)",
                    target.metadata_location.as_deref().unwrap_or("-")
                ),
            };
            let _ = writeln!(
                text,
                "    target:     {}{state}",
                table
                    .target_table
                    .as_deref()
                    .map(|name| format!("{name}: "))
                    .unwrap_or_default()
            );
        }
        if let Some(source) = &table.source {
            let state = match (&source.error, source.advanced) {
                (Some(error), _) => format!("error: {error}"),
                (None, Some(true)) => format!(
                    "moved on to {} (re-run `rdl migrate plan`)",
                    source.metadata_location.as_deref().unwrap_or("nothing")
                ),
                (None, _) => "unchanged since the plan".to_owned(),
            };
            let _ = writeln!(text, "    source:     {state}");
        }
        if let Some(validation) = &table.validation {
            let levels: Vec<String> = validation
                .levels
                .iter()
                .map(|(level, status)| format!("{level} {status}"))
                .collect();
            let _ = writeln!(
                text,
                "    validation: {} ({})",
                if validation.passed {
                    "passed"
                } else {
                    "failed"
                },
                levels.join(", ")
            );
        }
    }
    if report.incomplete_multipart_uploads.is_empty() {
        let _ = writeln!(text, "\nUnfinished multipart uploads on the target: none");
    } else {
        let _ = writeln!(
            text,
            "\nUnfinished multipart uploads on the target ({}; listed only, not removed):",
            report.incomplete_multipart_uploads.len()
        );
        for upload in &report.incomplete_multipart_uploads {
            let _ = writeln!(
                text,
                "  s3://{}/{}  upload {}  started {}",
                upload.bucket,
                upload.key,
                upload.upload_id,
                upload.initiated.as_deref().unwrap_or("-")
            );
        }
    }
    for error in &report.errors {
        let _ = writeln!(text, "error: {error}");
    }
    text
}

fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

fn table_detail(table: &TablePlan) -> String {
    let target = table
        .target
        .as_ref()
        .map(|target| {
            format!(
                " -> {}.{}.{}",
                target.warehouse, target.namespace, target.table
            )
        })
        .unwrap_or_default();
    match table.status {
        TableStatus::Blocked => table.reason.clone().unwrap_or_default(),
        TableStatus::Ready | TableStatus::Resync | TableStatus::AlreadyMigrated
            if table.action == Some(Action::Rewrite) =>
        {
            format!(
                "rewrite: {} objects ({}), {} to rewrite ({} to rewrite now), {} to copy ({}){target}",
                table.object_count,
                human_bytes(table.total_bytes),
                table.rewrite_count.unwrap_or(0),
                table.objects_to_rewrite.unwrap_or(0),
                table.objects_to_copy,
                human_bytes(table.bytes_to_copy),
            )
        }
        TableStatus::Ready | TableStatus::Resync | TableStatus::AlreadyMigrated => format!(
            "{} objects ({}), {} to copy ({}){target}",
            table.object_count,
            human_bytes(table.total_bytes),
            table.objects_to_copy,
            human_bytes(table.bytes_to_copy),
        ),
        _ => String::new(),
    }
}

fn render_plan(plan: &Plan, out: &Path) -> String {
    let mut text = String::new();
    let _ = writeln!(text, "Migration plan written to {}\n", out.display());
    let counts: Vec<String> = plan
        .summary
        .tables
        .iter()
        .map(|(status, count)| format!("{status} {count}"))
        .collect();
    let _ = writeln!(
        text,
        "Tables: {} ({})",
        plan.tables.len(),
        counts.join(", ")
    );
    let listed: Vec<&TablePlan> = plan
        .tables
        .iter()
        .filter(|table| {
            !matches!(
                table.status,
                TableStatus::Filtered | TableStatus::SkippedNonIceberg | TableStatus::SkippedView
            )
        })
        .collect();
    let width = listed
        .iter()
        .map(|table| table.qualified_name().len())
        .max()
        .unwrap_or(0);
    for table in &listed {
        let _ = writeln!(
            text,
            "  {:<16} {:<width$}  {}",
            table.status.as_str(),
            table.qualified_name(),
            table_detail(table)
        );
        for conflict in &table.conflicts {
            let _ = writeln!(
                text,
                "      conflict {}: source {} bytes, target {} bytes",
                conflict.path, conflict.source_size, conflict.target_size
            );
        }
        for missing in &table.missing_objects {
            let _ = writeln!(text, "      missing on source: {missing}");
        }
        for warning in &table.warnings {
            let _ = writeln!(text, "      warning: {warning}");
        }
    }
    let _ = writeln!(
        text,
        "\nObjects: {} ({}) in migratable tables; {} to copy ({})",
        plan.summary.objects,
        human_bytes(plan.summary.bytes),
        plan.summary.objects_to_copy,
        human_bytes(plan.summary.bytes_to_copy),
    );
    if !plan.mappings.is_empty() {
        let rules: Vec<String> = plan
            .mappings
            .iter()
            .map(|rule| format!("{}={}", rule.source, rule.target))
            .collect();
        let _ = writeln!(text, "Path mappings: {}", rules.join(", "));
        let _ = writeln!(
            text,
            "Rewritten objects: {} ({} not on the target yet); read {} of position delete files to check the row column",
            plan.summary.rewrite_objects,
            plan.summary.objects_to_rewrite,
            human_bytes(plan.summary.position_delete_bytes_read),
        );
    }
    let list = |items: &[String]| {
        if items.is_empty() {
            "none".to_owned()
        } else {
            items.join(", ")
        }
    };
    let namespaces: Vec<String> = plan
        .create
        .namespaces
        .iter()
        .map(|namespace| format!("{}.{}", namespace.warehouse, namespace.namespace))
        .collect();
    let _ = writeln!(
        text,
        "To create: buckets: {}; warehouses: {}; namespaces: {}",
        list(&plan.create.buckets),
        list(&plan.create.warehouses),
        list(&namespaces)
    );
    for setting in &plan.warehouse_settings {
        let _ = writeln!(
            text,
            "To change: warehouse {}: allow-alternative-protocols = {} (run with \
             --allow-alternative-schemes; re-sends the rdl RustFS credential)",
            setting.warehouse, setting.allow_alternative_protocols
        );
    }

    let skipped: Vec<&TablePlan> = plan
        .tables
        .iter()
        .filter(|table| {
            matches!(
                table.status,
                TableStatus::SkippedNonIceberg | TableStatus::SkippedView
            )
        })
        .collect();
    if !skipped.is_empty() {
        let _ = writeln!(text, "\nNot migrated (non-Iceberg)");
        for table in &skipped {
            let format = table
                .hive
                .input_format
                .as_deref()
                .or(table.hive.serde.as_deref())
                .unwrap_or("-");
            let kind = match (table.status, table.hive.table_type.as_deref()) {
                (_, Some(kind)) => kind.to_owned(),
                (TableStatus::SkippedView, None) => "VIEW".to_owned(),
                _ => "-".to_owned(),
            };
            let _ = writeln!(
                text,
                "  {}  {}  {}  {}",
                table.qualified_name(),
                kind,
                format,
                table.hive.location.as_deref().unwrap_or("-")
            );
        }
        let _ = writeln!(
            text,
            "  Tables (not views) can be converted to Iceberg first, e.g. in Spark with \
             CALL <catalog>.system.migrate('db.table') or \
             CALL <catalog>.system.snapshot('db.table', 'db.table_iceberg'), \
             then run `rdl migrate plan` again."
        );
    }
    text
}

fn run_status(status: RunStatus) -> &'static str {
    match status {
        RunStatus::Migrated => "migrated",
        RunStatus::Resynced => "resynced",
        RunStatus::AlreadyMigrated => "already-migrated",
        RunStatus::Planned => "planned",
        RunStatus::Stale => "stale",
        RunStatus::Blocked => "blocked",
        RunStatus::Skipped => "skipped",
        RunStatus::Failed => "failed",
    }
}

fn render_report(report: &RunReport) -> String {
    let mut text = String::new();
    if report.dry_run {
        let _ = writeln!(text, "Dry run: nothing was written.\n");
    }
    let tables: Vec<_> = report
        .tables
        .iter()
        .filter(|table| table.status != RunStatus::Skipped)
        .collect();
    let width = tables
        .iter()
        .map(|table| table.qualified_name().len())
        .max()
        .unwrap_or(0);
    for table in &tables {
        let rewritten =
            if table.objects_rewritten + table.rewritten_present + table.objects_to_rewrite > 0 {
                format!(
                    "; rewrote {} objects ({}), {} rewritten objects already present",
                    table.objects_rewritten,
                    human_bytes(table.bytes_rewritten),
                    table.rewritten_present
                )
            } else {
                String::new()
            };
        let detail = match table.status {
            RunStatus::Blocked | RunStatus::Stale | RunStatus::Failed => {
                table.reason.clone().unwrap_or_default()
            }
            RunStatus::Planned if table.objects_to_rewrite > 0 => format!(
                "would copy {} objects ({}) and rewrite {}, {} present; register: {}",
                table.objects_to_copy,
                human_bytes(table.bytes_to_copy),
                table.objects_to_rewrite,
                table.objects_present + table.rewritten_present,
                table.register.as_deref().unwrap_or("none")
            ),
            RunStatus::Planned => format!(
                "would copy {} objects ({}), {} present; register: {}",
                table.objects_to_copy,
                human_bytes(table.bytes_to_copy),
                table.objects_present,
                table.register.as_deref().unwrap_or("none")
            ),
            _ => format!(
                "copied {} objects ({}), {} already present{rewritten}",
                table.objects_copied,
                human_bytes(table.bytes_copied),
                table.objects_present
            ),
        };
        let _ = writeln!(
            text,
            "  {:<16} {:<width$}  {detail}",
            run_status(table.status),
            table.qualified_name()
        );
        for conflict in &table.conflicts {
            let _ = writeln!(
                text,
                "      conflict {}: source {} bytes, target {} bytes{}",
                conflict.path,
                conflict.source_size,
                conflict.target_size,
                if conflict.checksum_mismatch {
                    " (SHA-256 differs)"
                } else {
                    ""
                }
            );
        }
    }
    let skipped = report.tables.len() - tables.len();
    if report.dry_run {
        let _ = writeln!(
            text,
            "\nWould copy {} objects ({}); {} already present; {skipped} tables skipped by the plan",
            report.objects_to_copy,
            human_bytes(report.bytes_to_copy),
            report.objects_present
        );
    } else {
        let _ = writeln!(
            text,
            "\nCopied {} objects ({}); {} already present; {skipped} tables skipped by the plan",
            report.objects_copied,
            human_bytes(report.bytes_copied),
            report.objects_present
        );
    }
    if report.objects_rewritten + report.objects_to_rewrite > 0 {
        let _ = writeln!(
            text,
            "{} {} objects{}",
            if report.dry_run {
                "Would rewrite"
            } else {
                "Rewrote"
            },
            if report.dry_run {
                report.objects_to_rewrite
            } else {
                report.objects_rewritten
            },
            if report.dry_run {
                String::new()
            } else {
                format!(" ({})", human_bytes(report.bytes_rewritten))
            }
        );
    }
    if !report.warehouse_settings.is_empty() {
        let _ = writeln!(
            text,
            "{} allow-alternative-protocols on warehouses: {:?}",
            if report.dry_run { "Would set" } else { "Set" },
            report.warehouse_settings
        );
    }
    let created = &report.created;
    if !(created.buckets.is_empty()
        && created.warehouses.is_empty()
        && created.namespaces.is_empty())
    {
        let _ = writeln!(
            text,
            "{} buckets: {:?}; warehouses: {:?}; namespaces: {:?}",
            if report.dry_run {
                "Would create"
            } else {
                "Created"
            },
            created.buckets,
            created.warehouses,
            created.namespaces
        );
    }
    text
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use crate::{Cli, Command};

    #[test]
    fn migrate_arguments() {
        let ok = |args: &[&str]| Cli::try_parse_from(args).is_ok();
        assert!(ok(&[
            "rdl",
            "migrate",
            "plan",
            "--hms-uri",
            "thrift://a:9083,thrift://b:9083",
            "--source-s3-endpoint",
            "http://127.0.0.1:29000",
            "--include",
            "mig.*",
            "--exclude",
            "mig.tmp_*",
            "--namespace-map",
            "mig=m",
            "--json",
        ]));
        assert!(ok(&[
            "rdl",
            "migrate",
            "plan",
            "--tables-file",
            "t.txt",
            "--source-s3-endpoint",
            "http://h",
            "--out",
            "p.json",
            "--fail-on-skipped",
            "--source-virtual-host-style",
            "--source-region",
            "eu-west-1",
        ]));
        // Exactly one input, and the endpoint is required.
        assert!(!ok(&[
            "rdl",
            "migrate",
            "plan",
            "--source-s3-endpoint",
            "http://h"
        ]));
        assert!(!ok(&[
            "rdl",
            "migrate",
            "plan",
            "--hms-uri",
            "thrift://a:9083",
            "--tables-file",
            "t.txt",
            "--source-s3-endpoint",
            "http://h",
        ]));
        // --source-s3-endpoint is optional (HDFS sources use --source-hdfs-conf-dir or env).
        assert!(ok(&[
            "rdl",
            "migrate",
            "plan",
            "--hms-uri",
            "thrift://a:9083"
        ]));
        assert!(ok(&[
            "rdl",
            "migrate",
            "plan",
            "--hms-uri",
            "thrift://a:9083",
            "--source-hdfs-conf-dir",
            "/etc/hadoop/conf",
            "--map-prefix",
            "hdfs://ns1/warehouse=s3://lake/migrated",
        ]));
        assert!(ok(&["rdl", "migrate", "run", "plan.json"]));
        assert!(ok(&[
            "rdl",
            "migrate",
            "run",
            "plan.json",
            "--dry-run",
            "--concurrency",
            "1",
            "--verify-checksums",
            "--json",
        ]));
        assert!(!ok(&[
            "rdl",
            "migrate",
            "run",
            "plan.json",
            "--concurrency",
            "0"
        ]));
        assert!(!ok(&["rdl", "migrate", "run"]));
        // T28.
        assert!(ok(&[
            "rdl",
            "migrate",
            "plan",
            "--hms-uri",
            "thrift://a:9083",
            "--source-s3-endpoint",
            "http://h",
            "--allow-alternative-schemes",
        ]));
        assert!(ok(&[
            "rdl",
            "migrate",
            "run",
            "plan.json",
            "--allow-alternative-schemes"
        ]));
        assert!(ok(&["rdl", "migrate", "validate", "plan.json"]));
        assert!(ok(&[
            "rdl",
            "migrate",
            "validate",
            "plan.json",
            "--level",
            "count",
            "--snapshots",
            "5",
            "--queries",
            "q01.sql",
            "--queries",
            "q02.sql",
            "--json",
        ]));
        assert!(!ok(&[
            "rdl",
            "migrate",
            "validate",
            "plan.json",
            "--level",
            "full"
        ]));
        assert!(!ok(&["rdl", "migrate", "validate"]));
        assert!(ok(&["rdl", "migrate", "status", "plan.json", "--json"]));
        assert!(!ok(&["rdl", "migrate", "status"]));
        assert!(matches!(
            Cli::try_parse_from(["rdl", "migrate", "run", "p.json"]).map(|cli| cli.command),
            Ok(Command::Migrate(_))
        ));
    }
}
