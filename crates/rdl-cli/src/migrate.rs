//! `rdl migrate plan` / `rdl migrate run` (docs/MIGRATION.md, task card T27).

use std::{
    fmt::Write as _,
    path::{Path, PathBuf},
    process::ExitCode,
};

use anyhow::{Context as _, Result};
use clap::{ArgGroup, Args, Subcommand};
use rdl_common::Config;
use rdl_migrate::{
    Plan, PlanOptions, RunOptions, RunReport, RunStatus, TableStatus,
    filter::{Filters, parse_namespace_map},
    plan::{Context, TablePlan, build_plan},
    run::{MULTIPART_THRESHOLD, PART_SIZE, journal_path, run_plan},
    source::{SourceSpec, TableSource},
    store::{S3Source, S3Target, SourceCredentials, SourceS3Settings},
    target::Lakekeeper,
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
    /// Source S3 endpoint. Credentials are read only from RDL_MIGRATE_SOURCE_ACCESS_KEY_ID,
    /// RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY and the optional RDL_MIGRATE_SOURCE_SESSION_TOKEN.
    #[arg(long, value_name = "URL")]
    source_s3_endpoint: String,
    /// Source S3 region.
    #[arg(long, value_name = "REGION", default_value = "us-east-1")]
    source_region: String,
    /// Use virtual-hosted-style requests for the source (default: path-style).
    #[arg(long)]
    source_virtual_host_style: bool,
    /// Only plan tables matching this `db.table` wildcard (`*`, `?`); repeatable.
    #[arg(long, value_name = "PATTERN")]
    include: Vec<String>,
    /// Skip tables matching this `db.table` wildcard; repeatable.
    #[arg(long, value_name = "PATTERN")]
    exclude: Vec<String>,
    /// Put tables of Hive database DB into Lakekeeper namespace NS; repeatable.
    #[arg(long, value_name = "DB=NS")]
    namespace_map: Vec<String>,
    /// Where to write the plan.
    #[arg(long, value_name = "FILE", default_value = "migrate-plan.json")]
    out: PathBuf,
    /// Print the plan as JSON on stdout (and nothing else).
    #[arg(long)]
    json: bool,
    /// Exit with code 2 when some table is skipped (non-Iceberg table or view).
    #[arg(long)]
    fail_on_skipped: bool,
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
    /// Print the run report as JSON on stdout (and nothing else).
    #[arg(long)]
    json: bool,
}

pub(crate) fn run(root: &Path, args: MigrateArgs) -> ExitCode {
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
    let settings = SourceS3Settings::new(
        &args.source_s3_endpoint,
        &args.source_region,
        args.source_virtual_host_style,
    )?;
    let options = PlanOptions {
        source,
        source_s3: settings,
        filters: Filters {
            include: args.include,
            exclude: args.exclude,
        },
        namespace_map: parse_namespace_map(&args.namespace_map)?,
    };
    let credentials = SourceCredentials::from_env()?;
    let config = Config::from_project(root).context("read lakehouse configuration")?;
    let tables = TableSource::open(&options.source).await?;
    let store = S3Source::new(&options.source_s3, &credentials);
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
    };
    let credentials = SourceCredentials::from_env()?;
    let config = Config::from_project(root).context("read lakehouse configuration")?;
    let tables = TableSource::open(&plan.source).await?;
    let store = S3Source::new(&plan.source_s3, &credentials);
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
        let detail = match table.status {
            RunStatus::Blocked | RunStatus::Stale => table.reason.clone().unwrap_or_default(),
            RunStatus::Planned => format!(
                "would copy {} objects ({}), {} present; register: {}",
                table.objects_to_copy,
                human_bytes(table.bytes_to_copy),
                table.objects_present,
                table.register.as_deref().unwrap_or("none")
            ),
            _ => format!(
                "copied {} objects ({}), {} already present",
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
        assert!(!ok(&[
            "rdl",
            "migrate",
            "plan",
            "--hms-uri",
            "thrift://a:9083"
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
        assert!(matches!(
            Cli::try_parse_from(["rdl", "migrate", "run", "p.json"]).map(|cli| cli.command),
            Ok(Command::Migrate(_))
        ));
    }
}
