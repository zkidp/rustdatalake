use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use tokio::time::{MissedTickBehavior, interval};
use tracing_subscriber::EnvFilter;

mod catalog;
mod compact;
mod glob;
mod size;

use catalog::{
    CatalogConfig, CredentialMode, DEFAULT_S3_REGION, connect_rest_catalog,
    discover_matching_tables, format_table_ident, parse_table_ident,
};
use compact::{CompactOptions, CompactOutcome, compact_table};
use size::parse_byte_size;

#[derive(Parser, Debug)]
#[command(
    name = "rdl-compactor",
    about = "Iceberg small-file compactor for rustdatalake"
)]
struct Cli {
    /// Iceberg REST catalog URI (Lakekeeper).
    #[arg(
        long,
        global = true,
        env = "RDL_CATALOG_URI",
        default_value = "http://lakekeeper:8181/catalog"
    )]
    catalog_uri: String,

    /// Iceberg warehouse name in Lakekeeper.
    #[arg(long, global = true, env = "RDL_WAREHOUSE", default_value = "lake")]
    warehouse: String,

    /// S3 credential mode: `vended` (Lakekeeper STS) or `client-managed` (static keys).
    #[arg(
        long,
        global = true,
        value_enum,
        env = "RDL_COMPACTION_CREDENTIAL_MODE",
        default_value_t = CredentialMode::Vended
    )]
    credential_mode: CredentialMode,

    /// Optional S3 endpoint override (defaults to Lakekeeper-advertised endpoint in vended mode,
    /// or http://rustfs:9000 in client-managed mode).
    #[arg(long, global = true, env = "RDL_S3_ENDPOINT")]
    s3_endpoint: Option<String>,

    /// S3 region.
    #[arg(
        long,
        global = true,
        env = "RDL_S3_REGION",
        default_value = DEFAULT_S3_REGION
    )]
    s3_region: String,

    /// S3 access key (used only in client-managed mode).
    #[arg(long, global = true, env = "RUSTFS_ACCESS_KEY", hide_env_values = true)]
    s3_access_key: Option<String>,

    /// S3 secret key (used only in client-managed mode).
    #[arg(long, global = true, env = "RUSTFS_SECRET_KEY", hide_env_values = true)]
    s3_secret_key: Option<String>,

    /// Target output Parquet file size (e.g. 128MB).
    #[arg(
        long,
        global = true,
        env = "RDL_COMPACTION_TARGET_FILE_SIZE",
        default_value = "128MB"
    )]
    target_file_size: String,

    /// Maximum commit retries on concurrent write conflict.
    #[arg(
        long,
        global = true,
        env = "RDL_COMPACTION_MAX_RETRIES",
        default_value_t = 3
    )]
    max_commit_retries: u32,

    /// Optional DataFusion execution memory bound (e.g. 1GB).
    #[arg(long, global = true, env = "RDL_COMPACTION_MAX_MEMORY")]
    max_memory: Option<String>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Run compaction once on a single table (`<namespace>.<table>`).
    RunOnce {
        /// Fully qualified table name, e.g. `demo.orders_rw`.
        #[arg(long)]
        table: String,

        /// Minimum number of small files required to trigger rewrite.
        #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u32).range(1..))]
        min_files: u32,
    },
    /// Continuously scan and compact matching tables on a fixed interval.
    Daemon {
        /// Glob pattern(s) matching `<namespace>.<table>`, comma-separated.
        #[arg(
            long,
            env = "RDL_COMPACTION_TABLE_PATTERN",
            default_value = "demo.orders_*"
        )]
        pattern: String,

        /// Scheduling interval in seconds (default 600s = 10 minutes).
        #[arg(
            long,
            env = "RDL_COMPACTION_INTERVAL_SECS",
            default_value_t = 600,
            value_parser = clap::value_parser!(u64).range(1..)
        )]
        interval_secs: u64,

        /// Trigger threshold: compact only when small file count reaches N (default 20).
        #[arg(
            long,
            env = "RDL_COMPACTION_MIN_FILES",
            default_value_t = 20,
            value_parser = clap::value_parser!(u32).range(1..)
        )]
        min_files: u32,
    },
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,iceberg_compaction_core=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .init();
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let cli = Cli::parse();

    let target_file_size_bytes =
        parse_byte_size(&cli.target_file_size).context("invalid --target-file-size")?;
    let max_memory_bytes = match &cli.max_memory {
        Some(raw) if !raw.trim().is_empty() => {
            let bytes = parse_byte_size(raw).context("invalid --max-memory")?;
            Some(usize::try_from(bytes).context("--max-memory exceeds usize::MAX")?)
        }
        _ => None,
    };

    let catalog_cfg = CatalogConfig {
        catalog_uri: cli.catalog_uri.clone(),
        warehouse: cli.warehouse.clone(),
        credential_mode: cli.credential_mode,
        s3_endpoint: cli.s3_endpoint.clone(),
        s3_region: cli.s3_region.clone(),
        s3_access_key: cli.s3_access_key.clone(),
        s3_secret_key: cli.s3_secret_key.clone(),
    };

    match cli.command {
        Command::RunOnce { table, min_files } => {
            let table_ident = parse_table_ident(&table)?;
            let catalog = connect_rest_catalog(&catalog_cfg).await?;
            let options = CompactOptions {
                warehouse: cli.warehouse,
                target_file_size_bytes,
                min_small_files: min_files as usize,
                max_commit_retries: cli.max_commit_retries,
                max_memory_bytes,
            };
            match compact_table(catalog, &table_ident, &options).await? {
                CompactOutcome::Skipped { stats, reason } => {
                    println!(
                        "Table {table}: skipped ({reason}; data_files={}, small_files={}, snapshot_id={})",
                        stats.total_data_files,
                        stats.small_data_files,
                        stats
                            .snapshot_id
                            .map_or_else(|| "none".to_owned(), |id| id.to_string())
                    );
                }
                CompactOutcome::Compacted {
                    before,
                    after,
                    input_files,
                    output_files,
                    input_bytes,
                    output_bytes,
                    elapsed,
                } => {
                    println!(
                        "Table {table}: compacted {input_files} -> {output_files} files \
                         (table data_files: {} -> {}, bytes: {input_bytes} -> {output_bytes}, \
                         snapshot: {} -> {}, elapsed: {:.2}s)",
                        before.total_data_files,
                        after.total_data_files,
                        before.snapshot_id.unwrap_or_default(),
                        after.snapshot_id.unwrap_or_default(),
                        elapsed.as_secs_f64(),
                    );
                }
            }
        }
        Command::Daemon {
            pattern,
            interval_secs,
            min_files,
        } => {
            tracing::info!(
                catalog_uri = %catalog_cfg.catalog_uri,
                warehouse = %catalog_cfg.warehouse,
                credential_mode = ?catalog_cfg.credential_mode,
                pattern = %pattern,
                interval_secs = interval_secs,
                min_small_files = min_files,
                target_file_size_bytes = target_file_size_bytes,
                max_commit_retries = cli.max_commit_retries,
                "starting rdl-compactor daemon"
            );

            let options = CompactOptions {
                warehouse: cli.warehouse,
                target_file_size_bytes,
                min_small_files: min_files as usize,
                max_commit_retries: cli.max_commit_retries,
                max_memory_bytes,
            };

            let mut ticker = interval(Duration::from_secs(interval_secs));
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

            let mut cycle: u64 = 0;
            loop {
                tokio::select! {
                    _ = shutdown_signal() => {
                        tracing::info!("received shutdown signal; stopping rdl-compactor daemon");
                        break;
                    }
                    _ = ticker.tick() => {
                        cycle += 1;
                        run_daemon_cycle(&catalog_cfg, &pattern, &options, cycle).await;
                    }
                }
            }
        }
    }

    Ok(())
}

async fn run_daemon_cycle(
    catalog_cfg: &CatalogConfig,
    pattern: &str,
    options: &CompactOptions,
    cycle: u64,
) {
    tracing::info!(cycle, pattern = %pattern, "starting daemon compaction cycle");
    let catalog = match connect_rest_catalog(catalog_cfg).await {
        Ok(catalog) => catalog,
        Err(error) => {
            tracing::error!(
                cycle,
                error = %error,
                "failed to connect to REST catalog; will retry on next cycle"
            );
            return;
        }
    };

    let tables = match discover_matching_tables(catalog.as_ref(), pattern).await {
        Ok(tables) => tables,
        Err(error) => {
            tracing::error!(
                cycle,
                pattern = %pattern,
                error = %error,
                "failed to discover matching tables; will retry on next cycle"
            );
            return;
        }
    };

    if tables.is_empty() {
        tracing::info!(
            cycle,
            pattern = %pattern,
            "no Iceberg tables matched pattern in this cycle"
        );
        return;
    }

    let mut compacted = 0usize;
    let mut skipped = 0usize;
    let mut deferred = 0usize;

    for ident in tables {
        let name = format_table_ident(&ident);
        match compact_table(catalog.clone(), &ident, options).await {
            Ok(CompactOutcome::Compacted { .. }) => compacted += 1,
            Ok(CompactOutcome::Skipped { .. }) => skipped += 1,
            Err(error) => {
                deferred += 1;
                tracing::warn!(
                    cycle,
                    table = %name,
                    error = %error,
                    "compaction failed for table; deferring to next cycle"
                );
            }
        }
    }

    tracing::info!(
        cycle,
        compacted,
        skipped,
        deferred,
        "completed daemon compaction cycle"
    );
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(sig) => Some(sig),
            Err(error) => {
                tracing::warn!(error = %error, "unable to install SIGTERM handler");
                None
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(sig) = sigterm.as_mut() {
                    sig.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_run_once_and_daemon_cli() {
        let once = Cli::try_parse_from([
            "rdl-compactor",
            "run-once",
            "--table",
            "demo.orders_rw",
            "--target-file-size",
            "64MB",
        ])
        .unwrap();
        assert_eq!(once.target_file_size, "64MB");
        assert!(matches!(
            once.command,
            Command::RunOnce {
                ref table,
                min_files: 2
            } if table == "demo.orders_rw"
        ));

        let daemon = Cli::try_parse_from(["rdl-compactor", "daemon"]).unwrap();
        assert_eq!(daemon.target_file_size, "128MB");
        assert_eq!(daemon.max_commit_retries, 3);
        assert!(matches!(
            daemon.command,
            Command::Daemon {
                ref pattern,
                interval_secs: 600,
                min_files: 20
            } if pattern == "demo.orders_*"
        ));
    }
}
