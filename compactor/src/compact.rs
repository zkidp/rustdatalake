use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use futures::TryStreamExt;
use iceberg_compaction_core::CompactionConfig;
use iceberg_compaction_core::compaction::{CommitManagerRetryConfig, CompactionBuilder};
use iceberg_compaction_core::config::{
    BinPackConfig, CompactionExecutionConfigBuilder, CompactionPlanningConfig, GroupFiltersBuilder,
    GroupingStrategy, SmallFilesConfigBuilder,
};
use iceberg_compaction_core::iceberg::table::Table;
use iceberg_compaction_core::iceberg::{Catalog, TableIdent};

use crate::catalog::format_table_ident;

#[derive(Clone, Debug)]
pub struct CompactOptions {
    pub warehouse: String,
    pub target_file_size_bytes: u64,
    pub min_small_files: usize,
    pub max_commit_retries: u32,
    pub max_memory_bytes: Option<usize>,
}

#[derive(Clone, Debug, Default)]
pub struct TableFileStats {
    pub snapshot_id: Option<i64>,
    pub total_data_files: usize,
    pub small_data_files: usize,
    pub total_bytes: u64,
}

#[derive(Clone, Debug)]
pub enum CompactOutcome {
    Skipped {
        stats: TableFileStats,
        reason: &'static str,
    },
    Compacted {
        before: TableFileStats,
        after: TableFileStats,
        input_files: usize,
        output_files: usize,
        input_bytes: u64,
        output_bytes: u64,
        elapsed: Duration,
    },
}

pub fn small_file_threshold_bytes(target_file_size_bytes: u64) -> u64 {
    // Match Iceberg's default 0.75 * target_file_size min-file threshold so files
    // already near the target size are not repeatedly rewritten.
    target_file_size_bytes.saturating_mul(3).div_ceil(4).max(1)
}

pub async fn inspect_table_files(
    table: &Table,
    small_threshold_bytes: u64,
) -> Result<TableFileStats> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(TableFileStats::default());
    };
    let snapshot_id = snapshot.snapshot_id();
    let scan = table
        .scan()
        .snapshot_id(snapshot_id)
        .build()
        .context("failed to build table scan for file stats")?;
    let mut stream = scan
        .plan_files()
        .await
        .context("failed to plan table files for file stats")?;
    let mut stats = TableFileStats {
        snapshot_id: Some(snapshot_id),
        ..TableFileStats::default()
    };
    while let Some(task) = stream
        .try_next()
        .await
        .context("failed to stream planned table files")?
    {
        stats.total_data_files += 1;
        stats.total_bytes = stats.total_bytes.saturating_add(task.file_size_in_bytes);
        if task.file_size_in_bytes < small_threshold_bytes {
            stats.small_data_files += 1;
        }
    }
    Ok(stats)
}

pub async fn compact_table(
    catalog: Arc<dyn Catalog>,
    table_ident: &TableIdent,
    options: &CompactOptions,
) -> Result<CompactOutcome> {
    let table_name = format_table_ident(table_ident);
    let threshold_bytes = small_file_threshold_bytes(options.target_file_size_bytes);

    let table_before = catalog
        .load_table(table_ident)
        .await
        .with_context(|| format!("failed to load table '{table_name}'"))?;
    let before = inspect_table_files(&table_before, threshold_bytes).await?;

    if before.snapshot_id.is_none() {
        tracing::info!(
            table = %table_name,
            "skipping compaction: table has no snapshots yet"
        );
        return Ok(CompactOutcome::Skipped {
            stats: before,
            reason: "no snapshots",
        });
    }

    if before.small_data_files < options.min_small_files {
        tracing::info!(
            table = %table_name,
            snapshot_id = before.snapshot_id.unwrap_or_default(),
            total_data_files = before.total_data_files,
            small_data_files = before.small_data_files,
            min_small_files = options.min_small_files,
            "skipping compaction: small file count below trigger threshold"
        );
        return Ok(CompactOutcome::Skipped {
            stats: before,
            reason: "below small file threshold",
        });
    }

    let group_filters = GroupFiltersBuilder::default()
        .min_group_file_count(options.min_small_files)
        .build()
        .context("failed to build group filters")?;

    let small_files_config = SmallFilesConfigBuilder::default()
        .target_file_size_bytes(options.target_file_size_bytes)
        .small_file_threshold_bytes(threshold_bytes)
        .grouping_strategy(GroupingStrategy::BinPack(BinPackConfig::default()))
        .group_filters(group_filters)
        .build()
        .context("failed to build small-files compaction config")?;

    let execution_config = CompactionExecutionConfigBuilder::default()
        .target_file_size_bytes(options.target_file_size_bytes)
        .max_memory_bytes(options.max_memory_bytes)
        .build()
        .context("failed to build compaction execution config")?;

    let compaction_config = CompactionConfig::new(
        CompactionPlanningConfig::SmallFiles(small_files_config),
        execution_config,
    );

    let retry_config = CommitManagerRetryConfig {
        max_retries: options.max_commit_retries,
        retry_initial_delay: Duration::from_secs(1),
        retry_max_delay: Duration::from_secs(10),
    };

    tracing::info!(
        table = %table_name,
        snapshot_id = before.snapshot_id.unwrap_or_default(),
        total_data_files = before.total_data_files,
        small_data_files = before.small_data_files,
        total_bytes = before.total_bytes,
        target_file_size_bytes = options.target_file_size_bytes,
        min_small_files = options.min_small_files,
        max_commit_retries = options.max_commit_retries,
        "starting Iceberg small-file compaction"
    );

    let started = Instant::now();
    let compaction = CompactionBuilder::new(catalog.clone(), table_ident.clone())
        .with_config(Arc::new(compaction_config))
        .with_catalog_name(options.warehouse.clone())
        .with_retry_config(retry_config)
        .build();

    let result = match compaction.compact().await {
        Ok(result) => result,
        Err(error) => {
            tracing::error!(
                table = %table_name,
                max_commit_retries = options.max_commit_retries,
                error = %error,
                "compaction failed (if due to concurrent commit conflict, retries are exhausted)"
            );
            return Err(error)
                .with_context(|| format!("compaction failed for table '{table_name}'"));
        }
    };

    let Some(compaction_result) = result else {
        tracing::info!(
            table = %table_name,
            total_data_files = before.total_data_files,
            small_data_files = before.small_data_files,
            "compaction planner produced no file groups; skipping"
        );
        return Ok(CompactOutcome::Skipped {
            stats: before,
            reason: "no eligible file groups",
        });
    };

    let elapsed = started.elapsed();
    let table_after = match compaction_result.table {
        Some(table) => table,
        None => catalog
            .load_table(table_ident)
            .await
            .with_context(|| format!("failed to reload table '{table_name}' after compaction"))?,
    };
    let after = inspect_table_files(&table_after, threshold_bytes).await?;

    tracing::info!(
        table = %table_name,
        before_snapshot_id = before.snapshot_id.unwrap_or_default(),
        after_snapshot_id = after.snapshot_id.unwrap_or_default(),
        input_files = compaction_result.stats.input_files_count,
        output_files = compaction_result.stats.output_files_count,
        before_data_files = before.total_data_files,
        after_data_files = after.total_data_files,
        input_bytes = compaction_result.stats.input_total_bytes,
        output_bytes = compaction_result.stats.output_total_bytes,
        elapsed_secs = format_args!("{:.2}", elapsed.as_secs_f64()),
        "compaction committed successfully"
    );

    Ok(CompactOutcome::Compacted {
        before,
        after,
        input_files: compaction_result.stats.input_files_count,
        output_files: compaction_result.stats.output_files_count,
        input_bytes: compaction_result.stats.input_total_bytes,
        output_bytes: compaction_result.stats.output_total_bytes,
        elapsed,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_small_file_threshold() {
        assert_eq!(
            small_file_threshold_bytes(128 * 1024 * 1024),
            96 * 1024 * 1024
        );
        assert_eq!(small_file_threshold_bytes(1), 1);
    }
}
