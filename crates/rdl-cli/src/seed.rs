use std::path::Path;

use anyhow::{Context, Result};
use clap::{Args, ValueEnum};
use rdl_common::{Config, redact_secrets};
use rdl_loader::{
    Action, BankParams, BankScale, Compression, DEFAULT_BANK_SEED, Scale, WriteOptions,
};

#[derive(Args)]
pub(crate) struct SeedArgs {
    /// Dataset to generate and write.
    #[arg(value_enum)]
    dataset: SeedDataset,
    /// TPC-H scale factor: 0.1, 1, 10, or 100 (defaults to the dataset scale; TPC-H only).
    #[arg(long)]
    scale: Option<Scale>,
    /// Iceberg namespace (defaults to the configured namespace for TPC-H, `bank` for bank datasets).
    #[arg(long)]
    namespace: Option<String>,
    /// Target size per Parquet file, in bytes or with an MB/MiB suffix.
    #[arg(long, default_value = "128MB", value_parser = target_bytes)]
    target_file_size: usize,
    /// Parquet compression codec.
    #[arg(long, value_enum, default_value_t = Codec::Zstd)]
    compression: Codec,
    /// Delete existing dataset tables in the target namespace before rebuilding them.
    #[arg(long)]
    replace: bool,
}

impl SeedArgs {
    pub(crate) fn for_dataset(dataset: Dataset) -> Self {
        Self {
            dataset: SeedDataset::from(dataset),
            scale: Some(dataset.default_scale()),
            namespace: None,
            target_file_size: rdl_loader::DEFAULT_TARGET_FILE_SIZE,
            compression: Codec::Zstd,
            replace: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub(crate) enum Dataset {
    #[value(name = "tpch-sf1")]
    TpchSf1,
    #[value(name = "tpch-sf0.1")]
    TpchSf01,
}

impl Dataset {
    pub(crate) fn default_scale(self) -> Scale {
        match self {
            Self::TpchSf1 => Scale::Sf1,
            Self::TpchSf01 => Scale::Sf01,
        }
    }

    pub(crate) fn expected_lineitem_rows(self) -> u64 {
        match self {
            Self::TpchSf1 => rdl_init::TPCH_SF1_LINEITEM_ROWS,
            Self::TpchSf01 => rdl_init::TPCH_SF01_LINEITEM_ROWS,
        }
    }
}

/// Datasets accepted by `rdl seed` (`rdl up --seed` stays TPC-H only).
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub(crate) enum SeedDataset {
    #[value(name = "tpch-sf1")]
    TpchSf1,
    #[value(name = "tpch-sf0.1")]
    TpchSf01,
    /// Simulated bank general ledger (T29), SF1: ~1M accounts.
    #[value(name = "bank-sf1")]
    BankSf1,
    /// Simulated bank general ledger (T29), SF10: ~10M accounts.
    #[value(name = "bank-sf10")]
    BankSf10,
}

impl From<Dataset> for SeedDataset {
    fn from(dataset: Dataset) -> Self {
        match dataset {
            Dataset::TpchSf1 => Self::TpchSf1,
            Dataset::TpchSf01 => Self::TpchSf01,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum Codec {
    Zstd,
    Snappy,
    Uncompressed,
}

fn target_bytes(input: &str) -> Result<usize, String> {
    let size = input.trim().to_ascii_uppercase();
    let (digits, multiplier) =
        if let Some(number) = size.strip_suffix("MIB").or_else(|| size.strip_suffix("MB")) {
            (number.trim_end(), 1024 * 1024)
        } else {
            (size.as_str(), 1)
        };
    digits
        .parse::<usize>()
        .ok()
        .and_then(|value| value.checked_mul(multiplier))
        .filter(|bytes| *bytes > 0)
        .ok_or_else(|| "specify a positive size in bytes or MB/MiB".to_owned())
}

pub(crate) async fn run(root: &Path, args: SeedArgs) -> Result<()> {
    let tpch = match args.dataset {
        SeedDataset::TpchSf1 => Dataset::TpchSf1,
        SeedDataset::TpchSf01 => Dataset::TpchSf01,
        SeedDataset::BankSf1 => return run_bank(root, &args, BankScale::Sf1).await,
        SeedDataset::BankSf10 => return run_bank(root, &args, BankScale::Sf10).await,
    };
    let scale = args.scale.unwrap_or_else(|| tpch.default_scale());
    let config = Config::from_project(root).context("read lakehouse configuration")?;
    let namespace = args.namespace.as_deref().unwrap_or(&config.namespace);
    let options = WriteOptions {
        target_file_size_bytes: args.target_file_size,
        compression: match args.compression {
            Codec::Zstd => Compression::Zstd,
            Codec::Snappy => Compression::Snappy,
            Codec::Uncompressed => Compression::Uncompressed,
        },
        replace: args.replace,
    };
    let secrets = config.secret_values();
    rdl_loader::write_tpch_with_progress(&config, scale, namespace, options, |table| {
        let action = match table.action {
            Action::Created => "Created",
            Action::Skipped => "Skipped",
            Action::Replaced => "Replaced",
        };
        println!(
            "{namespace}.{}: {action}, {} rows ({:.3}s)",
            table.table,
            table.rows,
            table.elapsed.as_secs_f64()
        );
    })
    .await
    .map_err(|error| anyhow::anyhow!("{}", redact_secrets(&error.to_string(), &secrets)))?;
    Ok(())
}

/// `rdl seed bank-sf1|bank-sf10`: generate the simulated bank ledger (posting days
/// 2026-01-01..2026-03-31) with the fixed default seed and write it to Iceberg.
async fn run_bank(root: &Path, args: &SeedArgs, scale: BankScale) -> Result<()> {
    if args.scale.is_some() {
        anyhow::bail!("--scale applies to TPC-H datasets only; use bank-sf1 or bank-sf10");
    }
    let config = Config::from_project(root).context("read lakehouse configuration")?;
    let namespace = args
        .namespace
        .as_deref()
        .unwrap_or(rdl_loader::BANK_NAMESPACE);
    let options = WriteOptions {
        target_file_size_bytes: args.target_file_size,
        compression: args.compression.into(),
        replace: args.replace,
    };
    let params = BankParams::for_scale(scale, DEFAULT_BANK_SEED);
    let mut total_rows = 0u64;
    let mut total_bytes = 0u64;
    let secrets = config.secret_values();
    rdl_loader::write_bank_with_progress(
        &config,
        &params,
        rdl_loader::BANK_BASE_DAYS,
        namespace,
        options,
        |table| {
            total_rows += table.rows;
            total_bytes += table.bytes;
            println!(
                "{namespace}.{}: {}, {} rows, {} bytes in {} file(s) ({:.3}s)",
                table.table,
                action_label(table.action),
                table.rows,
                table.bytes,
                table.files,
                table.elapsed.as_secs_f64()
            );
        },
    )
    .await
    .map_err(|error| anyhow::anyhow!("{}", redact_secrets(&error.to_string(), &secrets)))?;
    println!(
        "bank-sf{scale} (seed {}): {total_rows} rows, {total_bytes} Parquet bytes written",
        params.seed
    );
    Ok(())
}

fn action_label(action: Action) -> &'static str {
    match action {
        Action::Created => "Created",
        Action::Skipped => "Skipped",
        Action::Replaced => "Replaced",
    }
}

impl From<Codec> for Compression {
    fn from(codec: Codec) -> Self {
        match codec {
            Codec::Zstd => Self::Zstd,
            Codec::Snappy => Self::Snappy,
            Codec::Uncompressed => Self::Uncompressed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_positive_target_sizes() {
        assert_eq!(
            target_bytes("128MB").unwrap(),
            rdl_loader::DEFAULT_TARGET_FILE_SIZE
        );
        assert_eq!(target_bytes("2 MiB").unwrap(), 2 * 1024 * 1024);
        assert_eq!(target_bytes("42").unwrap(), 42);
        assert!(target_bytes("0").is_err());
        assert!(target_bytes("-1MB").is_err());
    }
}
