use std::path::Path;

use anyhow::{Context, Result};
use clap::{Args, ValueEnum};
use rdl_common::Config;
use rdl_loader::{Action, Compression, Scale, WriteOptions};

#[derive(Args)]
pub(crate) struct SeedArgs {
    /// Dataset to generate and write.
    #[arg(value_enum)]
    dataset: Dataset,
    /// TPC-H scale factor: 0.1, 1, 10, or 100 (defaults to the dataset scale).
    #[arg(long)]
    scale: Option<Scale>,
    /// Iceberg namespace (defaults to the configured namespace).
    #[arg(long)]
    namespace: Option<String>,
    /// Target size per Parquet file, in bytes or with an MB/MiB suffix.
    #[arg(long, default_value = "128MB", value_parser = target_bytes)]
    target_file_size: usize,
    /// Parquet compression codec.
    #[arg(long, value_enum, default_value_t = Codec::Zstd)]
    compression: Codec,
    /// Delete existing TPC-H tables in the target namespace before rebuilding them.
    #[arg(long)]
    replace: bool,
}

impl SeedArgs {
    pub(crate) fn for_dataset(dataset: Dataset) -> Self {
        Self {
            dataset,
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
    let scale = args.scale.unwrap_or_else(|| args.dataset.default_scale());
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
    .await?;
    Ok(())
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
