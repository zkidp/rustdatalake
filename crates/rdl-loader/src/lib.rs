use std::{
    collections::HashMap,
    fmt, fs,
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};

use arrow_schema::ArrowError;
use futures::{TryStreamExt, future};
use iceberg::{
    Catalog, CatalogBuilder, ErrorKind, NamespaceIdent, TableCreation, TableIdent,
    io::{
        S3_ACCESS_KEY_ID, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT,
        S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
    },
    spec::{DataFileFormat, Schema},
    table::Table,
    transaction::{ApplyTransactionAction, Transaction},
    writer::{
        IcebergWriter, IcebergWriterBuilder,
        base_writer::data_file_writer::DataFileWriterBuilder,
        file_writer::{
            ParquetWriterBuilder,
            location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
            rolling_writer::RollingFileWriterBuilder,
        },
    },
};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression as ParquetCompression, ZstdLevel},
    errors::ParquetError,
    file::properties::WriterProperties,
};
use rdl_common::Config;
use thiserror::Error;

pub mod bank;
mod tpch;
use tpch::{TABLES, TableData, TableSpec};

pub use bank::{
    BANK_BASE_DAYS, BANK_DAILY_TABLES, BANK_INCREMENTAL_DAY, BANK_NAMESPACE, BANK_TABLES,
    BankGenerator, BankParams, BankScale, DEFAULT_BANK_SEED,
};

pub const DEFAULT_TARGET_FILE_SIZE: usize = 128 * 1024 * 1024;
pub const DEFAULT_MAX_ROW_GROUP_ROWS: usize = 131_072;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Scale {
    Sf01,
    #[default]
    Sf1,
    Sf10,
    Sf100,
}

impl Scale {
    const fn tenths(self) -> u64 {
        match self {
            Self::Sf01 => 1,
            Self::Sf1 => 10,
            Self::Sf10 => 100,
            Self::Sf100 => 1_000,
        }
    }

    pub(crate) fn as_f64(self) -> f64 {
        self.tenths() as f64 / 10.0
    }
}

impl fmt::Display for Scale {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Sf01 => "0.1",
            Self::Sf1 => "1",
            Self::Sf10 => "10",
            Self::Sf100 => "100",
        })
    }
}

impl FromStr for Scale {
    type Err = LoaderError;

    fn from_str(raw: &str) -> Result<Self> {
        match raw {
            "0.1" => Ok(Self::Sf01),
            "1" => Ok(Self::Sf1),
            "10" => Ok(Self::Sf10),
            "100" => Ok(Self::Sf100),
            _ => Err(LoaderError::InvalidScale),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Compression {
    #[default]
    Zstd,
    Snappy,
    Uncompressed,
}

impl Compression {
    fn parquet(self) -> ParquetCompression {
        match self {
            Self::Zstd => ParquetCompression::ZSTD(ZstdLevel::default()),
            Self::Snappy => ParquetCompression::SNAPPY,
            Self::Uncompressed => ParquetCompression::UNCOMPRESSED,
        }
    }
}

impl fmt::Display for Compression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Zstd => "zstd",
            Self::Snappy => "snappy",
            Self::Uncompressed => "uncompressed",
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub struct WriteOptions {
    pub target_file_size_bytes: usize,
    pub compression: Compression,
    pub replace: bool,
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            target_file_size_bytes: DEFAULT_TARGET_FILE_SIZE,
            compression: Compression::Zstd,
            replace: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    Created,
    Skipped,
    Replaced,
}

#[derive(Debug)]
pub struct TableReport {
    pub table: &'static str,
    pub rows: u64,
    pub elapsed: Duration,
    pub action: Action,
}

#[derive(Debug, Error)]
pub enum LoaderError {
    #[error("supported TPC-H scales are 0.1, 1, 10 and 100")]
    InvalidScale,
    #[error("supported bank scales are 1 and 10")]
    InvalidBankScale,
    #[error(
        "existing bank table was generated with different parameters ({found}); use --replace to rebuild it"
    )]
    ExistingBankTable { found: String },
    #[error("namespace components must be nonempty")]
    InvalidNamespace,
    #[error("target file size must be greater than zero")]
    InvalidFileSize,
    #[error("existing table has {actual} rows; expected {expected}. Use --replace to rebuild it")]
    ExistingCount { actual: u64, expected: u64 },
    #[error("tpchgen produced {actual} rows; expected {expected}")]
    GeneratedCount { actual: u64, expected: u64 },
    #[error("Iceberg: {0}")]
    Iceberg(#[from] iceberg::Error),
    #[error("Arrow: {0}")]
    Arrow(#[from] ArrowError),
    #[error("Parquet: {0}")]
    Parquet(#[from] ParquetError),
    #[error("filesystem: {0}")]
    Io(#[from] std::io::Error),
    #[error("would overwrite existing Parquet file {0}")]
    ExportExists(PathBuf),
    #[error("table {table}: {source}")]
    Table {
        table: &'static str,
        source: Box<LoaderError>,
    },
}

type Result<T> = std::result::Result<T, LoaderError>;

/// Generate and append TPC-H data in Iceberg. Existing tables are only
/// removed if the caller explicitly requests replacement.
pub async fn write_tpch(
    config: &Config,
    scale: Scale,
    namespace: &str,
    options: WriteOptions,
) -> Result<Vec<TableReport>> {
    write_tpch_with_progress(config, scale, namespace, options, |_| {}).await
}

/// Report each table only after the skip check or snapshot commit succeeds.
pub async fn write_tpch_with_progress(
    config: &Config,
    scale: Scale,
    namespace: &str,
    options: WriteOptions,
    mut progress: impl FnMut(&TableReport),
) -> Result<Vec<TableReport>> {
    if options.target_file_size_bytes == 0 {
        return Err(LoaderError::InvalidFileSize);
    }
    let namespace = namespace_ident(namespace)?;
    let catalog = connect(config).await?;
    if !catalog.namespace_exists(&namespace).await? {
        match catalog.create_namespace(&namespace, HashMap::new()).await {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NamespaceAlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
    }

    let mut reports = Vec::with_capacity(TABLES.len());
    for spec in &TABLES {
        let report = write_table(&catalog, &namespace, spec, scale, options)
            .await
            .map_err(|source| table_error(spec.name, source))?;
        progress(&report);
        reports.push(report);
    }
    Ok(reports)
}

async fn write_table(
    catalog: &impl Catalog,
    namespace: &NamespaceIdent,
    spec: &TableSpec,
    scale: Scale,
    options: WriteOptions,
) -> Result<TableReport> {
    let start = Instant::now();
    let ident = TableIdent::new(namespace.clone(), spec.name.to_owned());
    let expected = spec.expected_rows(scale);
    let existing = catalog.table_exists(&ident).await?;
    if existing && !options.replace {
        let actual = count_table(&catalog.load_table(&ident).await?).await?;
        if actual != expected {
            return Err(LoaderError::ExistingCount { actual, expected });
        }
        return Ok(TableReport {
            table: spec.name,
            rows: actual,
            elapsed: start.elapsed(),
            action: Action::Skipped,
        });
    }

    let TableData { schema, batches } = (spec.data)(scale);
    let properties = HashMap::from([
        ("rdl.loader.scale".to_owned(), scale.to_string()),
        (
            "rdl.loader.target-file-size-bytes".to_owned(),
            options.target_file_size_bytes.to_string(),
        ),
        (
            "rdl.loader.compression".to_owned(),
            options.compression.to_string(),
        ),
        (
            "rdl.loader.max-row-group-rows".to_owned(),
            DEFAULT_MAX_ROW_GROUP_ROWS.to_string(),
        ),
    ]);
    let creation = TableCreation::builder()
        .name(spec.name.to_owned())
        .schema(Schema::try_from(schema.as_ref())?)
        .properties(properties)
        .build();
    if existing {
        catalog.purge_table(&ident).await?;
    }
    let table = catalog.create_table(namespace, creation).await?;
    let writer = ParquetWriterBuilder::new(
        writer_properties(options.compression),
        table.metadata().current_schema().clone(),
    );
    let rolling = RollingFileWriterBuilder::new(
        writer,
        options.target_file_size_bytes,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new("rdl-tpch".into(), None, DataFileFormat::Parquet),
    );
    let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
    let mut rows = 0;
    for batch in batches {
        let batch = batch?;
        rows += batch.num_rows() as u64;
        writer.write(batch).await?;
    }
    require_generated_count(rows, expected)?;
    let files = writer.close().await?;
    let transaction = Transaction::new(&table);
    transaction
        .fast_append()
        .add_data_files(files)
        .apply(transaction)?
        .commit(catalog)
        .await?;
    Ok(TableReport {
        table: spec.name,
        rows,
        elapsed: start.elapsed(),
        action: if existing {
            Action::Replaced
        } else {
            Action::Created
        },
    })
}

/// Outcome of writing (or appending to) one bank table.
#[derive(Clone, Debug)]
pub struct BankTableReport {
    pub table: &'static str,
    pub rows: u64,
    /// Bytes of the Parquet data files written by this call.
    pub bytes: u64,
    pub files: usize,
    pub elapsed: Duration,
    pub action: Action,
}

const BANK_PROP_SEED: &str = "rdl.loader.bank.seed";
const BANK_PROP_ACCOUNTS: &str = "rdl.loader.bank.accounts";
const BANK_PROP_DAYS: &str = "rdl.loader.bank.days";

fn bank_fingerprint(params: &BankParams, last_day: u32) -> String {
    format!(
        "seed={} accounts={} days={last_day}",
        params.seed, params.accounts
    )
}

/// Generate the simulated bank ledger (`BANK_TABLES`, posting days `1..=last_day`) and
/// write it to Iceberg. `pnl_daily` is created empty as the P8 write-back target.
pub async fn write_bank_with_progress(
    config: &Config,
    params: &BankParams,
    last_day: u32,
    namespace: &str,
    options: WriteOptions,
    mut progress: impl FnMut(&BankTableReport),
) -> Result<Vec<BankTableReport>> {
    if options.target_file_size_bytes == 0 {
        return Err(LoaderError::InvalidFileSize);
    }
    let namespace = namespace_ident(namespace)?;
    let catalog = connect(config).await?;
    ensure_namespace(&catalog, &namespace).await?;
    let generator = BankGenerator::new(params);
    let fingerprint = bank_fingerprint(params, last_day);

    let mut reports = Vec::with_capacity(BANK_TABLES.len());
    for name in BANK_TABLES {
        let report = async {
            let start = Instant::now();
            let ident = TableIdent::new(namespace.clone(), name.to_owned());
            let existing = catalog.table_exists(&ident).await?;
            if existing && !options.replace {
                let table = catalog.load_table(&ident).await?;
                let props = table.metadata().properties();
                let found = format!(
                    "seed={} accounts={} days={}",
                    props.get(BANK_PROP_SEED).map_or("?", String::as_str),
                    props.get(BANK_PROP_ACCOUNTS).map_or("?", String::as_str),
                    props.get(BANK_PROP_DAYS).map_or("?", String::as_str),
                );
                if found != fingerprint {
                    return Err(LoaderError::ExistingBankTable { found });
                }
                let rows = table
                    .metadata()
                    .current_snapshot()
                    .and_then(|s| s.summary().additional_properties.get("total-records"))
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                return Ok(BankTableReport {
                    table: name,
                    rows,
                    bytes: 0,
                    files: 0,
                    elapsed: start.elapsed(),
                    action: Action::Skipped,
                });
            }
            let data = generator.table(name, last_day)?;
            let properties = HashMap::from([
                (BANK_PROP_SEED.to_owned(), params.seed.to_string()),
                (BANK_PROP_ACCOUNTS.to_owned(), params.accounts.to_string()),
                (BANK_PROP_DAYS.to_owned(), last_day.to_string()),
                (
                    "rdl.loader.compression".to_owned(),
                    options.compression.to_string(),
                ),
                (
                    "rdl.loader.target-file-size-bytes".to_owned(),
                    options.target_file_size_bytes.to_string(),
                ),
            ]);
            let creation = TableCreation::builder()
                .name(name.to_owned())
                .schema(Schema::try_from(data.schema.as_ref())?)
                .properties(properties)
                .build();
            if existing {
                catalog.purge_table(&ident).await?;
            }
            let table = catalog.create_table(&namespace, creation).await?;
            let (rows, bytes, files) =
                append_batches(&catalog, &table, data.batches, options, "rdl-bank").await?;
            Ok(BankTableReport {
                table: name,
                rows,
                bytes,
                files,
                elapsed: start.elapsed(),
                action: if existing {
                    Action::Replaced
                } else {
                    Action::Created
                },
            })
        }
        .await
        .map_err(|source| table_error(name, source))?;
        progress(&report);
        reports.push(report);
    }
    Ok(reports)
}

/// Append one more posting day (`day`) to the daily bank tables (`BANK_DAILY_TABLES`) with a
/// fast-append snapshot per table. Used by the benchmark's incremental-day step.
pub async fn append_bank_day(
    config: &Config,
    params: &BankParams,
    namespace: &str,
    day: u32,
    options: WriteOptions,
) -> Result<Vec<BankTableReport>> {
    let namespace = namespace_ident(namespace)?;
    let catalog = connect(config).await?;
    let generator = BankGenerator::new(params);
    let mut reports = Vec::with_capacity(BANK_DAILY_TABLES.len());
    for name in BANK_DAILY_TABLES {
        let report = async {
            let start = Instant::now();
            let ident = TableIdent::new(namespace.clone(), name.to_owned());
            let table = catalog.load_table(&ident).await?;
            let data = generator.table_days(name, day, day)?;
            let (rows, bytes, files) = append_batches(
                &catalog,
                &table,
                data.batches,
                options,
                &format!("rdl-bank-day{day}"),
            )
            .await?;
            Ok(BankTableReport {
                table: name,
                rows,
                bytes,
                files,
                elapsed: start.elapsed(),
                action: Action::Created,
            })
        }
        .await
        .map_err(|source| table_error(name, source))?;
        reports.push(report);
    }
    Ok(reports)
}

/// Write `batches` as new Parquet data files and commit them with one fast-append snapshot.
/// Returns `(rows, bytes, files)`; an empty stream commits nothing.
async fn append_batches(
    catalog: &impl Catalog,
    table: &Table,
    batches: bank::BankBatches<'_>,
    options: WriteOptions,
    file_prefix: &str,
) -> Result<(u64, u64, usize)> {
    let writer = ParquetWriterBuilder::new(
        writer_properties(options.compression),
        table.metadata().current_schema().clone(),
    );
    let rolling = RollingFileWriterBuilder::new(
        writer,
        options.target_file_size_bytes,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new(file_prefix.into(), None, DataFileFormat::Parquet),
    );
    let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
    let mut rows = 0;
    for batch in batches {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        rows += batch.num_rows() as u64;
        writer.write(batch).await?;
    }
    let files = writer.close().await?;
    if files.is_empty() {
        return Ok((0, 0, 0));
    }
    let bytes = files.iter().map(|f| f.file_size_in_bytes()).sum();
    let count = files.len();
    let transaction = Transaction::new(table);
    transaction
        .fast_append()
        .add_data_files(files)
        .apply(transaction)?
        .commit(catalog)
        .await?;
    Ok((rows, bytes, count))
}

async fn ensure_namespace(catalog: &impl Catalog, namespace: &NamespaceIdent) -> Result<()> {
    if !catalog.namespace_exists(namespace).await? {
        match catalog.create_namespace(namespace, HashMap::new()).await {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NamespaceAlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// FNV-1a 64 digest of every bank table encoded as Zstd Parquet in memory, for determinism
/// checks: identical parameters must produce identical digests.
pub fn bank_parquet_digests(
    params: &BankParams,
    last_day: u32,
) -> Result<Vec<(&'static str, u64, String)>> {
    let generator = BankGenerator::new(params);
    let mut out = Vec::with_capacity(BANK_TABLES.len());
    for name in BANK_TABLES {
        let data = generator.table(name, last_day)?;
        let mut buffer = Vec::new();
        let mut writer = ArrowWriter::try_new(
            &mut buffer,
            data.schema.clone(),
            Some(writer_properties(Compression::Zstd)),
        )?;
        let mut rows = 0;
        for batch in data.batches {
            let batch = batch?;
            rows += batch.num_rows() as u64;
            writer.write(&batch)?;
        }
        writer.close()?;
        let digest = buffer.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
            (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
        });
        out.push((name, rows, format!("{digest:016x}")));
    }
    Ok(out)
}

/// Read actual data through Iceberg, projecting only one column per table.
pub async fn read_tpch_counts(
    config: &Config,
    namespace: &str,
) -> Result<Vec<(&'static str, u64)>> {
    let namespace = namespace_ident(namespace)?;
    let catalog = connect(config).await?;
    let mut counts = Vec::with_capacity(TABLES.len());
    for spec in &TABLES {
        let result = async {
            let id = TableIdent::new(namespace.clone(), spec.name.to_owned());
            count_table(&catalog.load_table(&id).await?).await
        }
        .await
        .map_err(|source| table_error(spec.name, source))?;
        counts.push((spec.name, result));
    }
    Ok(counts)
}

async fn count_table(table: &Table) -> Result<u64> {
    if table.metadata().current_snapshot().is_none() {
        return Ok(0);
    }
    let schema = table.metadata().current_schema();
    let mut scan = table.scan();
    if let Some(field) = schema.as_struct().fields().first() {
        scan = scan.select([field.name.as_str()]);
    }
    Ok(scan
        .build()?
        .to_arrow()
        .await?
        .try_fold(0, |rows, batch| future::ok(rows + batch.num_rows() as u64))
        .await?)
}

/// Export one Zstd-compressed Parquet file per table without overwriting files.
pub fn export_parquet(scale: Scale, dir: impl AsRef<Path>) -> Result<()> {
    let dir = dir.as_ref();
    fs::create_dir_all(dir)?;
    for spec in &TABLES {
        let path = dir.join(format!("{}.parquet", spec.name));
        if path.try_exists()? {
            return Err(LoaderError::ExportExists(path));
        }
    }
    for spec in &TABLES {
        let path = dir.join(format!("{}.parquet", spec.name));
        let file = fs::File::create_new(&path)?;
        let result = (|| {
            let TableData { schema, batches } = (spec.data)(scale);
            let mut writer =
                ArrowWriter::try_new(file, schema, Some(writer_properties(Compression::Zstd)))?;
            let mut rows = 0;
            for batch in batches {
                let batch = batch?;
                rows += batch.num_rows() as u64;
                writer.write(&batch)?;
            }
            require_generated_count(rows, spec.expected_rows(scale))?;
            writer.close()?;
            Ok(())
        })();
        if let Err(source) = result {
            let _ = fs::remove_file(path);
            return Err(table_error(spec.name, source));
        }
    }
    Ok(())
}

fn writer_properties(compression: Compression) -> WriterProperties {
    WriterProperties::builder()
        .set_compression(compression.parquet())
        // 131,072 rows/group (~4–5 MiB compressed for lineitem) avoids small-row-group
        // S3 range-GET amplification while leaving enough groups to split evenly across cores.
        .set_max_row_group_row_count(Some(DEFAULT_MAX_ROW_GROUP_ROWS))
        .build()
}

fn require_generated_count(actual: u64, expected: u64) -> Result<()> {
    if actual == expected {
        Ok(())
    } else {
        Err(LoaderError::GeneratedCount { actual, expected })
    }
}

fn namespace_ident(namespace: &str) -> Result<NamespaceIdent> {
    let parts = namespace.split('.').map(str::trim).collect::<Vec<_>>();
    if parts.iter().any(|part| part.is_empty()) {
        return Err(LoaderError::InvalidNamespace);
    }
    Ok(NamespaceIdent::from_vec(
        parts.into_iter().map(str::to_owned).collect(),
    )?)
}

fn table_error(table: &'static str, source: LoaderError) -> LoaderError {
    LoaderError::Table {
        table,
        source: Box::new(source),
    }
}

async fn connect(config: &Config) -> Result<impl Catalog> {
    let (access, secret) = config.s3_credentials();
    // The loader writes as the configured RustFS client. In particular, a
    // session token from Lakekeeper must not be combined with these keys.
    let props = [
        (
            REST_CATALOG_PROP_URI,
            format!(
                "{}/catalog",
                config.lakekeeper_url.as_str().trim_end_matches('/')
            ),
        ),
        (REST_CATALOG_PROP_WAREHOUSE, config.warehouse.clone()),
        (
            "header.X-Iceberg-Access-Delegation",
            "client-managed".into(),
        ),
        (S3_ENDPOINT, config.s3_endpoint.to_string()),
        (S3_PATH_STYLE_ACCESS, "true".into()),
        (S3_REGION, rdl_common::S3_REGION.into()),
        (S3_ACCESS_KEY_ID, access.into()),
        (S3_SECRET_ACCESS_KEY, secret.into()),
        (S3_DISABLE_CONFIG_LOAD, "true".into()),
        (S3_DISABLE_EC2_METADATA, "true".into()),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value))
    .collect();

    Ok(RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .load(&config.warehouse, props)
        .await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sf1_cardinalities_and_scale_values() {
        let expected = [
            5, 25, 10_000, 150_000, 200_000, 800_000, 1_500_000, 6_001_215,
        ];
        assert_eq!(
            TABLES
                .each_ref()
                .map(|table| table.expected_rows(Scale::Sf1)),
            expected
        );
        for scale in [Scale::Sf01, Scale::Sf1, Scale::Sf10, Scale::Sf100] {
            assert_eq!(scale.to_string().parse::<Scale>().unwrap(), scale);
        }
        assert!("0.2".parse::<Scale>().is_err());
    }

    #[test]
    fn bank_generation_is_byte_identical_for_the_same_seed() -> Result<()> {
        let first = bank_parquet_digests(&BankParams::tiny(42), 3)?;
        let second = bank_parquet_digests(&BankParams::tiny(42), 3)?;
        assert_eq!(first, second);
        assert_eq!(first.len(), BANK_TABLES.len());
        let other = bank_parquet_digests(&BankParams::tiny(43), 3)?;
        let changed = first
            .iter()
            .zip(&other)
            .filter(|(a, b)| a.2 != b.2)
            .map(|(a, _)| a.0)
            .collect::<Vec<_>>();
        assert!(changed.contains(&"gl_entry") && changed.contains(&"account"));
        assert!("1".parse::<BankScale>().is_ok() && "0.1".parse::<BankScale>().is_err());
        Ok(())
    }

    #[test]
    fn writer_properties_use_default_row_group_size() {
        assert_eq!(DEFAULT_MAX_ROW_GROUP_ROWS, 131_072);
        let props = writer_properties(Compression::Zstd);
        assert_eq!(props.max_row_group_row_count(), Some(131_072));
    }

    #[test]
    fn parquet_export_preserves_existing_file() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let existing = temp.path().join("lineitem.parquet");
        fs::write(&existing, b"already there")?;
        assert!(matches!(
            export_parquet(Scale::Sf01, temp.path()),
            Err(LoaderError::ExportExists(_))
        ));
        assert_eq!(fs::read(&existing)?, b"already there");
        assert!(!temp.path().join("region.parquet").exists());
        Ok(())
    }
}
