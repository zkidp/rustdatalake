//! Table discovery: Hive Metastore over Thrift (`hive_metastore` 0.4) or a tables file.
//!
//! Both sources are read-only: nothing here writes to the metastore.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use crate::error::{MigrateError, Result};

/// Where the plan discovered its tables. Stored in the plan so `run` can re-read it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum SourceSpec {
    /// One or more `thrift://host:port` URIs, tried in order (failover).
    Hms { uris: Vec<String> },
    /// A file of `db.table <metadata-location>` lines.
    TablesFile { path: PathBuf },
}

/// One table as the source catalog describes it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SourceTable {
    pub database: String,
    pub name: String,
    /// Hive table type (`EXTERNAL_TABLE`, `MANAGED_TABLE`, `VIRTUAL_VIEW`, ...); `None`
    /// for tables-file entries.
    pub hive_table_type: Option<String>,
    /// Hive table parameters (`table_type`, `metadata_location`, ...).
    pub parameters: BTreeMap<String, String>,
    pub input_format: Option<String>,
    pub serde_lib: Option<String>,
    pub location: Option<String>,
}

pub const PARAM_TABLE_TYPE: &str = "table_type";
pub const PARAM_METADATA_LOCATION: &str = "metadata_location";

impl SourceTable {
    pub fn qualified_name(&self) -> String {
        format!("{}.{}", self.database, self.name)
    }

    fn parameter(&self, key: &str) -> Option<&str> {
        // HMS parameter keys are case-sensitive, but tolerate engines that upper-case them.
        self.parameters
            .get(key)
            .or_else(|| {
                self.parameters
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case(key))
                    .map(|(_, value)| value)
            })
            .map(String::as_str)
    }

    /// The `table_type` table parameter (e.g. `ICEBERG`).
    pub fn iceberg_table_type(&self) -> Option<&str> {
        self.parameter(PARAM_TABLE_TYPE)
    }

    pub fn is_iceberg(&self) -> bool {
        self.iceberg_table_type()
            .is_some_and(|kind| kind.eq_ignore_ascii_case("ICEBERG"))
    }

    pub fn is_view(&self) -> bool {
        self.hive_table_type
            .as_deref()
            .is_some_and(|kind| kind.eq_ignore_ascii_case("VIRTUAL_VIEW"))
            || self
                .iceberg_table_type()
                .is_some_and(|kind| kind.eq_ignore_ascii_case("ICEBERG-VIEW"))
    }

    pub fn metadata_location(&self) -> Option<&str> {
        self.parameter(PARAM_METADATA_LOCATION)
            .filter(|value| !value.trim().is_empty())
    }
}

/// An opened table source.
pub enum TableSource {
    Hms(HmsSource),
    File(Vec<SourceTable>),
}

impl TableSource {
    pub async fn open(spec: &SourceSpec) -> Result<Self> {
        match spec {
            SourceSpec::Hms { uris } => HmsSource::connect(uris).map(Self::Hms),
            SourceSpec::TablesFile { path } => read_tables_file(path).map(Self::File),
        }
    }

    /// All `(database, table)` names, sorted.
    pub async fn names(&self) -> Result<Vec<(String, String)>> {
        let mut names = match self {
            Self::Hms(hms) => hms.names().await?,
            Self::File(tables) => tables
                .iter()
                .map(|table| (table.database.clone(), table.name.clone()))
                .collect(),
        };
        names.sort();
        names.dedup();
        Ok(names)
    }

    /// The current description of one table, or `None` if it no longer exists.
    pub async fn table(&self, database: &str, name: &str) -> Result<Option<SourceTable>> {
        match self {
            Self::Hms(hms) => hms.table(database, name).await,
            Self::File(tables) => Ok(tables
                .iter()
                .find(|table| table.database == database && table.name == name)
                .cloned()),
        }
    }
}

/// Parse a tables file: one `db.table <metadata-location>` per line; `#` starts a comment line.
pub fn parse_tables_file(path: &Path, content: &str) -> Result<Vec<SourceTable>> {
    let mut tables: Vec<SourceTable> = Vec::new();
    for (index, raw) in content.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let error = |message: &str| MigrateError::TablesFile {
            path: path.to_owned(),
            line: index + 1,
            message: message.to_owned(),
        };
        let mut fields = line.split_whitespace();
        let (Some(ident), Some(location), None) = (fields.next(), fields.next(), fields.next())
        else {
            return Err(error("expected `db.table <metadata-location>`"));
        };
        let Some((database, name)) = ident.split_once('.') else {
            return Err(error("table name must be `db.table`"));
        };
        if database.is_empty() || name.is_empty() || name.contains('.') {
            return Err(error("table name must be `db.table`"));
        }
        if !location.contains("://") {
            return Err(error("metadata location must be an absolute URI"));
        }
        if tables
            .iter()
            .any(|table| table.database == database && table.name == name)
        {
            return Err(error("duplicate table"));
        }
        tables.push(SourceTable {
            database: database.to_owned(),
            name: name.to_owned(),
            hive_table_type: None,
            parameters: BTreeMap::from([
                (PARAM_TABLE_TYPE.to_owned(), "ICEBERG".to_owned()),
                (PARAM_METADATA_LOCATION.to_owned(), location.to_owned()),
            ]),
            ..SourceTable::default()
        });
    }
    Ok(tables)
}

fn read_tables_file(path: &Path) -> Result<Vec<SourceTable>> {
    let content = std::fs::read_to_string(path).map_err(|source| MigrateError::Io {
        path: path.to_owned(),
        source,
    })?;
    parse_tables_file(path, &content)
}

/// Read-only Hive Metastore discovery.
pub struct HmsSource {
    client: hive_metastore::Client,
}

const GSSAPI_HINT: &str = "if this Hive Metastore requires Kerberos (SASL GSSAPI), rdl migrate \
cannot connect to it: list the tables in a --tables-file instead (docs/MIGRATION.md D2, D10)";

fn hms_error(operation: &'static str, error: hive_metastore::Error) -> MigrateError {
    let connection_level = error.is_auth()
        || error.is_transport()
        || error.is_protocol()
        || error.is_timeout()
        || error.is_tls();
    let message = if connection_level {
        format!("{error}; {GSSAPI_HINT}")
    } else {
        error.to_string()
    };
    MigrateError::Hms { operation, message }
}

impl HmsSource {
    /// `uris` may each hold a comma-separated list; all are handed to the client's
    /// multi-URI failover.
    pub fn connect(uris: &[String]) -> Result<Self> {
        let joined = uris
            .iter()
            .flat_map(|uri| uri.split(','))
            .map(str::trim)
            .filter(|uri| !uri.is_empty())
            .collect::<Vec<_>>()
            .join(",");
        if joined.is_empty() {
            return Err(MigrateError::InvalidArgument(
                "--hms-uri must name at least one thrift:// URI".into(),
            ));
        }
        let client = hive_metastore::Client::builder()
            .uri(joined)
            .build()
            .map_err(|error| hms_error("configure client", error))?;
        Ok(Self { client })
    }

    async fn names(&self) -> Result<Vec<(String, String)>> {
        let mut names = Vec::new();
        let databases = self
            .client
            .get_all_databases()
            .await
            .map_err(|error| hms_error("list databases", error))?;
        for database in databases {
            let tables = self
                .client
                .get_all_tables(&database)
                .await
                .map_err(|error| hms_error("list tables", error))?;
            names.extend(tables.into_iter().map(|table| (database.clone(), table)));
        }
        Ok(names)
    }

    async fn table(&self, database: &str, name: &str) -> Result<Option<SourceTable>> {
        match self.client.get_table(database, name).await {
            Ok(table) => {
                let empty = |value: String| (!value.is_empty()).then_some(value);
                Ok(Some(SourceTable {
                    database: database.to_owned(),
                    name: name.to_owned(),
                    hive_table_type: empty(table.table_type),
                    parameters: table.parameters,
                    input_format: empty(table.sd.input_format),
                    serde_lib: empty(table.sd.serde_info.serialization_lib),
                    location: table.sd.location.filter(|location| !location.is_empty()),
                }))
            }
            Err(error) if error.is_not_found() => Ok(None),
            Err(error) => Err(hms_error("get table", error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_tables_file() {
        let content = "# exported from HMS\n\n  mig.events s3://lake/w/mig.db/events/metadata/1.metadata.json\nmig.h\thdfs://ns1/w/h/metadata/2.metadata.json   \n";
        let tables = parse_tables_file(Path::new("t.txt"), content).unwrap();
        assert_eq!(tables.len(), 2);
        assert_eq!(tables[0].qualified_name(), "mig.events");
        assert!(tables[0].is_iceberg());
        assert!(!tables[0].is_view());
        assert_eq!(
            tables[1].metadata_location(),
            Some("hdfs://ns1/w/h/metadata/2.metadata.json")
        );
    }

    #[test]
    fn rejects_bad_tables_file_lines() {
        for bad in [
            "events s3://a/b",
            "a.b.c s3://a/b",
            ".t s3://a/b",
            "a.b",
            "a.b s3://x/y extra",
            "a.b relative/path",
            "a.b s3://x/y\na.b s3://x/z",
        ] {
            let error = parse_tables_file(Path::new("t.txt"), bad).unwrap_err();
            assert!(matches!(error, MigrateError::TablesFile { .. }), "{bad}");
        }
    }

    #[test]
    fn detects_table_kinds() {
        let mut table = SourceTable {
            hive_table_type: Some("EXTERNAL_TABLE".into()),
            parameters: BTreeMap::from([("table_type".into(), "iceberg".into())]),
            ..SourceTable::default()
        };
        assert!(table.is_iceberg());
        table.parameters.clear();
        assert!(!table.is_iceberg());
        table.hive_table_type = Some("VIRTUAL_VIEW".into());
        assert!(table.is_view());
        table.hive_table_type = Some("EXTERNAL_TABLE".into());
        table
            .parameters
            .insert("table_type".into(), "ICEBERG-VIEW".into());
        assert!(table.is_view());
    }

    #[test]
    fn empty_hms_uri_is_rejected() {
        assert!(matches!(
            HmsSource::connect(&[" , ".into()]),
            Err(MigrateError::InvalidArgument(_))
        ));
    }
}
