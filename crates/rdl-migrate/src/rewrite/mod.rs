//! Path rewriting (docs/MIGRATION.md D8, T31).
//!
//! When a `--map-prefix` changes a table's paths, the files that contain paths are
//! rewritten and the rest are copied byte-for-byte to the mapped key:
//!
//! | file | module |
//! | --- | --- |
//! | metadata.json (current and previous) | [`metadata_json`] |
//! | manifest list (Avro) | [`manifest_list`] |
//! | manifest (Avro) | [`manifest`] |
//! | position delete file (Parquet) | [`position_delete`] |
//!
//! Avro is only ever written through iceberg-rust 0.11's public writers
//! (`ManifestWriterBuilder`, `ManifestListWriter`), never encoded by hand. Every
//! rewritten manifest and manifest list is read back and compared entry by entry
//! with its source ([`manifest::check_manifest`], [`manifest_list::check_manifest_list`]);
//! the check cannot be turned off.
//!
//! Rewritten objects carry two user-metadata markers ([`MARKER_SOURCE`],
//! [`MARKER_TABLE_UUID`]) so a later run recognizes them as its own (D6).

pub mod manifest;
pub mod manifest_list;
pub mod metadata_json;
pub mod position_delete;

use std::collections::BTreeMap;

use thiserror::Error;

/// User metadata key (`x-amz-meta-rdl-migrate-source`): the source path.
pub const MARKER_SOURCE: &str = "rdl-migrate-source";
/// User metadata key (`x-amz-meta-rdl-migrate-table-uuid`): the table UUID.
pub const MARKER_TABLE_UUID: &str = "rdl-migrate-table-uuid";

/// Why a file could not be rewritten.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RewriteError {
    /// A path is not under any `--map-prefix` source.
    #[error("path not covered by any --map-prefix: {0}")]
    Unmapped(String),
    /// A case D8 does not support (`rewrite-unsupported:<what>`).
    #[error("rewrite unsupported: {0}")]
    Unsupported(String),
    /// The source file could not be parsed, or writing failed.
    #[error("{0}")]
    Invalid(String),
    /// The read-back check found a difference (D8 "正确性检查").
    #[error("read-back check failed: {0}")]
    Check(String),
}

impl From<iceberg::Error> for RewriteError {
    fn from(error: iceberg::Error) -> Self {
        Self::Invalid(error.to_string())
    }
}

/// The markers a rewritten object carries.
pub fn markers(source_path: &str, table_uuid: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        (MARKER_SOURCE.to_owned(), header_value(source_path)),
        (
            MARKER_TABLE_UUID.to_owned(),
            table_uuid.to_ascii_lowercase(),
        ),
    ])
}

/// Whether `metadata` (an existing target object's user metadata) says this tool
/// wrote it for `source_path` of the table `table_uuid`.
pub fn markers_match(
    metadata: &BTreeMap<String, String>,
    source_path: &str,
    table_uuid: &str,
) -> bool {
    metadata.get(MARKER_SOURCE).map(String::as_str) == Some(header_value(source_path).as_str())
        && metadata
            .get(MARKER_TABLE_UUID)
            .is_some_and(|uuid| uuid.eq_ignore_ascii_case(table_uuid))
}

/// HTTP header values must be printable ASCII: percent-encode everything else and `%`.
fn header_value(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if (0x20..0x7F).contains(&byte) && byte != b'%' {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
mod marker_tests {
    use super::*;

    #[test]
    fn markers_round_trip_and_encode_non_ascii() {
        let uuid = "9C12D441-03FE-4693-9A96-A0705DDF69C1";
        let path = "s3://lake/w/t/metadata/00001-é%.metadata.json";
        let metadata = markers(path, uuid);
        assert_eq!(
            metadata[MARKER_SOURCE],
            "s3://lake/w/t/metadata/00001-%C3%A9%25.metadata.json"
        );
        assert!(
            metadata[MARKER_TABLE_UUID]
                .chars()
                .all(|c| !c.is_uppercase())
        );
        assert!(markers_match(&metadata, path, uuid));
        assert!(markers_match(&metadata, path, &uuid.to_ascii_lowercase()));
        assert!(!markers_match(&metadata, "s3://lake/other", uuid));
        assert!(!markers_match(
            &metadata,
            path,
            "11111111-2222-3333-4444-555555555555"
        ));
        assert!(!markers_match(&BTreeMap::new(), path, uuid));
    }
}
