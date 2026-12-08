//! Table properties that Lakekeeper refuses at register time.
//!
//! Mirrors `validate_table_properties` in Lakekeeper v0.15.1
//! (`crates/lakekeeper/src/server/tables.rs` L2445–L2490, docs/research.md M1).

const DATA_PATH_PROPERTIES: [&str; 3] = [
    "write.data.path",
    "write.object-storage.path",
    "write.folder-storage.path",
];

const ALLOWED_METADATA_PROPERTIES: [&str; 3] = [
    "write.metadata.previous-versions-max",
    "write.metadata.delete-after-commit.enabled",
    "write.metadata.compression-codec",
];

/// Whether Lakekeeper v0.15.1 rejects a table property key.
pub fn is_rejected(property: &str) -> bool {
    let metadata =
        property.starts_with("write.metadata") && !ALLOWED_METADATA_PROPERTIES.contains(&property);
    let data_path = DATA_PATH_PROPERTIES
        .iter()
        .any(|prefix| property.starts_with(prefix));
    (metadata || data_path) && !property.starts_with("write.metadata.metrics.")
}

/// The first rejected key (in sorted order), if any.
pub fn first_rejected<'a>(properties: impl IntoIterator<Item = &'a String>) -> Option<String> {
    let mut rejected: Vec<&String> = properties
        .into_iter()
        .filter(|key| is_rejected(key))
        .collect();
    rejected.sort();
    rejected.first().map(|key| (*key).clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_lakekeeper_rules() {
        for rejected in [
            "write.data.path",
            "write.data.path.extra",
            "write.object-storage.path",
            "write.folder-storage.path",
            "write.metadata.path",
            "write.metadata",
            "write.metadataX",
            "write.metadata.metrics", // no trailing dot: not the metrics exception
        ] {
            assert!(is_rejected(rejected), "{rejected} should be rejected");
        }
        for allowed in [
            "write.metadata.previous-versions-max",
            "write.metadata.delete-after-commit.enabled",
            "write.metadata.compression-codec",
            "write.metadata.metrics.default",
            "write.metadata.metrics.column.id",
            "write.parquet.compression-codec",
            "write.format.default",
            "write.object-storage.enabled",
            "format-version",
        ] {
            assert!(!is_rejected(allowed), "{allowed} should be allowed");
        }
    }

    #[test]
    fn reports_first_rejected_key() {
        let keys = [
            "write.metadata.path".to_owned(),
            "owner".to_owned(),
            "write.data.path".to_owned(),
        ];
        assert_eq!(first_rejected(&keys).as_deref(), Some("write.data.path"));
        assert_eq!(first_rejected(&["owner".to_owned()]), None);
    }
}
