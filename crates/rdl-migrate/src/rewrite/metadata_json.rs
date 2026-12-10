//! metadata.json rewriting (D8): paths are rewritten on the raw JSON value, so every
//! other field, including fields iceberg-rust does not know, is kept as it is.

use std::io::{Read, Write};

use iceberg::spec::TableMetadata;
use serde_json::Value;

use super::RewriteError;
use crate::mapping::PathMapping;

/// Table properties whose values are paths (Iceberg Java `RewriteTablePathUtil.updateProperties`).
pub const PATH_PROPERTIES: [&str; 4] = [
    "write.data.path",
    "write.object-storage.path",
    "write.folder-storage.path",
    "write.metadata.path",
];

const GZIP_MAGIC: [u8; 2] = [0x1F, 0x8B];

/// Rewrite a metadata.json (gzip-compressed or not; the output keeps the
/// compression) and check that the result parses as [`TableMetadata`] with the
/// same UUID, snapshots and sequence numbers as the source.
pub fn rewrite_metadata_json(bytes: &[u8], mapping: &PathMapping) -> Result<Vec<u8>, RewriteError> {
    let gzipped = bytes.starts_with(&GZIP_MAGIC);
    let json = if gzipped {
        let mut json = Vec::new();
        flate2::read::GzDecoder::new(bytes)
            .read_to_end(&mut json)
            .map_err(|error| RewriteError::Invalid(format!("metadata.json: gzip: {error}")))?;
        json
    } else {
        bytes.to_vec()
    };
    let mut value: Value = serde_json::from_slice(&json)
        .map_err(|error| RewriteError::Invalid(format!("metadata.json: {error}")))?;
    let source: TableMetadata = serde_json::from_value(value.clone())
        .map_err(|error| RewriteError::Invalid(format!("metadata.json: {error}")))?;
    rewrite_value(&mut value, mapping)?;
    let out = serde_json::to_vec(&value)
        .map_err(|error| RewriteError::Invalid(format!("metadata.json: {error}")))?;
    let target: TableMetadata = serde_json::from_slice(&out).map_err(|error| {
        RewriteError::Check(format!("rewritten metadata.json does not parse: {error}"))
    })?;
    check_metadata(&source, &target, mapping)?;
    if !gzipped {
        return Ok(out);
    }
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(&out)
        .and_then(|()| encoder.finish())
        .map_err(|error| RewriteError::Invalid(format!("metadata.json: gzip: {error}")))
}

/// Rewrite the D8 path fields of a metadata.json value in place.
pub fn rewrite_value(value: &mut Value, mapping: &PathMapping) -> Result<(), RewriteError> {
    map_field(value, "location", mapping)?;
    for snapshot in array(value, "snapshots") {
        map_field(snapshot, "manifest-list", mapping)?;
        // v1 snapshots may embed their manifests instead of a manifest list.
        if let Some(Value::Array(manifests)) = snapshot.get_mut("manifests") {
            for manifest in manifests {
                map_string(manifest, mapping)?;
            }
        }
    }
    for entry in array(value, "metadata-log") {
        map_field(entry, "metadata-file", mapping)?;
    }
    for statistics in array(value, "statistics") {
        map_field(statistics, "statistics-path", mapping)?;
    }
    for statistics in array(value, "partition-statistics") {
        map_field(statistics, "statistics-path", mapping)?;
    }
    if let Some(Value::Object(properties)) = value.get_mut("properties") {
        for key in PATH_PROPERTIES {
            if let Some(property) = properties.get_mut(key) {
                map_string(property, mapping)?;
            }
        }
    }
    Ok(())
}

fn array<'a>(value: &'a mut Value, key: &str) -> impl Iterator<Item = &'a mut Value> {
    value
        .get_mut(key)
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
}

fn map_field(value: &mut Value, key: &str, mapping: &PathMapping) -> Result<(), RewriteError> {
    match value.get_mut(key) {
        Some(field) => map_string(field, mapping),
        None => Ok(()),
    }
}

fn map_string(value: &mut Value, mapping: &PathMapping) -> Result<(), RewriteError> {
    if let Value::String(path) = value {
        *path = mapping
            .map(path)
            .ok_or_else(|| RewriteError::Unmapped(path.clone()))?;
    }
    Ok(())
}

/// Mapping-independent parts must be unchanged; path parts must be the mapped values.
fn check_metadata(
    source: &TableMetadata,
    target: &TableMetadata,
    mapping: &PathMapping,
) -> Result<(), RewriteError> {
    let mismatch = |what: &str| {
        Err(RewriteError::Check(format!(
            "metadata.json: {what} differs"
        )))
    };
    if source.uuid() != target.uuid() {
        return mismatch("table-uuid");
    }
    if source.format_version() != target.format_version()
        || source.last_sequence_number() != target.last_sequence_number()
        || source.current_snapshot_id() != target.current_snapshot_id()
        || source.current_schema_id() != target.current_schema_id()
        || source.default_partition_spec_id() != target.default_partition_spec_id()
        || source.default_sort_order_id() != target.default_sort_order_id()
    {
        return mismatch("version, sequence number, current snapshot, schema, spec or sort order");
    }
    if mapping.map(source.location()).as_deref() != Some(target.location()) {
        return mismatch("location");
    }
    let snapshots = |metadata: &TableMetadata| {
        let mut list: Vec<_> = metadata
            .snapshots()
            .map(|snapshot| {
                (
                    snapshot.snapshot_id(),
                    snapshot.parent_snapshot_id(),
                    snapshot.sequence_number(),
                    snapshot.manifest_list().to_owned(),
                )
            })
            .collect();
        list.sort();
        list
    };
    let expected: Vec<_> = snapshots(source)
        .into_iter()
        .map(|(id, parent, sequence, list)| {
            let mapped = if list.is_empty() {
                list
            } else {
                mapping.map(&list).unwrap_or(list)
            };
            (id, parent, sequence, mapped)
        })
        .collect();
    if expected != snapshots(target) {
        return mismatch("snapshots");
    }
    let refs = |metadata: &TableMetadata| {
        serde_json::to_value(metadata)
            .map(|value| value["refs"].clone())
            .unwrap_or(Value::Null)
    };
    if refs(source) != refs(target) {
        return mismatch("refs");
    }
    Ok(())
}
