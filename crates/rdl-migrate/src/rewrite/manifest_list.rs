//! Manifest list rewriting (D8) through iceberg-rust 0.11's public
//! `ManifestListWriter`: every source `ManifestFile` is copied as it is, only
//! `manifest_path` and `manifest_length` change.

use std::collections::HashMap;

use bytes::Bytes;
use iceberg::{
    io::FileIO,
    spec::{FormatVersion, ManifestFile, ManifestList, ManifestListWriter},
};

use super::RewriteError;
use crate::mapping::PathMapping;

/// The snapshot a manifest list belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotIds {
    pub snapshot_id: i64,
    pub parent_snapshot_id: Option<i64>,
    pub sequence_number: i64,
}

fn expected_entries(
    list: &ManifestList,
    mapping: &PathMapping,
    lengths: &HashMap<String, i64>,
) -> Result<Vec<ManifestFile>, RewriteError> {
    list.entries()
        .iter()
        .map(|manifest| {
            let mut rewritten = manifest.clone();
            rewritten.manifest_path = mapping
                .map(&manifest.manifest_path)
                .ok_or_else(|| RewriteError::Unmapped(manifest.manifest_path.clone()))?;
            rewritten.manifest_length = *lengths.get(&manifest.manifest_path).ok_or_else(|| {
                RewriteError::Invalid(format!(
                    "no target length for manifest {}",
                    manifest.manifest_path
                ))
            })?;
            Ok(rewritten)
        })
        .collect()
}

/// Rewrite a manifest list. `lengths` holds, for every source manifest path, the
/// actual length of the manifest on the target (rewritten now, or found there).
pub async fn rewrite_manifest_list(
    source: &[u8],
    version: FormatVersion,
    snapshot: SnapshotIds,
    target_path: &str,
    mapping: &PathMapping,
    lengths: &HashMap<String, i64>,
) -> Result<Bytes, RewriteError> {
    let list = ManifestList::parse_with_version(source, version)?;
    let entries = expected_entries(&list, mapping, lengths)?;
    let io = FileIO::new_with_memory();
    let output = io.new_output(target_path)?.writer().await?;
    let mut writer = match version {
        FormatVersion::V1 => {
            ManifestListWriter::v1(output, snapshot.snapshot_id, snapshot.parent_snapshot_id)
        }
        FormatVersion::V2 => ManifestListWriter::v2(
            output,
            snapshot.snapshot_id,
            snapshot.parent_snapshot_id,
            snapshot.sequence_number,
        ),
        // v3 may assign first-row-id (row lineage): D8 point 5.
        FormatVersion::V3 => return Err(RewriteError::Unsupported("format-v3".into())),
    };
    writer.add_manifests(entries.into_iter())?;
    writer.close().await?;
    Ok(io.new_input(target_path)?.read().await?)
}

/// Read back a rewritten manifest list and compare it entry by entry with the
/// source: every field equal except the mapped path and the target length.
pub fn check_manifest_list(
    source: &[u8],
    target: &[u8],
    version: FormatVersion,
    mapping: &PathMapping,
    lengths: &HashMap<String, i64>,
) -> Result<(), RewriteError> {
    let source = ManifestList::parse_with_version(source, version)?;
    let target = ManifestList::parse_with_version(target, version).map_err(|error| {
        RewriteError::Check(format!("rewritten manifest list does not parse: {error}"))
    })?;
    let expected = expected_entries(&source, mapping, lengths)?;
    if expected.len() != target.entries().len() {
        return Err(RewriteError::Check(format!(
            "manifest list has {} entries, rewritten {}",
            expected.len(),
            target.entries().len()
        )));
    }
    for (expected, actual) in expected.iter().zip(target.entries()) {
        if expected != actual {
            return Err(RewriteError::Check(format!(
                "manifest list entry differs:\n  expected {expected:?}\n  rewritten {actual:?}"
            )));
        }
    }
    Ok(())
}
