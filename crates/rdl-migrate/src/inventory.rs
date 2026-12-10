//! The reachable file set of an Iceberg table (docs/MIGRATION.md D3).
//!
//! Starting from the current metadata.json, enumerate the manifest lists of all
//! retained snapshots (which include every branch and tag target), their manifests,
//! the ADDED/EXISTING data and delete files, statistics and partition statistics
//! files, and the previous metadata files from the metadata log (best effort).
//! This follows the enumeration order of iceberg-rust 0.11
//! `catalog/utils.rs::drop_table_data`, using the same public parsers
//! (`ManifestList::parse_with_version`, `Manifest::parse_avro`) but reading bytes
//! through a [`SourceStore`] so the same code works for any source storage.

use std::collections::{BTreeMap, BTreeSet};

use futures::{StreamExt, TryStreamExt, stream};
use iceberg::spec::{Manifest, ManifestList, ManifestStatus, TableMetadata};
use serde::{Deserialize, Serialize};

use crate::{
    error::StoreError,
    location::{ObjectUri, SchemeClass},
    store::SourceStore,
};

const READ_CONCURRENCY: usize = 16;

/// What an object is to its table. The declaration order is the copy order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ObjectKind {
    DataFile,
    DeleteFile,
    Manifest,
    ManifestList,
    Statistics,
    PartitionStatistics,
    PreviousMetadata,
    CurrentMetadata,
}

impl ObjectKind {
    /// Copy phase (MIGRATION.md "run 的执行顺序"): data and delete files, manifests,
    /// manifest lists, statistics, historical metadata, current metadata.json.
    pub fn phase(self) -> u8 {
        match self {
            Self::DataFile | Self::DeleteFile => 0,
            Self::Manifest => 1,
            Self::ManifestList => 2,
            Self::Statistics | Self::PartitionStatistics => 3,
            Self::PreviousMetadata => 4,
            Self::CurrentMetadata => 5,
        }
    }

    /// Objects that may be missing without blocking the table.
    pub fn best_effort(self) -> bool {
        self == Self::PreviousMetadata
    }
}

/// One file the table references.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReachableFile {
    pub path: String,
    pub kind: ObjectKind,
    /// Size recorded in the referencing metadata, when there is one.
    pub declared_size: Option<u64>,
    /// A position delete file (rewritten when the table's paths are, T31).
    pub position_delete: bool,
}

/// Why the reachable set could not be enumerated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InventoryError {
    /// A metadata file uses an unsupported scheme: classify by its scheme.
    Scheme(SchemeClass),
    /// The source storage endpoint or nameservice could not be reached (abort with exit 1).
    Unavailable(String),
    /// A file could not be read or parsed (`source-unreadable:<detail>`).
    Unreadable(String),
}

/// Read and parse a metadata.json.
pub async fn read_metadata(
    store: &dyn SourceStore,
    path: &str,
) -> Result<TableMetadata, InventoryError> {
    let bytes = read(store, path, "metadata").await?;
    metadata_from_bytes(&bytes).map_err(InventoryError::Unreadable)
}

/// Parse a metadata.json, gzip-compressed or not. Writers that set
/// `write.metadata.compression-codec=gzip` (iceberg-rust, and so `rdl seed`) produce
/// `*.gz.metadata.json`; like iceberg-rust's `TableMetadata::read_from`, the gzip
/// magic number decides, not the file name.
pub fn metadata_from_bytes(bytes: &[u8]) -> Result<TableMetadata, String> {
    if bytes.starts_with(&[0x1F, 0x8B]) {
        let mut json = Vec::new();
        std::io::Read::read_to_end(&mut flate2::read::GzDecoder::new(bytes), &mut json)
            .map_err(|error| format!("metadata.json: gzip: {error}"))?;
        serde_json::from_slice(&json).map_err(|error| format!("metadata.json: {error}"))
    } else {
        serde_json::from_slice(bytes).map_err(|error| format!("metadata.json: {error}"))
    }
}

async fn read(
    store: &dyn SourceStore,
    path: &str,
    what: &str,
) -> Result<bytes::Bytes, InventoryError> {
    let class = SchemeClass::of(path);
    if !class.is_readable() {
        return Err(InventoryError::Scheme(class));
    }
    let uri = ObjectUri::parse(path)
        .ok_or_else(|| InventoryError::Unreadable(format!("{what}: invalid path")))?;
    store.get_uri(&uri).await.map_err(|error| match error {
        StoreError::HdfsAuth(detail) => InventoryError::Unreadable(format!("hdfs-auth: {detail}")),
        StoreError::Unavailable(detail) => InventoryError::Unavailable(detail),
        other => InventoryError::Unreadable(format!("{what} {path}: {other}")),
    })
}

/// Enumerate every file reachable from `metadata` (which was read from `metadata_location`).
pub async fn enumerate(
    store: &dyn SourceStore,
    metadata_location: &str,
    metadata: &TableMetadata,
) -> Result<Vec<ReachableFile>, InventoryError> {
    enumerate_with_tombstones(store, metadata_location, metadata)
        .await
        .map(|(files, _)| files)
}

/// Like [`enumerate`], also returning the paths of DELETED manifest entries
/// (tombstones). They are not copied, but a path rewrite maps them too, so with
/// `--map-prefix` they must be under some SRC as well (T31).
pub async fn enumerate_with_tombstones(
    store: &dyn SourceStore,
    metadata_location: &str,
    metadata: &TableMetadata,
) -> Result<(Vec<ReachableFile>, BTreeSet<String>), InventoryError> {
    let mut files: BTreeMap<String, ReachableFile> = BTreeMap::new();
    let mut add = |path: &str, kind: ObjectKind, declared_size: Option<u64>, position_delete| {
        files.entry(path.to_owned()).or_insert(ReachableFile {
            path: path.to_owned(),
            kind,
            declared_size,
            position_delete,
        });
    };

    let version = metadata.format_version();
    let manifest_lists: BTreeSet<String> = metadata
        .snapshots()
        .map(|snapshot| snapshot.manifest_list().to_owned())
        .collect();
    if manifest_lists.contains("") {
        return Err(InventoryError::Unreadable(
            "v1 snapshot with embedded manifests (no manifest list)".into(),
        ));
    }
    let lists: Vec<(String, ManifestList)> = stream::iter(manifest_lists)
        .map(|path| async move {
            let bytes = read(store, &path, "manifest list").await?;
            let list = ManifestList::parse_with_version(&bytes, version).map_err(|error| {
                InventoryError::Unreadable(format!("manifest list {path}: {error}"))
            })?;
            Ok::<_, InventoryError>((path, list))
        })
        .buffer_unordered(READ_CONCURRENCY)
        .try_collect()
        .await?;

    let mut manifests: BTreeMap<String, Option<u64>> = BTreeMap::new();
    for (path, list) in &lists {
        add(path, ObjectKind::ManifestList, None, false);
        for manifest in list.entries() {
            manifests.insert(
                manifest.manifest_path.clone(),
                u64::try_from(manifest.manifest_length).ok(),
            );
        }
    }
    for (path, length) in &manifests {
        add(path, ObjectKind::Manifest, *length, false);
    }

    let entries: Vec<(Vec<ReachableFile>, Vec<String>)> = stream::iter(manifests.keys().cloned())
        .map(|path| async move {
            let bytes = read(store, &path, "manifest").await?;
            let manifest = Manifest::parse_avro(&bytes)
                .map_err(|error| InventoryError::Unreadable(format!("manifest {path}: {error}")))?;
            let tombstones = manifest
                .entries()
                .iter()
                .filter(|entry| entry.status() == ManifestStatus::Deleted)
                .map(|entry| entry.file_path().to_owned())
                .collect();
            Ok::<_, InventoryError>((
                manifest
                    .entries()
                    .iter()
                    .filter(|entry| {
                        matches!(
                            entry.status(),
                            ManifestStatus::Added | ManifestStatus::Existing
                        )
                    })
                    .map(|entry| ReachableFile {
                        path: entry.file_path().to_owned(),
                        kind: if entry.content_type() == iceberg::spec::DataContentType::Data {
                            ObjectKind::DataFile
                        } else {
                            ObjectKind::DeleteFile
                        },
                        declared_size: Some(entry.file_size_in_bytes()),
                        position_delete: entry.content_type()
                            == iceberg::spec::DataContentType::PositionDeletes,
                    })
                    .collect(),
                tombstones,
            ))
        })
        .buffer_unordered(READ_CONCURRENCY)
        .try_collect()
        .await?;
    let mut tombstones = BTreeSet::new();
    let mut live = Vec::new();
    for (files, deleted) in entries {
        live.extend(files);
        tombstones.extend(deleted);
    }
    for file in live {
        add(
            &file.path,
            file.kind,
            file.declared_size,
            file.position_delete,
        );
    }

    for statistics in metadata.statistics_iter() {
        add(
            &statistics.statistics_path,
            ObjectKind::Statistics,
            u64::try_from(statistics.file_size_in_bytes).ok(),
            false,
        );
    }
    for statistics in metadata.partition_statistics_iter() {
        add(
            &statistics.statistics_path,
            ObjectKind::PartitionStatistics,
            u64::try_from(statistics.file_size_in_bytes).ok(),
            false,
        );
    }
    for entry in metadata.metadata_log() {
        if entry.metadata_file != metadata_location {
            add(
                &entry.metadata_file,
                ObjectKind::PreviousMetadata,
                None,
                false,
            );
        }
    }
    files.insert(
        metadata_location.to_owned(),
        ReachableFile {
            path: metadata_location.to_owned(),
            kind: ObjectKind::CurrentMetadata,
            declared_size: None,
            position_delete: false,
        },
    );

    let mut files: Vec<ReachableFile> = files.into_values().collect();
    files.sort_by(|a, b| (a.kind.phase(), &a.path).cmp(&(b.kind.phase(), &b.path)));
    Ok((files, tombstones))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_metadata_is_the_last_phase() {
        let all = [
            ObjectKind::DataFile,
            ObjectKind::DeleteFile,
            ObjectKind::Manifest,
            ObjectKind::ManifestList,
            ObjectKind::Statistics,
            ObjectKind::PartitionStatistics,
            ObjectKind::PreviousMetadata,
            ObjectKind::CurrentMetadata,
        ];
        for kind in all {
            if kind != ObjectKind::CurrentMetadata {
                assert!(kind.phase() < ObjectKind::CurrentMetadata.phase());
            }
        }
        assert!(ObjectKind::DataFile.phase() < ObjectKind::Manifest.phase());
        assert!(ObjectKind::Manifest.phase() < ObjectKind::ManifestList.phase());
        assert!(ObjectKind::ManifestList.phase() < ObjectKind::Statistics.phase());
        assert!(ObjectKind::Statistics.phase() < ObjectKind::PreviousMetadata.phase());
        assert!(ObjectKind::PreviousMetadata.best_effort());
        assert!(!ObjectKind::CurrentMetadata.best_effort());
    }
}
