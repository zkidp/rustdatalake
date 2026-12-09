//! `--level metadata`: compare the target `loadTable` view with the source
//! metadata.json, through the plan's path mapping (docs/MIGRATION.md "校验").
//!
//! Mapping-independent items must be equal on both sides; path items must equal the
//! source value after mapping. Under identity mapping (every T27/T28 table) this is
//! byte-for-byte equality of paths and sizes.

use std::collections::{BTreeMap, BTreeSet};

use futures::{StreamExt, TryStreamExt, stream};
use iceberg::spec::{
    DataContentType, Manifest, ManifestList, ManifestStatus, SnapshotRef, TableMetadata,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{location::ObjectUri, plan::PrefixMapping, store::SourceStore};

const READ_CONCURRENCY: usize = 16;
/// At most this many per-file differences are listed; the rest are counted.
const MAX_FILE_MISMATCHES: usize = 20;
/// Snapshot summary counts compared per snapshot.
pub const SUMMARY_COUNTS: [&str; 5] = [
    "total-records",
    "total-data-files",
    "total-delete-files",
    "total-position-deletes",
    "total-equality-deletes",
];

/// Prefix mapping from the plan. No rules means identity.
#[derive(Clone, Debug, Default)]
pub struct PathMapping {
    /// Longest source prefix first.
    rules: Vec<(String, String)>,
}

impl PathMapping {
    pub fn new(rules: &[PrefixMapping]) -> Self {
        let mut rules: Vec<(String, String)> = rules
            .iter()
            .map(|rule| {
                (
                    rule.source.trim_end_matches('/').to_owned(),
                    rule.target.trim_end_matches('/').to_owned(),
                )
            })
            .collect();
        rules.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));
        Self { rules }
    }

    pub fn is_identity(&self) -> bool {
        self.rules.is_empty()
    }

    /// The target path of `path`: longest matching prefix, compared by path segment
    /// (`s3://a/b` matches `s3://a/b/x` but not `s3://a/bc`). `None` when no rule
    /// covers the path.
    pub fn map(&self, path: &str) -> Option<String> {
        if self.rules.is_empty() {
            return Some(path.to_owned());
        }
        self.rules.iter().find_map(|(source, target)| {
            let rest = path.strip_prefix(source.as_str())?;
            (rest.is_empty() || rest.starts_with('/')).then(|| format!("{target}{rest}"))
        })
    }
}

/// One data or delete file reachable from the current snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveFile {
    pub path: String,
    /// `data`, `position-deletes` or `equality-deletes`.
    pub content: String,
    pub record_count: u64,
    pub size: u64,
}

impl LiveFile {
    /// Data files and equality delete files are copied byte-for-byte even when
    /// paths are rewritten (D8), so their sizes must match.
    fn size_is_invariant(&self) -> bool {
        self.content != "position-deletes"
    }
}

fn content_name(content: DataContentType) -> &'static str {
    match content {
        DataContentType::Data => "data",
        DataContentType::PositionDeletes => "position-deletes",
        DataContentType::EqualityDeletes => "equality-deletes",
    }
}

/// A value that differs between source and target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mismatch {
    pub item: String,
    pub source: String,
    pub target: String,
}

impl Mismatch {
    fn new(item: impl Into<String>, source: impl ToString, target: impl ToString) -> Self {
        Self {
            item: item.into(),
            source: source.to_string(),
            target: target.to_string(),
        }
    }
}

async fn read(store: &dyn SourceStore, path: &str, what: &str) -> Result<bytes::Bytes, String> {
    let uri = ObjectUri::parse(path).ok_or_else(|| format!("{what} {path}: invalid path"))?;
    store
        .get(&uri.authority, &uri.key)
        .await
        .map_err(|error| format!("cannot read {what} {path}: {error}"))
}

/// Read and parse a metadata.json through `store`.
pub async fn read_metadata(store: &dyn SourceStore, path: &str) -> Result<TableMetadata, String> {
    let bytes = read(store, path, "metadata").await?;
    crate::inventory::metadata_from_bytes(&bytes)
        .map_err(|error| format!("cannot parse metadata {path}: {error}"))
}

/// Every live (ADDED or EXISTING) data and delete file of the current snapshot,
/// read from the manifest list and manifests through `store`. Any read or parse
/// error is returned as a message (a read failure, never a panic).
pub async fn live_files(
    store: &dyn SourceStore,
    metadata: &TableMetadata,
) -> Result<Vec<LiveFile>, String> {
    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(Vec::new());
    };
    let list_path = snapshot.manifest_list();
    if list_path.is_empty() {
        return Err("v1 snapshot with embedded manifests (no manifest list)".into());
    }
    let bytes = read(store, list_path, "manifest list").await?;
    let list = ManifestList::parse_with_version(&bytes, metadata.format_version())
        .map_err(|error| format!("cannot parse manifest list {list_path}: {error}"))?;
    let manifests: Vec<String> = list
        .entries()
        .iter()
        .map(|manifest| manifest.manifest_path.clone())
        .collect();
    let files: Vec<Vec<LiveFile>> = stream::iter(manifests)
        .map(|path| async move {
            let bytes = read(store, &path, "manifest").await?;
            let manifest = Manifest::parse_avro(&bytes)
                .map_err(|error| format!("cannot parse manifest {path}: {error}"))?;
            Ok::<_, String>(
                manifest
                    .entries()
                    .iter()
                    .filter(|entry| entry.status() != ManifestStatus::Deleted)
                    .map(|entry| LiveFile {
                        path: entry.file_path().to_owned(),
                        content: content_name(entry.content_type()).to_owned(),
                        record_count: entry.record_count(),
                        size: entry.file_size_in_bytes(),
                    })
                    .collect(),
            )
        })
        .buffer_unordered(READ_CONCURRENCY)
        .try_collect()
        .await?;
    let mut files: Vec<LiveFile> = files.into_iter().flatten().collect();
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(files)
}

fn show<T: std::fmt::Debug>(value: &Option<T>) -> String {
    match value {
        Some(value) => format!("{value:?}"),
        None => "none".into(),
    }
}

/// `refs` as iceberg-rust serializes them (normalized: v1 tables get `main`).
fn refs(metadata: &TableMetadata) -> Value {
    serde_json::to_value(metadata)
        .map(|value| value["refs"].clone())
        .unwrap_or(Value::Null)
}

fn snapshot_map(metadata: &TableMetadata) -> BTreeMap<i64, &SnapshotRef> {
    metadata
        .snapshots()
        .map(|snapshot| (snapshot.snapshot_id(), snapshot))
        .collect()
}

/// Compare the table-level items. `source_location` is the planned source
/// metadata location, `target_location` the `metadata-location` from `loadTable`.
pub fn compare_metadata(
    source_location: &str,
    source: &TableMetadata,
    target_location: Option<&str>,
    target: &TableMetadata,
    mapping: &PathMapping,
) -> Vec<Mismatch> {
    let mut out = Vec::new();
    let mut check = |item: &str, source: String, target: String| {
        if source != target {
            out.push(Mismatch::new(item, source, target));
        }
    };

    // Mapping-independent items: equal on both sides.
    check(
        "table-uuid",
        source.uuid().to_string(),
        target.uuid().to_string(),
    );
    check(
        "format-version",
        (source.format_version() as u8).to_string(),
        (target.format_version() as u8).to_string(),
    );
    check(
        "current-snapshot-id",
        show(&source.current_snapshot_id()),
        show(&target.current_snapshot_id()),
    );
    let source_snapshots = snapshot_map(source);
    let target_snapshots = snapshot_map(target);
    let source_ids: BTreeSet<i64> = source_snapshots.keys().copied().collect();
    let target_ids: BTreeSet<i64> = target_snapshots.keys().copied().collect();
    check(
        "snapshot ids",
        format!("{source_ids:?}"),
        format!("{target_ids:?}"),
    );
    for (id, snapshot) in &source_snapshots {
        let Some(other) = target_snapshots.get(id) else {
            continue;
        };
        check(
            &format!("snapshot {id} sequence-number"),
            snapshot.sequence_number().to_string(),
            other.sequence_number().to_string(),
        );
        check(
            &format!("snapshot {id} parent-snapshot-id"),
            show(&snapshot.parent_snapshot_id()),
            show(&other.parent_snapshot_id()),
        );
        for key in SUMMARY_COUNTS {
            check(
                &format!("snapshot {id} summary {key}"),
                show(&snapshot.summary().additional_properties.get(key)),
                show(&other.summary().additional_properties.get(key)),
            );
        }
        // The manifest list is a path: target = mapped source.
        check(
            &format!("snapshot {id} manifest-list"),
            mapped(mapping, snapshot.manifest_list()),
            other.manifest_list().to_owned(),
        );
    }
    check("refs", refs(source).to_string(), refs(target).to_string());
    check(
        "current-schema-id",
        source.current_schema_id().to_string(),
        target.current_schema_id().to_string(),
    );
    check(
        "default-spec-id",
        source.default_partition_spec_id().to_string(),
        target.default_partition_spec_id().to_string(),
    );
    check(
        "default-sort-order-id",
        source.default_sort_order_id().to_string(),
        target.default_sort_order_id().to_string(),
    );

    // Path items: target = mapped source.
    check(
        "metadata-location",
        mapped(mapping, source_location),
        target_location.unwrap_or("none").to_owned(),
    );
    check(
        "location",
        mapped(mapping, source.location()),
        target.location().to_owned(),
    );
    out
}

fn mapped(mapping: &PathMapping, path: &str) -> String {
    mapping
        .map(path)
        .unwrap_or_else(|| format!("<unmapped: {path}>"))
}

/// Compare the current snapshot's live files: one-to-one after mapping, equal
/// counts and record counts; equal sizes for data and equality delete files (all
/// files under identity mapping).
pub fn compare_files(
    source: &[LiveFile],
    target: &[LiveFile],
    mapping: &PathMapping,
) -> Vec<Mismatch> {
    let mut out = Vec::new();
    if source.len() != target.len() {
        out.push(Mismatch::new("live file count", source.len(), target.len()));
    }
    let mut details = Vec::new();
    let mut by_target: BTreeMap<String, &LiveFile> = BTreeMap::new();
    for file in source {
        match mapping.map(&file.path) {
            Some(path) => {
                by_target.insert(path, file);
            }
            None => details.push(Mismatch::new(
                format!("file {}", file.path),
                "outside every mapped prefix",
                "-",
            )),
        }
    }
    let targets: BTreeMap<&str, &LiveFile> = target
        .iter()
        .map(|file| (file.path.as_str(), file))
        .collect();
    for (path, file) in &by_target {
        let Some(other) = targets.get(path.as_str()) else {
            details.push(Mismatch::new(
                format!("file {path}"),
                format!("{} ({} records)", file.content, file.record_count),
                "missing",
            ));
            continue;
        };
        if file.content != other.content {
            details.push(Mismatch::new(
                format!("file {path} content"),
                &file.content,
                &other.content,
            ));
        }
        if file.record_count != other.record_count {
            details.push(Mismatch::new(
                format!("file {path} record_count"),
                file.record_count,
                other.record_count,
            ));
        }
        if (mapping.is_identity() || file.size_is_invariant()) && file.size != other.size {
            details.push(Mismatch::new(
                format!("file {path} file_size_in_bytes"),
                file.size,
                other.size,
            ));
        }
    }
    for (path, file) in &targets {
        if !by_target.contains_key(*path) {
            details.push(Mismatch::new(
                format!("file {path}"),
                "missing",
                format!("{} ({} records)", file.content, file.record_count),
            ));
        }
    }
    let extra = details.len().saturating_sub(MAX_FILE_MISMATCHES);
    out.extend(details.into_iter().take(MAX_FILE_MISMATCHES));
    if extra > 0 {
        out.push(Mismatch::new(
            "further file differences",
            format!("{extra} not listed"),
            "-",
        ));
    }
    out
}

/// The current snapshot plus the `n` most recent snapshots (by timestamp), for
/// `--level count`.
pub fn snapshots_to_count(metadata: &TableMetadata, n: usize) -> Vec<i64> {
    let mut snapshots: Vec<&SnapshotRef> = metadata.snapshots().collect();
    snapshots.sort_by(|a, b| {
        b.timestamp_ms()
            .cmp(&a.timestamp_ms())
            .then_with(|| b.sequence_number().cmp(&a.sequence_number()))
    });
    let mut ids: Vec<i64> = metadata.current_snapshot_id().into_iter().collect();
    for snapshot in snapshots.into_iter().take(n) {
        if !ids.contains(&snapshot.snapshot_id()) {
            ids.push(snapshot.snapshot_id());
        }
    }
    ids
}
