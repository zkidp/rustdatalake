//! Manifest rewriting (D8) through iceberg-rust 0.11's public `ManifestWriter`:
//! ADDED entries with `add_file`, EXISTING with `add_existing_file`, DELETED with
//! `add_delete_file`, each `DataFile` copied field by field with `DataFileBuilder`.

use std::collections::{BTreeSet, HashMap};

use bytes::Bytes;
use iceberg::{
    io::FileIO,
    spec::{
        DataContentType, DataFile, DataFileBuilder, Datum, FormatVersion, Manifest,
        ManifestContentType, ManifestEntry, ManifestFile, ManifestStatus, ManifestWriterBuilder,
        PrimitiveLiteral,
    },
};

use super::{RewriteError, position_delete::FILE_PATH_FIELD_ID};
use crate::mapping::PathMapping;

/// The snapshot id and the two sequence numbers a reader sees for `entry` after
/// inheriting from its manifest list entry (Iceberg spec "Sequence Number
/// Inheritance"; iceberg-rust `ManifestEntry::inherit_data`).
pub fn effective_ids(
    entry: &ManifestEntry,
    manifest: &ManifestFile,
) -> (Option<i64>, Option<i64>, Option<i64>) {
    let inherit = entry.status == ManifestStatus::Added || manifest.sequence_number == 0;
    (
        entry.snapshot_id.or(Some(manifest.added_snapshot_id)),
        entry
            .sequence_number
            .or(inherit.then_some(manifest.sequence_number)),
        entry
            .file_sequence_number
            .or(inherit.then_some(manifest.sequence_number)),
    )
}

/// What a rewritten `DataFile` must look like.
struct Expected {
    path: String,
    size: u64,
    /// `Some` for position deletes: the bounds of `file_path` after rewriting
    /// (`None` inside means the bounds are dropped).
    path_bounds: Option<Option<Datum>>,
    referenced_data_file: Option<String>,
}

fn string_datum(datum: &Datum) -> Option<&str> {
    match datum.literal() {
        PrimitiveLiteral::String(value) => Some(value),
        _ => None,
    }
}

fn expected(
    file: &DataFile,
    status: ManifestStatus,
    mapping: &PathMapping,
    position_delete_sizes: &HashMap<String, u64>,
) -> Result<Expected, RewriteError> {
    let path = mapping
        .map(file.file_path())
        .ok_or_else(|| RewriteError::Unmapped(file.file_path().to_owned()))?;
    if file.content_type() != DataContentType::PositionDeletes {
        return Ok(Expected {
            path,
            size: file.file_size_in_bytes(),
            path_bounds: None,
            referenced_data_file: file.referenced_data_file(),
        });
    }
    // DELETED entries are tombstones: their files are not copied, so they keep the
    // source size. Live entries must have been rewritten first.
    let size = match position_delete_sizes.get(file.file_path()) {
        Some(size) => *size,
        None if status == ManifestStatus::Deleted => file.file_size_in_bytes(),
        None => {
            return Err(RewriteError::Invalid(format!(
                "no rewritten size for position delete file {}",
                file.file_path()
            )));
        }
    };
    // Iceberg Java `ContentFileUtil.replacePathBounds`: equal bounds are mapped,
    // anything else is dropped.
    let lower = file.lower_bounds().get(&FILE_PATH_FIELD_ID);
    let upper = file.upper_bounds().get(&FILE_PATH_FIELD_ID);
    let path_bounds = match (lower, upper) {
        (Some(lower), Some(upper)) if lower == upper => string_datum(lower)
            .and_then(|value| mapping.map(value))
            .map(Datum::string),
        _ => None,
    };
    // D8 point 2: unlike Java 1.12, map `referenced_data_file` of v2 position deletes too.
    let referenced_data_file = file
        .referenced_data_file()
        .map(|path| mapping.map(&path).unwrap_or(path));
    Ok(Expected {
        path,
        size,
        path_bounds: Some(path_bounds),
        referenced_data_file,
    })
}

fn rewrite_data_file(
    file: &DataFile,
    expected: &Expected,
    spec_id: i32,
) -> Result<DataFile, RewriteError> {
    let mut lower_bounds = file.lower_bounds().clone();
    let mut upper_bounds = file.upper_bounds().clone();
    if let Some(bounds) = &expected.path_bounds {
        lower_bounds.remove(&FILE_PATH_FIELD_ID);
        upper_bounds.remove(&FILE_PATH_FIELD_ID);
        if let Some(bound) = bounds {
            lower_bounds.insert(FILE_PATH_FIELD_ID, bound.clone());
            upper_bounds.insert(FILE_PATH_FIELD_ID, bound.clone());
        }
    }
    let mut builder = DataFileBuilder::default();
    builder
        .content(file.content_type())
        .file_path(expected.path.clone())
        .file_format(file.file_format())
        .partition(file.partition().clone())
        .record_count(file.record_count())
        .file_size_in_bytes(expected.size)
        .column_sizes(file.column_sizes().clone())
        .value_counts(file.value_counts().clone())
        .null_value_counts(file.null_value_counts().clone())
        .nan_value_counts(file.nan_value_counts().clone())
        .lower_bounds(lower_bounds)
        .upper_bounds(upper_bounds)
        .key_metadata(file.key_metadata().map(<[u8]>::to_vec))
        .split_offsets(file.split_offsets().map(<[i64]>::to_vec))
        .equality_ids(file.equality_ids())
        .first_row_id(file.first_row_id())
        .partition_spec_id(spec_id)
        .referenced_data_file(expected.referenced_data_file.clone())
        .content_offset(file.content_offset())
        .content_size_in_bytes(file.content_size_in_bytes());
    if let Some(sort_order_id) = file.sort_order_id() {
        builder.sort_order_id(sort_order_id);
    }
    builder
        .build()
        .map_err(|error| RewriteError::Invalid(format!("data file {}: {error}", file.file_path())))
}

/// Rewrite the manifest `source` (listed in the source manifest list as
/// `source_entry`) to `target_path`, mapping every file path. Position delete
/// entries get their rewritten sizes from `position_delete_sizes` (keyed by source
/// path). Returns the bytes of the new manifest.
pub async fn rewrite_manifest(
    source: &[u8],
    source_entry: &ManifestFile,
    target_path: &str,
    mapping: &PathMapping,
    position_delete_sizes: &HashMap<String, u64>,
) -> Result<Bytes, RewriteError> {
    let manifest = Manifest::parse_avro(source)?;
    let (entries, metadata) = manifest.into_parts();
    let version = *metadata.format_version();
    if version == FormatVersion::V3 {
        return Err(RewriteError::Unsupported("format-v3".into()));
    }
    // `add_file` and `add_delete_file` take the snapshot id from the writer, so all
    // ADDED and DELETED entries of a manifest must share one (as Iceberg writers do).
    let writer_snapshots: BTreeSet<Option<i64>> = entries
        .iter()
        .filter(|entry| entry.status != ManifestStatus::Existing)
        .map(|entry| effective_ids(entry, source_entry).0)
        .collect();
    let writer_snapshot = match writer_snapshots.len() {
        0 => Some(source_entry.added_snapshot_id),
        1 => writer_snapshots.into_iter().next().flatten(),
        _ => {
            return Err(RewriteError::Unsupported(format!(
                "manifest {} has ADDED/DELETED entries of several snapshots",
                source_entry.manifest_path
            )));
        }
    };

    let io = FileIO::new_with_memory();
    let output = io.new_output(target_path)?;
    let spec_id = metadata.partition_spec().spec_id();
    let builder = ManifestWriterBuilder::new(
        output,
        writer_snapshot,
        metadata.schema().clone(),
        metadata.partition_spec().clone(),
    );
    let mut writer = match (version, *metadata.content()) {
        (FormatVersion::V1, _) => builder.build_v1(),
        (_, ManifestContentType::Data) => builder.build_v2_data(),
        (_, ManifestContentType::Deletes) => builder.build_v2_deletes(),
    };
    let missing = |what: &str, entry: &ManifestEntry| {
        RewriteError::Invalid(format!(
            "manifest {}: {:?} entry {} has no {what}",
            source_entry.manifest_path,
            entry.status,
            entry.file_path()
        ))
    };
    for entry in &entries {
        let expected = expected(
            &entry.data_file,
            entry.status,
            mapping,
            position_delete_sizes,
        )?;
        let file = rewrite_data_file(&entry.data_file, &expected, spec_id)?;
        let (snapshot, sequence, file_sequence) = effective_ids(entry, source_entry);
        match entry.status {
            ManifestStatus::Added => {
                writer.add_file(file, entry.sequence_number.unwrap_or(-1))?;
            }
            ManifestStatus::Existing => writer.add_existing_file(
                file,
                snapshot.ok_or_else(|| missing("snapshot id", entry))?,
                sequence.ok_or_else(|| missing("data sequence number", entry))?,
                Some(file_sequence.ok_or_else(|| missing("file sequence number", entry))?),
            )?,
            ManifestStatus::Deleted => writer.add_delete_file(
                file,
                sequence.ok_or_else(|| missing("data sequence number", entry))?,
                Some(file_sequence.ok_or_else(|| missing("file sequence number", entry))?),
            )?,
        }
    }
    writer.write_manifest_file().await?;
    Ok(io.new_input(target_path)?.read().await?)
}

/// The raw `schema-id` header key of a manifest, if present.
///
/// Workaround for iceberg-rust 0.11 defaulting a missing key to 0
/// (<https://github.com/apache/iceberg-rust/issues/3636>, fixed by
/// <https://github.com/apache/iceberg-rust/pull/3635>, not in 0.11.0). Once rdl uses an
/// iceberg-rust release that contains #3635, delete this function (and the direct
/// `apache-avro` dependency) and compare `ManifestMetadata::schema_id()` directly.
fn header_schema_id(manifest: &[u8]) -> Result<Option<i32>, RewriteError> {
    let reader = apache_avro::Reader::new(manifest)
        .map_err(|error| RewriteError::Invalid(format!("manifest header: {error}")))?;
    reader
        .user_metadata()
        .get("schema-id")
        .map(|value| {
            String::from_utf8_lossy(value)
                .trim()
                .parse()
                .map_err(|error| {
                    RewriteError::Invalid(format!("manifest header schema-id: {error}"))
                })
        })
        .transpose()
}

/// Read back a rewritten manifest and compare it entry by entry with the source
/// (D8 "正确性检查"): status, effective snapshot id and sequence numbers, record
/// count, partition, metrics and the other fields must be equal; the path must be the
/// mapped path; position deletes must have their rewritten size, mapped `file_path`
/// bounds and `referenced_data_file`.
pub fn check_manifest(
    source: &[u8],
    target: &[u8],
    source_entry: &ManifestFile,
    mapping: &PathMapping,
    position_delete_sizes: &HashMap<String, u64>,
) -> Result<(), RewriteError> {
    let source_bytes = source;
    let source = Manifest::parse_avro(source)?;
    let target = Manifest::parse_avro(target).map_err(|error| {
        RewriteError::Check(format!("rewritten manifest does not parse: {error}"))
    })?;
    let name = &source_entry.manifest_path;
    let fail = |what: String| Err(RewriteError::Check(format!("manifest {name}: {what}")));
    let (sm, tm) = (source.metadata(), target.metadata());
    if sm.format_version() != tm.format_version() || sm.content() != tm.content() {
        return fail(format!(
            "format version or content differs: {:?}/{:?} != {:?}/{:?}",
            sm.format_version(),
            sm.content(),
            tm.format_version(),
            tm.content()
        ));
    }
    // Iceberg Java and PyIceberg do not write the `schema-id` header key; iceberg-rust
    // 0.11 then reports 0 while its writer always writes the id of the embedded schema.
    // Read the source id as upstream does since apache/iceberg-rust#3635: the key when
    // present, otherwise the embedded schema's id. The embedded schemas are compared
    // below in full.
    let source_schema_id = header_schema_id(source_bytes)?.unwrap_or(sm.schema().schema_id());
    if source_schema_id != tm.schema_id() {
        return fail(format!(
            "schema id {} != {}",
            source_schema_id,
            tm.schema_id()
        ));
    }
    if sm.schema() != tm.schema() {
        return fail(format!(
            "schema differs:
  source {:?}
  rewritten {:?}",
            sm.schema(),
            tm.schema()
        ));
    }
    if sm.partition_spec() != tm.partition_spec() {
        return fail(format!(
            "partition spec differs:
  source {:?}
  rewritten {:?}",
            sm.partition_spec(),
            tm.partition_spec()
        ));
    }
    if source.entries().len() != target.entries().len() {
        return fail(format!(
            "{} entries, rewritten {}",
            source.entries().len(),
            target.entries().len()
        ));
    }
    for (index, (s, t)) in source.entries().iter().zip(target.entries()).enumerate() {
        let at = format!("entry {index} ({})", s.file_path());
        if s.status != t.status {
            return fail(format!("{at}: status {:?} != {:?}", s.status, t.status));
        }
        let (source_ids, target_ids) = (
            effective_ids(s, source_entry),
            effective_ids(t, source_entry),
        );
        if source_ids != target_ids {
            return fail(format!(
                "{at}: snapshot id / sequence numbers {source_ids:?} != {target_ids:?}"
            ));
        }
        let expected = expected(&s.data_file, s.status, mapping, position_delete_sizes)?;
        let (sf, tf) = (&s.data_file, &t.data_file);
        if tf.file_path() != expected.path {
            return fail(format!(
                "{at}: path {} != {}",
                tf.file_path(),
                expected.path
            ));
        }
        if tf.file_size_in_bytes() != expected.size {
            return fail(format!(
                "{at}: size {} != {}",
                tf.file_size_in_bytes(),
                expected.size
            ));
        }
        let mut lower = sf.lower_bounds().clone();
        let mut upper = sf.upper_bounds().clone();
        if let Some(bounds) = &expected.path_bounds {
            lower.remove(&FILE_PATH_FIELD_ID);
            upper.remove(&FILE_PATH_FIELD_ID);
            if let Some(bound) = bounds {
                lower.insert(FILE_PATH_FIELD_ID, bound.clone());
                upper.insert(FILE_PATH_FIELD_ID, bound.clone());
            }
        }
        let same = sf.content_type() == tf.content_type()
            && sf.file_format() == tf.file_format()
            && sf.partition() == tf.partition()
            && sf.record_count() == tf.record_count()
            && sf.column_sizes() == tf.column_sizes()
            && sf.value_counts() == tf.value_counts()
            && sf.null_value_counts() == tf.null_value_counts()
            && sf.nan_value_counts() == tf.nan_value_counts()
            && &lower == tf.lower_bounds()
            && &upper == tf.upper_bounds()
            && sf.key_metadata() == tf.key_metadata()
            && sf.split_offsets() == tf.split_offsets()
            && sf.equality_ids() == tf.equality_ids()
            && sf.sort_order_id() == tf.sort_order_id()
            && sf.first_row_id() == tf.first_row_id()
            && expected.referenced_data_file == tf.referenced_data_file()
            && sf.content_offset() == tf.content_offset()
            && sf.content_size_in_bytes() == tf.content_size_in_bytes();
        if !same {
            return fail(format!(
                "{at}: partition, metrics or other file fields differ:\n  source {sf:?}\n  rewritten {tf:?}"
            ));
        }
    }
    Ok(())
}
