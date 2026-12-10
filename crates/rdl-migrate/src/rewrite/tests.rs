//! Unit tests of the rewriters (T31 step 5), plus a small Iceberg table fixture that
//! `crate::tests` uses for plan/run tests with path mappings.

use std::{collections::HashMap, sync::Arc};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema};
use bytes::Bytes;
use iceberg::{
    io::FileIO,
    spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, FormatVersion, Literal,
        Manifest, ManifestFile, ManifestList, ManifestListWriter, ManifestStatus,
        ManifestWriterBuilder, NestedField, PartitionSpec, PrimitiveType, Schema, Struct,
        TableMetadata, Transform, Type,
    },
};
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use serde_json::{Value, json};

use super::{
    RewriteError,
    manifest::{check_manifest, effective_ids, rewrite_manifest},
    manifest_list::{SnapshotIds, check_manifest_list, rewrite_manifest_list},
    metadata_json::{PATH_PROPERTIES, rewrite_metadata_json},
    position_delete::{FILE_PATH_FIELD_ID, column_compressions, rewrite_position_delete},
};
use crate::{mapping::PathMapping, plan::PrefixMapping};

pub(crate) const SRC: &str = "s3://lake/w";
pub(crate) const DST: &str = "s3://lake2/m";
pub(crate) const UUID: &str = "0f1e2d3c-4b5a-4968-8776-655443322110";

pub(crate) fn rule(source: &str, target: &str) -> PrefixMapping {
    PrefixMapping {
        source: source.into(),
        target: target.into(),
    }
}

fn mapping() -> PathMapping {
    PathMapping::new(&[rule(SRC, DST)])
}

fn mapped(path: &str) -> String {
    mapping().map(path).unwrap()
}

pub(crate) fn schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "part", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .unwrap()
}

pub(crate) fn spec(schema: &Schema) -> PartitionSpec {
    PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .add_partition_field("part", "part", Transform::Identity)
        .unwrap()
        .build()
        .unwrap()
}

/// A data file with partition `part`, metrics and bounds on `id`.
pub(crate) fn data_file(path: &str, size: u64, part: i32) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.to_owned())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::from_iter([Some(Literal::int(part))]))
        .record_count(3)
        .file_size_in_bytes(size)
        .column_sizes(HashMap::from([(1, 40), (2, 12)]))
        .value_counts(HashMap::from([(1, 3), (2, 3)]))
        .null_value_counts(HashMap::from([(1, 0), (2, 0)]))
        .lower_bounds(HashMap::from([(1, Datum::long(1)), (2, Datum::int(part))]))
        .upper_bounds(HashMap::from([(1, Datum::long(3)), (2, Datum::int(part))]))
        .split_offsets(Some(vec![4]))
        .sort_order_id(0)
        .partition_spec_id(0)
        .build()
        .unwrap()
}

/// A position delete entry. `bounds` are the `file_path` lower and upper bounds.
pub(crate) fn delete_file(
    path: &str,
    size: u64,
    part: i32,
    bounds: (&str, &str),
    referenced: Option<&str>,
) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(path.to_owned())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::from_iter([Some(Literal::int(part))]))
        .record_count(1)
        .file_size_in_bytes(size)
        .lower_bounds(HashMap::from([
            (FILE_PATH_FIELD_ID, Datum::string(bounds.0)),
            (FILE_PATH_FIELD_ID - 1, Datum::long(0)),
        ]))
        .upper_bounds(HashMap::from([
            (FILE_PATH_FIELD_ID, Datum::string(bounds.1)),
            (FILE_PATH_FIELD_ID - 1, Datum::long(5)),
        ]))
        .referenced_data_file(referenced.map(str::to_owned))
        .partition_spec_id(0)
        .build()
        .unwrap()
}

/// Write a v2 (or v1) manifest with the given entries `(status, file, snapshot,
/// data seq, file seq)`. Returns its bytes and manifest-list entry with `sequence`.
pub(crate) async fn write_manifest(
    path: &str,
    version: FormatVersion,
    deletes: bool,
    snapshot: i64,
    sequence: i64,
    entries: Vec<(ManifestStatus, DataFile, i64, i64, i64)>,
) -> (Bytes, ManifestFile) {
    let io = FileIO::new_with_memory();
    let schema = Arc::new(schema());
    let builder = ManifestWriterBuilder::new(
        io.new_output(path).unwrap(),
        Some(snapshot),
        schema.clone(),
        spec(&schema),
    );
    let mut writer = match (version, deletes) {
        (FormatVersion::V1, _) => builder.build_v1(),
        (_, false) => builder.build_v2_data(),
        (_, true) => builder.build_v2_deletes(),
    };
    for (status, file, snapshot_id, data_seq, file_seq) in entries {
        match status {
            ManifestStatus::Added => writer.add_file(file, data_seq).unwrap(),
            ManifestStatus::Existing => writer
                .add_existing_file(file, snapshot_id, data_seq, Some(file_seq))
                .unwrap(),
            ManifestStatus::Deleted => writer
                .add_delete_file(file, data_seq, Some(file_seq))
                .unwrap(),
        }
    }
    let mut entry = writer.write_manifest_file().await.unwrap();
    entry.sequence_number = sequence;
    if entry.min_sequence_number < 0 {
        entry.min_sequence_number = sequence;
    }
    let bytes = io.new_input(path).unwrap().read().await.unwrap();
    (bytes, entry)
}

pub(crate) async fn write_manifest_list(
    path: &str,
    version: FormatVersion,
    ids: SnapshotIds,
    manifests: Vec<ManifestFile>,
) -> Bytes {
    let io = FileIO::new_with_memory();
    let output = io.new_output(path).unwrap().writer().await.unwrap();
    let mut writer = match version {
        FormatVersion::V1 => {
            ManifestListWriter::v1(output, ids.snapshot_id, ids.parent_snapshot_id)
        }
        _ => ManifestListWriter::v2(
            output,
            ids.snapshot_id,
            ids.parent_snapshot_id,
            ids.sequence_number,
        ),
    };
    writer.add_manifests(manifests.into_iter()).unwrap();
    writer.close().await.unwrap();
    io.new_input(path).unwrap().read().await.unwrap()
}

fn field(name: &str, data_type: DataType, nullable: bool, id: i32) -> Field {
    Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
        "PARQUET:field_id".to_owned(),
        id.to_string(),
    )]))
}

fn row_type() -> DataType {
    DataType::Struct(Fields::from(vec![field("id", DataType::Int64, true, 1)]))
}

/// A position delete Parquet file (ZSTD, Iceberg field ids). With `row`, a `row`
/// column is present; `row_values` gives its (nullable) `id` per row, and `None`
/// makes the whole struct null.
pub(crate) fn position_delete_parquet(rows: &[(&str, i64)], row: Option<&[Option<i64>]>) -> Bytes {
    let mut fields = vec![
        field("file_path", DataType::Utf8, false, FILE_PATH_FIELD_ID),
        field("pos", DataType::Int64, false, FILE_PATH_FIELD_ID - 1),
    ];
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(path, _)| *path),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|(_, pos)| *pos),
        )),
    ];
    if let Some(values) = row {
        fields.push(field("row", row_type(), true, FILE_PATH_FIELD_ID - 2));
        let ids: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        let nulls = values.iter().map(Option::is_some).collect::<Vec<_>>();
        let DataType::Struct(row_fields) = row_type() else {
            unreachable!()
        };
        columns.push(Arc::new(
            StructArray::try_new(row_fields, vec![ids], Some(nulls.into())).unwrap(),
        ));
    }
    let schema = Arc::new(ArrowSchema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    Bytes::from(writer.into_inner().unwrap())
}

fn read_rows(bytes: Bytes) -> Vec<(String, i64)> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap();
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let paths = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let positions = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for index in 0..batch.num_rows() {
            rows.push((paths.value(index).to_owned(), positions.value(index)));
        }
    }
    rows
}

/// A v2 metadata.json value under `root` with two snapshots, a tag, statistics,
/// partition statistics, path properties and an unknown field.
pub(crate) fn metadata_value(root: &str, log: &[&str], properties: Value) -> Value {
    json!({
        "format-version": 2,
        "table-uuid": UUID,
        "location": root,
        "last-sequence-number": 2,
        "last-updated-ms": 1_700_000_000_002i64,
        "last-column-id": 2,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "part", "required": false, "type": "int"}]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": [
            {"source-id": 2, "field-id": 1000, "name": "part", "transform": "identity"}]}],
        "last-partition-id": 1000,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": properties,
        "current-snapshot-id": 2,
        "refs": {"main": {"snapshot-id": 2, "type": "branch"},
                 "t1": {"snapshot-id": 1, "type": "tag"}},
        "snapshots": [
            {"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1_700_000_000_001i64,
             "manifest-list": format!("{root}/metadata/snap-1.avro"),
             "summary": {"operation": "append"}, "schema-id": 0},
            {"snapshot-id": 2, "parent-snapshot-id": 1, "sequence-number": 2,
             "timestamp-ms": 1_700_000_000_002i64,
             "manifest-list": format!("{root}/metadata/snap-2.avro"),
             "summary": {"operation": "overwrite"}, "schema-id": 0}],
        "snapshot-log": [{"snapshot-id": 1, "timestamp-ms": 1_700_000_000_001i64},
                         {"snapshot-id": 2, "timestamp-ms": 1_700_000_000_002i64}],
        "metadata-log": log.iter().enumerate()
            .map(|(i, file)| json!({"metadata-file": file, "timestamp-ms": i as i64 + 1}))
            .collect::<Vec<_>>(),
        "statistics": [{"snapshot-id": 2, "statistics-path": format!("{root}/metadata/stats-2.puffin"),
            "file-size-in-bytes": 7, "file-footer-size-in-bytes": 3, "blob-metadata": []}],
        "partition-statistics": [{"snapshot-id": 2,
            "statistics-path": format!("{root}/metadata/partition-stats-2.parquet"),
            "file-size-in-bytes": 9}],
        "x-unknown-field": {"kept": [1, 2, {"as": "is"}]},
    })
}

#[test]
fn metadata_json_rewrites_every_d8_field_and_keeps_the_rest() {
    let root = format!("{SRC}/mig.db/t");
    let log = [
        format!("{root}/metadata/00000-a.metadata.json"),
        format!("{root}/metadata/00001-b.metadata.json"),
    ];
    let properties: serde_json::Map<String, Value> = PATH_PROPERTIES
        .iter()
        .map(|key| ((*key).to_owned(), json!(format!("{root}/{key}"))))
        .chain([(
            "owner".to_owned(),
            json!(format!("{root}/not-a-path-property")),
        )])
        .collect();
    let source = metadata_value(
        &root,
        &[log[0].as_str(), log[1].as_str()],
        Value::Object(properties),
    );
    let bytes = serde_json::to_vec(&source).unwrap();
    let rewritten: Value =
        serde_json::from_slice(&rewrite_metadata_json(&bytes, &mapping()).unwrap()).unwrap();

    let target_root = mapped(&root);
    assert_eq!(rewritten["location"], json!(target_root));
    for (index, snapshot) in rewritten["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
    {
        assert_eq!(
            snapshot["manifest-list"],
            json!(format!("{target_root}/metadata/snap-{}.avro", index + 1))
        );
    }
    for (index, entry) in rewritten["metadata-log"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
    {
        assert_eq!(entry["metadata-file"], json!(mapped(&log[index])));
    }
    assert_eq!(
        rewritten["statistics"][0]["statistics-path"],
        json!(format!("{target_root}/metadata/stats-2.puffin"))
    );
    assert_eq!(
        rewritten["partition-statistics"][0]["statistics-path"],
        json!(format!("{target_root}/metadata/partition-stats-2.parquet"))
    );
    for key in PATH_PROPERTIES {
        assert_eq!(
            rewritten["properties"][key],
            json!(format!("{target_root}/{key}"))
        );
    }
    // Not a path property: unchanged.
    assert_eq!(
        rewritten["properties"]["owner"],
        source["properties"]["owner"]
    );
    // Everything else is identical, including the unknown field.
    let mut expected = source.clone();
    for key in [
        "location",
        "snapshots",
        "metadata-log",
        "statistics",
        "partition-statistics",
        "properties",
    ] {
        expected[key] = rewritten[key].clone();
    }
    assert_eq!(rewritten, expected);
    assert_eq!(rewritten["x-unknown-field"], source["x-unknown-field"]);
    for key in [
        "table-uuid",
        "last-sequence-number",
        "schemas",
        "partition-specs",
        "sort-orders",
        "refs",
        "snapshot-log",
        "current-snapshot-id",
    ] {
        assert_eq!(rewritten[key], source[key], "{key}");
    }
    for (source, target) in source["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .zip(rewritten["snapshots"].as_array().unwrap())
    {
        for key in [
            "snapshot-id",
            "parent-snapshot-id",
            "sequence-number",
            "timestamp-ms",
            "summary",
            "schema-id",
        ] {
            assert_eq!(source[key], target[key], "{key}");
        }
    }
    let _: TableMetadata = serde_json::from_value(rewritten).unwrap();
}

#[test]
fn metadata_json_keeps_gzip_and_rejects_unmapped_paths() {
    let root = format!("{SRC}/mig.db/t");
    let source = serde_json::to_vec(&metadata_value(&root, &[], json!({}))).unwrap();
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut gz, &source).unwrap();
    let gz = gz.finish().unwrap();
    let rewritten = rewrite_metadata_json(&gz, &mapping()).unwrap();
    assert_eq!(&rewritten[..2], &[0x1F, 0x8B]);
    let metadata = crate::inventory::metadata_from_bytes(&rewritten).unwrap();
    assert_eq!(metadata.location(), mapped(&root));

    let mut outside = metadata_value(&root, &[], json!({}));
    outside["statistics"][0]["statistics-path"] = json!("s3://elsewhere/stats.puffin");
    assert_eq!(
        rewrite_metadata_json(&serde_json::to_vec(&outside).unwrap(), &mapping()),
        Err(RewriteError::Unmapped("s3://elsewhere/stats.puffin".into()))
    );
}

#[tokio::test]
async fn manifest_rewrite_keeps_status_ids_sequences_partitions_and_metrics() {
    let root = format!("{SRC}/mig.db/t");
    let (source, entry) = write_manifest(
        &format!("{root}/metadata/m1.avro"),
        FormatVersion::V2,
        false,
        30,
        3,
        vec![
            (
                ManifestStatus::Added,
                data_file(&format!("{root}/data/a.parquet"), 100, 1),
                30,
                3,
                3,
            ),
            (
                ManifestStatus::Existing,
                data_file(&format!("{root}/data/b.parquet"), 200, 2),
                10,
                1,
                1,
            ),
            (
                ManifestStatus::Deleted,
                data_file(&format!("{root}/data/c.parquet"), 300, 3),
                30,
                2,
                2,
            ),
        ],
    )
    .await;
    let target_path = mapped(&format!("{root}/metadata/m1.avro"));
    let sizes = HashMap::new();
    let rewritten = rewrite_manifest(&source, &entry, &target_path, &mapping(), &sizes)
        .await
        .unwrap();
    check_manifest(&source, &rewritten, &entry, &mapping(), &sizes).unwrap();

    let before = Manifest::parse_avro(&source).unwrap();
    let after = Manifest::parse_avro(&rewritten).unwrap();
    assert_eq!(after.entries().len(), 3);
    let statuses: Vec<_> = after.entries().iter().map(|e| e.status).collect();
    assert_eq!(
        statuses,
        [
            ManifestStatus::Added,
            ManifestStatus::Existing,
            ManifestStatus::Deleted
        ]
    );
    for (s, t) in before.entries().iter().zip(after.entries()) {
        assert_eq!(effective_ids(s, &entry), effective_ids(t, &entry));
        assert_eq!(t.file_path(), mapped(s.file_path()));
        let (sf, tf) = (s.data_file(), t.data_file());
        assert_eq!(sf.partition(), tf.partition());
        assert_eq!(sf.record_count(), tf.record_count());
        assert_eq!(sf.file_size_in_bytes(), tf.file_size_in_bytes());
        assert_eq!(sf.column_sizes(), tf.column_sizes());
        assert_eq!(sf.value_counts(), tf.value_counts());
        assert_eq!(sf.null_value_counts(), tf.null_value_counts());
        assert_eq!(sf.lower_bounds(), tf.lower_bounds());
        assert_eq!(sf.upper_bounds(), tf.upper_bounds());
        assert_eq!(sf.split_offsets(), tf.split_offsets());
        assert_eq!(sf.sort_order_id(), tf.sort_order_id());
    }
    let existing = &after.entries()[1];
    assert_eq!(
        (
            existing.snapshot_id,
            existing.sequence_number,
            existing.file_sequence_number
        ),
        (Some(10), Some(1), Some(1))
    );
    let deleted = &after.entries()[2];
    assert_eq!(
        (
            deleted.snapshot_id,
            deleted.sequence_number,
            deleted.file_sequence_number
        ),
        (Some(30), Some(2), Some(2))
    );
    assert_eq!(after.metadata().schema(), before.metadata().schema());
    assert_eq!(
        after.metadata().partition_spec(),
        before.metadata().partition_spec()
    );

    // The check catches a manifest that does not match its source.
    let (other, _) = write_manifest(
        &format!("{root}/metadata/m2.avro"),
        FormatVersion::V2,
        false,
        30,
        3,
        vec![(
            ManifestStatus::Added,
            data_file(&format!("{root}/data/a.parquet"), 100, 1),
            30,
            3,
            3,
        )],
    )
    .await;
    assert!(matches!(
        check_manifest(&source, &other, &entry, &mapping(), &sizes),
        Err(RewriteError::Check(_))
    ));
    assert!(matches!(
        check_manifest(&source, &source, &entry, &mapping(), &sizes),
        Err(RewriteError::Check(_))
    ));
}

#[tokio::test]
async fn v1_manifest_with_existing_entries_round_trips() {
    let root = format!("{SRC}/mig.db/v1");
    let (source, mut entry) = write_manifest(
        &format!("{root}/metadata/m1.avro"),
        FormatVersion::V1,
        false,
        20,
        0,
        vec![
            (
                ManifestStatus::Existing,
                data_file(&format!("{root}/data/a.parquet"), 100, 1),
                10,
                0,
                0,
            ),
            (
                ManifestStatus::Added,
                data_file(&format!("{root}/data/b.parquet"), 200, 2),
                20,
                0,
                0,
            ),
        ],
    )
    .await;
    entry.min_sequence_number = 0;
    let target = mapped(&format!("{root}/metadata/m1.avro"));
    let rewritten = rewrite_manifest(&source, &entry, &target, &mapping(), &HashMap::new())
        .await
        .unwrap();
    check_manifest(&source, &rewritten, &entry, &mapping(), &HashMap::new()).unwrap();
    let after = Manifest::parse_avro(&rewritten).unwrap();
    assert_eq!(*after.metadata().format_version(), FormatVersion::V1);
    assert_eq!(after.entries()[0].status, ManifestStatus::Existing);
    assert_eq!(after.entries()[0].snapshot_id, Some(10));
}

#[tokio::test]
async fn position_delete_entries_get_new_sizes_bounds_and_referenced_file() {
    let root = format!("{SRC}/mig.db/t");
    let a = format!("{root}/data/a.parquet");
    let b = format!("{root}/data/b.parquet");
    let equal = format!("{root}/data/d-equal.parquet");
    let unequal = format!("{root}/data/d-unequal.parquet");
    let dropped = format!("{root}/data/d-dropped.parquet");
    let (source, entry) = write_manifest(
        &format!("{root}/metadata/d1.avro"),
        FormatVersion::V2,
        true,
        40,
        4,
        vec![
            (
                ManifestStatus::Added,
                delete_file(&equal, 500, 1, (&a, &a), Some(&a)),
                40,
                4,
                4,
            ),
            (
                ManifestStatus::Added,
                delete_file(&unequal, 600, 1, (&a, &b), None),
                40,
                4,
                4,
            ),
            // A tombstone: its file is not copied, so it keeps its source size.
            (
                ManifestStatus::Deleted,
                delete_file(&dropped, 700, 1, (&b, &b), Some(&b)),
                40,
                3,
                3,
            ),
        ],
    )
    .await;
    let sizes = HashMap::from([(equal.clone(), 501), (unequal.clone(), 602)]);
    let target = mapped(&format!("{root}/metadata/d1.avro"));
    let rewritten = rewrite_manifest(&source, &entry, &target, &mapping(), &sizes)
        .await
        .unwrap();
    check_manifest(&source, &rewritten, &entry, &mapping(), &sizes).unwrap();
    let after = Manifest::parse_avro(&rewritten).unwrap();
    let files: Vec<&DataFile> = after.entries().iter().map(|e| e.data_file()).collect();

    // Equal bounds: mapped; referenced_data_file: mapped; new size.
    assert_eq!(files[0].file_size_in_bytes(), 501);
    assert_eq!(
        files[0].lower_bounds()[&FILE_PATH_FIELD_ID],
        Datum::string(mapped(&a))
    );
    assert_eq!(
        files[0].upper_bounds()[&FILE_PATH_FIELD_ID],
        Datum::string(mapped(&a))
    );
    assert_eq!(files[0].referenced_data_file(), Some(mapped(&a)));
    // `pos` bounds are kept.
    assert_eq!(
        files[0].lower_bounds()[&(FILE_PATH_FIELD_ID - 1)],
        Datum::long(0)
    );
    // Unequal bounds: dropped; no referenced_data_file stays none.
    assert_eq!(files[1].file_size_in_bytes(), 602);
    assert!(!files[1].lower_bounds().contains_key(&FILE_PATH_FIELD_ID));
    assert!(!files[1].upper_bounds().contains_key(&FILE_PATH_FIELD_ID));
    assert_eq!(
        files[1].upper_bounds()[&(FILE_PATH_FIELD_ID - 1)],
        Datum::long(5)
    );
    assert_eq!(files[1].referenced_data_file(), None);
    // Tombstone.
    assert_eq!(files[2].file_size_in_bytes(), 700);
    assert_eq!(files[2].referenced_data_file(), Some(mapped(&b)));

    // A live position delete without a rewritten size cannot be written.
    assert!(
        rewrite_manifest(&source, &entry, &target, &mapping(), &HashMap::new())
            .await
            .is_err()
    );
    // A size that does not match the rewritten file fails the check.
    let wrong = HashMap::from([(equal, 999), (unequal, 602)]);
    assert!(matches!(
        check_manifest(&source, &rewritten, &entry, &mapping(), &wrong),
        Err(RewriteError::Check(_))
    ));
}

#[test]
fn position_delete_file_keeps_order_field_ids_and_compression() {
    let root = format!("{SRC}/mig.db/t");
    let rows = [
        (format!("{root}/data/b.parquet"), 7),
        (format!("{root}/data/a.parquet"), 2),
        (format!("{root}/data/a.parquet"), 1),
    ];
    let borrowed: Vec<(&str, i64)> = rows.iter().map(|(p, n)| (p.as_str(), *n)).collect();
    let source = position_delete_parquet(&borrowed, Some(&[None, None, None]));
    let rewritten = Bytes::from(rewrite_position_delete(source.clone(), &mapping()).unwrap());
    let expected: Vec<(String, i64)> = rows.iter().map(|(p, n)| (mapped(p), *n)).collect();
    assert_eq!(read_rows(rewritten.clone()), expected);

    let ids = |bytes: Bytes| {
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        builder
            .parquet_schema()
            .root_schema()
            .get_fields()
            .iter()
            .map(|field| (field.name().to_owned(), field.get_basic_info().id()))
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(rewritten.clone()), ids(source.clone()));
    assert_eq!(
        ids(rewritten.clone())[0],
        ("file_path".to_owned(), FILE_PATH_FIELD_ID)
    );
    let compressions = column_compressions(rewritten).unwrap();
    assert_eq!(compressions, column_compressions(source).unwrap());
    assert!(
        compressions
            .iter()
            .all(|(_, codec)| codec.starts_with("ZSTD"))
    );
}

#[test]
fn position_delete_with_row_data_or_unmapped_path_fails() {
    let root = format!("{SRC}/mig.db/t");
    let a = format!("{root}/data/a.parquet");
    let with_row =
        position_delete_parquet(&[(a.as_str(), 0), (a.as_str(), 1)], Some(&[None, Some(5)]));
    assert_eq!(
        rewrite_position_delete(with_row, &mapping()),
        Err(RewriteError::Unsupported("pos-delete-row-data".into()))
    );
    let outside = position_delete_parquet(&[("s3://elsewhere/x.parquet", 0)], None);
    assert_eq!(
        rewrite_position_delete(outside, &mapping()),
        Err(RewriteError::Unmapped("s3://elsewhere/x.parquet".into()))
    );
}

#[tokio::test]
async fn manifest_list_keeps_sequences_and_takes_actual_lengths() {
    let root = format!("{SRC}/mig.db/t");
    let (_, mut m1) = write_manifest(
        &format!("{root}/metadata/m1.avro"),
        FormatVersion::V2,
        false,
        1,
        1,
        vec![(
            ManifestStatus::Added,
            data_file(&format!("{root}/data/a.parquet"), 1, 1),
            1,
            1,
            1,
        )],
    )
    .await;
    m1.min_sequence_number = 1;
    let (_, m2) = write_manifest(
        &format!("{root}/metadata/m2.avro"),
        FormatVersion::V2,
        true,
        2,
        2,
        vec![(
            ManifestStatus::Added,
            delete_file(&format!("{root}/data/d.parquet"), 1, 1, ("x", "x"), None),
            2,
            2,
            2,
        )],
    )
    .await;
    let ids = SnapshotIds {
        snapshot_id: 2,
        parent_snapshot_id: Some(1),
        sequence_number: 2,
    };
    let list_path = format!("{root}/metadata/snap-2.avro");
    let source = write_manifest_list(
        &list_path,
        FormatVersion::V2,
        ids,
        vec![m1.clone(), m2.clone()],
    )
    .await;
    let lengths = HashMap::from([
        (m1.manifest_path.clone(), m1.manifest_length + 11),
        (m2.manifest_path.clone(), m2.manifest_length + 22),
    ]);
    let target = mapped(&list_path);
    let rewritten = rewrite_manifest_list(
        &source,
        FormatVersion::V2,
        ids,
        &target,
        &mapping(),
        &lengths,
    )
    .await
    .unwrap();
    check_manifest_list(&source, &rewritten, FormatVersion::V2, &mapping(), &lengths).unwrap();
    let before = ManifestList::parse_with_version(&source, FormatVersion::V2).unwrap();
    let after = ManifestList::parse_with_version(&rewritten, FormatVersion::V2).unwrap();
    for (s, t) in before.entries().iter().zip(after.entries()) {
        assert_eq!(t.manifest_path, mapped(&s.manifest_path));
        assert_eq!(t.manifest_length, lengths[&s.manifest_path]);
        assert_eq!(t.sequence_number, s.sequence_number);
        assert_eq!(t.min_sequence_number, s.min_sequence_number);
        assert_eq!(t.added_snapshot_id, s.added_snapshot_id);
        assert_eq!(t.content, s.content);
        assert_eq!(t.partitions, s.partitions);
        assert_eq!(
            (
                t.added_files_count,
                t.existing_files_count,
                t.deleted_files_count
            ),
            (
                s.added_files_count,
                s.existing_files_count,
                s.deleted_files_count
            )
        );
    }
    assert_eq!(after.entries()[0].sequence_number, 1);
    assert_eq!(after.entries()[1].sequence_number, 2);

    // The check compares lengths with the actual target lengths it was given.
    let other = HashMap::from([
        (m1.manifest_path.clone(), m1.manifest_length),
        (m2.manifest_path.clone(), m2.manifest_length + 22),
    ]);
    assert!(matches!(
        check_manifest_list(&source, &rewritten, FormatVersion::V2, &mapping(), &other),
        Err(RewriteError::Check(_))
    ));
    // Every manifest needs a target length.
    let missing = HashMap::from([(m1.manifest_path.clone(), 1)]);
    assert!(
        rewrite_manifest_list(
            &source,
            FormatVersion::V2,
            ids,
            &target,
            &mapping(),
            &missing
        )
        .await
        .is_err()
    );
}

/// A manifest like Iceberg Java writes: the same records and header, but no
/// `schema-id` key (test-only re-encoding; the rewriter never encodes Avro itself).
fn without_schema_id_key(manifest: &[u8]) -> Vec<u8> {
    with_schema_id_key(manifest, None)
}

/// Re-encode a manifest with the `schema-id` header key removed (`None`) or replaced.
fn with_schema_id_key(manifest: &[u8], schema_id: Option<&str>) -> Vec<u8> {
    let reader = apache_avro::Reader::new(manifest).unwrap();
    let schema = reader.writer_schema().clone();
    let metadata = reader.user_metadata().clone();
    let records: Vec<_> = reader.map(Result::unwrap).collect();
    let mut writer = apache_avro::Writer::new(&schema, Vec::new());
    for (key, value) in metadata {
        if key != "schema-id" {
            writer.add_user_metadata(key, value).unwrap();
        }
    }
    if let Some(id) = schema_id {
        writer
            .add_user_metadata("schema-id".to_owned(), id.as_bytes())
            .unwrap();
    }
    for record in records {
        writer.append(record).unwrap();
    }
    writer.into_inner().unwrap()
}

#[tokio::test]
async fn manifest_without_schema_id_key_is_checked_against_its_embedded_schema() {
    let root = format!("{SRC}/mig.db/t");
    let evolved = Arc::new(
        Schema::builder()
            .with_schema_id(1)
            .with_fields(schema().as_struct().fields().to_vec())
            .build()
            .unwrap(),
    );
    let io = FileIO::new_with_memory();
    let path = format!("{root}/metadata/m1.avro");
    let mut writer = ManifestWriterBuilder::new(
        io.new_output(&path).unwrap(),
        Some(7),
        evolved.clone(),
        spec(&evolved),
    )
    .build_v2_data();
    writer
        .add_file(data_file(&format!("{root}/data/a.parquet"), 100, 1), 2)
        .unwrap();
    let mut entry = writer.write_manifest_file().await.unwrap();
    entry.sequence_number = 2;
    let written = io.new_input(&path).unwrap().read().await.unwrap();
    let source = without_schema_id_key(&written);
    // iceberg-rust 0.11 reads the missing key as 0 (apache/iceberg-rust#3635).
    let parsed = Manifest::parse_avro(&source).unwrap();
    assert_eq!(parsed.metadata().schema_id(), 0);
    assert_eq!(parsed.metadata().schema().schema_id(), 1);

    let target = mapped(&path);
    let sizes = HashMap::new();
    let rewritten = rewrite_manifest(&source, &entry, &target, &mapping(), &sizes)
        .await
        .unwrap();
    assert_eq!(
        Manifest::parse_avro(&rewritten)
            .unwrap()
            .metadata()
            .schema_id(),
        1
    );
    check_manifest(&source, &rewritten, &entry, &mapping(), &sizes).unwrap();

    // With the key present (as iceberg-rust writes it), it must match exactly.
    let other = rewrite_manifest(&written, &entry, &target, &mapping(), &sizes)
        .await
        .unwrap();
    check_manifest(&written, &other, &entry, &mapping(), &sizes).unwrap();

    // A key that disagrees with the embedded schema still wins: the source says 5,
    // the rewritten manifest says 1, so the check fails.
    let conflicting = with_schema_id_key(&written, Some("5"));
    assert_eq!(
        Manifest::parse_avro(&conflicting)
            .unwrap()
            .metadata()
            .schema_id(),
        5
    );
    let rewritten = rewrite_manifest(&conflicting, &entry, &target, &mapping(), &sizes)
        .await
        .unwrap();
    let error = check_manifest(&conflicting, &rewritten, &entry, &mapping(), &sizes).unwrap_err();
    assert!(
        matches!(&error, RewriteError::Check(message) if message.contains("schema id 5 != 1")),
        "{error:?}"
    );
}
