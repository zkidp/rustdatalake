//! `--level metadata` comparison over hand-built source / mapped-target pairs.
//!
//! T28 has no real non-identity mapping (T31 adds rewriting), so these pairs are
//! constructed: a source table under `s3://src/wh/db/t` and the same table mapped
//! to `s3://lake/w/db/t`.

use iceberg::spec::TableMetadata;
use serde_json::{Value, json};

use super::metadata::{LiveFile, PathMapping, compare_files, compare_metadata, snapshots_to_count};
use crate::plan::PrefixMapping;

const UUID: &str = "9c12d441-03fe-4693-9a96-a0705ddf69c1";
const SRC: &str = "s3://src/wh";
const DST: &str = "s3://lake/w";

fn mapping() -> PathMapping {
    PathMapping::new(&[PrefixMapping {
        source: SRC.into(),
        target: DST.into(),
    }])
}

/// A v2 metadata.json under `root` with two snapshots and a tag.
fn metadata_value(root: &str) -> Value {
    let table = format!("{root}/db/t");
    json!({
        "format-version": 2,
        "table-uuid": UUID,
        "location": table,
        "last-sequence-number": 2,
        "last-updated-ms": 1_700_000_002_000i64,
        "last-column-id": 2,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "name", "required": false, "type": "string"}
        ]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": 2,
        "refs": {
            "main": {"snapshot-id": 2, "type": "branch"},
            "t1": {"snapshot-id": 1, "type": "tag"}
        },
        "snapshots": [
            {"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1_700_000_001_000i64,
             "manifest-list": format!("{table}/metadata/snap-1.avro"),
             "summary": {"operation": "append", "total-records": "2", "total-data-files": "1",
                         "total-delete-files": "0"},
             "schema-id": 0},
            {"snapshot-id": 2, "parent-snapshot-id": 1, "sequence-number": 2,
             "timestamp-ms": 1_700_000_002_000i64,
             "manifest-list": format!("{table}/metadata/snap-2.avro"),
             "summary": {"operation": "delete", "total-records": "2", "total-data-files": "1",
                         "total-delete-files": "1", "total-position-deletes": "1"},
             "schema-id": 0}
        ],
        "snapshot-log": [],
        "metadata-log": [],
    })
}

fn parse(value: &Value) -> TableMetadata {
    serde_json::from_value(value.clone()).expect("valid test metadata")
}

fn location(root: &str) -> String {
    format!("{root}/db/t/metadata/00002-b.metadata.json")
}

fn files(root: &str) -> Vec<LiveFile> {
    vec![
        LiveFile {
            path: format!("{root}/db/t/data/a.parquet"),
            content: "data".into(),
            record_count: 2,
            size: 600,
        },
        LiveFile {
            path: format!("{root}/db/t/data/eq.parquet"),
            content: "equality-deletes".into(),
            record_count: 1,
            size: 300,
        },
        LiveFile {
            path: format!("{root}/db/t/data/pos.parquet"),
            content: "position-deletes".into(),
            record_count: 1,
            size: 400,
        },
    ]
}

fn items(mismatches: &[super::metadata::Mismatch]) -> Vec<&str> {
    mismatches.iter().map(|m| m.item.as_str()).collect()
}

#[test]
fn path_mapping_matches_whole_segments_longest_first() {
    let mapping = PathMapping::new(&[
        PrefixMapping {
            source: "s3://a/b".into(),
            target: "s3://x".into(),
        },
        PrefixMapping {
            source: "s3://a/b/c/".into(),
            target: "s3://y/z".into(),
        },
    ]);
    assert_eq!(mapping.map("s3://a/b/f").as_deref(), Some("s3://x/f"));
    assert_eq!(mapping.map("s3://a/b/c/f").as_deref(), Some("s3://y/z/f"));
    assert_eq!(mapping.map("s3://a/b").as_deref(), Some("s3://x"));
    assert_eq!(mapping.map("s3://a/bc/f"), None);
    assert_eq!(mapping.map("s3://q/f"), None);
    let identity = PathMapping::new(&[]);
    assert!(identity.is_identity());
    assert_eq!(identity.map("s3a://a/b").as_deref(), Some("s3a://a/b"));
}

#[test]
fn identity_pair_passes() {
    let source = metadata_value(DST);
    let identity = PathMapping::default();
    assert!(
        compare_metadata(
            &location(DST),
            &parse(&source),
            Some(&location(DST)),
            &parse(&source),
            &identity
        )
        .is_empty()
    );
    assert!(compare_files(&files(DST), &files(DST), &identity).is_empty());
}

#[test]
fn correctly_mapped_pair_passes() {
    let source = parse(&metadata_value(SRC));
    let target = parse(&metadata_value(DST));
    let found = compare_metadata(
        &location(SRC),
        &source,
        Some(&location(DST)),
        &target,
        &mapping(),
    );
    assert!(found.is_empty(), "{found:?}");
    // Position delete files are rewritten under a mapping: their size may change.
    let mut target_files = files(DST);
    target_files[2].size = 450;
    let found = compare_files(&files(SRC), &target_files, &mapping());
    assert!(found.is_empty(), "{found:?}");
}

#[test]
fn one_unmapped_path_fails() {
    let source = parse(&metadata_value(SRC));
    // The rewriter forgot the manifest list of snapshot 1.
    let mut forgot_list = metadata_value(DST);
    forgot_list["snapshots"][0]["manifest-list"] =
        json!(format!("{SRC}/db/t/metadata/snap-1.avro"));
    let found = compare_metadata(
        &location(SRC),
        &source,
        Some(&location(DST)),
        &parse(&forgot_list),
        &mapping(),
    );
    assert_eq!(items(&found), vec!["snapshot 1 manifest-list"]);

    // ... or the table location.
    let mut forgot_location = metadata_value(DST);
    forgot_location["location"] = json!(format!("{SRC}/db/t"));
    let found = compare_metadata(
        &location(SRC),
        &source,
        Some(&location(DST)),
        &parse(&forgot_location),
        &mapping(),
    );
    assert_eq!(items(&found), vec!["location"]);

    // ... or the registered metadata location.
    let found = compare_metadata(
        &location(SRC),
        &source,
        Some(&location(SRC)),
        &parse(&metadata_value(DST)),
        &mapping(),
    );
    assert_eq!(items(&found), vec!["metadata-location"]);

    // ... or one data file path.
    let mut target_files = files(DST);
    target_files[0].path = format!("{SRC}/db/t/data/a.parquet");
    let found = compare_files(&files(SRC), &target_files, &mapping());
    assert_eq!(found.len(), 2, "{found:?}");
    assert!(found.iter().any(|m| m.target == "missing"));
    assert!(found.iter().any(|m| m.source == "missing"));
}

#[test]
fn extra_or_missing_file_fails() {
    let mut extra = files(DST);
    extra.push(LiveFile {
        path: format!("{DST}/db/t/data/b.parquet"),
        content: "data".into(),
        record_count: 5,
        size: 700,
    });
    let found = compare_files(&files(SRC), &extra, &mapping());
    assert_eq!(found[0].item, "live file count");
    assert_eq!(
        (found[0].source.as_str(), found[0].target.as_str()),
        ("3", "4")
    );
    assert_eq!(found[1].item, format!("file {DST}/db/t/data/b.parquet"));

    let mut missing = files(DST);
    missing.remove(1);
    let found = compare_files(&files(SRC), &missing, &mapping());
    assert_eq!(found[0].item, "live file count");
    assert_eq!(found[1].item, format!("file {DST}/db/t/data/eq.parquet"));
    assert_eq!(found[1].target, "missing");
}

#[test]
fn record_counts_and_invariant_sizes_must_match() {
    let mut target = files(DST);
    target[0].record_count = 3;
    target[1].size = 301;
    let found = compare_files(&files(SRC), &target, &mapping());
    assert_eq!(
        items(&found),
        vec![
            format!("file {DST}/db/t/data/a.parquet record_count").as_str(),
            format!("file {DST}/db/t/data/eq.parquet file_size_in_bytes").as_str(),
        ]
    );
    // Under identity mapping every size must match, position deletes included.
    let mut identity_target = files(DST);
    identity_target[2].size = 401;
    let found = compare_files(&files(DST), &identity_target, &PathMapping::default());
    assert_eq!(
        items(&found),
        vec![format!("file {DST}/db/t/data/pos.parquet file_size_in_bytes").as_str()]
    );
}

#[test]
fn mapping_independent_items_must_be_equal() {
    let source = parse(&metadata_value(SRC));
    let mut target = metadata_value(DST);
    target["current-snapshot-id"] = json!(1);
    target["refs"]["main"]["snapshot-id"] = json!(1);
    target["snapshots"][1]["summary"]["total-records"] = json!("3");
    target["snapshots"][1]["sequence-number"] = json!(5);
    target["last-sequence-number"] = json!(5);
    target["refs"]["t1"]["type"] = json!("branch");
    let found = compare_metadata(
        &location(SRC),
        &source,
        Some(&location(DST)),
        &parse(&target),
        &mapping(),
    );
    let found = items(&found);
    for expected in [
        "current-snapshot-id",
        "snapshot 2 sequence-number",
        "snapshot 2 summary total-records",
        "refs",
    ] {
        assert!(found.contains(&expected), "{expected} not in {found:?}");
    }

    let mut other_uuid = metadata_value(DST);
    other_uuid["table-uuid"] = json!("11111111-2222-3333-4444-555555555555");
    let mut no_snapshot = other_uuid.clone();
    if let Some(snapshots) = no_snapshot["snapshots"].as_array_mut() {
        snapshots.truncate(1);
    }
    no_snapshot["current-snapshot-id"] = json!(1);
    no_snapshot["refs"] = json!({"main": {"snapshot-id": 1, "type": "branch"}});
    let found = compare_metadata(
        &location(SRC),
        &source,
        Some(&location(DST)),
        &parse(&no_snapshot),
        &mapping(),
    );
    let found = items(&found);
    assert!(found.contains(&"table-uuid") && found.contains(&"snapshot ids"));
}

#[test]
fn count_covers_current_and_recent_snapshots() {
    let metadata = parse(&metadata_value(DST));
    assert_eq!(snapshots_to_count(&metadata, 3), vec![2, 1]);
    assert_eq!(snapshots_to_count(&metadata, 1), vec![2]);
    assert_eq!(snapshots_to_count(&metadata, 0), vec![2]);
}

#[test]
fn levels_are_cumulative() {
    use super::Level;
    assert_eq!(Level::Metadata.up_to(), vec![Level::Metadata]);
    assert_eq!(
        Level::Sample.up_to(),
        vec![Level::Metadata, Level::Count, Level::Sample]
    );
    assert_eq!(
        super::validation_path(std::path::Path::new("p.json")),
        std::path::PathBuf::from("p.json.validation.json")
    );
}
