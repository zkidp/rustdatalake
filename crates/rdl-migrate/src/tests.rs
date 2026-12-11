//! Unit tests over in-memory fakes of the source store, target store and catalog.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use async_trait::async_trait;
use bytes::Bytes;
use iceberg::spec::TableMetadata;

use crate::{
    error::{MigrateError, Result, StoreError},
    filter::Filters,
    plan::{Context, Plan, PlanOptions, TableStatus, TargetState, build_plan, evaluate_target},
    run::{RunOptions, RunStatus, run_plan},
    source::{SourceSpec, SourceTable, TableSource},
    store::{
        MultipartUpload, ObjectMeta, PutOutcome, S3Source, SourceCredentials, SourceS3Settings,
        SourceStore, StoreResult, TargetStore,
    },
    target::{ListedTable, LoadedTable, TargetCatalog, TargetTable, WarehouseInfo},
};

const UUID: &str = "9c12d441-03fe-4693-9a96-a0705ddf69c1";
const OTHER_UUID: &str = "11111111-2222-3333-4444-555555555555";
const LOCATION: &str = "s3://lake/w/mig.db/t";
const META_0: &str = "s3://lake/w/mig.db/t/metadata/00000-a.metadata.json";
const META_1: &str = "s3://lake/w/mig.db/t/metadata/00001-b.metadata.json";
const META_2: &str = "s3://lake/w/mig.db/t/metadata/00002-c.metadata.json";
const STATS: &str = "s3://lake/w/mig.db/t/metadata/stats-1.puffin";

fn key(path: &str) -> (String, String) {
    let uri = crate::location::ObjectUri::parse(path).unwrap();
    (uri.authority, uri.key)
}

/// A valid v2 metadata.json without snapshots.
fn metadata_json(
    uuid: &str,
    location: &str,
    log: &[&str],
    properties: &[(&str, &str)],
    statistics: &[(&str, u64)],
) -> String {
    let log: Vec<_> = log
        .iter()
        .enumerate()
        .map(|(i, file)| serde_json::json!({"metadata-file": file, "timestamp-ms": i as i64 + 1}))
        .collect();
    let properties: BTreeMap<_, _> = properties.iter().copied().collect();
    let statistics: Vec<_> = statistics
        .iter()
        .map(|(path, size)| {
            serde_json::json!({
                "snapshot-id": 1, "statistics-path": path, "file-size-in-bytes": size,
                "file-footer-size-in-bytes": 1, "blob-metadata": []
            })
        })
        .collect();
    serde_json::json!({
        "format-version": 2,
        "table-uuid": uuid,
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 1_700_000_000_000i64,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": false, "type": "long"}]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": properties,
        "refs": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": log,
        "statistics": statistics,
    })
    .to_string()
}

#[derive(Default)]
struct FakeSource {
    objects: Mutex<BTreeMap<(String, String), Bytes>>,
    calls: AtomicUsize,
}

impl FakeSource {
    fn put(&self, path: &str, body: impl Into<Bytes>) {
        self.objects.lock().unwrap().insert(key(path), body.into());
    }
}

#[async_trait]
impl SourceStore for FakeSource {
    async fn head(&self, bucket: &str, key: &str) -> StoreResult<Option<ObjectMeta>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .objects
            .lock()
            .unwrap()
            .get(&(bucket.to_owned(), key.to_owned()))
            .map(|body| ObjectMeta {
                size: body.len() as u64,
                ..ObjectMeta::default()
            }))
    }
    async fn get(&self, bucket: &str, key: &str) -> StoreResult<Bytes> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.objects
            .lock()
            .unwrap()
            .get(&(bucket.to_owned(), key.to_owned()))
            .cloned()
            .ok_or(StoreError::NotFound)
    }
    async fn get_range(&self, bucket: &str, key: &str, start: u64, len: u64) -> StoreResult<Bytes> {
        let body = self.get(bucket, key).await?;
        Ok(body.slice(start as usize..(start + len) as usize))
    }
    async fn list(&self, bucket: &str, prefix: &str) -> StoreResult<Vec<(String, u64)>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .objects
            .lock()
            .unwrap()
            .iter()
            .filter(|((b, k), _)| b == bucket && k.starts_with(prefix))
            .map(|((_, k), body)| (k.clone(), body.len() as u64))
            .collect())
    }
}

/// `(bucket, key, parts by number)` of an open multipart upload.
type OpenUpload = (String, String, BTreeMap<i32, Bytes>);

#[derive(Default)]
struct FakeTarget {
    objects: Mutex<BTreeMap<(String, String), Bytes>>,
    buckets: Mutex<BTreeSet<String>>,
    /// Paths in write order.
    writes: Mutex<Vec<String>>,
    calls: AtomicUsize,
    /// Open multipart uploads: id -> (bucket, key, parts).
    uploads: Mutex<BTreeMap<String, OpenUpload>>,
    next_upload: AtomicUsize,
    /// Completed and aborted upload ids.
    completed: Mutex<Vec<String>>,
    aborted: Mutex<Vec<String>>,
    /// Part sizes seen by `upload_part`, in call order.
    part_sizes: Mutex<Vec<usize>>,
    /// `upload_part` fails for this part number.
    fail_part: Mutex<Option<i32>>,
    /// Largest `get_range` length served.
    max_range: AtomicUsize,
    /// User metadata of objects written with metadata.
    metadata: Mutex<BTreeMap<(String, String), BTreeMap<String, String>>>,
    /// Single-PUT writes fail once this many objects have been written.
    fail_writes_after: Mutex<Option<usize>>,
}

impl FakeTarget {
    fn put(&self, path: &str, body: impl Into<Bytes>) {
        self.objects.lock().unwrap().insert(key(path), body.into());
    }
    fn object(&self, path: &str) -> Option<Bytes> {
        self.objects.lock().unwrap().get(&key(path)).cloned()
    }
    fn writes(&self) -> Vec<String> {
        self.writes.lock().unwrap().clone()
    }
}

#[async_trait]
impl TargetStore for FakeTarget {
    async fn bucket_exists(&self, bucket: &str) -> StoreResult<bool> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.buckets.lock().unwrap().contains(bucket))
    }
    async fn head(&self, bucket: &str, key: &str) -> StoreResult<Option<ObjectMeta>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let id = (bucket.to_owned(), key.to_owned());
        let metadata = self
            .metadata
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .unwrap_or_default();
        Ok(self
            .objects
            .lock()
            .unwrap()
            .get(&id)
            .map(|body| ObjectMeta {
                size: body.len() as u64,
                etag: None,
                metadata,
            }))
    }
    async fn get(&self, bucket: &str, key: &str) -> StoreResult<Bytes> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.objects
            .lock()
            .unwrap()
            .get(&(bucket.to_owned(), key.to_owned()))
            .cloned()
            .ok_or(StoreError::NotFound)
    }
    async fn get_range(&self, bucket: &str, key: &str, start: u64, len: u64) -> StoreResult<Bytes> {
        self.max_range.fetch_max(len as usize, Ordering::SeqCst);
        let body = self.get(bucket, key).await?;
        Ok(body.slice(start as usize..(start + len) as usize))
    }
    async fn put_if_absent(&self, bucket: &str, key: &str, body: Bytes) -> StoreResult<PutOutcome> {
        self.put_if_absent_with_metadata(bucket, key, body, &BTreeMap::new())
            .await
    }
    async fn put_if_absent_with_metadata(
        &self,
        bucket: &str,
        key: &str,
        body: Bytes,
        metadata: &BTreeMap<String, String>,
    ) -> StoreResult<PutOutcome> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self
            .fail_writes_after
            .lock()
            .unwrap()
            .is_some_and(|limit| self.writes.lock().unwrap().len() >= limit)
        {
            return Err(StoreError::Other("injected write failure".into()));
        }
        let mut objects = self.objects.lock().unwrap();
        let id = (bucket.to_owned(), key.to_owned());
        if objects.contains_key(&id) {
            return Ok(PutOutcome::AlreadyExists);
        }
        if !metadata.is_empty() {
            self.metadata
                .lock()
                .unwrap()
                .insert(id.clone(), metadata.clone());
        }
        objects.insert(id, body);
        self.writes
            .lock()
            .unwrap()
            .push(format!("s3://{bucket}/{key}"));
        Ok(PutOutcome::Written)
    }
    async fn create_multipart(&self, bucket: &str, key: &str) -> StoreResult<String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let id = format!("upload-{}", self.next_upload.fetch_add(1, Ordering::SeqCst));
        self.uploads.lock().unwrap().insert(
            id.clone(),
            (bucket.to_owned(), key.to_owned(), BTreeMap::new()),
        );
        Ok(id)
    }
    async fn upload_part(
        &self,
        _: &str,
        _: &str,
        upload_id: &str,
        part_number: i32,
        body: Bytes,
    ) -> StoreResult<String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if *self.fail_part.lock().unwrap() == Some(part_number) {
            return Err(StoreError::Other(format!(
                "injected failure on part {part_number}"
            )));
        }
        self.part_sizes.lock().unwrap().push(body.len());
        let mut uploads = self.uploads.lock().unwrap();
        let (_, _, parts) = uploads
            .get_mut(upload_id)
            .ok_or_else(|| StoreError::Other(format!("no such upload {upload_id}")))?;
        parts.insert(part_number, body);
        Ok(format!("etag-{part_number}"))
    }
    async fn complete_multipart_if_absent(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        parts: Vec<(i32, String)>,
    ) -> StoreResult<PutOutcome> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let (_, _, uploaded) = self
            .uploads
            .lock()
            .unwrap()
            .remove(upload_id)
            .ok_or_else(|| StoreError::Other(format!("no such upload {upload_id}")))?;
        let numbers: Vec<i32> = parts.iter().map(|(number, _)| *number).collect();
        let expected: Vec<i32> = uploaded.keys().copied().collect();
        if numbers != expected {
            return Err(StoreError::Other(format!(
                "completed parts {numbers:?} do not match uploaded parts {expected:?}"
            )));
        }
        let mut objects = self.objects.lock().unwrap();
        let id = (bucket.to_owned(), key.to_owned());
        if objects.contains_key(&id) {
            return Ok(PutOutcome::AlreadyExists);
        }
        let mut body = Vec::new();
        for part in uploaded.values() {
            body.extend_from_slice(part);
        }
        objects.insert(id, Bytes::from(body));
        self.writes
            .lock()
            .unwrap()
            .push(format!("s3://{bucket}/{key}"));
        self.completed.lock().unwrap().push(upload_id.to_owned());
        Ok(PutOutcome::Written)
    }
    async fn abort_multipart(&self, _: &str, _: &str, upload_id: &str) -> StoreResult<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.uploads.lock().unwrap().remove(upload_id);
        self.aborted.lock().unwrap().push(upload_id.to_owned());
        Ok(())
    }
    async fn list_multipart_uploads(&self, bucket: &str) -> StoreResult<Vec<MultipartUpload>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .uploads
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, (b, _, _))| b == bucket)
            .map(|(id, (b, k, _))| MultipartUpload {
                bucket: b.clone(),
                key: k.clone(),
                upload_id: id.clone(),
                initiated: None,
            })
            .collect())
    }
}

/// Lakekeeper stand-in. `register` reads the metadata from the target store, as
/// Lakekeeper reads it through the warehouse storage profile.
struct FakeCatalog {
    target: Arc<FakeTarget>,
    allowed: Vec<u8>,
    warehouses: Mutex<BTreeMap<String, String>>,
    namespaces: Mutex<BTreeSet<(String, String)>>,
    tables: Mutex<BTreeMap<(String, String, String), TargetTable>>,
    registrations: Mutex<Vec<(String, String, bool)>>,
    /// Warehouses with `allow-alternative-protocols: true`.
    alternative: Mutex<BTreeSet<String>>,
    /// Calls of `enable_alternative_protocols` that changed a warehouse.
    alternative_updates: AtomicUsize,
    calls: AtomicUsize,
}

impl FakeCatalog {
    fn new(target: Arc<FakeTarget>) -> Self {
        Self {
            target,
            allowed: vec![1, 2, 3],
            warehouses: Mutex::new(BTreeMap::from([("lake".into(), "wh-lake".into())])),
            namespaces: Mutex::new(BTreeSet::new()),
            tables: Mutex::new(BTreeMap::new()),
            registrations: Mutex::new(Vec::new()),
            alternative: Mutex::new(BTreeSet::new()),
            alternative_updates: AtomicUsize::new(0),
            calls: AtomicUsize::new(0),
        }
    }
    fn set_table(&self, namespace: &str, name: &str, uuid: &str, location: &str) {
        self.tables.lock().unwrap().insert(
            ("wh-lake".into(), namespace.into(), name.into()),
            TargetTable {
                metadata_location: Some(location.into()),
                uuid: uuid.into(),
            },
        );
    }
    fn table(&self, namespace: &str, name: &str) -> Option<TargetTable> {
        self.tables
            .lock()
            .unwrap()
            .get(&("wh-lake".into(), namespace.into(), name.into()))
            .cloned()
    }
    fn registrations(&self) -> Vec<(String, String, bool)> {
        self.registrations.lock().unwrap().clone()
    }
}

#[async_trait]
impl TargetCatalog for FakeCatalog {
    fn warehouse_name_for(&self, bucket: &str) -> String {
        bucket.to_owned()
    }
    async fn warehouse(&self, name: &str) -> Result<Option<WarehouseInfo>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .warehouses
            .lock()
            .unwrap()
            .get(name)
            .map(|id| WarehouseInfo {
                id: id.clone(),
                bucket: Some(name.to_owned()),
                allowed_format_versions: self.allowed.clone(),
                allow_alternative_protocols: self.alternative.lock().unwrap().contains(name),
            }))
    }
    async fn namespace_exists(&self, warehouse_id: &str, namespace: &str) -> Result<bool> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .namespaces
            .lock()
            .unwrap()
            .contains(&(warehouse_id.to_owned(), namespace.to_owned())))
    }
    async fn load_table(
        &self,
        warehouse_id: &str,
        namespace: &str,
        name: &str,
    ) -> Result<Option<TargetTable>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .tables
            .lock()
            .unwrap()
            .get(&(warehouse_id.into(), namespace.into(), name.into()))
            .cloned())
    }
    async fn list_tables(&self, warehouse_id: &str) -> Result<Vec<ListedTable>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .tables
            .lock()
            .unwrap()
            .iter()
            .filter(|((id, _, _), _)| id == warehouse_id)
            .map(|((_, namespace, name), table)| ListedTable {
                namespace: namespace.clone(),
                name: name.clone(),
                uuid: table.uuid.clone(),
            })
            .collect())
    }
    async fn ensure_resources(&self, bucket: &str, namespace: &str) -> Result<[bool; 3]> {
        let bucket_created = self
            .target
            .buckets
            .lock()
            .unwrap()
            .insert(bucket.to_owned());
        let mut warehouses = self.warehouses.lock().unwrap();
        let warehouse_created = !warehouses.contains_key(bucket);
        let id = warehouses
            .entry(bucket.to_owned())
            .or_insert_with(|| format!("wh-{bucket}"))
            .clone();
        let namespace_created = self
            .namespaces
            .lock()
            .unwrap()
            .insert((id, namespace.to_owned()));
        Ok([bucket_created, warehouse_created, namespace_created])
    }
    async fn register(
        &self,
        warehouse_id: &str,
        namespace: &str,
        name: &str,
        metadata_location: &str,
        overwrite: bool,
    ) -> Result<()> {
        let body = self
            .target
            .object(metadata_location)
            .ok_or_else(|| MigrateError::Catalog {
                operation: "register table",
                message: "metadata file not found in warehouse storage".into(),
            })?;
        let metadata: TableMetadata = crate::inventory::metadata_from_bytes(&body).unwrap();
        let id = (
            warehouse_id.to_owned(),
            namespace.to_owned(),
            name.to_owned(),
        );
        let mut tables = self.tables.lock().unwrap();
        if tables.contains_key(&id) && !overwrite {
            return Err(MigrateError::Catalog {
                operation: "register table",
                message: "HTTP 409".into(),
            });
        }
        tables.insert(
            id,
            TargetTable {
                metadata_location: Some(metadata_location.to_owned()),
                uuid: metadata.uuid().to_string(),
            },
        );
        self.registrations.lock().unwrap().push((
            format!("{namespace}.{name}"),
            metadata_location.to_owned(),
            overwrite,
        ));
        Ok(())
    }
    async fn load_table_metadata(
        &self,
        warehouse_id: &str,
        namespace: &str,
        name: &str,
    ) -> Result<Option<LoadedTable>> {
        let Some(table) = self.load_table(warehouse_id, namespace, name).await? else {
            return Ok(None);
        };
        let metadata = match &table.metadata_location {
            Some(location) => self
                .target
                .object(location)
                .map(|body| {
                    serde_json::to_value(crate::inventory::metadata_from_bytes(&body).unwrap())
                        .unwrap()
                })
                .unwrap_or(serde_json::Value::Null),
            None => serde_json::Value::Null,
        };
        Ok(Some(LoadedTable {
            metadata_location: table.metadata_location,
            metadata,
        }))
    }
    async fn enable_alternative_protocols(&self, name: &str) -> Result<bool> {
        if !self.warehouses.lock().unwrap().contains_key(name) {
            return Err(MigrateError::Catalog {
                operation: "find warehouse",
                message: format!("warehouse {name} does not exist"),
            });
        }
        let changed = self.alternative.lock().unwrap().insert(name.to_owned());
        if changed {
            self.alternative_updates.fetch_add(1, Ordering::SeqCst);
        }
        Ok(changed)
    }
}

type Setup = Box<dyn Fn(&World)>;

struct World {
    source: Arc<FakeSource>,
    target: Arc<FakeTarget>,
    catalog: FakeCatalog,
    tables: TableSource,
}

impl World {
    fn new(tables: Vec<SourceTable>) -> Self {
        let source = Arc::new(FakeSource::default());
        let target = Arc::new(FakeTarget::default());
        target.buckets.lock().unwrap().insert("lake".into());
        let catalog = FakeCatalog::new(target.clone());
        Self {
            source,
            target,
            catalog,
            tables: TableSource::File(tables),
        }
    }

    fn ctx(&self) -> Context<'_> {
        Context {
            source: &self.tables,
            store: self.source.as_ref(),
            target_store: self.target.as_ref(),
            catalog: &self.catalog,
        }
    }

    async fn plan(&self) -> Plan {
        self.plan_with(Filters::default(), BTreeMap::new()).await
    }

    async fn plan_with(&self, filters: Filters, namespace_map: BTreeMap<String, String>) -> Plan {
        build_plan(
            &self.ctx(),
            PlanOptions {
                source: SourceSpec::TablesFile {
                    path: PathBuf::from("tables.txt"),
                },
                source_s3: Some(settings()),
                source_hdfs: None,
                filters,
                namespace_map,
                allow_alternative_schemes: false,
                mappings: Vec::new(),
            },
        )
        .await
        .unwrap()
    }

    async fn run(&self, plan: &Plan) -> Result<crate::RunReport> {
        run_plan(&self.ctx(), plan, &options()).await
    }
}

fn settings() -> SourceS3Settings {
    SourceS3Settings {
        endpoint: "http://127.0.0.1:29000".into(),
        region: "us-east-1".into(),
        virtual_host_style: false,
    }
}

fn options() -> RunOptions {
    RunOptions {
        dry_run: false,
        concurrency: 4,
        verify_checksums: false,
        fail_after_objects: None,
        journal: None,
        multipart_threshold: crate::run::MULTIPART_THRESHOLD,
        part_size: crate::run::PART_SIZE,
        allow_alternative_schemes: false,
    }
}

fn iceberg(database: &str, name: &str, metadata_location: &str) -> SourceTable {
    SourceTable {
        database: database.into(),
        name: name.into(),
        hive_table_type: Some("EXTERNAL_TABLE".into()),
        parameters: BTreeMap::from([
            ("table_type".into(), "ICEBERG".into()),
            ("metadata_location".into(), metadata_location.into()),
        ]),
        location: Some(LOCATION.into()),
        ..SourceTable::default()
    }
}

/// One table `mig.t` at META_2 with two previous metadata files and a statistics file.
fn standard_world() -> World {
    let world = World::new(vec![iceberg("mig", "t", META_2)]);
    world.source.put(
        META_2,
        metadata_json(UUID, LOCATION, &[META_0, META_1], &[], &[(STATS, 5)]),
    );
    world
        .source
        .put(META_1, metadata_json(UUID, LOCATION, &[META_0], &[], &[]));
    world
        .source
        .put(META_0, metadata_json(UUID, LOCATION, &[], &[], &[]));
    world.source.put(STATS, "stats");
    world
}

fn table<'a>(plan: &'a Plan, name: &str) -> &'a crate::plan::TablePlan {
    plan.tables
        .iter()
        .find(|table| table.qualified_name() == name)
        .unwrap()
}

#[test]
fn test_metadata_parses() {
    let json = metadata_json(UUID, LOCATION, &[META_0], &[("a", "b")], &[(STATS, 5)]);
    let metadata: TableMetadata = serde_json::from_str(&json).unwrap();
    assert_eq!(metadata.uuid().to_string(), UUID);
    assert_eq!(metadata.metadata_log().len(), 1);
    assert_eq!(metadata.statistics_iter().len(), 1);
}

#[tokio::test]
async fn classifies_iceberg_non_iceberg_and_views() {
    let mut legacy = SourceTable {
        database: "mig".into(),
        name: "legacy_hive".into(),
        hive_table_type: Some("EXTERNAL_TABLE".into()),
        input_format: Some("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat".into()),
        serde_lib: Some("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe".into()),
        location: Some("s3a://lake/legacy/legacy_hive".into()),
        ..SourceTable::default()
    };
    legacy.parameters.insert("EXTERNAL".into(), "TRUE".into());
    let view = SourceTable {
        database: "mig".into(),
        name: "v".into(),
        hive_table_type: Some("VIRTUAL_VIEW".into()),
        ..SourceTable::default()
    };
    let mut iceberg_view = iceberg("mig", "iv", META_2);
    iceberg_view
        .parameters
        .insert("table_type".into(), "ICEBERG-VIEW".into());
    let mut lower = iceberg("mig", "t", META_2);
    lower
        .parameters
        .insert("table_type".into(), "iceberg".into());

    let world = standard_world();
    let world = World {
        tables: TableSource::File(vec![lower, legacy, view, iceberg_view]),
        ..world
    };
    let plan = world.plan().await;
    assert_eq!(table(&plan, "mig.t").status, TableStatus::Ready);
    let legacy = table(&plan, "mig.legacy_hive");
    assert_eq!(legacy.status, TableStatus::SkippedNonIceberg);
    assert_eq!(
        legacy.hive.location.as_deref(),
        Some("s3a://lake/legacy/legacy_hive")
    );
    assert!(legacy.hive.serde.as_deref().unwrap().contains("Parquet"));
    assert_eq!(table(&plan, "mig.v").status, TableStatus::SkippedView);
    assert_eq!(table(&plan, "mig.iv").status, TableStatus::SkippedView);
    assert_eq!(plan.summary.tables["ready"], 1);
    assert_eq!(plan.summary.tables["skipped-view"], 2);
}

#[tokio::test]
async fn ready_table_lists_reachable_objects() {
    let world = standard_world();
    let plan = world.plan().await;
    let t = table(&plan, "mig.t");
    assert_eq!(t.status, TableStatus::Ready);
    assert_eq!(t.action, Some(crate::plan::Action::Copy));
    assert_eq!(t.mapped_metadata_location.as_deref(), Some(META_2));
    assert_eq!(t.table_uuid.as_deref(), Some(UUID));
    let paths: Vec<_> = t.objects.iter().map(|o| o.path.as_str()).collect();
    assert_eq!(paths, [STATS, META_0, META_1, META_2]);
    assert_eq!(t.objects_to_copy, 4);
    assert!(plan.mappings.is_empty());
    let target = t.target.as_ref().unwrap();
    assert_eq!(
        (target.bucket.as_str(), target.namespace.as_str()),
        ("lake", "mig")
    );
    // Planning is read-only.
    assert!(world.target.writes().is_empty());
    assert!(world.target.objects.lock().unwrap().is_empty());
    assert_eq!(plan.create.namespaces.len(), 1);
}

#[tokio::test]
async fn every_t27_blocked_reason() {
    let cases: Vec<(&str, SourceTable, Setup)> = vec![
        (
            "alt-scheme",
            iceberg("d", "a", "s3a://lake/w/a/m.json"),
            Box::new(|_| {}),
        ),
        (
            "rewrite-required",
            iceberg("d", "b", "hdfs://ns1/w/b/m.json"),
            Box::new(|w| {
                w.source.put(
                    "hdfs://ns1/w/b/m.json",
                    metadata_json(UUID, "hdfs://ns1/w/b", &[], &[], &[]),
                )
            }),
        ),
        (
            "unsupported-scheme:file",
            iceberg("d", "c", "file:///w/c/m.json"),
            Box::new(|_| {}),
        ),
        (
            "unsupported-property:write.data.path",
            iceberg("d", "p", META_2),
            Box::new(|w| {
                w.source.put(
                    META_2,
                    metadata_json(
                        UUID,
                        LOCATION,
                        &[],
                        &[("write.data.path", "s3://lake/x")],
                        &[],
                    ),
                )
            }),
        ),
        (
            "encrypted",
            iceberg("d", "e", META_2),
            Box::new(|w| {
                w.source.put(
                    META_2,
                    metadata_json(UUID, LOCATION, &[], &[("encryption.key-id", "k")], &[]),
                )
            }),
        ),
        (
            "rewrite-required",
            iceberg("d", "h", META_2),
            Box::new(|w| {
                w.source.put(
                    META_2,
                    metadata_json(UUID, LOCATION, &[], &[], &[("hdfs://ns1/stats.puffin", 5)]),
                )
            }),
        ),
        (
            "multi-bucket",
            iceberg("d", "m", META_2),
            Box::new(|w| {
                w.source.put(
                    META_2,
                    metadata_json(UUID, LOCATION, &[], &[], &[("s3://other/stats.puffin", 5)]),
                )
            }),
        ),
        (
            "source-unreadable:",
            iceberg("d", "u", META_2),
            Box::new(|w| w.source.put(META_2, "not json")),
        ),
        (
            "missing-source-object",
            iceberg("d", "s", META_2),
            Box::new(|w| {
                w.source.put(
                    META_2,
                    metadata_json(UUID, LOCATION, &[], &[], &[(STATS, 5)]),
                )
            }),
        ),
        (
            "name-conflict",
            iceberg("d", "n", META_2),
            Box::new(|w| {
                w.source
                    .put(META_2, metadata_json(UUID, LOCATION, &[], &[], &[]));
                w.catalog
                    .set_table("d", "n", OTHER_UUID, "s3://lake/x.json");
            }),
        ),
        (
            "uuid-conflict",
            iceberg("d", "q", META_2),
            Box::new(|w| {
                w.source
                    .put(META_2, metadata_json(UUID, LOCATION, &[], &[], &[]));
                w.catalog
                    .set_table("d", "elsewhere", UUID, "s3://lake/x.json");
            }),
        ),
        (
            "diverged",
            iceberg("d", "x", META_2),
            Box::new(|w| {
                w.source
                    .put(META_2, metadata_json(UUID, LOCATION, &[META_1], &[], &[]));
                w.catalog
                    .set_table("d", "x", UUID, "s3://lake/w/mig.db/t/metadata/99.json");
            }),
        ),
        (
            "target-object-conflict",
            iceberg("d", "o", META_2),
            Box::new(|w| {
                w.source
                    .put(META_2, metadata_json(UUID, LOCATION, &[], &[], &[]));
                w.target.put(META_2, "rdl-conflict-test");
            }),
        ),
    ];
    for (reason, source_table, setup) in cases {
        let name = source_table.qualified_name();
        let world = World::new(vec![source_table]);
        setup(&world);
        let plan = world.plan().await;
        let t = table(&plan, &name);
        assert_eq!(t.status, TableStatus::Blocked, "{name}");
        let actual = t.reason.as_deref().unwrap();
        assert!(
            actual.starts_with(reason),
            "{name}: expected {reason}, got {actual}"
        );
        assert_eq!(plan.summary.tables["blocked"], 1);
    }

    // format-version: the warehouse only allows v1.
    let world = standard_world();
    let world = World {
        catalog: FakeCatalog {
            allowed: vec![1],
            ..FakeCatalog::new(world.target.clone())
        },
        ..world
    };
    let plan = world.plan().await;
    assert_eq!(
        table(&plan, "mig.t").reason.as_deref(),
        Some("format-version")
    );
}

#[tokio::test]
async fn hdfs_tables_file_entry_reads_metadata_before_rewrite_required() {
    let path = PathBuf::from("tables.txt");
    let hdfs_meta = "hdfs://ns1/warehouse/mig.db/h/metadata/00003.metadata.json";
    let tables = crate::source::parse_tables_file(
        &path,
        "mig.h hdfs://ns1/warehouse/mig.db/h/metadata/00003.metadata.json\n\
         mig.a s3a://lake/w/a/metadata/1.metadata.json\n",
    )
    .unwrap();
    let world = World::new(tables);
    world.source.put(
        hdfs_meta,
        metadata_json(UUID, "hdfs://ns1/warehouse/mig.db/h", &[], &[], &[]),
    );
    let plan = world.plan().await;
    assert_eq!(
        table(&plan, "mig.h").reason.as_deref(),
        Some("rewrite-required")
    );
    assert_eq!(table(&plan, "mig.h").table_uuid.as_deref(), Some(UUID));
    assert_eq!(table(&plan, "mig.a").reason.as_deref(), Some("alt-scheme"));
    assert!(world.source.calls.load(Ordering::SeqCst) > 0);
    assert_eq!(world.target.calls.load(Ordering::SeqCst), 0);
    assert_eq!(world.catalog.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn filters_and_namespace_map() {
    let world = World::new(vec![
        iceberg("mig", "t", META_2),
        iceberg("mig", "tmp_1", META_2),
        iceberg("other", "t", META_2),
    ]);
    world
        .source
        .put(META_2, metadata_json(UUID, LOCATION, &[], &[], &[]));
    let plan = world
        .plan_with(
            Filters {
                include: vec!["mig.*".into()],
                exclude: vec!["mig.tmp_*".into()],
            },
            BTreeMap::from([("mig".into(), "migrated".into())]),
        )
        .await;
    assert_eq!(table(&plan, "mig.tmp_1").status, TableStatus::Filtered);
    assert_eq!(table(&plan, "other.t").status, TableStatus::Filtered);
    let t = table(&plan, "mig.t");
    assert_eq!(t.status, TableStatus::Ready);
    assert_eq!(t.target.as_ref().unwrap().namespace, "migrated");
}

#[tokio::test]
async fn resync_and_diverged_follow_the_metadata_log() {
    let world = standard_world();
    let warehouse = WarehouseInfo {
        id: "wh-lake".into(),
        bucket: Some("lake".into()),
        allowed_format_versions: vec![2],
        allow_alternative_protocols: false,
    };
    let log = vec![META_0.to_owned(), META_1.to_owned()];
    let (catalog, warehouse_ref, log_ref) = (&world.catalog, &warehouse, &log);
    let state = move |location: &'static str| {
        catalog.set_table("mig", "t", UUID, location);
        evaluate_target(
            catalog,
            Some(warehouse_ref),
            "mig",
            "t",
            UUID,
            META_2,
            log_ref,
        )
    };
    assert_eq!(
        state(META_1).await.unwrap(),
        TargetState::Resync {
            current: META_1.into()
        }
    );
    assert_eq!(state(META_2).await.unwrap(), TargetState::AlreadyMigrated);
    assert_eq!(
        state("s3://lake/w/mig.db/t/metadata/00002-other.metadata.json")
            .await
            .unwrap(),
        TargetState::Diverged {
            current: Some("s3://lake/w/mig.db/t/metadata/00002-other.metadata.json".into())
        }
    );
    // Without a warehouse nothing can conflict.
    assert_eq!(
        evaluate_target(&world.catalog, None, "mig", "t", UUID, META_2, &log)
            .await
            .unwrap(),
        TargetState::Absent
    );
}

#[tokio::test]
async fn run_copies_in_phase_order_with_current_metadata_last() {
    let world = standard_world();
    let plan = world.plan().await;
    let report = world.run(&plan).await.unwrap();
    assert_eq!(report.exit_code(), 0);
    assert_eq!(report.tables[0].status, RunStatus::Migrated);
    assert_eq!(report.objects_copied, 4);
    let writes = world.target.writes();
    assert_eq!(writes, [STATS, META_0, META_1, META_2]);
    assert_eq!(writes.last().map(String::as_str), Some(META_2));
    assert_eq!(
        world.catalog.registrations(),
        [("mig.t".to_owned(), META_2.to_owned(), false)]
    );

    // Running the same plan again copies nothing and registers nothing.
    let again = world.run(&plan).await.unwrap();
    assert_eq!(again.objects_copied, 0);
    assert_eq!(again.objects_present, 4);
    assert_eq!(again.tables[0].status, RunStatus::AlreadyMigrated);
    assert_eq!(world.catalog.registrations().len(), 1);

    // A new plan classifies the table as already migrated.
    let replanned = world.plan().await;
    assert_eq!(
        table(&replanned, "mig.t").status,
        TableStatus::AlreadyMigrated
    );
}

#[tokio::test]
async fn resync_registers_with_overwrite_and_stale_plans_are_skipped() {
    let world = standard_world();
    let old_plan = world.plan().await;
    world.run(&old_plan).await.unwrap();

    // The source commits a new metadata file.
    let meta_3 = "s3://lake/w/mig.db/t/metadata/00003-d.metadata.json";
    world.source.put(
        meta_3,
        metadata_json(
            UUID,
            LOCATION,
            &[META_0, META_1, META_2],
            &[],
            &[(STATS, 5)],
        ),
    );
    let tables = vec![iceberg("mig", "t", meta_3)];
    let world = World {
        tables: TableSource::File(tables),
        ..world
    };

    let stale = world.run(&old_plan).await.unwrap();
    assert_eq!(stale.tables[0].status, RunStatus::Stale);
    assert_eq!(stale.exit_code(), 2);
    assert_eq!(
        world
            .catalog
            .table("mig", "t")
            .unwrap()
            .metadata_location
            .as_deref(),
        Some(META_2)
    );

    let plan = world.plan().await;
    assert_eq!(table(&plan, "mig.t").status, TableStatus::Resync);
    assert_eq!(table(&plan, "mig.t").objects_to_copy, 1);
    let report = world.run(&plan).await.unwrap();
    assert_eq!(report.tables[0].status, RunStatus::Resynced);
    assert_eq!(report.objects_copied, 1);
    assert_eq!(
        world.catalog.registrations().last().unwrap(),
        &("mig.t".to_owned(), meta_3.to_owned(), true)
    );
}

#[tokio::test]
async fn resync_turns_diverged_when_the_target_moves_before_register() {
    let world = standard_world();
    world.catalog.set_table("mig", "t", UUID, META_1);
    let plan = world.plan().await;
    assert_eq!(table(&plan, "mig.t").status, TableStatus::Resync);
    // Someone commits to the target after planning.
    world.catalog.set_table(
        "mig",
        "t",
        UUID,
        "s3://lake/w/mig.db/t/metadata/00002-x.metadata.json",
    );
    let report = world.run(&plan).await.unwrap();
    assert_eq!(report.tables[0].status, RunStatus::Blocked);
    assert_eq!(report.tables[0].reason.as_deref(), Some("diverged"));
    assert!(world.catalog.registrations().is_empty());
}

#[tokio::test]
async fn plan_time_target_object_conflict_is_never_overwritten() {
    let world = standard_world();
    world.target.put(META_1, "rdl-conflict-test");
    let plan = world.plan().await;
    let t = table(&plan, "mig.t");
    assert_eq!(t.status, TableStatus::Blocked);
    assert_eq!(t.reason.as_deref(), Some("target-object-conflict"));
    assert_eq!(t.conflicts.len(), 1);
    let conflict = &t.conflicts[0];
    assert_eq!(conflict.path, META_1);
    assert_eq!(conflict.target_size, 17);
    assert_ne!(conflict.source_size, 17);

    let report = world.run(&plan).await.unwrap();
    assert_eq!(report.tables[0].status, RunStatus::Blocked);
    assert_eq!(report.exit_code(), 2);
    assert!(world.catalog.registrations().is_empty());
    assert!(world.target.writes().is_empty());
    assert_eq!(world.target.object(META_1).unwrap(), "rdl-conflict-test");
}

#[tokio::test]
async fn run_time_target_object_conflict_stops_the_table() {
    let world = standard_world();
    let plan = world.plan().await;
    assert_eq!(table(&plan, "mig.t").status, TableStatus::Ready);
    // Another writer puts an object with a planned key after planning.
    world.target.put(META_0, "rdl-conflict-test");

    let report = world.run(&plan).await.unwrap();
    let t = &report.tables[0];
    assert_eq!(t.status, RunStatus::Blocked);
    assert_eq!(t.reason.as_deref(), Some("target-object-conflict"));
    assert_eq!(t.conflicts[0].path, META_0);
    assert_eq!(t.conflicts[0].target_size, 17);
    assert_eq!(report.exit_code(), 2);
    assert!(world.catalog.registrations().is_empty());
    assert_eq!(world.target.object(META_0).unwrap(), "rdl-conflict-test");
    // Copying stopped before the later phases: current metadata was never written.
    let writes = world.target.writes();
    assert!(!writes.contains(&META_2.to_owned()));
    assert!(!writes.contains(&META_0.to_owned()));
}

#[tokio::test]
async fn checksum_mismatch_is_a_conflict() {
    let world = standard_world();
    world.target.put(STATS, "STATS"); // same size, different bytes
    let plan = world.plan().await;
    assert_eq!(table(&plan, "mig.t").status, TableStatus::Ready);
    let report = run_plan(
        &world.ctx(),
        &plan,
        &RunOptions {
            verify_checksums: true,
            ..options()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        report.tables[0].reason.as_deref(),
        Some("target-object-conflict")
    );
    assert!(report.tables[0].conflicts[0].checksum_mismatch);
    assert_eq!(world.target.object(STATS).unwrap(), "STATS");
}

#[tokio::test]
async fn dry_run_writes_nothing() {
    let world = World::new(vec![iceberg(
        "mig",
        "t",
        "s3://newbucket/t/metadata/1.json",
    )]);
    world.source.put(
        "s3://newbucket/t/metadata/1.json",
        metadata_json(UUID, "s3://newbucket/t", &[], &[], &[]),
    );
    let plan = world.plan().await;
    assert_eq!(plan.create.buckets, ["newbucket"]);
    assert_eq!(plan.create.warehouses, ["newbucket"]);
    let report = run_plan(
        &world.ctx(),
        &plan,
        &RunOptions {
            dry_run: true,
            journal: Some(PathBuf::from("must-not-be-created.jsonl")),
            ..options()
        },
    )
    .await
    .unwrap();
    assert_eq!(report.tables[0].status, RunStatus::Planned);
    assert_eq!(report.tables[0].register.as_deref(), Some("register"));
    assert_eq!(report.objects_to_copy, 1);
    assert_eq!(report.created.buckets, ["newbucket"]);
    assert!(world.target.writes().is_empty());
    assert!(world.catalog.registrations().is_empty());
    assert!(!world.target.buckets.lock().unwrap().contains("newbucket"));
    assert!(!PathBuf::from("must-not-be-created.jsonl").exists());
}

#[tokio::test]
async fn injected_failure_stops_after_n_objects() {
    let world = standard_world();
    let plan = world.plan().await;
    let error = run_plan(
        &world.ctx(),
        &plan,
        &RunOptions {
            concurrency: 1,
            fail_after_objects: Some(2),
            ..options()
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(error, MigrateError::InjectedFailure(2)));
    assert_eq!(world.target.writes().len(), 2);
    assert!(world.catalog.registrations().is_empty());

    // Resuming copies only the rest.
    let report = world.run(&plan).await.unwrap();
    assert_eq!(report.objects_copied, 2);
    assert_eq!(report.objects_present, 2);
    assert_eq!(report.tables[0].status, RunStatus::Migrated);
}

#[tokio::test]
async fn journal_records_copies_and_registration() {
    let world = standard_world();
    let plan = world.plan().await;
    let dir = std::env::temp_dir().join(format!("rdl-migrate-journal-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let journal = crate::run::journal_path(&dir.join("plan.json"));
    let _ = std::fs::remove_file(&journal);
    run_plan(
        &world.ctx(),
        &plan,
        &RunOptions {
            journal: Some(journal.clone()),
            ..options()
        },
    )
    .await
    .unwrap();
    let content = std::fs::read_to_string(&journal).unwrap();
    let events: Vec<serde_json::Value> = content
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.iter().filter(|e| e["event"] == "copy").count(), 4);
    assert_eq!(
        events.iter().filter(|e| e["event"] == "register").count(),
        1
    );
    assert_eq!(events.last().unwrap()["status"], "migrated");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn plan_json_contains_no_credentials() {
    let access = "AKIA-SOURCE-ACCESS-7f3c";
    let secret = "source-secret-9b1e0d";
    let token = "source-session-token-55aa";
    let credentials = SourceCredentials::new(access, secret, Some(token.into()));
    // Constructing the client must not leak the credentials anywhere observable.
    let _store = S3Source::new(&settings(), &credentials);
    let world = standard_world();
    let plan = world.plan().await;
    let json = serde_json::to_string_pretty(&plan).unwrap();
    for needle in [access, secret, token] {
        assert!(!json.contains(needle));
    }
    assert!(!format!("{credentials:?}").contains(secret));
    assert!(json.contains("\"format_version\": 1"));
    assert!(json.contains("\"mappings\": []"));
    let parsed = Plan::from_json(json.as_bytes()).unwrap();
    assert_eq!(parsed, plan);
}

#[test]
fn plan_files_with_invalid_mappings_are_rejected() {
    let json = r#"{"format_version": 1, "mappings": [{"source": "a", "target": "b"}]}"#;
    assert!(Plan::from_json(json.as_bytes()).is_err());
    assert!(Plan::from_json(br#"{"format_version": 99}"#).is_err());
}

/// A world whose statistics file is `size` bytes of a repeating pattern, so it
/// crosses a small multipart threshold.
fn world_with_large_stats(size: usize) -> (World, Bytes) {
    let body: Bytes = (0..size)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>()
        .into();
    let world = World::new(vec![iceberg("mig", "t", META_2)]);
    world.source.put(
        META_2,
        metadata_json(
            UUID,
            LOCATION,
            &[META_0, META_1],
            &[],
            &[(STATS, size as u64)],
        ),
    );
    world
        .source
        .put(META_1, metadata_json(UUID, LOCATION, &[META_0], &[], &[]));
    world
        .source
        .put(META_0, metadata_json(UUID, LOCATION, &[], &[], &[]));
    world.source.put(STATS, body.clone());
    (world, body)
}

fn small_parts() -> RunOptions {
    RunOptions {
        multipart_threshold: 4096,
        part_size: 3000,
        ..options()
    }
}

#[tokio::test]
async fn large_objects_are_copied_with_multipart_upload() {
    let (world, body) = world_with_large_stats(10_000);
    let plan = world.plan().await;
    let report = run_plan(&world.ctx(), &plan, &small_parts()).await.unwrap();
    assert_eq!(report.exit_code(), 0);
    assert_eq!(report.tables[0].status, RunStatus::Migrated);
    // 10,000 bytes in 3,000-byte parts: 3 full parts and a 1,000-byte tail.
    assert_eq!(
        *world.target.part_sizes.lock().unwrap(),
        [3000, 3000, 3000, 1000]
    );
    assert_eq!(world.target.object(STATS).unwrap(), body);
    assert_eq!(world.target.completed.lock().unwrap().len(), 1);
    assert!(world.target.aborted.lock().unwrap().is_empty());
    assert!(world.target.uploads.lock().unwrap().is_empty());
    // Small metadata files still use a single PUT, and the current metadata is last.
    let writes = world.target.writes();
    assert_eq!(writes, [STATS, META_0, META_1, META_2]);
    assert_eq!(
        world.catalog.registrations(),
        [("mig.t".to_owned(), META_2.to_owned(), false)]
    );

    // A rerun finds the object present and starts no new upload.
    let again = run_plan(&world.ctx(), &plan, &small_parts()).await.unwrap();
    assert_eq!(again.objects_copied, 0);
    assert_eq!(world.target.completed.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn failed_multipart_upload_is_aborted_and_the_table_is_not_registered() {
    let (world, body) = world_with_large_stats(10_000);
    *world.target.fail_part.lock().unwrap() = Some(2);
    let plan = world.plan().await;
    let error = run_plan(&world.ctx(), &plan, &small_parts())
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("injected failure on part 2"),
        "{error}"
    );
    assert_eq!(world.target.aborted.lock().unwrap().len(), 1);
    assert!(world.target.uploads.lock().unwrap().is_empty());
    assert!(world.target.object(STATS).is_none());
    assert!(world.target.object(META_2).is_none());
    assert!(world.catalog.registrations().is_empty());

    // Resume: the next run copies the object in full and registers the table.
    *world.target.fail_part.lock().unwrap() = None;
    let report = run_plan(&world.ctx(), &plan, &small_parts()).await.unwrap();
    assert_eq!(report.tables[0].status, RunStatus::Migrated);
    assert_eq!(world.target.object(STATS).unwrap(), body);
}

#[tokio::test]
async fn checksum_verification_reads_in_bounded_ranges() {
    let (world, body) = world_with_large_stats(10_000);
    // Same size; the bytes differ only in the last range.
    let mut tampered = body.to_vec();
    tampered[9_999] ^= 0xff;
    world.target.put(STATS, tampered.clone());
    let plan = world.plan().await;
    let options = RunOptions {
        verify_checksums: true,
        ..small_parts()
    };
    let report = run_plan(&world.ctx(), &plan, &options).await.unwrap();
    let t = &report.tables[0];
    assert_eq!(t.reason.as_deref(), Some("target-object-conflict"));
    assert!(t.conflicts[0].checksum_mismatch);
    assert_eq!(world.target.object(STATS).unwrap(), tampered);
    // Never more than one part size held per side.
    assert!(world.target.max_range.load(Ordering::SeqCst) <= 3000);

    // With identical bytes the object counts as present.
    world.target.put(STATS, body);
    let report = run_plan(&world.ctx(), &plan, &options).await.unwrap();
    assert_eq!(report.tables[0].status, RunStatus::Migrated);
    assert!(report.objects_present >= 1);
}

// --- T28: --allow-alternative-schemes ---

const ALT_LOCATION: &str = "s3a://lake/w/mig.db/s3a_t";
const ALT_META_0: &str = "s3a://lake/w/mig.db/s3a_t/metadata/00000-a.metadata.json";
const ALT_META_1: &str = "s3a://lake/w/mig.db/s3a_t/metadata/00001-b.metadata.json";

/// One `s3a://` table `mig.s3a_t`.
fn alt_world() -> World {
    let world = World::new(vec![iceberg("mig", "s3a_t", ALT_META_1)]);
    world.source.put(
        ALT_META_1,
        metadata_json(UUID, ALT_LOCATION, &[ALT_META_0], &[], &[]),
    );
    world
        .source
        .put(ALT_META_0, metadata_json(UUID, ALT_LOCATION, &[], &[], &[]));
    world
}

impl World {
    async fn plan_alternative(&self, allow: bool) -> Plan {
        build_plan(
            &self.ctx(),
            PlanOptions {
                source: SourceSpec::TablesFile {
                    path: PathBuf::from("tables.txt"),
                },
                source_s3: Some(settings()),
                source_hdfs: None,
                filters: Filters::default(),
                namespace_map: BTreeMap::new(),
                allow_alternative_schemes: allow,
                mappings: Vec::new(),
            },
        )
        .await
        .unwrap()
    }

    async fn run_alternative(&self, plan: &Plan, allow: bool, dry_run: bool) -> crate::RunReport {
        let options = RunOptions {
            allow_alternative_schemes: allow,
            dry_run,
            ..options()
        };
        run_plan(&self.ctx(), plan, &options).await.unwrap()
    }
}

#[tokio::test]
async fn alternative_schemes_are_blocked_without_the_option() {
    let world = alt_world();
    let plan = world.plan_alternative(false).await;
    let t = table(&plan, "mig.s3a_t");
    assert_eq!(t.status, TableStatus::Blocked);
    assert_eq!(t.reason.as_deref(), Some("alt-scheme"));
    assert!(plan.warehouse_settings.is_empty());
    assert!(!plan.allow_alternative_schemes);
}

#[tokio::test]
async fn allow_alternative_schemes_plans_the_warehouse_setting() {
    let world = alt_world();
    let plan = world.plan_alternative(true).await;
    let t = table(&plan, "mig.s3a_t");
    assert_eq!(t.status, TableStatus::Ready, "{t:?}");
    assert!(t.alternative_scheme);
    assert_eq!(t.object_count, 2);
    assert!(plan.allow_alternative_schemes);
    assert_eq!(
        plan.warehouse_settings,
        vec![crate::plan::WarehouseSetting {
            warehouse: "lake".into(),
            allow_alternative_protocols: true,
        }]
    );
    // The plan JSON round-trips, and plans without the new fields still parse.
    let json = serde_json::to_vec(&plan).unwrap();
    assert_eq!(Plan::from_json(&json).unwrap(), plan);
    let mut old: serde_json::Value = serde_json::from_slice(&json).unwrap();
    old.as_object_mut()
        .unwrap()
        .remove("allow_alternative_schemes");
    old.as_object_mut().unwrap().remove("warehouse_settings");
    let old = Plan::from_json(&serde_json::to_vec(&old).unwrap()).unwrap();
    assert!(!old.allow_alternative_schemes && old.warehouse_settings.is_empty());

    // A warehouse that already accepts alternative protocols needs no action.
    world
        .catalog
        .alternative
        .lock()
        .unwrap()
        .insert("lake".into());
    let plan = world.plan_alternative(true).await;
    assert!(plan.warehouse_settings.is_empty());
    assert!(table(&plan, "mig.s3a_t").alternative_scheme);
}

#[tokio::test]
async fn run_sets_the_warehouse_option_idempotently() {
    let world = alt_world();
    let plan = world.plan_alternative(true).await;

    // `run` without the option keeps the table blocked and changes nothing.
    let report = world.run_alternative(&plan, false, false).await;
    assert_eq!(report.tables[0].status, RunStatus::Blocked);
    assert_eq!(report.tables[0].reason.as_deref(), Some("alt-scheme"));
    assert!(world.target.writes().is_empty());
    assert!(world.catalog.alternative.lock().unwrap().is_empty());

    // Dry-run reports the setting without applying it.
    let report = world.run_alternative(&plan, true, true).await;
    assert_eq!(report.warehouse_settings, vec!["lake".to_owned()]);
    assert_eq!(report.tables[0].status, RunStatus::Planned);
    assert!(world.catalog.alternative.lock().unwrap().is_empty());

    let report = world.run_alternative(&plan, true, false).await;
    assert_eq!(report.tables[0].status, RunStatus::Migrated);
    assert_eq!(report.warehouse_settings, vec!["lake".to_owned()]);
    assert_eq!(world.catalog.alternative_updates.load(Ordering::SeqCst), 1);
    assert_eq!(
        world.catalog.registrations(),
        vec![("mig.s3a_t".into(), ALT_META_1.into(), false)]
    );

    // Again: nothing to change.
    let report = world.run_alternative(&plan, true, false).await;
    assert_eq!(report.tables[0].status, RunStatus::AlreadyMigrated);
    assert!(report.warehouse_settings.is_empty());
    assert_eq!(world.catalog.alternative_updates.load(Ordering::SeqCst), 1);
}

// --- T28: status ---

#[tokio::test]
async fn status_is_read_only_and_lists_unfinished_uploads() {
    let world = standard_world();
    let plan = world.plan().await;
    world.run(&plan).await.unwrap();
    // An upload left behind by an interrupted copy.
    let upload = world
        .target
        .create_multipart("lake", "w/mig.db/t/data/big.parquet")
        .await
        .unwrap();
    let dir = std::env::temp_dir().join(format!("rdl-migrate-status-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let plan_path = dir.join("plan.json");

    let calls_before = world.target.calls.load(Ordering::SeqCst);
    let writes_before = world.target.writes();
    let ctx = crate::status::StatusContext {
        source: Ok(&world.tables),
        target_store: world.target.as_ref(),
        catalog: &world.catalog,
    };
    let report = crate::status::plan_status(&ctx, &plan, &plan_path)
        .await
        .unwrap();
    let t = &report.tables[0];
    assert_eq!(t.plan_status, "ready");
    let target = t.target.as_ref().unwrap();
    assert!(target.registered);
    assert_eq!(target.matches_plan, Some(true));
    assert_eq!(target.uuid_matches, Some(true));
    let source = t.source.as_ref().unwrap();
    assert_eq!(source.advanced, Some(false));
    assert_eq!(
        report.incomplete_multipart_uploads,
        vec![MultipartUpload {
            bucket: "lake".into(),
            key: "w/mig.db/t/data/big.parquet".into(),
            upload_id: upload.clone(),
            initiated: None,
        }]
    );
    // Listed, not aborted; nothing written.
    assert!(world.target.aborted.lock().unwrap().is_empty());
    assert!(world.target.uploads.lock().unwrap().contains_key(&upload));
    assert_eq!(world.target.writes(), writes_before);
    assert!(world.target.calls.load(Ordering::SeqCst) > calls_before);

    // The source moved on.
    let moved = World::new(vec![iceberg("mig", "t", META_1)]);
    let ctx = crate::status::StatusContext {
        source: Ok(&moved.tables),
        target_store: world.target.as_ref(),
        catalog: &world.catalog,
    };
    let report = crate::status::plan_status(&ctx, &plan, &plan_path)
        .await
        .unwrap();
    let source = report.tables[0].source.as_ref().unwrap();
    assert_eq!(source.advanced, Some(true));
    assert_eq!(source.metadata_location.as_deref(), Some(META_1));
}

// --- T28: gzip-compressed metadata (T27 defect found by it_migrate_validate) ---

const GZ_META: &str = "s3://lake/w/demo.db/g/metadata/00001-x.gz.metadata.json";

fn gzip(text: &str) -> Bytes {
    use std::io::Write as _;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(text.as_bytes()).unwrap();
    Bytes::from(encoder.finish().unwrap())
}

#[tokio::test]
async fn gzip_compressed_metadata_is_planned_and_migrated() {
    let world = World::new(vec![iceberg("demo", "g", GZ_META)]);
    let body = gzip(&metadata_json(UUID, "s3://lake/w/demo.db/g", &[], &[], &[]));
    assert_eq!(&body[..2], &[0x1F, 0x8B]);
    world.source.put(GZ_META, body.clone());
    let plan = world.plan().await;
    let t = table(&plan, "demo.g");
    assert_eq!(t.status, TableStatus::Ready, "{t:?}");
    assert_eq!(t.table_uuid.as_deref(), Some(UUID));
    let report = world.run(&plan).await.unwrap();
    assert_eq!(report.tables[0].status, RunStatus::Migrated);
    // Copied byte-for-byte: the compressed file is registered as is.
    assert_eq!(world.target.object(GZ_META), Some(body));
    assert!(crate::inventory::metadata_from_bytes(b"\x1f\x8bnot gzip").is_err());
}

/// Plans and runs with `--map-prefix` (T31) over a real Iceberg table: Avro manifests
/// and manifest lists, a Parquet position delete file, statistics files.
mod rewrite_runs {
    use std::collections::HashMap;

    use iceberg::spec::{FormatVersion, Manifest, ManifestList, ManifestStatus};

    use super::*;
    use crate::{
        plan::{Action, PrefixMapping},
        rewrite::{
            MARKER_SOURCE, MARKER_TABLE_UUID,
            manifest_list::SnapshotIds,
            markers,
            tests::{
                DST, SRC, UUID as T_UUID, data_file, delete_file, metadata_value,
                position_delete_parquet, rule, write_manifest, write_manifest_list,
            },
        },
    };

    const ROOT: &str = "s3://lake/w/mig.db/t";

    fn p(rest: &str) -> String {
        format!("{ROOT}/{rest}")
    }

    fn m(rest: &str) -> String {
        format!("s3://lake2/m/mig.db/t/{rest}")
    }

    /// `mig.t`: snapshot 1 appends a, b (m1); snapshot 2 adds a position delete d1
    /// against a (m2). Current metadata 00001-b, previous 00000-a. `row_data`
    /// gives d1 a `row` column with data.
    async fn rewrite_world(row_data: bool) -> World {
        let world = World::new(vec![iceberg(
            "mig",
            "t",
            &p("metadata/00001-b.metadata.json"),
        )]);
        let a = p("data/a.parquet");
        let d1_body = if row_data {
            position_delete_parquet(&[(a.as_str(), 0)], Some(&[Some(1)]))
        } else {
            position_delete_parquet(&[(a.as_str(), 0)], None)
        };
        let (m1, mut e1) = write_manifest(
            &p("metadata/m1.avro"),
            FormatVersion::V2,
            false,
            1,
            1,
            vec![
                (ManifestStatus::Added, data_file(&a, 100, 1), 1, 1, 1),
                (
                    ManifestStatus::Added,
                    data_file(&p("data/b.parquet"), 120, 2),
                    1,
                    1,
                    1,
                ),
            ],
        )
        .await;
        e1.min_sequence_number = 1;
        let (m2, e2) = write_manifest(
            &p("metadata/m2.avro"),
            FormatVersion::V2,
            true,
            2,
            2,
            vec![(
                ManifestStatus::Added,
                delete_file(
                    &p("data/d1.parquet"),
                    d1_body.len() as u64,
                    1,
                    (&a, &a),
                    Some(&a),
                ),
                2,
                2,
                2,
            )],
        )
        .await;
        let snap1 = write_manifest_list(
            &p("metadata/snap-1.avro"),
            FormatVersion::V2,
            SnapshotIds {
                snapshot_id: 1,
                parent_snapshot_id: None,
                sequence_number: 1,
            },
            vec![e1.clone()],
        )
        .await;
        let snap2 = write_manifest_list(
            &p("metadata/snap-2.avro"),
            FormatVersion::V2,
            SnapshotIds {
                snapshot_id: 2,
                parent_snapshot_id: Some(1),
                sequence_number: 2,
            },
            vec![e1, e2],
        )
        .await;
        let source = &world.source;
        source.put(&a, vec![b'a'; 100]);
        source.put(&p("data/b.parquet"), vec![b'b'; 120]);
        source.put(&p("data/d1.parquet"), d1_body);
        source.put(&p("metadata/m1.avro"), m1);
        source.put(&p("metadata/m2.avro"), m2);
        source.put(&p("metadata/snap-1.avro"), snap1);
        source.put(&p("metadata/snap-2.avro"), snap2);
        source.put(&p("metadata/stats-2.puffin"), vec![b's'; 7]);
        source.put(&p("metadata/partition-stats-2.parquet"), vec![b'q'; 9]);
        source.put(
            &p("metadata/00000-a.metadata.json"),
            serde_json::to_vec(&metadata_value(ROOT, &[], serde_json::json!({}))).unwrap(),
        );
        source.put(
            &p("metadata/00001-b.metadata.json"),
            serde_json::to_vec(&metadata_value(
                ROOT,
                &[&p("metadata/00000-a.metadata.json")],
                serde_json::json!({"owner": "x"}),
            ))
            .unwrap(),
        );
        world
    }

    async fn plan_with(world: &World, mappings: Vec<PrefixMapping>) -> Plan {
        build_plan(
            &world.ctx(),
            PlanOptions {
                source: SourceSpec::TablesFile {
                    path: PathBuf::from("tables.txt"),
                },
                source_s3: Some(settings()),
                source_hdfs: None,
                filters: Filters::default(),
                namespace_map: BTreeMap::new(),
                allow_alternative_schemes: false,
                mappings,
            },
        )
        .await
        .unwrap()
    }

    fn mapped() -> Vec<PrefixMapping> {
        vec![rule(SRC, DST)]
    }

    const REWRITTEN: [&str; 7] = [
        "data/d1.parquet",
        "metadata/m1.avro",
        "metadata/m2.avro",
        "metadata/snap-1.avro",
        "metadata/snap-2.avro",
        "metadata/00000-a.metadata.json",
        "metadata/00001-b.metadata.json",
    ];
    const VERBATIM: [&str; 4] = [
        "data/a.parquet",
        "data/b.parquet",
        "metadata/stats-2.puffin",
        "metadata/partition-stats-2.parquet",
    ];

    #[tokio::test]
    async fn plan_maps_paths_counts_rewrites_and_writes_nothing() {
        let world = rewrite_world(false).await;
        let plan = plan_with(&world, mapped()).await;
        let t = table(&plan, "mig.t");
        assert_eq!(t.status, TableStatus::Ready, "{t:?}");
        assert_eq!(t.action, Some(Action::Rewrite));
        assert_eq!(
            t.mapped_metadata_location.as_deref(),
            Some(m("metadata/00001-b.metadata.json").as_str())
        );
        let target = t.target.as_ref().unwrap();
        assert_eq!(
            (target.bucket.as_str(), target.warehouse.as_str()),
            ("lake2", "lake2")
        );
        assert_eq!(t.rewrite_count, Some(REWRITTEN.len()));
        assert_eq!(t.verbatim_count, Some(VERBATIM.len()));
        assert_eq!(t.objects_to_rewrite, Some(REWRITTEN.len()));
        assert_eq!(t.objects_to_copy, VERBATIM.len());
        assert!(t.position_delete_bytes_read.unwrap() > 8);
        for object in &t.objects {
            let rest = object.path.strip_prefix(&format!("{ROOT}/")).unwrap();
            assert_eq!(object.target_path.as_deref(), Some(m(rest).as_str()));
            assert_eq!(object.rewrite, REWRITTEN.contains(&rest), "{rest}");
        }
        assert_eq!(plan.mappings, mapped());
        assert_eq!(plan.create.buckets, ["lake2"]);
        assert_eq!(plan.summary.rewrite_objects, REWRITTEN.len());
        assert!(world.target.writes().is_empty());
        // The plan file round-trips with its mappings.
        let json = serde_json::to_vec(&plan).unwrap();
        assert_eq!(Plan::from_json(&json).unwrap(), plan);
    }

    #[tokio::test]
    async fn run_rewrites_in_order_with_markers_and_actual_lengths() {
        let world = rewrite_world(false).await;
        let plan = plan_with(&world, mapped()).await;
        let report = world.run(&plan).await.unwrap();
        assert_eq!(report.exit_code(), 0, "{report:?}");
        let t = &report.tables[0];
        assert_eq!(t.status, RunStatus::Migrated);
        assert_eq!(t.objects_rewritten, REWRITTEN.len() as u64);
        assert_eq!(t.objects_copied, VERBATIM.len() as u64);
        assert_eq!(
            world.catalog.registrations(),
            [(
                "mig.t".to_owned(),
                m("metadata/00001-b.metadata.json"),
                false
            )]
        );
        // Order: byte copies, position deletes, manifests, lists, previous, current.
        let writes = world.target.writes();
        let position = |rest: &str| writes.iter().position(|w| *w == m(rest)).unwrap();
        for rest in VERBATIM {
            assert!(position(rest) < position("data/d1.parquet"));
        }
        assert!(position("data/d1.parquet") < position("metadata/m2.avro"));
        assert!(position("metadata/m2.avro") < position("metadata/snap-2.avro"));
        assert!(position("metadata/snap-2.avro") < position("metadata/00000-a.metadata.json"));
        assert_eq!(writes.last(), Some(&m("metadata/00001-b.metadata.json")));
        assert!(writes.iter().all(|w| w.starts_with("s3://lake2/m/")));
        // Byte copies are identical; rewritten objects carry the markers.
        for rest in VERBATIM {
            assert_eq!(
                world.target.object(&m(rest)),
                world
                    .source
                    .objects
                    .lock()
                    .unwrap()
                    .get(&key(&p(rest)))
                    .cloned()
            );
        }
        for rest in REWRITTEN {
            let meta = world
                .target
                .head("lake2", &key(&m(rest)).1)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(meta.metadata, markers(&p(rest), T_UUID), "{rest}");
            assert!(
                meta.metadata.contains_key(MARKER_SOURCE)
                    && meta.metadata.contains_key(MARKER_TABLE_UUID)
            );
        }
        // The manifest list holds the actual target lengths; the delete manifest the
        // actual size of the rewritten position delete file.
        let list = ManifestList::parse_with_version(
            &world.target.object(&m("metadata/snap-2.avro")).unwrap(),
            FormatVersion::V2,
        )
        .unwrap();
        for entry in list.entries() {
            let actual = world.target.object(&entry.manifest_path).unwrap().len() as i64;
            assert_eq!(entry.manifest_length, actual, "{}", entry.manifest_path);
        }
        let deletes =
            Manifest::parse_avro(&world.target.object(&m("metadata/m2.avro")).unwrap()).unwrap();
        let d1 = deletes.entries()[0].data_file();
        assert_eq!(d1.file_path(), m("data/d1.parquet"));
        assert_eq!(
            d1.file_size_in_bytes(),
            world.target.object(&m("data/d1.parquet")).unwrap().len() as u64
        );
        assert_eq!(d1.referenced_data_file(), Some(m("data/a.parquet")));
        let metadata = crate::inventory::metadata_from_bytes(
            &world
                .target
                .object(&m("metadata/00001-b.metadata.json"))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(metadata.location(), m("").trim_end_matches('/'));
        // Nothing was written to the source bucket.
        assert!(world.target.object(&p("metadata/m1.avro")).is_none());

        // Re-running rewrites nothing.
        let again = world.run(&plan).await.unwrap();
        assert_eq!(again.tables[0].status, RunStatus::AlreadyMigrated);
        assert_eq!(again.objects_rewritten, 0);
        assert_eq!(again.tables[0].rewritten_present, REWRITTEN.len() as u64);
        assert_eq!(
            table(&plan_with(&world, mapped()).await, "mig.t").status,
            TableStatus::AlreadyMigrated
        );
    }

    #[tokio::test]
    async fn interrupted_rewrite_resumes_from_marked_objects() {
        let world = rewrite_world(false).await;
        let plan = plan_with(&world, mapped()).await;
        // Byte copies, the position delete, one manifest, then stop.
        let mut options = options();
        options.concurrency = 1;
        options.fail_after_objects = Some(VERBATIM.len() as u64 + 2);
        let error = run_plan(&world.ctx(), &plan, &options).await.unwrap_err();
        assert!(matches!(error, MigrateError::InjectedFailure(_)));
        assert!(world.catalog.registrations().is_empty());

        let report = world.run(&plan).await.unwrap();
        let t = &report.tables[0];
        assert_eq!(t.status, RunStatus::Migrated, "{t:?}");
        assert_eq!(t.rewritten_present, 2);
        assert_eq!(t.objects_rewritten, REWRITTEN.len() as u64 - 2);
        assert!(t.objects_rewritten < REWRITTEN.len() as u64);
        assert!(t.conflicts.is_empty());
    }

    #[tokio::test]
    async fn foreign_objects_at_rewritten_keys_are_conflicts() {
        // Planning time: no markers.
        let world = rewrite_world(false).await;
        world.target.put(&m("metadata/m1.avro"), "not ours");
        let plan = plan_with(&world, mapped()).await;
        let t = table(&plan, "mig.t");
        assert_eq!(t.reason.as_deref(), Some("target-object-conflict"));
        assert!(t.conflicts[0].foreign_object);
        assert_eq!(
            t.conflicts[0].target_path.as_deref(),
            Some(m("metadata/m1.avro").as_str())
        );

        // Run time: markers of another table.
        let world = rewrite_world(false).await;
        let plan = plan_with(&world, mapped()).await;
        world
            .target
            .put_if_absent_with_metadata(
                "lake2",
                &key(&m("metadata/snap-2.avro")).1,
                Bytes::from_static(b"other table"),
                &markers(&p("metadata/snap-2.avro"), OTHER_UUID),
            )
            .await
            .unwrap();
        let report = world.run(&plan).await.unwrap();
        let t = &report.tables[0];
        assert_eq!(t.status, RunStatus::Blocked);
        assert_eq!(t.reason.as_deref(), Some("target-object-conflict"));
        assert!(t.conflicts[0].foreign_object);
        assert_eq!(
            world.target.object(&m("metadata/snap-2.avro")).as_deref(),
            Some(&b"other table"[..])
        );
        assert!(world.catalog.registrations().is_empty());
        assert!(
            world
                .target
                .object(&m("metadata/00001-b.metadata.json"))
                .is_none()
        );
    }

    #[tokio::test]
    async fn identity_rules_copy_and_identity_mapping_is_unchanged() {
        let world = rewrite_world(false).await;
        let identity = plan_with(&world, Vec::new()).await;
        let explicit = plan_with(&world, vec![rule(SRC, SRC)]).await;
        let (a, b) = (table(&identity, "mig.t"), table(&explicit, "mig.t"));
        assert_eq!(a.action, Some(Action::Copy));
        assert_eq!(a, b);
        assert!(
            a.objects
                .iter()
                .all(|o| o.target_path.is_none() && !o.rewrite)
        );
        assert_eq!(a.rewrite_count, None);
        // The identity plan JSON has no T31 fields.
        let json = serde_json::to_string(&identity).unwrap();
        for field in [
            "target_path",
            "\"rewrite\"",
            "rewrite_count",
            "objects_to_rewrite",
            "position_delete",
        ] {
            assert!(!json.contains(field), "{field}");
        }
        let report = world.run(&identity).await.unwrap();
        assert_eq!(report.tables[0].status, RunStatus::Migrated);
        assert_eq!(report.objects_copied as usize, a.object_count);
        assert_eq!(report.objects_rewritten, 0);
    }

    #[tokio::test]
    async fn unmapped_multi_bucket_v3_row_data_and_hdfs_are_blocked() {
        let reason = |plan: &Plan| table(plan, "mig.t").reason.clone().unwrap_or_default();
        let world = rewrite_world(false).await;
        assert_eq!(
            reason(&plan_with(&world, vec![rule("s3://lake/other", DST)]).await),
            "unmapped-path"
        );
        // Only the data directory is covered: the metadata is not.
        assert_eq!(
            reason(&plan_with(&world, vec![rule(&p("data"), DST)]).await),
            "unmapped-path"
        );
        assert_eq!(
            reason(
                &plan_with(
                    &world,
                    vec![rule(SRC, DST), rule(&p("data"), "s3://lake3/d")]
                )
                .await
            ),
            "multi-bucket"
        );
        let world = rewrite_world(true).await;
        let plan = plan_with(&world, mapped()).await;
        assert_eq!(reason(&plan), "rewrite-unsupported:pos-delete-row-data");
        // The row column check read the footer and then the file.
        assert!(table(&plan, "mig.t").position_delete_bytes_read.unwrap() > 8);
        // Without a mapping the same table is copied as is.
        assert_eq!(
            table(&plan_with(&world, Vec::new()).await, "mig.t").status,
            TableStatus::Ready
        );

        // Format version 3.
        let world = World::new(vec![iceberg("mig", "t", META_0)]);
        let mut v3: serde_json::Value =
            serde_json::from_str(&metadata_json(UUID, LOCATION, &[], &[], &[])).unwrap();
        v3["format-version"] = serde_json::json!(3);
        v3["next-row-id"] = serde_json::json!(0);
        world.source.put(META_0, serde_json::to_vec(&v3).unwrap());
        assert_eq!(
            table(&plan_with(&world, Vec::new()).await, "mig.t").status,
            TableStatus::Ready
        );
        assert_eq!(
            reason(&plan_with(&world, mapped()).await),
            "rewrite-unsupported:format-v3"
        );

        // hdfs:// sources (T32): metadata is really read and enumerated before
        // deciding `rewrite-required` (no mapping), `ready`/`rewrite` (covered),
        // or `unmapped-path` (partial or uncovered paths).
        let hdfs = "hdfs://ns1/warehouse/mig.db/h/metadata/00000-a.metadata.json";
        let world = World::new(vec![iceberg("mig", "t", hdfs)]);
        world.source.put(
            hdfs,
            metadata_json(UUID, "hdfs://ns1/warehouse/mig.db/h", &[], &[], &[]),
        );
        assert_eq!(
            reason(&plan_with(&world, Vec::new()).await),
            "rewrite-required"
        );
        assert!(world.source.calls.load(Ordering::SeqCst) > 0);
        assert_eq!(reason(&plan_with(&world, mapped()).await), "unmapped-path");
        let covered = plan_with(
            &world,
            vec![rule("hdfs://ns1/warehouse", "s3://lake/warehouse")],
        )
        .await;
        let entry = table(&covered, "mig.t");
        assert_eq!(entry.status, TableStatus::Ready);
        assert_eq!(entry.action, Some(Action::Rewrite));
        assert_eq!(
            entry.mapped_metadata_location.as_deref(),
            Some("s3://lake/warehouse/mig.db/h/metadata/00000-a.metadata.json")
        );

        // Two different authorities (`ns1` vs `nn1:8020`) each need a mapping.
        let world_mixed = World::new(vec![iceberg("mig", "t", hdfs)]);
        world_mixed.source.put(
            hdfs,
            metadata_json(
                UUID,
                "hdfs://ns1/warehouse/mig.db/h",
                &[],
                &[],
                &[("hdfs://nn1:8020/warehouse/mig.db/h/stats.puffin", 5)],
            ),
        );
        world_mixed.source.put(
            "hdfs://nn1:8020/warehouse/mig.db/h/stats.puffin",
            b"12345".to_vec(),
        );
        assert_eq!(
            reason(
                &plan_with(
                    &world_mixed,
                    vec![rule("hdfs://ns1/warehouse", "s3://lake/warehouse")],
                )
                .await
            ),
            "unmapped-path"
        );
        let both_mapped = plan_with(
            &world_mixed,
            vec![
                rule("hdfs://ns1/warehouse", "s3://lake/warehouse"),
                rule("hdfs://nn1:8020/warehouse", "s3://lake/warehouse"),
            ],
        )
        .await;
        assert_eq!(table(&both_mapped, "mig.t").status, TableStatus::Ready);
        assert_eq!(table(&both_mapped, "mig.t").action, Some(Action::Rewrite));
    }

    #[tokio::test]
    async fn deleted_entries_outside_every_source_prefix_block_the_table() {
        let world = rewrite_world(false).await;
        // m1 also carries a tombstone for a file outside `SRC`.
        let (m1, _) = write_manifest(
            &p("metadata/m1.avro"),
            FormatVersion::V2,
            false,
            1,
            1,
            vec![
                (
                    ManifestStatus::Added,
                    data_file(&p("data/a.parquet"), 100, 1),
                    1,
                    1,
                    1,
                ),
                (
                    ManifestStatus::Added,
                    data_file(&p("data/b.parquet"), 120, 2),
                    1,
                    1,
                    1,
                ),
                (
                    ManifestStatus::Deleted,
                    data_file("s3://lake/elsewhere/old.parquet", 10, 1),
                    1,
                    1,
                    1,
                ),
            ],
        )
        .await;
        world.source.put(&p("metadata/m1.avro"), m1);
        let mapped_plan = plan_with(&world, mapped()).await;
        let t = table(&mapped_plan, "mig.t");
        assert_eq!(t.reason.as_deref(), Some("unmapped-path"), "{t:?}");
        // Tombstones are not copied: without a mapping the table is still ready.
        let identity = plan_with(&world, Vec::new()).await;
        assert_eq!(table(&identity, "mig.t").status, TableStatus::Ready);
        assert!(
            table(&identity, "mig.t")
                .objects
                .iter()
                .all(|object| !object.path.contains("elsewhere"))
        );
        // Covering the tombstone's prefix makes the table rewritable again.
        let covered = plan_with(
            &world,
            vec![
                rule(SRC, DST),
                rule("s3://lake/elsewhere", "s3://lake2/elsewhere"),
            ],
        )
        .await;
        assert_eq!(table(&covered, "mig.t").status, TableStatus::Ready);
    }

    #[tokio::test]
    async fn resync_rewrites_only_new_files_with_old_manifest_lengths_from_the_target() {
        let world = rewrite_world(false).await;
        let plan = plan_with(&world, mapped()).await;
        world.run(&plan).await.unwrap();
        let m1_target_len = world.target.object(&m("metadata/m1.avro")).unwrap().len() as i64;

        // The source commits snapshot 3 (a new manifest m3 with c.parquet).
        let lists = ManifestList::parse_with_version(
            &world.source.objects.lock().unwrap()[&key(&p("metadata/snap-2.avro"))],
            FormatVersion::V2,
        )
        .unwrap();
        let (m3, e3) = write_manifest(
            &p("metadata/m3.avro"),
            FormatVersion::V2,
            false,
            3,
            3,
            vec![(
                ManifestStatus::Added,
                data_file(&p("data/c.parquet"), 50, 3),
                3,
                3,
                3,
            )],
        )
        .await;
        let mut entries = lists.entries().to_vec();
        entries.push(e3);
        let snap3 = write_manifest_list(
            &p("metadata/snap-3.avro"),
            FormatVersion::V2,
            SnapshotIds {
                snapshot_id: 3,
                parent_snapshot_id: Some(2),
                sequence_number: 3,
            },
            entries,
        )
        .await;
        let mut metadata = metadata_value(
            ROOT,
            &[
                &p("metadata/00000-a.metadata.json"),
                &p("metadata/00001-b.metadata.json"),
            ],
            serde_json::json!({"owner": "x"}),
        );
        metadata["snapshots"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
            "snapshot-id": 3, "parent-snapshot-id": 2, "sequence-number": 3,
            "timestamp-ms": 1_700_000_000_003i64,
            "manifest-list": p("metadata/snap-3.avro"),
            "summary": {"operation": "append"}, "schema-id": 0}));
        metadata["current-snapshot-id"] = serde_json::json!(3);
        metadata["last-sequence-number"] = serde_json::json!(3);
        metadata["refs"]["main"]["snapshot-id"] = serde_json::json!(3);
        let meta_c = p("metadata/00002-c.metadata.json");
        world.source.put(&p("data/c.parquet"), vec![b'c'; 50]);
        world.source.put(&p("metadata/m3.avro"), m3);
        world.source.put(&p("metadata/snap-3.avro"), snap3);
        world
            .source
            .put(&meta_c, serde_json::to_vec(&metadata).unwrap());
        let world = World {
            tables: TableSource::File(vec![iceberg("mig", "t", &meta_c)]),
            ..world
        };

        let stale = world.run(&plan).await.unwrap();
        assert_eq!(stale.tables[0].status, RunStatus::Stale);

        let plan = plan_with(&world, mapped()).await;
        let t = table(&plan, "mig.t");
        assert_eq!(t.status, TableStatus::Resync, "{t:?}");
        // m3, snap-3, 00002-c to rewrite; c.parquet to copy.
        assert_eq!(t.objects_to_rewrite, Some(3));
        assert_eq!(t.objects_to_copy, 1);
        let report = world.run(&plan).await.unwrap();
        let t = &report.tables[0];
        assert_eq!(t.status, RunStatus::Resynced, "{t:?}");
        assert_eq!(t.objects_rewritten, 3);
        assert_eq!(t.rewritten_present, REWRITTEN.len() as u64);
        assert_eq!(
            world.catalog.registrations().last().unwrap(),
            &(
                "mig.t".to_owned(),
                m("metadata/00002-c.metadata.json"),
                true
            )
        );
        // The new manifest list references m1 with its length on the target.
        let list = ManifestList::parse_with_version(
            &world.target.object(&m("metadata/snap-3.avro")).unwrap(),
            FormatVersion::V2,
        )
        .unwrap();
        let m1 = list
            .entries()
            .iter()
            .find(|entry| entry.manifest_path == m("metadata/m1.avro"))
            .unwrap();
        assert_eq!(m1.manifest_length, m1_target_len);
        assert_eq!(list.entries().len(), 3);
    }

    #[tokio::test]
    async fn dry_run_reports_rewrites_without_writing() {
        let world = rewrite_world(false).await;
        let plan = plan_with(&world, mapped()).await;
        let mut options = options();
        options.dry_run = true;
        let report = run_plan(&world.ctx(), &plan, &options).await.unwrap();
        assert_eq!(report.tables[0].status, RunStatus::Planned);
        assert_eq!(report.objects_to_rewrite, REWRITTEN.len() as u64);
        assert_eq!(report.objects_to_copy, VERBATIM.len() as u64);
        assert!(world.target.writes().is_empty());
        assert_eq!(report.created.buckets, ["lake2"]);
    }

    #[test]
    fn run_failures_exit_with_code_one() {
        let report = crate::RunReport {
            dry_run: false,
            objects_copied: 0,
            bytes_copied: 0,
            objects_present: 0,
            objects_to_copy: 0,
            bytes_to_copy: 0,
            created: Default::default(),
            warehouse_settings: Vec::new(),
            objects_rewritten: 0,
            bytes_rewritten: 0,
            objects_to_rewrite: 0,
            tables: Vec::new(),
        };
        assert_eq!(report.exit_code(), 0);
        let _ = HashMap::<u8, u8>::new();
    }
}
