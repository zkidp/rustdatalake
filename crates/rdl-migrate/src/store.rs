//! Object storage access.
//!
//! [`SourceStore`] is read-only by construction: it has no write methods. T27 has an
//! S3 implementation; T32 adds HDFS behind the same trait. [`TargetStore`] is the
//! RustFS side and only writes with `If-None-Match: *`, so it never overwrites.

use std::{collections::BTreeMap, fmt, sync::Arc, time::Duration};

use async_trait::async_trait;
use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Credentials, Region, retry::RetryConfig, timeout::TimeoutConfig},
    error::{ProvideErrorMetadata, SdkError},
    primitives::ByteStream,
    types::{CompletedMultipartUpload, CompletedPart},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    error::{MigrateError, Result, StoreError},
    hdfs::HdfsSource,
    location::ObjectUri,
};

pub const ENV_ACCESS_KEY_ID: &str = "RDL_MIGRATE_SOURCE_ACCESS_KEY_ID";
pub const ENV_SECRET_ACCESS_KEY: &str = "RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY";
pub const ENV_SESSION_TOKEN: &str = "RDL_MIGRATE_SOURCE_SESSION_TOKEN";

/// Size, ETag and user metadata of an object.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObjectMeta {
    pub size: u64,
    pub etag: Option<String>,
    /// User metadata (`x-amz-meta-*`), keys lower-cased and without the prefix.
    pub metadata: BTreeMap<String, String>,
}

pub type StoreResult<T> = std::result::Result<T, StoreError>;

/// Read-only access to the source storage.
#[async_trait]
pub trait SourceStore: Send + Sync {
    /// `Ok(None)` when the object does not exist.
    async fn head(&self, bucket: &str, key: &str) -> StoreResult<Option<ObjectMeta>>;
    async fn get(&self, bucket: &str, key: &str) -> StoreResult<Bytes>;
    async fn get_range(&self, bucket: &str, key: &str, start: u64, len: u64) -> StoreResult<Bytes>;
    /// `(key, size)` of every object under `prefix`.
    async fn list(&self, bucket: &str, prefix: &str) -> StoreResult<Vec<(String, u64)>>;

    /// Scheme-aware `head`; defaults to delegating to [`Self::head`].
    async fn head_uri(&self, uri: &ObjectUri) -> StoreResult<Option<ObjectMeta>> {
        self.head(&uri.authority, &uri.key).await
    }

    /// Scheme-aware `get`; defaults to delegating to [`Self::get`].
    async fn get_uri(&self, uri: &ObjectUri) -> StoreResult<Bytes> {
        self.get(&uri.authority, &uri.key).await
    }

    /// Scheme-aware `get_range`; defaults to delegating to [`Self::get_range`].
    async fn get_range_uri(&self, uri: &ObjectUri, start: u64, len: u64) -> StoreResult<Bytes> {
        self.get_range(&uri.authority, &uri.key, start, len).await
    }

    /// Scheme-aware `list`; defaults to delegating to [`Self::list`].
    async fn list_uri(&self, uri: &ObjectUri) -> StoreResult<Vec<(String, u64)>> {
        self.list(&uri.authority, &uri.key).await
    }
}

/// Result of a conditional write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PutOutcome {
    Written,
    /// An object with this key already existed; nothing was written.
    AlreadyExists,
}

/// Access to the target storage (RustFS).
#[async_trait]
pub trait TargetStore: Send + Sync {
    async fn bucket_exists(&self, bucket: &str) -> StoreResult<bool>;
    async fn head(&self, bucket: &str, key: &str) -> StoreResult<Option<ObjectMeta>>;
    async fn get(&self, bucket: &str, key: &str) -> StoreResult<Bytes>;
    async fn get_range(&self, bucket: &str, key: &str, start: u64, len: u64) -> StoreResult<Bytes>;
    /// Write only if no object with this key exists.
    async fn put_if_absent(&self, bucket: &str, key: &str, body: Bytes) -> StoreResult<PutOutcome>;
    /// Like [`Self::put_if_absent`], with user metadata (`x-amz-meta-*`). Used for
    /// objects produced by path rewriting, which carry the D6 resume markers.
    async fn put_if_absent_with_metadata(
        &self,
        bucket: &str,
        key: &str,
        body: Bytes,
        metadata: &BTreeMap<String, String>,
    ) -> StoreResult<PutOutcome>;
    async fn create_multipart(&self, bucket: &str, key: &str) -> StoreResult<String>;
    async fn upload_part(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: i32,
        body: Bytes,
    ) -> StoreResult<String>;
    /// Complete only if no object with this key exists.
    async fn complete_multipart_if_absent(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        parts: Vec<(i32, String)>,
    ) -> StoreResult<PutOutcome>;
    async fn abort_multipart(&self, bucket: &str, key: &str, upload_id: &str) -> StoreResult<()>;
    /// Multipart uploads in `bucket` that were started but neither completed nor
    /// aborted (read-only: `ListMultipartUploads`).
    async fn list_multipart_uploads(&self, bucket: &str) -> StoreResult<Vec<MultipartUpload>>;
}

/// An unfinished multipart upload on the target (`rdl migrate status`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultipartUpload {
    pub bucket: String,
    pub key: String,
    pub upload_id: String,
    /// RFC 3339 start time, when the server reports one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initiated: Option<String>,
}

/// Read-only view of a [`TargetStore`] as a [`SourceStore`], so the same metadata
/// readers serve both sides of `rdl migrate validate`.
pub struct TargetReader<'a>(pub &'a dyn TargetStore);

#[async_trait]
impl SourceStore for TargetReader<'_> {
    async fn head(&self, bucket: &str, key: &str) -> StoreResult<Option<ObjectMeta>> {
        self.0.head(bucket, key).await
    }

    async fn get(&self, bucket: &str, key: &str) -> StoreResult<Bytes> {
        self.0.get(bucket, key).await
    }

    async fn get_range(&self, bucket: &str, key: &str, start: u64, len: u64) -> StoreResult<Bytes> {
        self.0.get_range(bucket, key, start, len).await
    }

    async fn list(&self, _bucket: &str, _prefix: &str) -> StoreResult<Vec<(String, u64)>> {
        Err(StoreError::Other(
            "listing is not available on the target reader".into(),
        ))
    }
}

/// Connection settings for the source S3 endpoint. Stored in the plan; holds no secrets.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceS3Settings {
    pub endpoint: String,
    pub region: String,
    #[serde(default)]
    pub virtual_host_style: bool,
}

impl SourceS3Settings {
    /// Validate the endpoint: an HTTP(S) URL without credentials, query or fragment.
    pub fn new(endpoint: &str, region: &str, virtual_host_style: bool) -> Result<Self> {
        let invalid = || {
            MigrateError::InvalidArgument(
                "--source-s3-endpoint must be an http(s) URL without credentials, query or fragment"
                    .into(),
            )
        };
        let url = reqwest::Url::parse(endpoint).map_err(|_| invalid())?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(invalid());
        }
        if region.trim().is_empty() {
            return Err(MigrateError::InvalidArgument(
                "--source-region must not be empty".into(),
            ));
        }
        Ok(Self {
            endpoint: endpoint.trim_end_matches('/').to_owned(),
            region: region.to_owned(),
            virtual_host_style,
        })
    }
}

/// Source credentials, read only from the environment. Never serialized or printed.
#[derive(Clone)]
pub struct SourceCredentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

impl fmt::Debug for SourceCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SourceCredentials(<redacted>)")
    }
}

impl SourceCredentials {
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> Self {
        Self {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token,
        }
    }

    /// Read `RDL_MIGRATE_SOURCE_ACCESS_KEY_ID`, `RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY`
    /// and the optional `RDL_MIGRATE_SOURCE_SESSION_TOKEN`.
    pub fn from_env() -> Result<Self> {
        let read = |name: &'static str| {
            std::env::var(name)
                .ok()
                .filter(|value| !value.is_empty())
                .ok_or(MigrateError::MissingEnv(name))
        };
        Ok(Self {
            access_key_id: read(ENV_ACCESS_KEY_ID)?,
            secret_access_key: read(ENV_SECRET_ACCESS_KEY)?,
            session_token: read(ENV_SESSION_TOKEN).ok(),
        })
    }

    /// Iceberg FileIO properties for these credentials (never logged).
    pub(crate) fn file_io_props(&self) -> Vec<(&'static str, String)> {
        let mut props = vec![
            (iceberg::io::S3_ACCESS_KEY_ID, self.access_key_id.clone()),
            (
                iceberg::io::S3_SECRET_ACCESS_KEY,
                self.secret_access_key.clone(),
            ),
        ];
        if let Some(token) = &self.session_token {
            props.push((iceberg::io::S3_SESSION_TOKEN, token.clone()));
        }
        props
    }
}

fn s3_client(
    endpoint: &str,
    region: &str,
    path_style: bool,
    credentials: Credentials,
    timeout: Duration,
) -> Client {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .endpoint_url(endpoint)
        .region(Region::new(region.to_owned()))
        .force_path_style(path_style)
        .credentials_provider(credentials)
        // Failures are reported, never retried (task card stop rules).
        .retry_config(RetryConfig::disabled())
        .timeout_config(
            TimeoutConfig::builder()
                .connect_timeout(Duration::from_secs(10))
                .operation_timeout(timeout)
                .build(),
        )
        .build();
    Client::from_conf(config)
}

const OPERATION_TIMEOUT: Duration = Duration::from_secs(600);

fn store_error<E: ProvideErrorMetadata>(error: &SdkError<E>) -> StoreError {
    let status = error
        .raw_response()
        .map(|response| response.status().as_u16());
    match status {
        Some(404) => StoreError::NotFound,
        Some(412) => StoreError::PreconditionFailed,
        _ => {
            let code = rdl_common::s3_error_code(error);
            StoreError::Other(match status {
                Some(status) => format!("HTTP {status}: {code}"),
                None => code,
            })
        }
    }
}

fn meta(
    size: Option<i64>,
    etag: Option<&str>,
    metadata: Option<&std::collections::HashMap<String, String>>,
) -> StoreResult<ObjectMeta> {
    let size = size
        .and_then(|size| u64::try_from(size).ok())
        .ok_or_else(|| StoreError::Other("response has no valid Content-Length".into()))?;
    Ok(ObjectMeta {
        size,
        etag: etag.map(str::to_owned),
        metadata: metadata
            .map(|map| {
                map.iter()
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.clone()))
                    .collect()
            })
            .unwrap_or_default(),
    })
}

async fn collect(body: ByteStream) -> StoreResult<Bytes> {
    body.collect()
        .await
        .map(|data| data.into_bytes())
        .map_err(|error| StoreError::Other(format!("reading the response body failed: {error}")))
}

async fn head(client: &Client, bucket: &str, key: &str) -> StoreResult<Option<ObjectMeta>> {
    match client.head_object().bucket(bucket).key(key).send().await {
        Ok(output) => meta(output.content_length(), output.e_tag(), output.metadata()).map(Some),
        Err(error) => match store_error(&error) {
            StoreError::NotFound => Ok(None),
            other => Err(other),
        },
    }
}

async fn get(
    client: &Client,
    bucket: &str,
    key: &str,
    range: Option<String>,
) -> StoreResult<Bytes> {
    let output = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .set_range(range)
        .send()
        .await
        .map_err(|error| store_error(&error))?;
    collect(output.body).await
}

async fn get_range(
    client: &Client,
    bucket: &str,
    key: &str,
    start: u64,
    len: u64,
) -> StoreResult<Bytes> {
    if len == 0 {
        return Ok(Bytes::new());
    }
    let end = start + len - 1;
    get(client, bucket, key, Some(format!("bytes={start}-{end}"))).await
}

/// Source S3 storage (MinIO or any S3-compatible endpoint).
pub struct S3Source {
    client: Client,
}

impl S3Source {
    pub fn new(settings: &SourceS3Settings, credentials: &SourceCredentials) -> Self {
        let credentials = Credentials::new(
            &credentials.access_key_id,
            &credentials.secret_access_key,
            credentials.session_token.clone(),
            None,
            "rdl-migrate-source",
        );
        Self {
            client: s3_client(
                &settings.endpoint,
                &settings.region,
                !settings.virtual_host_style,
                credentials,
                OPERATION_TIMEOUT,
            ),
        }
    }
}

#[async_trait]
impl SourceStore for S3Source {
    async fn head(&self, bucket: &str, key: &str) -> StoreResult<Option<ObjectMeta>> {
        head(&self.client, bucket, key).await
    }

    async fn get(&self, bucket: &str, key: &str) -> StoreResult<Bytes> {
        get(&self.client, bucket, key, None).await
    }

    async fn get_range(&self, bucket: &str, key: &str, start: u64, len: u64) -> StoreResult<Bytes> {
        get_range(&self.client, bucket, key, start, len).await
    }

    async fn list(&self, bucket: &str, prefix: &str) -> StoreResult<Vec<(String, u64)>> {
        let mut objects = Vec::new();
        let mut token = None;
        loop {
            let output = self
                .client
                .list_objects_v2()
                .bucket(bucket)
                .prefix(prefix)
                .set_continuation_token(token)
                .send()
                .await
                .map_err(|error| store_error(&error))?;
            for object in output.contents() {
                if let (Some(key), Some(size)) = (object.key(), object.size()) {
                    objects.push((key.to_owned(), u64::try_from(size).unwrap_or(0)));
                }
            }
            token = output.next_continuation_token().map(str::to_owned);
            if token.is_none() {
                return Ok(objects);
            }
        }
    }
}

/// Multi-scheme source storage routing `s3://`/`s3a://`/`s3n://` to [`S3Source`]
/// and `hdfs://` to [`HdfsSource`].
pub struct RoutingSource {
    s3: Option<S3Source>,
    hdfs: Arc<HdfsSource>,
}

impl RoutingSource {
    pub fn new(s3: Option<S3Source>, hdfs: Arc<HdfsSource>) -> Self {
        Self { s3, hdfs }
    }

    fn require_s3(&self) -> StoreResult<&S3Source> {
        self.s3.as_ref().ok_or_else(|| {
            StoreError::Other(
                "S3 source path encountered, but --source-s3-endpoint was not provided".into(),
            )
        })
    }
}

#[async_trait]
impl SourceStore for RoutingSource {
    async fn head(&self, bucket: &str, key: &str) -> StoreResult<Option<ObjectMeta>> {
        self.require_s3()?.head(bucket, key).await
    }

    async fn get(&self, bucket: &str, key: &str) -> StoreResult<Bytes> {
        self.require_s3()?.get(bucket, key).await
    }

    async fn get_range(&self, bucket: &str, key: &str, start: u64, len: u64) -> StoreResult<Bytes> {
        self.require_s3()?.get_range(bucket, key, start, len).await
    }

    async fn list(&self, bucket: &str, prefix: &str) -> StoreResult<Vec<(String, u64)>> {
        self.require_s3()?.list(bucket, prefix).await
    }

    async fn head_uri(&self, uri: &ObjectUri) -> StoreResult<Option<ObjectMeta>> {
        match uri.scheme.as_str() {
            "s3" | "s3a" | "s3n" => self.require_s3()?.head(&uri.authority, &uri.key).await,
            "hdfs" => self.hdfs.head(&uri.authority, &uri.key).await,
            other => Err(StoreError::Other(format!(
                "unsupported source scheme: {other}"
            ))),
        }
    }

    async fn get_uri(&self, uri: &ObjectUri) -> StoreResult<Bytes> {
        match uri.scheme.as_str() {
            "s3" | "s3a" | "s3n" => self.require_s3()?.get(&uri.authority, &uri.key).await,
            "hdfs" => self.hdfs.get(&uri.authority, &uri.key).await,
            other => Err(StoreError::Other(format!(
                "unsupported source scheme: {other}"
            ))),
        }
    }

    async fn get_range_uri(&self, uri: &ObjectUri, start: u64, len: u64) -> StoreResult<Bytes> {
        match uri.scheme.as_str() {
            "s3" | "s3a" | "s3n" => {
                self.require_s3()?
                    .get_range(&uri.authority, &uri.key, start, len)
                    .await
            }
            "hdfs" => {
                self.hdfs
                    .get_range(&uri.authority, &uri.key, start, len)
                    .await
            }
            other => Err(StoreError::Other(format!(
                "unsupported source scheme: {other}"
            ))),
        }
    }

    async fn list_uri(&self, uri: &ObjectUri) -> StoreResult<Vec<(String, u64)>> {
        match uri.scheme.as_str() {
            "s3" | "s3a" | "s3n" => self.require_s3()?.list(&uri.authority, &uri.key).await,
            "hdfs" => self.hdfs.list(&uri.authority, &uri.key).await,
            other => Err(StoreError::Other(format!(
                "unsupported source scheme: {other}"
            ))),
        }
    }
}

/// Target RustFS storage, using the `rdl` project configuration.
pub struct S3Target {
    client: Client,
}

impl S3Target {
    pub fn new(config: &rdl_common::Config) -> Self {
        let (access, secret) = config.s3_credentials();
        Self {
            client: s3_client(
                config.s3_endpoint.as_str(),
                rdl_common::S3_REGION,
                true,
                Credentials::new(access, secret, None, None, "rdl-env"),
                OPERATION_TIMEOUT,
            ),
        }
    }
}

#[async_trait]
impl TargetStore for S3Target {
    async fn bucket_exists(&self, bucket: &str) -> StoreResult<bool> {
        match self.client.head_bucket().bucket(bucket).send().await {
            Ok(_) => Ok(true),
            Err(error) => match store_error(&error) {
                StoreError::NotFound => Ok(false),
                other => Err(other),
            },
        }
    }

    async fn head(&self, bucket: &str, key: &str) -> StoreResult<Option<ObjectMeta>> {
        head(&self.client, bucket, key).await
    }

    async fn get(&self, bucket: &str, key: &str) -> StoreResult<Bytes> {
        get(&self.client, bucket, key, None).await
    }

    async fn get_range(&self, bucket: &str, key: &str, start: u64, len: u64) -> StoreResult<Bytes> {
        get_range(&self.client, bucket, key, start, len).await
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
        let mut request = self
            .client
            .put_object()
            .bucket(bucket)
            .key(key)
            .if_none_match("*")
            .body(ByteStream::from(body));
        for (name, value) in metadata {
            request = request.metadata(name, value);
        }
        match request.send().await {
            Ok(_) => Ok(PutOutcome::Written),
            Err(error) => match store_error(&error) {
                StoreError::PreconditionFailed => Ok(PutOutcome::AlreadyExists),
                other => Err(other),
            },
        }
    }

    async fn create_multipart(&self, bucket: &str, key: &str) -> StoreResult<String> {
        let output = self
            .client
            .create_multipart_upload()
            .bucket(bucket)
            .key(key)
            .send()
            .await
            .map_err(|error| store_error(&error))?;
        output
            .upload_id()
            .map(str::to_owned)
            .ok_or_else(|| StoreError::Other("CreateMultipartUpload returned no upload id".into()))
    }

    async fn upload_part(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: i32,
        body: Bytes,
    ) -> StoreResult<String> {
        let output = self
            .client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(upload_id)
            .part_number(part_number)
            .body(ByteStream::from(body))
            .send()
            .await
            .map_err(|error| store_error(&error))?;
        output
            .e_tag()
            .map(str::to_owned)
            .ok_or_else(|| StoreError::Other("UploadPart returned no ETag".into()))
    }

    async fn complete_multipart_if_absent(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        parts: Vec<(i32, String)>,
    ) -> StoreResult<PutOutcome> {
        let upload = CompletedMultipartUpload::builder()
            .set_parts(Some(
                parts
                    .into_iter()
                    .map(|(number, etag)| {
                        CompletedPart::builder()
                            .part_number(number)
                            .e_tag(etag)
                            .build()
                    })
                    .collect(),
            ))
            .build();
        match self
            .client
            .complete_multipart_upload()
            .bucket(bucket)
            .key(key)
            .upload_id(upload_id)
            .if_none_match("*")
            .multipart_upload(upload)
            .send()
            .await
        {
            Ok(_) => Ok(PutOutcome::Written),
            Err(error) => match store_error(&error) {
                StoreError::PreconditionFailed => Ok(PutOutcome::AlreadyExists),
                other => Err(other),
            },
        }
    }

    async fn abort_multipart(&self, bucket: &str, key: &str, upload_id: &str) -> StoreResult<()> {
        self.client
            .abort_multipart_upload()
            .bucket(bucket)
            .key(key)
            .upload_id(upload_id)
            .send()
            .await
            .map(|_| ())
            .map_err(|error| store_error(&error))
    }

    async fn list_multipart_uploads(&self, bucket: &str) -> StoreResult<Vec<MultipartUpload>> {
        let mut uploads = Vec::new();
        let (mut key_marker, mut upload_marker) = (None, None);
        loop {
            let output = self
                .client
                .list_multipart_uploads()
                .bucket(bucket)
                .set_key_marker(key_marker)
                .set_upload_id_marker(upload_marker)
                .send()
                .await
                .map_err(|error| store_error(&error))?;
            for upload in output.uploads() {
                if let (Some(key), Some(upload_id)) = (upload.key(), upload.upload_id()) {
                    uploads.push(MultipartUpload {
                        bucket: bucket.to_owned(),
                        key: key.to_owned(),
                        upload_id: upload_id.to_owned(),
                        initiated: upload.initiated().and_then(|time| {
                            time.fmt(aws_sdk_s3::primitives::DateTimeFormat::DateTime)
                                .ok()
                        }),
                    });
                }
            }
            if output.is_truncated() != Some(true) {
                return Ok(uploads);
            }
            key_marker = output.next_key_marker().map(str::to_owned);
            upload_marker = output.next_upload_id_marker().map(str::to_owned);
            if key_marker.is_none() && upload_marker.is_none() {
                return Ok(uploads);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_source_endpoint() {
        let settings =
            SourceS3Settings::new("http://127.0.0.1:29000/", "us-east-1", false).unwrap();
        assert_eq!(settings.endpoint, "http://127.0.0.1:29000");
        for bad in [
            "127.0.0.1:29000",
            "ftp://host",
            "http://user:secret@host:9000",
            "http://host?x=1",
        ] {
            assert!(
                SourceS3Settings::new(bad, "us-east-1", false).is_err(),
                "{bad}"
            );
        }
        assert!(SourceS3Settings::new("http://h", " ", false).is_err());
    }

    #[test]
    fn credentials_are_redacted_in_debug_output() {
        let credentials = SourceCredentials::new("AKIDSECRETVALUE", "very-secret", None);
        assert_eq!(format!("{credentials:?}"), "SourceCredentials(<redacted>)");
    }
}
