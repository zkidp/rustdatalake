//! Pure-Rust HDFS source storage and read-only `iceberg::io::Storage` (T32, D9/D10).
//!
//! Uses `hdfs-native` directly without JVM, libhdfs, or GSSAPI/Kerberos code.
//! Configuration is loaded in order: `--source-hdfs-conf-dir`, `HADOOP_CONF_DIR`,
//! `HADOOP_HOME/etc/hadoop` (`core-site.xml` and `hdfs-site.xml`). Simple-auth
//! user comes from `HADOOP_USER_NAME`; delegation tokens are read directly by
//! `hdfs-native` from `HADOOP_TOKEN_FILE_LOCATION` and are never parsed, copied,
//! or logged by `rdl`.

use std::{
    collections::{BTreeMap, HashMap},
    ffi::OsStr,
    fmt,
    io::Write as _,
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use hdfs_native::{Client, ClientBuilder, HdfsError};
use iceberg::{
    Error as IcebergError, ErrorKind as IcebergErrorKind,
    io::{
        FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
        StorageFactory,
    },
};
use serde::{Deserialize, Serialize};

use crate::{
    error::{MigrateError, Result, StoreError},
    location::ObjectUri,
    store::{ObjectMeta, SourceStore, StoreResult},
};

pub const ENV_HADOOP_CONF_DIR: &str = "HADOOP_CONF_DIR";
pub const ENV_HADOOP_HOME: &str = "HADOOP_HOME";
pub const ENV_HADOOP_USER_NAME: &str = "HADOOP_USER_NAME";
pub const ENV_HADOOP_TOKEN_FILE_LOCATION: &str = "HADOOP_TOKEN_FILE_LOCATION";

const HA_NAMENODES_PREFIX: &str = "dfs.ha.namenodes.";
const HA_NAMENODE_RPC_ADDRESS_PREFIX: &str = "dfs.namenode.rpc-address.";
const FAILOVER_MAX_ATTEMPTS_KEY: &str = "dfs.client.failover.max.attempts";
const FAILOVER_RANDOM_ORDER_PREFIX: &str = "dfs.client.failover.random.order.";

const AUTH_RPC_EXCEPTIONS: [&str; 5] = [
    "javax.security.sasl.SaslException",
    "org.ietf.jgss.GSSException",
    "org.apache.hadoop.security.AccessControlException",
    "org.apache.hadoop.security.authorize.AuthorizationException",
    "org.apache.hadoop.security.token.SecretManager$InvalidToken",
];

/// HDFS source settings persisted in the plan file (holds no secrets).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceHdfsSettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conf_dir: Option<PathBuf>,
}

/// Number of HA failover warnings observed from `hdfs_native::namenode::proxy`.
static PROXY_WARN_COUNT: AtomicU64 = AtomicU64::new(0);
static LOGGER_INSTALLED: OnceLock<()> = OnceLock::new();

struct MigrateLogger {
    debug_hdfs: bool,
}

impl log::Log for MigrateLogger {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        let target = metadata.target();
        // Never emit low-level SASL/token debug logs from hadoop_native::security.
        if target.starts_with("hadoop_native::security") {
            return metadata.level() <= log::Level::Warn;
        }
        if target.starts_with("rdl_migrate") {
            return metadata.level() <= log::Level::Info;
        }
        if target.starts_with("hdfs_native::namenode::proxy") {
            return metadata.level() <= log::Level::Warn;
        }
        if self.debug_hdfs && target.starts_with("hdfs_native") {
            return metadata.level() <= log::Level::Debug;
        }
        metadata.level() <= log::Level::Warn
    }

    fn log(&self, record: &log::Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        if record.target().starts_with("hdfs_native::namenode::proxy")
            && record.level() <= log::Level::Warn
        {
            PROXY_WARN_COUNT.fetch_add(1, Ordering::SeqCst);
        }
        let mut stderr = std::io::stderr().lock();
        let _ = writeln!(
            stderr,
            "[{} {}] {}",
            record.level(),
            record.target(),
            record.args()
        );
    }

    fn flush(&self) {
        let _ = std::io::stderr().flush();
    }
}

/// Install a stderr logger for `rdl migrate` so `hdfs-native` HA failover events
/// and `rdl_migrate` operational messages are recorded on stderr (keeping stdout
/// clean for `--json`).
pub fn init_logging() {
    LOGGER_INSTALLED.get_or_init(|| {
        let debug_hdfs = std::env::var("RUST_LOG")
            .ok()
            .is_some_and(|spec| spec.contains("debug") || spec.contains("trace"));
        let logger = Box::leak(Box::new(MigrateLogger { debug_hdfs }));
        if log::set_logger(logger).is_ok() {
            let max = if debug_hdfs {
                log::LevelFilter::Debug
            } else {
                log::LevelFilter::Info
            };
            log::set_max_level(max);
        }
    });
}

/// Resolve the Hadoop configuration directory according to T32 precedence:
/// `--source-hdfs-conf-dir` > `HADOOP_CONF_DIR` > `HADOOP_HOME/etc/hadoop`.
pub fn resolve_conf_dir(explicit: Option<&Path>) -> Option<PathBuf> {
    let hadoop_conf = std::env::var_os(ENV_HADOOP_CONF_DIR);
    let hadoop_home = std::env::var_os(ENV_HADOOP_HOME);
    resolve_conf_dir_from(explicit, hadoop_conf.as_deref(), hadoop_home.as_deref())
}

pub(crate) fn resolve_conf_dir_from(
    explicit: Option<&Path>,
    hadoop_conf_dir: Option<&OsStr>,
    hadoop_home: Option<&OsStr>,
) -> Option<PathBuf> {
    if let Some(dir) = explicit
        && !dir.as_os_str().is_empty()
    {
        return Some(dir.to_path_buf());
    }
    if let Some(dir) = hadoop_conf_dir
        && !dir.is_empty()
    {
        return Some(PathBuf::from(dir));
    }
    if let Some(home) = hadoop_home
        && !home.is_empty()
    {
        return Some(PathBuf::from(home).join("etc").join("hadoop"));
    }
    None
}

/// Validate an explicit `--source-hdfs-conf-dir` path and convert it to an
/// absolute path suitable for persisting in the plan.
pub fn validate_conf_dir(path: &Path) -> Result<PathBuf> {
    if !path.exists() {
        return Err(MigrateError::InvalidArgument(format!(
            "--source-hdfs-conf-dir {}: directory does not exist",
            path.display()
        )));
    }
    if !path.is_dir() {
        return Err(MigrateError::InvalidArgument(format!(
            "--source-hdfs-conf-dir {}: not a directory",
            path.display()
        )));
    }
    std::path::absolute(path).map_err(|source| MigrateError::Io {
        path: path.to_path_buf(),
        source,
    })
}

/// Read `core-site.xml` and `hdfs-site.xml` from `conf_dir`, returning their
/// combined `<property>` map (`hdfs-site.xml` overrides `core-site.xml`).
pub fn load_hadoop_xml_config(conf_dir: Option<&Path>) -> Result<BTreeMap<String, String>> {
    let Some(dir) = conf_dir else {
        return Ok(BTreeMap::new());
    };
    let mut properties = BTreeMap::new();
    for file in ["core-site.xml", "hdfs-site.xml"] {
        let path = dir.join(file);
        if !path.exists() {
            continue;
        }
        let content = std::fs::read_to_string(&path).map_err(|source| MigrateError::Io {
            path: path.clone(),
            source,
        })?;
        let parsed = parse_hadoop_xml(&content)
            .map_err(|error| MigrateError::Source(format!("{}: {error}", path.display())))?;
        properties.extend(parsed);
    }
    Ok(properties)
}

fn parse_hadoop_xml(xml: &str) -> std::result::Result<Vec<(String, String)>, String> {
    let doc =
        roxmltree::Document::parse(xml).map_err(|error| format!("XML parse error: {error}"))?;
    let mut out = Vec::new();
    for config in doc
        .root()
        .children()
        .filter(|node| node.tag_name().name() == "configuration")
    {
        for property in config
            .children()
            .filter(|node| node.tag_name().name() == "property")
        {
            let name = property
                .children()
                .find(|node| node.tag_name().name() == "name")
                .and_then(|node| node.text())
                .map(str::trim)
                .filter(|text| !text.is_empty());
            let value = property
                .children()
                .find(|node| node.tag_name().name() == "value")
                .and_then(|node| node.text())
                .map(str::trim);
            if let (Some(name), Some(value)) = (name, value) {
                out.push((name.to_owned(), value.to_owned()));
            }
        }
    }
    Ok(out)
}

/// Configured `(namenode_id, rpc_address)` list for an HA nameservice, in the
/// order listed in `dfs.ha.namenodes.<nameservice>`.
pub fn nameservice_endpoints(
    properties: &BTreeMap<String, String>,
    nameservice: &str,
) -> Vec<(String, String)> {
    let Some(list) = properties.get(&format!("{HA_NAMENODES_PREFIX}{nameservice}")) else {
        return Vec::new();
    };
    list.split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .filter_map(|id| {
            let key = format!("{HA_NAMENODE_RPC_ADDRESS_PREFIX}{nameservice}.{id}");
            properties
                .get(&key)
                .map(|addr| (id.to_owned(), addr.clone()))
        })
        .collect()
}

/// Return true when `error` is an HDFS authentication or token error.
pub fn is_hdfs_auth_error(error: &HdfsError) -> bool {
    match error {
        HdfsError::SASLError(_) | HdfsError::GSSAPIError(..) | HdfsError::NoSASLMechanism => true,
        HdfsError::RPCError(class, _) | HdfsError::FatalRPCError(class, _) => {
            AUTH_RPC_EXCEPTIONS.contains(&class.as_str())
        }
        _ => false,
    }
}

fn format_namenode_list(namenodes: &[(String, String)]) -> String {
    namenodes
        .iter()
        .map(|(id, addr)| format!("{id}={addr}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Map an [`HdfsError`] into [`StoreError`], classifying authentication errors
/// as `HdfsAuth` (never retried) and connectivity errors as `Unavailable`.
pub fn map_hdfs_error(
    authority: &str,
    ha_namenodes: &[(String, String)],
    error: HdfsError,
) -> StoreError {
    if let HdfsError::FileNotFound(_) = &error {
        return StoreError::NotFound;
    }
    if is_hdfs_auth_error(&error) {
        return StoreError::HdfsAuth(format!(
            "{error}; check whether the delegation token in {ENV_HADOOP_TOKEN_FILE_LOCATION} has expired"
        ));
    }
    let is_connectivity = matches!(&error, HdfsError::IOError(_) | HdfsError::LookupError(_))
        || matches!(
            &error,
            HdfsError::InvalidArgument(msg) if msg.contains("No NameNode hosts found")
        );
    if is_connectivity {
        if ha_namenodes.is_empty() {
            return StoreError::Unavailable(format!(
                "cannot connect to HDFS nameservice or namenode '{authority}': {error}"
            ));
        }
        return StoreError::Unavailable(format!(
            "cannot connect to HDFS nameservice '{authority}' (tried {}): {error}",
            format_namenode_list(ha_namenodes)
        ));
    }
    StoreError::Other(format!("hdfs://{authority}: {error}"))
}

fn hdfs_path(key: &str) -> String {
    let trimmed = key.trim_start_matches('/');
    if trimmed.is_empty() {
        "/".to_owned()
    } else {
        format!("/{trimmed}")
    }
}

struct AuthorityClient {
    authority: String,
    client: Client,
    ha_namenodes: Vec<(String, String)>,
    random_order: bool,
    connected_logged: AtomicBool,
}

impl AuthorityClient {
    async fn run_rpc<T, Fut>(&self, fut: Fut) -> StoreResult<T>
    where
        Fut: std::future::Future<Output = hdfs_native::Result<T>>,
    {
        let track_first =
            !self.ha_namenodes.is_empty() && !self.connected_logged.load(Ordering::Acquire);
        let warns_before = if track_first {
            log::info!(
                "HDFS connecting to nameservice '{}' (HA namenodes: {})",
                self.authority,
                format_namenode_list(&self.ha_namenodes)
            );
            PROXY_WARN_COUNT.load(Ordering::SeqCst)
        } else {
            0
        };
        let result = fut.await;
        match result {
            Ok(value) => {
                if track_first && !self.connected_logged.swap(true, Ordering::SeqCst) {
                    let warns_after = PROXY_WARN_COUNT.load(Ordering::SeqCst);
                    let failovers = warns_after.saturating_sub(warns_before) as usize;
                    if failovers > 0 && !self.random_order && self.ha_namenodes.len() > 1 {
                        let failed: Vec<String> = self
                            .ha_namenodes
                            .iter()
                            .take(failovers.min(self.ha_namenodes.len()))
                            .map(|(id, addr)| format!("{id} ({addr})"))
                            .collect();
                        let (active_id, active_addr) =
                            &self.ha_namenodes[failovers % self.ha_namenodes.len()];
                        log::info!(
                            "HDFS HA failover for nameservice '{}': {} failed; switched to {} ({})",
                            self.authority,
                            failed.join(", "),
                            active_id,
                            active_addr
                        );
                    } else if failovers > 0 {
                        log::info!(
                            "HDFS HA failover succeeded for nameservice '{}' after {} attempt(s)",
                            self.authority,
                            failovers
                        );
                    } else if let Some((id, addr)) = self.ha_namenodes.first() {
                        log::info!(
                            "HDFS nameservice '{}' connected to {} ({})",
                            self.authority,
                            id,
                            addr
                        );
                    }
                }
                Ok(value)
            }
            Err(error) => Err(map_hdfs_error(&self.authority, &self.ha_namenodes, error)),
        }
    }
}

/// Read-only HDFS source storage backed by `hdfs-native`, caching one client per
/// authority (nameservice or `host:port`).
pub struct HdfsSource {
    conf_dir: Option<PathBuf>,
    properties: BTreeMap<String, String>,
    clients: Mutex<HashMap<String, Arc<AuthorityClient>>>,
}

impl fmt::Debug for HdfsSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HdfsSource")
            .field("conf_dir", &self.conf_dir)
            .finish()
    }
}

impl HdfsSource {
    /// Create a new HDFS source using the T32 config resolution order:
    /// `explicit_conf_dir` > `HADOOP_CONF_DIR` > `HADOOP_HOME/etc/hadoop`.
    pub fn new(explicit_conf_dir: Option<&Path>) -> Result<Self> {
        let conf_dir = resolve_conf_dir(explicit_conf_dir);
        let properties = load_hadoop_xml_config(conf_dir.as_deref())?;
        Ok(Self {
            conf_dir,
            properties,
            clients: Mutex::new(HashMap::new()),
        })
    }

    /// Resolved Hadoop configuration directory, if any.
    pub fn conf_dir(&self) -> Option<&Path> {
        self.conf_dir.as_deref()
    }

    /// Properties loaded from `core-site.xml` and `hdfs-site.xml`.
    pub fn properties(&self) -> &BTreeMap<String, String> {
        &self.properties
    }

    /// Number of distinct authorities currently cached.
    pub fn cached_authority_count(&self) -> usize {
        self.clients.lock().map(|map| map.len()).unwrap_or(0)
    }

    /// Get or construct the cached client for `authority` (nameservice or `host:port`).
    fn client_for(&self, authority: &str) -> StoreResult<Arc<AuthorityClient>> {
        if authority.is_empty() {
            return Err(StoreError::Other(
                "HDFS URI must include a nameservice or host:port authority".into(),
            ));
        }
        {
            let guard = self
                .clients
                .lock()
                .map_err(|_| StoreError::Other("HDFS client cache lock poisoned".into()))?;
            if let Some(cached) = guard.get(authority) {
                return Ok(Arc::clone(cached));
            }
        }
        let built = Arc::new(self.build_authority_client(authority)?);
        let mut guard = self
            .clients
            .lock()
            .map_err(|_| StoreError::Other("HDFS client cache lock poisoned".into()))?;
        Ok(Arc::clone(
            guard
                .entry(authority.to_owned())
                .or_insert_with(|| Arc::clone(&built)),
        ))
    }

    /// Build a client for `authority` without connecting yet (public for unit testing).
    pub fn build_client_for(&self, authority: &str) -> StoreResult<Client> {
        self.build_authority_client(authority)
            .map(|entry| entry.client)
    }

    fn build_authority_client(&self, authority: &str) -> StoreResult<AuthorityClient> {
        let ha_namenodes = nameservice_endpoints(&self.properties, authority);
        let random_order = self
            .properties
            .get(&format!("{FAILOVER_RANDOM_ORDER_PREFIX}{authority}"))
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));

        let mut builder = ClientBuilder::new().with_url(format!("hdfs://{authority}"));
        if let Some(dir) = &self.conf_dir {
            builder = builder.with_config_dir(dir.to_string_lossy().into_owned());
        }
        if let Ok(user) = std::env::var(ENV_HADOOP_USER_NAME)
            && !user.is_empty()
        {
            builder = builder.with_user(user);
        }

        // If HA namenodes are configured and `dfs.client.failover.max.attempts` is not
        // explicitly set, default to trying each configured namenode once so an
        // unreachable nameservice fails in O(ipc.client.connect.timeout) instead of
        // sleeping across 15 default retries.
        let mut overrides: Vec<(String, String)> = Vec::new();
        if ha_namenodes.len() > 1 && !self.properties.contains_key(FAILOVER_MAX_ATTEMPTS_KEY) {
            overrides.push((
                FAILOVER_MAX_ATTEMPTS_KEY.to_owned(),
                (ha_namenodes.len() - 1).to_string(),
            ));
        }
        if !overrides.is_empty() {
            builder = builder.with_config(overrides);
        }

        // Never configure Kerberos/GSSAPI options (D10: token-only via HADOOP_TOKEN_FILE_LOCATION).
        let client = builder
            .build()
            .map_err(|error| map_hdfs_error(authority, &ha_namenodes, error))?;

        Ok(AuthorityClient {
            authority: authority.to_owned(),
            client,
            ha_namenodes,
            random_order,
            connected_logged: AtomicBool::new(false),
        })
    }

    /// Open a streaming reader for `hdfs://authority/key` (used by `HdfsStorage`).
    async fn open_reader(
        &self,
        authority: &str,
        key: &str,
    ) -> StoreResult<(Arc<AuthorityClient>, hdfs_native::file::FileReader)> {
        let entry = self.client_for(authority)?;
        let path = hdfs_path(key);
        let reader = entry.run_rpc(entry.client.read(&path)).await?;
        Ok((entry, reader))
    }
}

#[async_trait]
impl SourceStore for HdfsSource {
    async fn head(&self, bucket: &str, key: &str) -> StoreResult<Option<ObjectMeta>> {
        let entry = self.client_for(bucket)?;
        let path = hdfs_path(key);
        match entry.run_rpc(entry.client.get_file_info(&path)).await {
            Ok(status) => {
                if status.isdir {
                    return Ok(None);
                }
                Ok(Some(ObjectMeta {
                    size: status.length as u64,
                    etag: None,
                    metadata: BTreeMap::new(),
                }))
            }
            Err(StoreError::NotFound) => Ok(None),
            Err(other) => Err(other),
        }
    }

    async fn get(&self, bucket: &str, key: &str) -> StoreResult<Bytes> {
        let (entry, reader) = self.open_reader(bucket, key).await?;
        let len = reader.file_length();
        if len == 0 {
            return Ok(Bytes::new());
        }
        reader
            .read_range(0, len)
            .await
            .map_err(|error| map_hdfs_error(&entry.authority, &entry.ha_namenodes, error))
    }

    async fn get_range(&self, bucket: &str, key: &str, start: u64, len: u64) -> StoreResult<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let (entry, reader) = self.open_reader(bucket, key).await?;
        let file_len = reader.file_length() as u64;
        let end = start.checked_add(len).ok_or_else(|| {
            StoreError::Other(format!(
                "hdfs://{bucket}/{key}: range {start}..+{len} overflows u64"
            ))
        })?;
        if end > file_len {
            return Err(StoreError::Other(format!(
                "hdfs://{bucket}/{key}: range {start}..{end} exceeds file length {file_len}"
            )));
        }
        let offset = usize::try_from(start)
            .map_err(|_| StoreError::Other(format!("offset {start} exceeds usize")))?;
        let count = usize::try_from(len)
            .map_err(|_| StoreError::Other(format!("length {len} exceeds usize")))?;
        reader
            .read_range(offset, count)
            .await
            .map_err(|error| map_hdfs_error(&entry.authority, &entry.ha_namenodes, error))
    }

    async fn list(&self, bucket: &str, prefix: &str) -> StoreResult<Vec<(String, u64)>> {
        let entry = self.client_for(bucket)?;
        let path = hdfs_path(prefix);
        let statuses = match entry.run_rpc(entry.client.list_status(&path, true)).await {
            Ok(statuses) => statuses,
            Err(StoreError::NotFound) => return Ok(Vec::new()),
            Err(other) => return Err(other),
        };
        let mut objects = Vec::new();
        for status in statuses {
            if !status.isdir {
                let key = status.path.trim_start_matches('/').to_owned();
                objects.push((key, status.length as u64));
            }
        }
        Ok(objects)
    }
}

fn read_only_error() -> IcebergError {
    IcebergError::new(
        IcebergErrorKind::FeatureUnsupported,
        "source HDFS storage is read-only; writes and deletes are not permitted",
    )
}

fn parse_hdfs_uri(path: &str) -> iceberg::Result<ObjectUri> {
    let uri = ObjectUri::parse(path).ok_or_else(|| {
        IcebergError::new(
            IcebergErrorKind::DataInvalid,
            format!("invalid HDFS path: {path}"),
        )
    })?;
    if uri.scheme != "hdfs" || uri.authority.is_empty() {
        return Err(IcebergError::new(
            IcebergErrorKind::DataInvalid,
            format!("expected hdfs://<authority>/<path>, got: {path}"),
        ));
    }
    Ok(uri)
}

fn store_error_to_iceberg(path: &str, error: StoreError) -> IcebergError {
    match error {
        StoreError::NotFound => IcebergError::new(
            IcebergErrorKind::DataInvalid,
            format!("file not found: {path}"),
        ),
        other => IcebergError::new(IcebergErrorKind::Unexpected, format!("{path}: {other}")),
    }
}

/// Read-only `iceberg::io::Storage` backed by [`HdfsSource`].
///
/// Write and delete methods always return `FeatureUnsupported` so validation
/// and `StaticTable` can never modify the source HDFS cluster.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HdfsStorage {
    conf_dir: Option<PathBuf>,
    #[serde(skip, default)]
    source: Arc<OnceLock<Arc<HdfsSource>>>,
}

impl HdfsStorage {
    pub fn new(conf_dir: Option<PathBuf>) -> Self {
        Self {
            conf_dir,
            source: Arc::new(OnceLock::new()),
        }
    }

    pub fn from_source(source: Arc<HdfsSource>) -> Self {
        let conf_dir = source.conf_dir().map(Path::to_path_buf);
        let cell = Arc::new(OnceLock::new());
        let _ = cell.set(source);
        Self {
            conf_dir,
            source: cell,
        }
    }

    fn source(&self) -> iceberg::Result<Arc<HdfsSource>> {
        if let Some(source) = self.source.get() {
            return Ok(Arc::clone(source));
        }
        let built =
            Arc::new(HdfsSource::new(self.conf_dir.as_deref()).map_err(|error| {
                IcebergError::new(IcebergErrorKind::Unexpected, error.to_string())
            })?);
        let _ = self.source.set(Arc::clone(&built));
        Ok(self.source.get().map(Arc::clone).unwrap_or(built))
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for HdfsStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        let uri = parse_hdfs_uri(path)?;
        let source = self.source()?;
        source
            .head(&uri.authority, &uri.key)
            .await
            .map(|meta| meta.is_some())
            .map_err(|error| store_error_to_iceberg(path, error))
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        let uri = parse_hdfs_uri(path)?;
        let source = self.source()?;
        let meta = source
            .head(&uri.authority, &uri.key)
            .await
            .map_err(|error| store_error_to_iceberg(path, error))?
            .ok_or_else(|| {
                IcebergError::new(
                    IcebergErrorKind::DataInvalid,
                    format!("file not found: {path}"),
                )
            })?;
        Ok(FileMetadata { size: meta.size })
    }

    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        let uri = parse_hdfs_uri(path)?;
        let source = self.source()?;
        source
            .get(&uri.authority, &uri.key)
            .await
            .map_err(|error| store_error_to_iceberg(path, error))
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        let uri = parse_hdfs_uri(path)?;
        let source = self.source()?;
        let (entry, reader) = source
            .open_reader(&uri.authority, &uri.key)
            .await
            .map_err(|error| store_error_to_iceberg(path, error))?;
        Ok(Box::new(HdfsFileRead {
            path: path.to_owned(),
            entry,
            reader,
        }))
    }

    async fn write(&self, _path: &str, _bs: Bytes) -> iceberg::Result<()> {
        Err(read_only_error())
    }

    async fn writer(&self, _path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        Err(read_only_error())
    }

    async fn delete(&self, _path: &str) -> iceberg::Result<()> {
        Err(read_only_error())
    }

    async fn delete_prefix(&self, _path: &str) -> iceberg::Result<()> {
        Err(read_only_error())
    }

    async fn delete_stream(&self, _paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        Err(read_only_error())
    }

    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        let _ = parse_hdfs_uri(path)?;
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }

    fn new_output(&self, _path: &str) -> iceberg::Result<OutputFile> {
        Err(read_only_error())
    }
}

struct HdfsFileRead {
    path: String,
    entry: Arc<AuthorityClient>,
    reader: hdfs_native::file::FileReader,
}

#[async_trait]
impl FileRead for HdfsFileRead {
    async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
        if range.start > range.end {
            return Err(IcebergError::new(
                IcebergErrorKind::DataInvalid,
                format!(
                    "{}: invalid range {}..{}",
                    self.path, range.start, range.end
                ),
            ));
        }
        let len = range.end - range.start;
        if len == 0 {
            return Ok(Bytes::new());
        }
        let file_len = self.reader.file_length() as u64;
        if range.end > file_len {
            return Err(IcebergError::new(
                IcebergErrorKind::DataInvalid,
                format!(
                    "{}: range {}..{} exceeds file length {file_len}",
                    self.path, range.start, range.end
                ),
            ));
        }
        let offset = usize::try_from(range.start).map_err(|_| {
            IcebergError::new(
                IcebergErrorKind::DataInvalid,
                format!("{}: offset {} exceeds usize", self.path, range.start),
            )
        })?;
        let count = usize::try_from(len).map_err(|_| {
            IcebergError::new(
                IcebergErrorKind::DataInvalid,
                format!("{}: length {len} exceeds usize", self.path),
            )
        })?;
        self.reader
            .read_range(offset, count)
            .await
            .map_err(|error| {
                let mapped = map_hdfs_error(&self.entry.authority, &self.entry.ha_namenodes, error);
                store_error_to_iceberg(&self.path, mapped)
            })
    }
}

/// `iceberg::io::StorageFactory` for read-only HDFS source storage.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HdfsStorageFactory {
    pub conf_dir: Option<PathBuf>,
    #[serde(skip, default)]
    shared_source: Option<Arc<HdfsSource>>,
}

impl HdfsStorageFactory {
    pub fn new(conf_dir: Option<PathBuf>) -> Self {
        Self {
            conf_dir,
            shared_source: None,
        }
    }

    pub fn from_source(source: Arc<HdfsSource>) -> Self {
        Self {
            conf_dir: source.conf_dir().map(Path::to_path_buf),
            shared_source: Some(source),
        }
    }
}

#[typetag::serde]
impl StorageFactory for HdfsStorageFactory {
    fn build(&self, _config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        if let Some(source) = &self.shared_source {
            return Ok(Arc::new(HdfsStorage::from_source(Arc::clone(source))));
        }
        Ok(Arc::new(HdfsStorage::new(self.conf_dir.clone())))
    }
}

#[cfg(test)]
mod tests {
    use std::{ffi::OsStr, fs, sync::Mutex};

    use futures::StreamExt as _;

    use super::*;
    use crate::{
        mapping::{PathMapping, parse_map_prefixes},
        validate::engine::{SourceAccess, source_file_io},
    };

    /// Serialize tests that mutate process-wide environment variables.
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn write_xml(dir: &Path, name: &str, entries: &[(&str, &str)]) {
        let mut xml = String::from("<configuration>\n");
        for (k, v) in entries {
            xml.push_str(&format!(
                "  <property><name>{k}</name><value>{v}</value></property>\n"
            ));
        }
        xml.push_str("</configuration>\n");
        fs::write(dir.join(name), xml).unwrap();
    }

    fn write_vlong(out: &mut Vec<u8>, value: i64) {
        if (-112..=127).contains(&value) {
            out.push(value as i8 as u8);
            return;
        }
        let mut len: i8 = -112;
        let mut v = value;
        if v < 0 {
            v ^= -1;
            len = -120;
        }
        let mut tmp = v;
        while tmp != 0 {
            tmp >>= 8;
            len -= 1;
        }
        out.push(len as u8);
        let bytes_len = if len < -120 {
            -(len + 120)
        } else {
            -(len + 112)
        };
        for shift in (0..bytes_len).rev() {
            out.push(((v >> (shift * 8)) & 0xFF) as u8);
        }
    }

    fn write_vint_str(out: &mut Vec<u8>, s: &str) {
        write_vlong(out, s.len() as i64);
        out.extend_from_slice(s.as_bytes());
    }

    /// Build a Hadoop Writable delegation token file (`HDTS` + format 0), matching
    /// `hadoop-native`'s `read_token_file` format.
    fn build_writable_token_file(
        alias: &str,
        identifier: &[u8],
        password: &[u8],
        kind: &str,
        service: &str,
    ) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"HDTS");
        out.push(0u8); // Writable format
        write_vlong(&mut out, 1); // token count
        write_vint_str(&mut out, alias);
        write_vlong(&mut out, identifier.len() as i64);
        out.extend_from_slice(identifier);
        write_vlong(&mut out, password.len() as i64);
        out.extend_from_slice(password);
        write_vint_str(&mut out, kind);
        write_vint_str(&mut out, service);
        out
    }

    fn build_token_identifier(owner: &str, renewer: &str, max_date_ms: i64) -> Vec<u8> {
        let mut out = Vec::new();
        out.push(0u8); // version 0
        write_vint_str(&mut out, owner);
        write_vint_str(&mut out, renewer);
        write_vint_str(&mut out, "");
        write_vlong(&mut out, max_date_ms - 86_400_000);
        write_vlong(&mut out, max_date_ms);
        write_vlong(&mut out, 42);
        write_vlong(&mut out, 7);
        out
    }

    #[test]
    fn config_dir_precedence_and_ha_nameservice_parsing() {
        let explicit = Path::new("/explicit/hadoop/conf");
        assert_eq!(
            resolve_conf_dir_from(
                Some(explicit),
                Some(OsStr::new("/env/conf")),
                Some(OsStr::new("/env/home")),
            ),
            Some(explicit.to_path_buf())
        );
        assert_eq!(
            resolve_conf_dir_from(
                None,
                Some(OsStr::new("/env/conf")),
                Some(OsStr::new("/env/home")),
            ),
            Some(PathBuf::from("/env/conf"))
        );
        assert_eq!(
            resolve_conf_dir_from(None, Some(OsStr::new("")), Some(OsStr::new("/env/home"))),
            Some(PathBuf::from("/env/home").join("etc").join("hadoop"))
        );
        assert_eq!(resolve_conf_dir_from(None, None, None), None);

        // Verify explicit `--source-hdfs-conf-dir` overrides `HADOOP_CONF_DIR` when
        // actually loading core-site.xml / hdfs-site.xml and constructing `HdfsSource`.
        let _guard = ENV_LOCK.lock().unwrap();
        let dir_env = tempfile::tempdir().unwrap();
        let dir_cli = tempfile::tempdir().unwrap();
        write_xml(
            dir_env.path(),
            "hdfs-site.xml",
            &[
                ("dfs.nameservices", "ns1"),
                ("dfs.ha.namenodes.ns1", "nn1"),
                ("dfs.namenode.rpc-address.ns1.nn1", "10.0.0.1:8020"),
            ],
        );
        write_xml(
            dir_cli.path(),
            "core-site.xml",
            &[("ipc.client.connect.timeout", "1500")],
        );
        write_xml(
            dir_cli.path(),
            "hdfs-site.xml",
            &[
                ("dfs.nameservices", "ns1"),
                ("dfs.ha.namenodes.ns1", "nn1,nn2"),
                ("dfs.namenode.rpc-address.ns1.nn1", "127.0.0.1:28021"),
                ("dfs.namenode.rpc-address.ns1.nn2", "127.0.0.1:28020"),
                (
                    "dfs.client.failover.proxy.provider.ns1",
                    "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider",
                ),
            ],
        );

        let prev_conf = std::env::var_os(ENV_HADOOP_CONF_DIR);
        // SAFETY: serialized under ENV_LOCK in unit tests.
        unsafe { std::env::set_var(ENV_HADOOP_CONF_DIR, dir_env.path()) };
        let source = HdfsSource::new(Some(dir_cli.path())).unwrap();
        match prev_conf {
            Some(v) => unsafe { std::env::set_var(ENV_HADOOP_CONF_DIR, v) },
            None => unsafe { std::env::remove_var(ENV_HADOOP_CONF_DIR) },
        }

        assert_eq!(source.conf_dir(), Some(dir_cli.path()));
        assert_eq!(
            source
                .properties()
                .get("ipc.client.connect.timeout")
                .map(String::as_str),
            Some("1500")
        );
        assert_eq!(
            nameservice_endpoints(source.properties(), "ns1"),
            vec![
                ("nn1".to_owned(), "127.0.0.1:28021".to_owned()),
                ("nn2".to_owned(), "127.0.0.1:28020".to_owned()),
            ]
        );
        // Client builds cleanly for HA nameservice `ns1` and caches per authority.
        assert!(source.client_for("ns1").is_ok());
        assert!(source.client_for("ns1").is_ok());
        assert_eq!(source.cached_authority_count(), 1);
        assert!(source.client_for("nn1:8020").is_ok());
        assert_eq!(source.cached_authority_count(), 2);
    }

    #[test]
    fn distinct_hdfs_authorities_each_require_mapping() {
        let rules = parse_map_prefixes(&["hdfs://ns1/a=s3://lake/mapped".to_owned()]).unwrap();
        let mapping = PathMapping::new(&rules);
        assert_eq!(
            mapping.map("hdfs://ns1/a/b").as_deref(),
            Some("s3://lake/mapped/b")
        );
        assert_eq!(mapping.map("hdfs://nn1:8020/a/b"), None);

        let both = parse_map_prefixes(&[
            "hdfs://ns1/a=s3://lake/mapped".to_owned(),
            "hdfs://nn1:8020/a=s3://lake/mapped".to_owned(),
        ])
        .unwrap();
        let mapping = PathMapping::new(&both);
        assert_eq!(
            mapping.map("hdfs://ns1/a/b").as_deref(),
            Some("s3://lake/mapped/b")
        );
        assert_eq!(
            mapping.map("hdfs://nn1:8020/a/b").as_deref(),
            Some("s3://lake/mapped/b")
        );
    }

    #[tokio::test]
    async fn source_hdfs_storage_rejects_writes_and_deletes() {
        let storage = HdfsStorage::new(None);
        let path = "hdfs://ns1/warehouse/db/t/data/f.parquet";

        assert!(storage.write(path, Bytes::from_static(b"x")).await.is_err());
        assert!(storage.writer(path).await.is_err());
        assert!(storage.delete(path).await.is_err());
        assert!(storage.delete_prefix("hdfs://ns1/warehouse").await.is_err());
        assert!(
            storage
                .delete_stream(futures::stream::iter(vec![path.to_owned()]).boxed())
                .await
                .is_err()
        );
        assert!(storage.new_output(path).is_err());

        // new_input succeeds for valid hdfs:// paths and rejects non-hdfs paths.
        assert!(storage.new_input(path).is_ok());
        assert!(storage.new_input("s3://lake/a").is_err());

        // Wired through validate::engine::source_file_io, write/delete remain blocked.
        let access = SourceAccess {
            s3: None,
            credentials: None,
            hdfs_conf_dir: None,
            hdfs_source: None,
        };
        let file_io = source_file_io(path, &access).unwrap();
        assert!(file_io.new_input(path).is_ok());
        assert!(file_io.new_output(path).is_err());
        assert!(file_io.delete(path).await.is_err());
    }

    #[test]
    fn token_file_client_builds_and_never_leaks_identifier_or_password() {
        let _guard = ENV_LOCK.lock().unwrap();
        let conf_dir = tempfile::tempdir().unwrap();
        write_xml(
            conf_dir.path(),
            "core-site.xml",
            &[
                ("hadoop.security.authentication", "kerberos"),
                ("ipc.client.connect.timeout", "200"),
            ],
        );
        write_xml(
            conf_dir.path(),
            "hdfs-site.xml",
            &[
                ("dfs.nameservices", "ns1"),
                ("dfs.ha.namenodes.ns1", "nn1,nn2"),
                ("dfs.namenode.rpc-address.ns1.nn1", "127.0.0.1:28029"),
                ("dfs.namenode.rpc-address.ns1.nn2", "127.0.0.1:28030"),
            ],
        );

        let secret_owner = "TOKEN_ID_SECRET_MARKER_8f9a2b";
        let secret_password = "TOKEN_PASSWORD_SECRET_MARKER_7c4d1e";
        let identifier = build_token_identifier(secret_owner, "hdfs", 4_102_444_800_000);
        let token_bytes = build_writable_token_file(
            "ha-hdfs:ns1",
            &identifier,
            secret_password.as_bytes(),
            "HDFS_DELEGATION_TOKEN",
            "ha-hdfs:ns1",
        );
        let token_file = tempfile::NamedTempFile::new().unwrap();
        fs::write(token_file.path(), &token_bytes).unwrap();

        let prev_token = std::env::var_os(ENV_HADOOP_TOKEN_FILE_LOCATION);
        // SAFETY: serialized under ENV_LOCK in unit tests.
        unsafe { std::env::set_var(ENV_HADOOP_TOKEN_FILE_LOCATION, token_file.path()) };

        let source = HdfsSource::new(Some(conf_dir.path())).unwrap();
        let client_res = source.build_client_for("ns1");
        assert!(client_res.is_ok(), "client build failed: {client_res:?}");

        let debug_source = format!("{source:?}");
        let storage = HdfsStorage::new(Some(conf_dir.path().to_path_buf()));
        let debug_storage = format!("{storage:?}");

        // Also check error messages for both auth and connectivity failures.
        let auth_err = map_hdfs_error(
            "ns1",
            &nameservice_endpoints(source.properties(), "ns1"),
            HdfsError::FatalRPCError(
                "org.apache.hadoop.security.token.SecretManager$InvalidToken".into(),
                "token is expired".into(),
            ),
        );
        let auth_msg = auth_err.to_string();
        assert!(auth_msg.starts_with("hdfs-auth:"));
        assert!(auth_msg.contains(ENV_HADOOP_TOKEN_FILE_LOCATION));

        let unavail_err = map_hdfs_error(
            "ns1",
            &nameservice_endpoints(source.properties(), "ns1"),
            HdfsError::IOError(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "connection refused",
            )),
        );
        assert!(matches!(unavail_err, StoreError::Unavailable(_)));
        let unavail_msg = unavail_err.to_string();
        assert!(unavail_msg.contains("ns1"));

        for text in [&debug_source, &debug_storage, &auth_msg, &unavail_msg] {
            assert!(!text.contains(secret_owner), "leaked identifier in {text}");
            assert!(!text.contains(secret_password), "leaked password in {text}");
        }

        match prev_token {
            Some(v) => unsafe { std::env::set_var(ENV_HADOOP_TOKEN_FILE_LOCATION, v) },
            None => unsafe { std::env::remove_var(ENV_HADOOP_TOKEN_FILE_LOCATION) },
        }
    }

    #[test]
    fn auth_errors_classify_as_hdfs_auth_without_retry() {
        let cases = [
            HdfsError::SASLError("sasl failed".into()),
            HdfsError::NoSASLMechanism,
            HdfsError::RPCError(
                "javax.security.sasl.SaslException".into(),
                "auth failed".into(),
            ),
            HdfsError::FatalRPCError(
                "org.apache.hadoop.security.token.SecretManager$InvalidToken".into(),
                "expired".into(),
            ),
            HdfsError::RPCError(
                "org.apache.hadoop.security.AccessControlException".into(),
                "denied".into(),
            ),
        ];
        for err in cases {
            assert!(is_hdfs_auth_error(&err), "expected auth error: {err:?}");
            let mapped = map_hdfs_error("rdlns", &[], err);
            assert!(matches!(mapped, StoreError::HdfsAuth(_)));
            assert!(mapped.to_string().contains("HADOOP_TOKEN_FILE_LOCATION"));
        }
    }
}
