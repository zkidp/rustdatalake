use std::{
    collections::{BTreeMap, HashMap},
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_LENGTH, WWW_AUTHENTICATE};
use serde::{Deserialize, Serialize};

use crate::{
    BenchError,
    plan::BenchPlan,
    profile::{BenchProfile, ServiceLimit},
    sampler::SamplerKind,
};

const MANIFEST_ACCEPT_HEADER: &str = concat!(
    "application/vnd.oci.image.index.v1+json, ",
    "application/vnd.docker.distribution.manifest.list.v2+json, ",
    "application/vnd.oci.image.manifest.v1+json, ",
    "application/vnd.docker.distribution.manifest.v2+json",
);

const DEFAULT_MAVEN_POSTGRESQL_JDBC: &str = "org.postgresql:postgresql:42.7.15";
const DEFAULT_MAVEN_ICEBERG_SPARK_RUNTIME: &str =
    "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0";
const DEFAULT_MAVEN_ICEBERG_AWS_BUNDLE: &str = "org.apache.iceberg:iceberg-aws-bundle:1.12.0";
const MAVEN_CENTRAL_BASE: &str = "https://repo1.maven.org/maven2";

/// Sanitized host machine specification (deliberately excludes hostname, IP, username, credentials).
#[derive(Clone, Debug, Serialize)]
pub struct MachineInfo {
    pub cpu_model: String,
    pub cpu_cores: usize,
    pub memory_bytes: Option<u64>,
    pub os: String,
    pub kernel: String,
    pub arch: String,
    pub docker_version: String,
    pub docker_storage_driver: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub docker_driver_type: Option<String>,
    pub compose_version: String,
}

/// Downloaded build artifact included in a locally built image's compressed download total.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArtifactSizeRecord {
    pub name: String,
    pub url: String,
    pub size_bytes: u64,
}

/// Inspected runtime Docker image metadata.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ImageRecord {
    pub reference: String,
    pub id: Option<String>,
    /// Compressed download size in bytes (`linux/amd64` manifest layers + config blob; for
    /// locally built Stack J images, base registry image compressed size + pinned Maven JARs).
    pub compressed_size_bytes: Option<u64>,
    /// Local Docker daemon `docker image inspect .Size` in bytes (storage-driver and
    /// Docker-version dependent; retained for diagnostics only).
    #[serde(alias = "size_bytes")]
    pub local_store_size_bytes: Option<u64>,
    /// Base registry image reference when `reference` is locally built (e.g. Stack J).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_reference: Option<String>,
    /// Extra downloaded build artifacts included in `compressed_size_bytes` (e.g. Stack J JARs).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_artifacts: Vec<ArtifactSizeRecord>,
}

/// Parsed `linux/amd64` OCI/Docker image manifest blobs (config + compressed layers).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageManifestBlobs {
    pub config_digest: String,
    pub config_size: u64,
    pub layers: Vec<(String, u64)>,
}

impl ImageManifestBlobs {
    /// Compressed download size in bytes for this single image, deduplicating repeated blob digests.
    pub fn compressed_size_bytes(&self) -> u64 {
        deduplicated_compressed_bytes(std::slice::from_ref(self), 0)
    }
}

/// Parsed digest-pinned OCI/Docker image reference.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedImageRef {
    pub registry: String,
    pub repository: String,
    pub digest: String,
}

/// Resolved spec for one runtime image in a benchmark stack.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StackImageSpec {
    pub reference: String,
    pub base_reference: Option<String>,
    pub extra_artifacts: Vec<(String, String)>,
}

impl StackImageSpec {
    /// Digest-pinned registry image reference to query for manifest blobs.
    pub fn registry_reference(&self) -> &str {
        self.base_reference.as_deref().unwrap_or(&self.reference)
    }
}

/// Result returned by [`backfill_image_sizes`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackfillOutcome {
    pub summary_path: PathBuf,
    pub backup_path: PathBuf,
    pub stack_compressed_bytes: BTreeMap<String, u64>,
    pub rows_updated: usize,
}

/// Observed execution metadata for one cgroup-constrained R/M DataFusion worker container.
#[derive(Clone, Debug, Serialize)]
pub struct DataFusionObservation {
    pub stack: String,
    pub scale: String,
    pub container_name: String,
    pub configured_cpus: f64,
    pub configured_memory_mb: u64,
    pub observed_cpu_max: Option<String>,
    pub observed_memory_max: Option<String>,
    pub target_partitions: Option<usize>,
    pub available_parallelism: Option<usize>,
}

/// Documentation of R/M DataFusion containerized execution, network mode, and binary accounting.
#[derive(Clone, Debug, Serialize)]
pub struct DataFusionRuntimeInfo {
    pub enforcement: String,
    pub network_mode: String,
    pub runtime_image: String,
    pub rdl_binary_bytes: Option<u64>,
    pub rdl_binary_build_profile: String,
    pub included_in_rm_image_total: bool,
    pub observations: Vec<DataFusionObservation>,
}

/// Documentation of Stack J's persistent Spark session timing, network mode, and core config.
#[derive(Clone, Debug, Serialize)]
pub struct StackJTimingInfo {
    pub mode: String,
    pub network_mode: String,
    pub driver_and_executor_cores: String,
    pub description: String,
    pub default_conf: String,
    pub tuned_conf: String,
    pub cloud_tuned_overrides: Vec<String>,
}

/// Documentation of how each stack executes seeding (unconstrained by query-phase cgroup limits).
#[derive(Clone, Debug, Serialize)]
pub struct SeedingExecutionInfo {
    pub constrained: bool,
    pub r: String,
    pub m: String,
    pub j: String,
}

/// Diagnostic note recorded for any FAIL, MISMATCH, or filtered non-data stdout event.
#[derive(Clone, Debug, Serialize)]
pub struct DiagnosticEvent {
    pub stack: String,
    pub config: String,
    pub scale: String,
    pub round: u32,
    pub query: String,
    pub status: String,
    pub detail: String,
}

/// Raw output files saved under `results/<profile>/<timestamp>/raw/` for a `FAIL` or `MISMATCH` query.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RawOutputRecord {
    pub stack: String,
    pub config: String,
    pub scale: String,
    pub round: u32,
    pub query: String,
    pub status: String,
    /// Relative paths (forward-slash normalized) from the run output directory, e.g. `raw/...`.
    pub files: Vec<String>,
}

/// Full benchmark run manifest written to `results/<profile>/<timestamp>/manifest.json`.
#[derive(Clone, Debug, Serialize)]
pub struct Manifest {
    pub timestamp_utc: String,
    pub git_commit: String,
    pub git_dirty: Option<bool>,
    pub seed: u64,
    pub sampler: SamplerKind,
    pub network_comparison: String,
    pub answer_verification: BTreeMap<String, String>,
    pub profile: BenchProfile,
    pub service_limits: BTreeMap<String, BTreeMap<String, ServiceLimit>>,
    pub datafusion_runtime: DataFusionRuntimeInfo,
    pub stack_j_timing: StackJTimingInfo,
    pub seeding_execution: SeedingExecutionInfo,
    pub plan: BenchPlan,
    pub machine: MachineInfo,
    pub locked_images: BTreeMap<String, String>,
    pub inspected_images: BTreeMap<String, Vec<ImageRecord>>,
    pub diagnostics: Vec<DiagnosticEvent>,
    pub raw_outputs: Vec<RawOutputRecord>,
    /// Workload; omitted for TPC-H so TPC-H manifests are unchanged.
    #[serde(skip_serializing_if = "is_tpch")]
    pub workload: crate::workload::Workload,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bank: Option<crate::bank::BankManifest>,
}

impl Manifest {
    pub fn write_json(&self, path: &Path) -> Result<(), BenchError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|source| BenchError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        }
        let json =
            serde_json::to_string_pretty(self).map_err(|e| BenchError::Json(e.to_string()))?;
        fs::write(path, format!("{json}\n")).map_err(|source| BenchError::Io {
            path: path.to_path_buf(),
            source,
        })
    }
}

/// Collect sanitized machine and Docker version/storage-driver metadata.
pub fn collect_machine_info() -> MachineInfo {
    MachineInfo {
        cpu_model: detect_cpu_model(),
        cpu_cores: std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1),
        memory_bytes: detect_total_memory_bytes(),
        os: detect_os_name(),
        kernel: detect_kernel_version(),
        arch: std::env::consts::ARCH.to_owned(),
        docker_version: run_stdout("docker", &["version", "--format", "{{.Server.Version}}"])
            .or_else(|| run_stdout("docker", &["--version"]))
            .unwrap_or_else(|| "unknown".into()),
        docker_storage_driver: run_stdout("docker", &["info", "--format", "{{.Driver}}"])
            .unwrap_or_else(|| "unknown".into()),
        docker_driver_type: detect_docker_driver_type(),
        compose_version: run_stdout("docker", &["compose", "version", "--short"])
            .unwrap_or_else(|| "unknown".into()),
    }
}

fn detect_docker_driver_type() -> Option<String> {
    let raw = run_stdout(
        "docker",
        &[
            "info",
            "--format",
            "{{range .DriverStatus}}{{index . 0}}={{index . 1}}\n{{end}}",
        ],
    )?;
    for line in raw.lines() {
        if let Some((key, val)) = line.split_once('=')
            && key.trim() == "driver-type"
        {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

/// Inspect current repository `git rev-parse HEAD` and dirty state.
pub fn collect_git_info(repo_root: &Path) -> (String, Option<bool>) {
    let commit = Command::new("git")
        .current_dir(repo_root)
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".into());

    let dirty = Command::new("git")
        .current_dir(repo_root)
        .args(["status", "--porcelain"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| !String::from_utf8_lossy(&o.stdout).trim().is_empty());

    (commit, dirty)
}

/// Parse a digest-pinned OCI/Docker image reference into `(registry, repository, digest)`.
pub fn parse_image_reference(reference: &str) -> Result<ParsedImageRef, BenchError> {
    let trimmed = reference.trim();
    let (name_and_tag, digest) = trimmed.split_once('@').ok_or_else(|| {
        BenchError::Config(format!(
            "image reference `{trimmed}` is missing required `@sha256:...` digest"
        ))
    })?;
    if !digest.starts_with("sha256:") || digest.len() <= "sha256:".len() {
        return Err(BenchError::Config(format!(
            "image reference `{trimmed}` has invalid digest `{digest}`"
        )));
    }

    // Strip optional `:tag` after the last `/`.
    let name_no_tag = match (name_and_tag.rfind('/'), name_and_tag.rfind(':')) {
        (Some(slash), Some(colon)) if colon > slash => &name_and_tag[..colon],
        (None, Some(colon)) => &name_and_tag[..colon],
        _ => name_and_tag,
    };
    if name_no_tag.is_empty() {
        return Err(BenchError::Config(format!(
            "image reference `{trimmed}` has empty repository name"
        )));
    }

    let (raw_registry, raw_repo) = match name_no_tag.split_once('/') {
        Some((first, rest))
            if first.contains('.') || first.contains(':') || first == "localhost" =>
        {
            (first, rest)
        }
        _ => ("registry-1.docker.io", name_no_tag),
    };

    let registry = match raw_registry {
        "docker.io" | "index.docker.io" | "registry-1.docker.io" => "registry-1.docker.io",
        other => other,
    }
    .to_owned();

    let repository = if registry == "registry-1.docker.io" && !raw_repo.contains('/') {
        format!("library/{raw_repo}")
    } else {
        raw_repo.to_owned()
    };

    if repository.is_empty() {
        return Err(BenchError::Config(format!(
            "image reference `{trimmed}` has empty repository path"
        )));
    }

    Ok(ParsedImageRef {
        registry,
        repository,
        digest: digest.to_owned(),
    })
}

/// Parse an OCI/Docker Registry `WWW-Authenticate: Bearer ...` challenge header into
/// `(realm, service, scope)`.
pub fn parse_www_authenticate_bearer(
    header: &str,
) -> Option<(String, Option<String>, Option<String>)> {
    let trimmed = header.trim();
    let prefix = trimmed.get(..7)?;
    if !prefix.eq_ignore_ascii_case("bearer ") {
        return None;
    }
    let rest = trimmed[7..].trim();
    let mut realm: Option<String> = None;
    let mut service: Option<String> = None;
    let mut scope: Option<String> = None;

    let bytes = rest.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b',' || bytes[i] == b'\t') {
            i += 1;
        }
        let key_start = i;
        while i < bytes.len() && bytes[i] != b'=' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let key = rest[key_start..i].trim();
        i += 1; // skip '='
        let val = if i < bytes.len() && bytes[i] == b'"' {
            i += 1;
            let val_start = i;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            let slice = &rest[val_start..i];
            if i < bytes.len() {
                i += 1; // skip closing '"'
            }
            slice.to_owned()
        } else {
            let val_start = i;
            while i < bytes.len() && bytes[i] != b',' {
                i += 1;
            }
            rest[val_start..i].trim().to_owned()
        };

        if key.eq_ignore_ascii_case("realm") {
            realm = Some(val);
        } else if key.eq_ignore_ascii_case("service") {
            service = Some(val);
        } else if key.eq_ignore_ascii_case("scope") {
            scope = Some(val);
        }
    }

    realm.map(|r| (r, service, scope))
}

#[derive(Deserialize)]
struct RawManifestEnvelope {
    manifests: Option<Vec<RawIndexDescriptor>>,
    config: Option<RawBlobDescriptor>,
    layers: Option<Vec<RawBlobDescriptor>>,
}

#[derive(Deserialize)]
struct RawIndexDescriptor {
    digest: String,
    #[serde(default)]
    platform: Option<RawPlatform>,
    #[serde(default)]
    annotations: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct RawPlatform {
    os: Option<String>,
    architecture: Option<String>,
}

#[derive(Deserialize)]
struct RawBlobDescriptor {
    digest: String,
    size: u64,
}

/// Inspect raw manifest JSON:
/// - If it is a multi-platform index / manifest list, returns `Ok(Some(digest))` for the
///   `linux/amd64` manifest (skipping attestation manifests).
/// - If it is already a single-platform image manifest (`config` + `layers`), returns `Ok(None)`.
pub fn select_linux_amd64_manifest(raw_json: &str) -> Result<Option<String>, BenchError> {
    let envelope: RawManifestEnvelope = serde_json::from_str(raw_json)
        .map_err(|e| BenchError::Json(format!("parse image manifest JSON: {e}")))?;

    if let Some(manifests) = envelope.manifests {
        for entry in manifests {
            if entry
                .annotations
                .get("vnd.docker.reference.type")
                .is_some_and(|v| v == "attestation-manifest")
            {
                continue;
            }
            if let Some(platform) = &entry.platform
                && platform.os.as_deref() == Some("linux")
                && platform.architecture.as_deref() == Some("amd64")
            {
                return Ok(Some(entry.digest));
            }
        }
        return Err(BenchError::Config(
            "multi-platform image index contains no linux/amd64 manifest".into(),
        ));
    }

    if envelope.config.is_some() && envelope.layers.is_some() {
        return Ok(None);
    }

    Err(BenchError::Json(
        "image manifest JSON contains neither `manifests` index nor `config`/`layers`".into(),
    ))
}

/// Parse a single-platform OCI/Docker image manifest into its config and layer blob descriptors.
pub fn parse_image_manifest_blobs(raw_json: &str) -> Result<ImageManifestBlobs, BenchError> {
    let envelope: RawManifestEnvelope = serde_json::from_str(raw_json)
        .map_err(|e| BenchError::Json(format!("parse image manifest blobs JSON: {e}")))?;

    let config = envelope.config.ok_or_else(|| {
        BenchError::Json("single-platform image manifest missing `config` descriptor".into())
    })?;
    let layers = envelope.layers.ok_or_else(|| {
        BenchError::Json("single-platform image manifest missing `layers` list".into())
    })?;

    Ok(ImageManifestBlobs {
        config_digest: config.digest,
        config_size: config.size,
        layers: layers.into_iter().map(|l| (l.digest, l.size)).collect(),
    })
}

/// Compute total compressed download bytes across a set of image manifests, deduplicating
/// shared layer/config blobs by digest so each unique blob is counted once, plus any extra
/// downloaded artifacts (e.g. Stack J pinned Maven JARs).
pub fn deduplicated_compressed_bytes(
    manifests: &[ImageManifestBlobs],
    extra_artifact_bytes: u64,
) -> u64 {
    let mut unique_blobs: BTreeMap<&str, u64> = BTreeMap::new();
    for m in manifests {
        unique_blobs
            .entry(m.config_digest.as_str())
            .or_insert(m.config_size);
        for (digest, size) in &m.layers {
            unique_blobs.entry(digest.as_str()).or_insert(*size);
        }
    }
    let blob_sum: u64 = unique_blobs.values().copied().sum();
    blob_sum.saturating_add(extra_artifact_bytes)
}

/// Convert a Maven coordinate (`groupId:artifactId:version`) into `(filename, maven_central_url)`.
pub fn maven_jar_url(coord: &str) -> Result<(String, String), BenchError> {
    let parts: Vec<&str> = coord.trim().split(':').collect();
    if parts.len() != 3 || parts.iter().any(|p| p.is_empty()) {
        return Err(BenchError::Config(format!(
            "invalid Maven coordinate `{coord}` (expected groupId:artifactId:version)"
        )));
    }
    let (group, artifact, version) = (parts[0], parts[1], parts[2]);
    let group_path = group.replace('.', "/");
    let filename = format!("{artifact}-{version}.jar");
    let url = format!("{MAVEN_CENTRAL_BASE}/{group_path}/{artifact}/{version}/{filename}");
    Ok((filename, url))
}

#[derive(Deserialize)]
struct VersionsLockMavenSubset {
    #[serde(default)]
    maven: BTreeMap<String, String>,
}

/// Optionally read the `[maven]` table from `<repo_root>/versions.lock`.
pub fn load_maven_coords_from_project(repo_root: &Path) -> Option<BTreeMap<String, String>> {
    let path = repo_root.join("versions.lock");
    let text = fs::read_to_string(path).ok()?;
    let parsed: VersionsLockMavenSubset = toml::from_str(&text).ok()?;
    (!parsed.maven.is_empty()).then_some(parsed.maven)
}

/// Resolve a stack's runtime image references into registry specs (mapping locally built Stack J
/// `rdl-bench-hms` / `rdl-bench-spark` images to their pinned base registry images + Maven JARs).
pub fn resolve_stack_image_specs(
    references: &[String],
    locked_images: &BTreeMap<String, String>,
    maven_coords: Option<&BTreeMap<String, String>>,
) -> Result<Vec<StackImageSpec>, BenchError> {
    let mut specs = Vec::with_capacity(references.len());
    for reference in references {
        if reference.contains("@sha256:") {
            specs.push(StackImageSpec {
                reference: reference.clone(),
                base_reference: None,
                extra_artifacts: Vec::new(),
            });
        } else if reference.starts_with("rdl-bench-hms:") {
            let base = locked_images
                .get("hive_metastore")
                .ok_or_else(|| {
                    BenchError::Config(format!(
                        "missing `hive_metastore` in locked_images while resolving `{reference}`"
                    ))
                })?
                .clone();
            let pg_coord = maven_coords
                .and_then(|m| m.get("postgresql-jdbc").map(String::as_str))
                .unwrap_or(DEFAULT_MAVEN_POSTGRESQL_JDBC);
            specs.push(StackImageSpec {
                reference: reference.clone(),
                base_reference: Some(base),
                extra_artifacts: vec![maven_jar_url(pg_coord)?],
            });
        } else if reference.starts_with("rdl-bench-spark:") {
            let base = locked_images
                .get("spark")
                .ok_or_else(|| {
                    BenchError::Config(format!(
                        "missing `spark` in locked_images while resolving `{reference}`"
                    ))
                })?
                .clone();
            let rt_coord = maven_coords
                .and_then(|m| m.get("iceberg-spark-runtime").map(String::as_str))
                .unwrap_or(DEFAULT_MAVEN_ICEBERG_SPARK_RUNTIME);
            let aws_coord = maven_coords
                .and_then(|m| m.get("iceberg-aws-bundle").map(String::as_str))
                .unwrap_or(DEFAULT_MAVEN_ICEBERG_AWS_BUNDLE);
            specs.push(StackImageSpec {
                reference: reference.clone(),
                base_reference: Some(base),
                extra_artifacts: vec![maven_jar_url(rt_coord)?, maven_jar_url(aws_coord)?],
            });
        } else {
            return Err(BenchError::Config(format!(
                "cannot resolve unpinned image `{reference}` without `@sha256:` digest"
            )));
        }
    }
    Ok(specs)
}

#[derive(Deserialize)]
struct RegistryTokenResponse {
    token: Option<String>,
    access_token: Option<String>,
}

fn build_registry_http_client() -> Result<reqwest::Client, BenchError> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .user_agent("rustdatalake-bench")
        .build()
        .map_err(|e| BenchError::Config(format!("build HTTP client: {e}")))
}

async fn fetch_manifest_raw(
    client: &reqwest::Client,
    registry: &str,
    repository: &str,
    digest: &str,
    bearer_token: &mut Option<String>,
) -> Result<String, BenchError> {
    let url = format!("https://{registry}/v2/{repository}/manifests/{digest}");
    let mut req = client.get(&url).header(ACCEPT, MANIFEST_ACCEPT_HEADER);
    if let Some(tok) = bearer_token.as_deref() {
        req = req.header(AUTHORIZATION, format!("Bearer {tok}"));
    }

    let mut resp = req.send().await.map_err(|source| BenchError::Http {
        url: url.clone(),
        source,
    })?;

    if resp.status() == reqwest::StatusCode::UNAUTHORIZED {
        let challenge = resp
            .headers()
            .get(WWW_AUTHENTICATE)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_www_authenticate_bearer);

        if let Some((realm, service, scope)) = challenge {
            let mut token_req = client.get(&realm);
            let mut query_params: Vec<(&str, String)> = Vec::new();
            if let Some(svc) = service {
                query_params.push(("service", svc));
            }
            let effective_scope = scope.unwrap_or_else(|| format!("repository:{repository}:pull"));
            query_params.push(("scope", effective_scope));
            token_req = token_req.query(&query_params);

            let token_resp = token_req.send().await.map_err(|source| BenchError::Http {
                url: realm.clone(),
                source,
            })?;
            if !token_resp.status().is_success() {
                return Err(BenchError::HttpStatus {
                    url: realm,
                    status: token_resp.status(),
                });
            }
            let parsed: RegistryTokenResponse = token_resp
                .json()
                .await
                .map_err(|source| BenchError::Http { url: realm, source })?;
            let token = parsed.token.or(parsed.access_token).ok_or_else(|| {
                BenchError::Json(format!("empty bearer token response for {registry}"))
            })?;
            *bearer_token = Some(token.clone());

            resp = client
                .get(&url)
                .header(ACCEPT, MANIFEST_ACCEPT_HEADER)
                .header(AUTHORIZATION, format!("Bearer {token}"))
                .send()
                .await
                .map_err(|source| BenchError::Http {
                    url: url.clone(),
                    source,
                })?;
        }
    }

    if !resp.status().is_success() {
        return Err(BenchError::HttpStatus {
            url,
            status: resp.status(),
        });
    }

    resp.text()
        .await
        .map_err(|source| BenchError::Http { url, source })
}

/// Fetch `linux/amd64` manifest blobs (config + compressed layers) for a digest-pinned image
/// directly from its OCI/Docker registry.
pub async fn fetch_image_compressed_blobs(
    client: &reqwest::Client,
    reference: &str,
) -> Result<ImageManifestBlobs, BenchError> {
    let parsed = parse_image_reference(reference)?;
    let mut token: Option<String> = None;

    let top_raw = fetch_manifest_raw(
        client,
        &parsed.registry,
        &parsed.repository,
        &parsed.digest,
        &mut token,
    )
    .await?;

    let platform_raw = match select_linux_amd64_manifest(&top_raw)? {
        Some(amd64_digest) => {
            fetch_manifest_raw(
                client,
                &parsed.registry,
                &parsed.repository,
                &amd64_digest,
                &mut token,
            )
            .await?
        }
        None => top_raw,
    };

    parse_image_manifest_blobs(&platform_raw)
}

/// Fetch compressed download size (in bytes) for a single digest-pinned image (`linux/amd64`
/// manifest layers + config blob).
pub async fn fetch_image_compressed_size(
    client: &reqwest::Client,
    reference: &str,
) -> Result<u64, BenchError> {
    let blobs = fetch_image_compressed_blobs(client, reference).await?;
    Ok(blobs.compressed_size_bytes())
}

/// Fetch the exact byte size of an external artifact (e.g. Maven Central JAR) via HTTP `HEAD`.
pub async fn fetch_artifact_content_length(
    client: &reqwest::Client,
    url: &str,
) -> Result<u64, BenchError> {
    let resp = client
        .head(url)
        .send()
        .await
        .map_err(|source| BenchError::Http {
            url: url.to_owned(),
            source,
        })?;
    if !resp.status().is_success() {
        return Err(BenchError::HttpStatus {
            url: url.to_owned(),
            status: resp.status(),
        });
    }
    let header_val = resp
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| {
            BenchError::Config(format!(
                "missing Content-Length header for artifact `{url}`"
            ))
        })?;
    header_val.trim().parse::<u64>().map_err(|_| {
        BenchError::Config(format!(
            "invalid Content-Length `{header_val}` for artifact `{url}`"
        ))
    })
}

/// Inspect runtime images for a stack:
/// - Computes compressed download size (`linux/amd64` manifest config + layers, deduplicated by
///   blob digest across images in the stack, plus pinned Maven JARs for locally built Stack J
///   images);
/// - When `inspect_local_docker` is true, also records local `docker image inspect` `.Id` and
///   `.Size` as `local_store_size_bytes` for diagnostics.
pub async fn inspect_images_compressed(
    references: &[String],
    locked_images: &BTreeMap<String, String>,
    maven_coords: Option<&BTreeMap<String, String>>,
    inspect_local_docker: bool,
) -> Result<(Vec<ImageRecord>, Option<u64>), BenchError> {
    let client = build_registry_http_client()?;
    let mut blob_cache: HashMap<String, ImageManifestBlobs> = HashMap::new();
    let mut artifact_cache: HashMap<String, u64> = HashMap::new();
    inspect_images_compressed_with_cache(
        &client,
        references,
        locked_images,
        maven_coords,
        inspect_local_docker,
        &mut blob_cache,
        &mut artifact_cache,
    )
    .await
}

async fn inspect_images_compressed_with_cache(
    client: &reqwest::Client,
    references: &[String],
    locked_images: &BTreeMap<String, String>,
    maven_coords: Option<&BTreeMap<String, String>>,
    inspect_local_docker: bool,
    blob_cache: &mut HashMap<String, ImageManifestBlobs>,
    artifact_cache: &mut HashMap<String, u64>,
) -> Result<(Vec<ImageRecord>, Option<u64>), BenchError> {
    let specs = resolve_stack_image_specs(references, locked_images, maven_coords)?;
    let mut records = Vec::with_capacity(specs.len());
    let mut stack_manifests = Vec::with_capacity(specs.len());
    let mut extra_artifacts_total = 0u64;
    let mut all_known = !specs.is_empty();

    for spec in specs {
        let (local_id, local_store_size) = if inspect_local_docker {
            inspect_local_docker_image(&spec.reference)
        } else {
            (None, None)
        };

        let reg_ref = spec.registry_reference().to_owned();
        let blobs_res = if let Some(cached) = blob_cache.get(&reg_ref) {
            Ok(cached.clone())
        } else {
            match fetch_image_compressed_blobs(client, &reg_ref).await {
                Ok(blobs) => {
                    blob_cache.insert(reg_ref.clone(), blobs.clone());
                    Ok(blobs)
                }
                Err(err) => Err(err),
            }
        };

        let mut artifact_records = Vec::with_capacity(spec.extra_artifacts.len());
        let mut artifact_sum = 0u64;
        let mut artifacts_ok = true;
        for (name, url) in &spec.extra_artifacts {
            let size_res = if let Some(&cached) = artifact_cache.get(url) {
                Ok(cached)
            } else {
                match fetch_artifact_content_length(client, url).await {
                    Ok(size) => {
                        artifact_cache.insert(url.clone(), size);
                        Ok(size)
                    }
                    Err(err) => Err(err),
                }
            };
            match size_res {
                Ok(size) => {
                    artifact_sum = artifact_sum.saturating_add(size);
                    artifact_records.push(ArtifactSizeRecord {
                        name: name.clone(),
                        url: url.clone(),
                        size_bytes: size,
                    });
                }
                Err(err) => {
                    tracing::warn!(url = %url, error = %err, "failed fetching artifact size");
                    artifacts_ok = false;
                }
            }
        }

        match (blobs_res, artifacts_ok) {
            (Ok(blobs), true) => {
                let single_total = blobs.compressed_size_bytes().saturating_add(artifact_sum);
                stack_manifests.push(blobs);
                extra_artifacts_total = extra_artifacts_total.saturating_add(artifact_sum);
                records.push(ImageRecord {
                    reference: spec.reference,
                    id: local_id,
                    compressed_size_bytes: Some(single_total),
                    local_store_size_bytes: local_store_size,
                    base_reference: spec.base_reference,
                    extra_artifacts: artifact_records,
                });
            }
            (Err(err), _) => {
                tracing::warn!(
                    reference = %spec.reference,
                    registry_ref = %reg_ref,
                    error = %err,
                    "failed fetching compressed image manifest"
                );
                all_known = false;
                records.push(ImageRecord {
                    reference: spec.reference,
                    id: local_id,
                    compressed_size_bytes: None,
                    local_store_size_bytes: local_store_size,
                    base_reference: spec.base_reference,
                    extra_artifacts: artifact_records,
                });
            }
            (Ok(_), false) => {
                all_known = false;
                records.push(ImageRecord {
                    reference: spec.reference,
                    id: local_id,
                    compressed_size_bytes: None,
                    local_store_size_bytes: local_store_size,
                    base_reference: spec.base_reference,
                    extra_artifacts: artifact_records,
                });
            }
        }
    }

    let total = if all_known {
        Some(deduplicated_compressed_bytes(
            &stack_manifests,
            extra_artifacts_total,
        ))
    } else {
        None
    };

    Ok((records, total))
}

fn inspect_local_docker_image(reference: &str) -> (Option<String>, Option<u64>) {
    let out = run_stdout(
        "docker",
        &[
            "image",
            "inspect",
            "--format",
            "{{.Id}}\t{{.Size}}",
            reference,
        ],
    );
    if let Some(line) = out
        && let Some((id, size_raw)) = line.split_once('\t')
        && let Ok(size) = size_raw.trim().parse::<u64>()
    {
        (Some(id.trim().to_owned()), Some(size))
    } else {
        (None, None)
    }
}

/// Rewrite ONLY the `container_images_bytes` and `image_total_bytes` columns of `summary.csv`
/// using the given per-stack compressed download sizes, leaving every other column and line
/// ending byte-for-byte identical.
pub fn rewrite_summary_csv_image_sizes(
    summary_csv_text: &str,
    stack_compressed_bytes: &BTreeMap<String, u64>,
) -> Result<(String, usize), BenchError> {
    let mut out = String::with_capacity(summary_csv_text.len());
    let mut lines = summary_csv_text.split_inclusive('\n');

    let header_raw = lines
        .next()
        .ok_or_else(|| BenchError::Csv("summary.csv is empty".into()))?;
    out.push_str(header_raw);

    let header_trimmed = header_raw.trim_end_matches(['\r', '\n']);
    let headers: Vec<&str> = header_trimmed.split(',').collect();

    let stack_idx = headers
        .iter()
        .position(|&h| h == "stack")
        .ok_or_else(|| BenchError::Csv("summary.csv missing `stack` column".into()))?;
    let imgs_idx = headers
        .iter()
        .position(|&h| h == "container_images_bytes")
        .ok_or_else(|| {
            BenchError::Csv("summary.csv missing `container_images_bytes` column".into())
        })?;
    let bin_idx = headers
        .iter()
        .position(|&h| h == "rdl_binary_bytes")
        .ok_or_else(|| BenchError::Csv("summary.csv missing `rdl_binary_bytes` column".into()))?;
    let total_idx = headers
        .iter()
        .position(|&h| h == "image_total_bytes")
        .ok_or_else(|| BenchError::Csv("summary.csv missing `image_total_bytes` column".into()))?;

    let mut rows_updated = 0usize;
    for (row_num, raw_line) in lines.enumerate() {
        let (content, line_ending) = if let Some(s) = raw_line.strip_suffix("\r\n") {
            (s, "\r\n")
        } else if let Some(s) = raw_line.strip_suffix('\n') {
            (s, "\n")
        } else {
            (raw_line, "")
        };

        if content.trim().is_empty() {
            out.push_str(raw_line);
            continue;
        }

        let mut fields: Vec<String> = content.split(',').map(str::to_owned).collect();
        if fields.len() != headers.len() {
            return Err(BenchError::Csv(format!(
                "summary.csv row {} has {} columns, expected {}",
                row_num + 2,
                fields.len(),
                headers.len()
            )));
        }

        let stack = fields[stack_idx].as_str();
        let compressed = stack_compressed_bytes.get(stack).copied().ok_or_else(|| {
            BenchError::Config(format!(
                "no compressed image size computed for stack `{stack}`"
            ))
        })?;

        let bin_bytes: u64 = if fields[bin_idx].trim().is_empty() {
            0
        } else {
            fields[bin_idx].trim().parse::<u64>().map_err(|_| {
                BenchError::Csv(format!(
                    "summary.csv row {} has non-integer rdl_binary_bytes `{}`",
                    row_num + 2,
                    fields[bin_idx]
                ))
            })?
        };

        fields[imgs_idx] = compressed.to_string();
        fields[total_idx] = compressed.saturating_add(bin_bytes).to_string();
        rows_updated += 1;

        out.push_str(&fields.join(","));
        out.push_str(line_ending);
    }

    Ok((out, rows_updated))
}

#[derive(Deserialize)]
struct BackfillManifestSubset {
    #[serde(default)]
    locked_images: BTreeMap<String, String>,
    #[serde(default)]
    inspected_images: BTreeMap<String, Vec<BackfillImageEntry>>,
}

#[derive(Deserialize)]
struct BackfillImageEntry {
    reference: String,
}

/// Offline backfill for an existing benchmark results directory:
/// 1. Reads `manifest.json` (`locked_images` and `inspected_images`) to find every stack's
///    pinned image digests;
/// 2. Queries the OCI/Docker registries (for `linux/amd64` compressed layers + config,
///    deduplicated per stack) and Maven Central (for Stack J's pinned JARs);
/// 3. Backs up `summary.csv` to `summary.orig.csv` (if `summary.orig.csv` does not already exist)
///    and rewrites `summary.csv` updating ONLY `container_images_bytes` and `image_total_bytes`.
pub async fn backfill_image_sizes(
    results_dir: &Path,
    repo_root: Option<&Path>,
) -> Result<BackfillOutcome, BenchError> {
    let manifest_path = results_dir.join("manifest.json");
    let summary_path = results_dir.join("summary.csv");
    let backup_path = results_dir.join("summary.orig.csv");

    let manifest_text = fs::read_to_string(&manifest_path).map_err(|source| BenchError::Io {
        path: manifest_path.clone(),
        source,
    })?;
    let manifest: BackfillManifestSubset = serde_json::from_str(&manifest_text)
        .map_err(|e| BenchError::Json(format!("{}: {e}", manifest_path.display())))?;

    if manifest.inspected_images.is_empty() {
        return Err(BenchError::Config(format!(
            "{} contains no `inspected_images` entries",
            manifest_path.display()
        )));
    }

    let maven_coords = repo_root.and_then(load_maven_coords_from_project);
    let client = build_registry_http_client()?;
    let mut blob_cache: HashMap<String, ImageManifestBlobs> = HashMap::new();
    let mut artifact_cache: HashMap<String, u64> = HashMap::new();
    let mut stack_compressed_bytes: BTreeMap<String, u64> = BTreeMap::new();

    for (stack, entries) in &manifest.inspected_images {
        let refs: Vec<String> = entries.iter().map(|e| e.reference.clone()).collect();
        let specs =
            resolve_stack_image_specs(&refs, &manifest.locked_images, maven_coords.as_ref())?;
        let mut manifests = Vec::with_capacity(specs.len());
        let mut extra_bytes = 0u64;

        for spec in specs {
            let reg_ref = spec.registry_reference().to_owned();
            let blobs = if let Some(cached) = blob_cache.get(&reg_ref) {
                cached.clone()
            } else {
                let fetched = fetch_image_compressed_blobs(&client, &reg_ref).await?;
                blob_cache.insert(reg_ref, fetched.clone());
                fetched
            };
            manifests.push(blobs);

            for (_, url) in &spec.extra_artifacts {
                let size = if let Some(&cached) = artifact_cache.get(url) {
                    cached
                } else {
                    let fetched = fetch_artifact_content_length(&client, url).await?;
                    artifact_cache.insert(url.clone(), fetched);
                    fetched
                };
                extra_bytes = extra_bytes.saturating_add(size);
            }
        }

        let total = deduplicated_compressed_bytes(&manifests, extra_bytes);
        stack_compressed_bytes.insert(stack.clone(), total);
    }

    let summary_text = fs::read_to_string(&summary_path).map_err(|source| BenchError::Io {
        path: summary_path.clone(),
        source,
    })?;
    let (rewritten, rows_updated) =
        rewrite_summary_csv_image_sizes(&summary_text, &stack_compressed_bytes)?;

    if !backup_path.exists() {
        fs::write(&backup_path, &summary_text).map_err(|source| BenchError::Io {
            path: backup_path.clone(),
            source,
        })?;
    }

    fs::write(&summary_path, rewritten).map_err(|source| BenchError::Io {
        path: summary_path.clone(),
        source,
    })?;

    Ok(BackfillOutcome {
        summary_path,
        backup_path,
        stack_compressed_bytes,
        rows_updated,
    })
}

fn run_stdout(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    (!text.is_empty()).then_some(text)
}

fn detect_cpu_model() -> String {
    #[cfg(target_os = "linux")]
    {
        if let Ok(cpuinfo) = fs::read_to_string("/proc/cpuinfo") {
            for line in cpuinfo.lines() {
                if let Some((key, val)) = line.split_once(':')
                    && key.trim() == "model name"
                {
                    let model = val.trim();
                    if !model.is_empty() {
                        return model.to_owned();
                    }
                }
            }
        }
    }
    #[cfg(target_os = "windows")]
    {
        if let Some(model) = run_stdout(
            "powershell",
            &[
                "-NoProfile",
                "-Command",
                "(Get-CimInstance Win32_Processor | Select-Object -First 1 -ExpandProperty Name)",
            ],
        ) {
            return model;
        }
    }
    "unknown".into()
}

fn detect_total_memory_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let meminfo = fs::read_to_string("/proc/meminfo").ok()?;
        for line in meminfo.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
                return Some(kb.saturating_mul(1024));
            }
        }
        None
    }
    #[cfg(target_os = "windows")]
    {
        let raw = run_stdout(
            "powershell",
            &[
                "-NoProfile",
                "-Command",
                "(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory",
            ],
        )?;
        raw.parse::<u64>().ok()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        None
    }
}

fn detect_os_name() -> String {
    #[cfg(target_os = "linux")]
    {
        if let Ok(os_release) = fs::read_to_string("/etc/os-release") {
            for line in os_release.lines() {
                if let Some(rest) = line.strip_prefix("PRETTY_NAME=") {
                    return rest.trim().trim_matches('"').to_owned();
                }
            }
        }
    }
    std::env::consts::OS.to_owned()
}

fn detect_kernel_version() -> String {
    #[cfg(target_os = "linux")]
    {
        if let Ok(release) = fs::read_to_string("/proc/sys/kernel/osrelease") {
            let trimmed = release.trim();
            if !trimmed.is_empty() {
                return trimmed.to_owned();
            }
        }
    }
    run_stdout("uname", &["-r"]).unwrap_or_else(|| "unknown".into())
}

fn is_tpch(workload: &crate::workload::Workload) -> bool {
    *workload == crate::workload::Workload::Tpch
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_image_reference_handles_dockerhub_ghcr_quay_and_rejects_unpinned() {
        let pg = parse_image_reference(
            "postgres:16@sha256:ce81150802644ddfac1db4da9e63be6f2a3818aa6ee98a7a28838aeea65dc37a",
        )
        .expect("parse postgres");
        assert_eq!(pg.registry, "registry-1.docker.io");
        assert_eq!(pg.repository, "library/postgres");
        assert_eq!(
            pg.digest,
            "sha256:ce81150802644ddfac1db4da9e63be6f2a3818aa6ee98a7a28838aeea65dc37a"
        );

        let rfs = parse_image_reference(
            "rustfs/rustfs:1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c",
        )
        .expect("parse rustfs");
        assert_eq!(rfs.registry, "registry-1.docker.io");
        assert_eq!(rfs.repository, "rustfs/rustfs");

        let lk = parse_image_reference(
            "quay.io/lakekeeper/catalog:v0.15.1@sha256:22dcb6044c106a962c242b70051bd226bd50c9134c763121d8713c37fe9a70ec",
        )
        .expect("parse lakekeeper");
        assert_eq!(lk.registry, "quay.io");
        assert_eq!(lk.repository, "lakekeeper/catalog");

        let minio = parse_image_reference(
            "ghcr.io/zkidp/minio:RELEASE.2026-11-23T00-10-37Z@sha256:33c0bd052ced5ed23feb802e08c43dc241129ceeccec4182be87fdfb7cccfcf7",
        )
        .expect("parse minio");
        assert_eq!(minio.registry, "ghcr.io");
        assert_eq!(minio.repository, "zkidp/minio");

        assert!(parse_image_reference("postgres:16").is_err());
        assert!(parse_image_reference("rdl-bench-hms:3.1.3").is_err());
    }

    #[test]
    fn parse_www_authenticate_bearer_extracts_realm_service_and_scope() {
        let header = r#"Bearer realm="https://auth.docker.io/token",service="registry.docker.io",scope="repository:library/postgres:pull""#;
        let (realm, service, scope) = parse_www_authenticate_bearer(header).expect("parse bearer");
        assert_eq!(realm, "https://auth.docker.io/token");
        assert_eq!(service.as_deref(), Some("registry.docker.io"));
        assert_eq!(scope.as_deref(), Some("repository:library/postgres:pull"));

        assert!(parse_www_authenticate_bearer("Basic realm=\"test\"").is_none());
    }

    #[test]
    fn select_linux_amd64_manifest_picks_amd64_and_skips_arm64_and_attestations() {
        let index_json = r#"{
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": [
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:arm64digest",
                    "size": 1000,
                    "platform": { "architecture": "arm64", "os": "linux" }
                },
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:attestationdigest",
                    "size": 500,
                    "platform": { "architecture": "amd64", "os": "linux" },
                    "annotations": { "vnd.docker.reference.type": "attestation-manifest" }
                },
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:amd64digest",
                    "size": 1200,
                    "platform": { "architecture": "amd64", "os": "linux" }
                },
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:unknownattest",
                    "size": 400,
                    "platform": { "architecture": "unknown", "os": "unknown" }
                }
            ]
        }"#;

        let selected = select_linux_amd64_manifest(index_json).expect("select amd64");
        assert_eq!(selected.as_deref(), Some("sha256:amd64digest"));

        let single_manifest_json = r#"{
            "schemaVersion": 2,
            "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
            "config": { "digest": "sha256:cfg1", "size": 1234 },
            "layers": [
                { "digest": "sha256:layer1", "size": 10000 },
                { "digest": "sha256:layer2", "size": 25000 }
            ]
        }"#;
        assert_eq!(
            select_linux_amd64_manifest(single_manifest_json).expect("single manifest"),
            None
        );

        let blobs = parse_image_manifest_blobs(single_manifest_json).expect("parse blobs");
        assert_eq!(blobs.config_digest, "sha256:cfg1");
        assert_eq!(blobs.config_size, 1234);
        assert_eq!(blobs.compressed_size_bytes(), 36_234);
    }

    #[test]
    fn select_linux_amd64_manifest_errors_when_platform_missing() {
        let arm_only_index = r#"{
            "schemaVersion": 2,
            "manifests": [
                {
                    "digest": "sha256:arm64only",
                    "size": 1000,
                    "platform": { "architecture": "arm64", "os": "linux" }
                }
            ]
        }"#;
        assert!(select_linux_amd64_manifest(arm_only_index).is_err());
    }

    #[test]
    fn deduplicated_compressed_bytes_counts_shared_layers_once_and_adds_extra_artifacts() {
        let img_a = ImageManifestBlobs {
            config_digest: "sha256:cfg_a".into(),
            config_size: 1_000,
            layers: vec![
                ("sha256:shared_base".into(), 50_000),
                ("sha256:unique_a".into(), 20_000),
            ],
        };
        let img_b = ImageManifestBlobs {
            config_digest: "sha256:cfg_b".into(),
            config_size: 2_000,
            layers: vec![
                ("sha256:shared_base".into(), 50_000),
                ("sha256:unique_b".into(), 30_000),
            ],
        };

        // Shared base (50_000) must only be counted once:
        // 1_000 + 2_000 + 50_000 + 20_000 + 30_000 = 103_000, plus 7_000 extra = 110_000.
        assert_eq!(
            deduplicated_compressed_bytes(&[img_a, img_b], 7_000),
            110_000
        );
    }

    #[test]
    fn resolve_stack_image_specs_maps_stack_j_local_images_to_base_and_maven_jars() {
        let mut locked = BTreeMap::new();
        locked.insert("minio".into(), "ghcr.io/zkidp/minio:tag@sha256:1111".into());
        locked.insert("postgres".into(), "postgres:16@sha256:2222".into());
        locked.insert(
            "hive_metastore".into(),
            "apache/hive:3.1.3@sha256:3333".into(),
        );
        locked.insert("spark".into(), "apache/spark:4.1.4@sha256:4444".into());

        let refs = vec![
            "ghcr.io/zkidp/minio:tag@sha256:1111".into(),
            "postgres:16@sha256:2222".into(),
            "rdl-bench-hms:3.1.3".into(),
            "rdl-bench-spark:4.1.4-iceberg-1.12.0".into(),
        ];

        let specs = resolve_stack_image_specs(&refs, &locked, None).expect("resolve j specs");
        assert_eq!(specs.len(), 4);
        assert_eq!(specs[0].base_reference, None);
        assert!(specs[0].extra_artifacts.is_empty());
        assert_eq!(
            specs[2].base_reference.as_deref(),
            Some("apache/hive:3.1.3@sha256:3333")
        );
        assert_eq!(specs[2].extra_artifacts.len(), 1);
        assert_eq!(specs[2].extra_artifacts[0].0, "postgresql-42.7.15.jar");
        assert_eq!(
            specs[3].base_reference.as_deref(),
            Some("apache/spark:4.1.4@sha256:4444")
        );
        assert_eq!(specs[3].extra_artifacts.len(), 2);
        assert_eq!(
            specs[3].extra_artifacts[0].0,
            "iceberg-spark-runtime-4.1_2.13-1.12.0.jar"
        );
        assert_eq!(
            specs[3].extra_artifacts[1].0,
            "iceberg-aws-bundle-1.12.0.jar"
        );
    }

    #[test]
    fn rewrite_summary_csv_image_sizes_changes_only_image_columns_byte_for_byte() {
        let original = concat!(
            "stack,config,scale,run_status,cold_start_ms,seed_ms,container_images_bytes,rdl_binary_bytes,image_total_bytes,idle_mem_bytes_median,match_count,mismatch_count,fail_count\n",
            "j,tuned,1,OK,55232.725,39876.408,4954699469,,4954699469,1134555136.000,132,0,0\n",
            "m,default,1,OK,13072.866,9637.058,1325870023,213686768,1539556791,535308288.000,132,0,0\n",
            "r,default,10,OK,13100.422,101793.118,1590772461,213686768,1804459229,3268407296.000,132,0,0\n"
        );

        let mut sizes = BTreeMap::new();
        sizes.insert("j".into(), 1_683_513_198u64);
        sizes.insert("m".into(), 342_252_987u64);
        sizes.insert("r".into(), 417_482_438u64);

        let (rewritten, updated) =
            rewrite_summary_csv_image_sizes(original, &sizes).expect("rewrite summary");
        assert_eq!(updated, 3);

        let orig_lines: Vec<&str> = original.lines().collect();
        let new_lines: Vec<&str> = rewritten.lines().collect();
        assert_eq!(orig_lines.len(), new_lines.len());
        assert_eq!(orig_lines[0], new_lines[0]);

        for (orig, updated_line) in orig_lines.iter().skip(1).zip(new_lines.iter().skip(1)) {
            let old_cols: Vec<&str> = orig.split(',').collect();
            let new_cols: Vec<&str> = updated_line.split(',').collect();
            assert_eq!(old_cols.len(), new_cols.len());
            for idx in 0..old_cols.len() {
                if idx == 6 || idx == 8 {
                    assert_ne!(old_cols[idx], new_cols[idx]);
                } else {
                    assert_eq!(
                        old_cols[idx], new_cols[idx],
                        "column {idx} must remain byte-for-byte unchanged"
                    );
                }
            }
        }

        assert!(rewritten.contains("j,tuned,1,OK,55232.725,39876.408,1683513198,,1683513198,"));
        assert!(
            rewritten.contains("m,default,1,OK,13072.866,9637.058,342252987,213686768,555939755,")
        );
        assert!(
            rewritten
                .contains("r,default,10,OK,13100.422,101793.118,417482438,213686768,631169206,")
        );
    }

    #[test]
    fn image_record_roundtrip_and_legacy_size_bytes_alias() {
        let legacy = r#"{
            "reference": "postgres:16@sha256:ce81150802644ddfac1db4da9e63be6f2a3818aa6ee98a7a28838aeea65dc37a",
            "id": "sha256:ce81150802644ddfac1db4da9e63be6f2a3818aa6ee98a7a28838aeea65dc37a",
            "size_bytes": 661069103
        }"#;
        let parsed: ImageRecord = serde_json::from_str(legacy).expect("parse legacy record");
        assert_eq!(parsed.compressed_size_bytes, None);
        assert_eq!(parsed.local_store_size_bytes, Some(661_069_103));
        assert!(parsed.base_reference.is_none());
        assert!(parsed.extra_artifacts.is_empty());

        let modern = ImageRecord {
            reference: "rdl-bench-hms:3.1.3".into(),
            id: Some("sha256:local".into()),
            compressed_size_bytes: Some(642_010_325),
            local_store_size_bytes: Some(2_103_855_346),
            base_reference: Some("apache/hive:3.1.3@sha256:d102".into()),
            extra_artifacts: vec![ArtifactSizeRecord {
                name: "postgresql-42.7.15.jar".into(),
                url: "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar".into(),
                size_bytes: 1_223_422,
            }],
        };
        let encoded = serde_json::to_string(&modern).expect("encode modern");
        assert!(encoded.contains("\"compressed_size_bytes\":642010325"));
        assert!(encoded.contains("\"local_store_size_bytes\":2103855346"));
        let decoded: ImageRecord = serde_json::from_str(&encoded).expect("decode modern");
        assert_eq!(decoded, modern);
    }
}
