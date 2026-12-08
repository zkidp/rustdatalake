use rdl_common::{Config, S3_REGION};
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{InitError, Result, StepOutcome, api_url};

const BOOTSTRAP: &[&str] = &["management", "v1", "bootstrap"];
const WAREHOUSES: &[&str] = &["management", "v1", "warehouse"];
const BOOTSTRAPPED: &str = "CatalogAlreadyBootstrapped";
/// Bucket behind the warehouse that `rdl init` creates.
pub const DEFAULT_BUCKET: &str = "lake";

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct BootstrapRequest {
    accept_terms_of_use: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct CreateWarehouseRequest<'a> {
    warehouse_name: &'a str,
    storage_profile: StorageProfile,
    storage_credential: StorageCredential<'a>,
    delete_profile: DeleteProfile,
}

impl<'a> CreateWarehouseRequest<'a> {
    /// The `rdl init` warehouse: `config.warehouse` backed by the `lake` bucket.
    pub fn new(config: &'a Config) -> Self {
        Self::for_bucket(config, &config.warehouse, DEFAULT_BUCKET)
    }

    /// A warehouse named `warehouse_name` with the same storage settings as the
    /// `rdl init` warehouse, backed by `bucket` instead of `lake`.
    pub fn for_bucket(config: &'a Config, warehouse_name: &'a str, bucket: &str) -> Self {
        let (access, secret) = config.s3_credentials();
        Self {
            warehouse_name,
            storage_profile: StorageProfile::s3_bucket(
                config.warehouse_s3_endpoint.as_str(),
                bucket,
            ),
            storage_credential: StorageCredential {
                kind: CredentialType {
                    storage_type: "s3".into(),
                    credential_type: "access-key".into(),
                },
                aws_access_key_id: access,
                aws_secret_access_key: secret,
            },
            delete_profile: DeleteProfile {
                kind: "hard".into(),
            },
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
struct StorageProfile {
    #[serde(rename = "type")]
    kind: String,
    flavor: Option<String>,
    bucket: Option<String>,
    region: Option<String>,
    endpoint: Option<String>,
    path_style_access: Option<bool>,
    sts_enabled: Option<bool>,
    remote_signing_enabled: Option<bool>,
}

impl StorageProfile {
    #[cfg(test)]
    fn s3(endpoint: &str) -> Self {
        Self::s3_bucket(endpoint, DEFAULT_BUCKET)
    }

    fn s3_bucket(endpoint: &str, bucket: &str) -> Self {
        Self {
            kind: "s3".into(),
            flavor: Some("s3-compat".into()),
            bucket: Some(bucket.into()),
            region: Some(S3_REGION.into()),
            endpoint: Some(endpoint.trim_end_matches('/').into()),
            path_style_access: Some(true),
            sts_enabled: Some(true),
            remote_signing_enabled: Some(true),
        }
    }

    fn differences(&self, expected: &Self) -> Vec<&'static str> {
        let endpoint = |value: &Option<String>| {
            value
                .as_deref()
                .and_then(|endpoint| Url::parse(endpoint).ok())
        };
        [
            ("type", self.kind == expected.kind),
            ("flavor", self.flavor == expected.flavor),
            ("bucket", self.bucket == expected.bucket),
            ("region", self.region == expected.region),
            (
                "endpoint",
                endpoint(&self.endpoint) == endpoint(&expected.endpoint),
            ),
            (
                "path-style-access",
                self.path_style_access == expected.path_style_access,
            ),
            ("sts-enabled", self.sts_enabled == expected.sts_enabled),
            (
                "remote-signing-enabled",
                self.remote_signing_enabled == expected.remote_signing_enabled,
            ),
        ]
        .into_iter()
        .filter_map(|(field, matches)| (!matches).then_some(field))
        .collect()
    }
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
struct CredentialType {
    #[serde(rename = "type")]
    storage_type: String,
    credential_type: String,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct StorageCredential<'a> {
    #[serde(flatten)]
    kind: CredentialType,
    aws_access_key_id: &'a str,
    aws_secret_access_key: &'a str,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
struct DeleteProfile {
    #[serde(rename = "type")]
    kind: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Warehouse {
    warehouse_id: String,
    name: String,
    storage_profile: StorageProfile,
    storage_credential_type: Option<CredentialType>,
    delete_profile: DeleteProfile,
}

impl Warehouse {
    fn verify(&self, id: &str, expected: &CreateWarehouseRequest<'_>) -> Result<StepOutcome> {
        let mut fields = self.storage_profile.differences(&expected.storage_profile);
        if self.warehouse_id != id {
            fields.push("warehouse-id");
        }
        if self.name != expected.warehouse_name {
            fields.push("name");
        }
        if self.delete_profile != expected.delete_profile {
            fields.push("delete-profile");
        }
        // Lakekeeper returns the credential type but never the stored secret values.
        if self.storage_credential_type.as_ref() != Some(&expected.storage_credential.kind) {
            fields.push("storage-credential-type");
        }
        if fields.is_empty() {
            Ok(StepOutcome::Verified)
        } else {
            Err(InitError::WarehouseMismatch(fields.join(", ")))
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct WarehouseEntry {
    warehouse_id: String,
    name: String,
}

#[derive(Deserialize)]
struct Warehouses {
    warehouses: Vec<WarehouseEntry>,
}

#[derive(Serialize)]
struct CreateNamespaceRequest<'a> {
    namespace: [&'a str; 1],
}

#[derive(Deserialize)]
struct ApiErrorBody {
    error: ApiErrorKind,
}

#[derive(Deserialize)]
struct ApiErrorKind {
    #[serde(rename = "type")]
    kind: String,
}

pub(crate) struct Lakekeeper<'a> {
    http: &'a Client,
    base: &'a Url,
}

impl<'a> Lakekeeper<'a> {
    pub(crate) fn new(http: &'a Client, base: &'a Url) -> Self {
        Self { http, base }
    }

    pub(crate) async fn bootstrap(&self) -> Result<StepOutcome> {
        let op = "bootstrap";
        let response = send(
            self.http
                .post(self.url(BOOTSTRAP)?)
                .json(&BootstrapRequest {
                    accept_terms_of_use: true,
                }),
            op,
        )
        .await?;
        match response.status() {
            StatusCode::NO_CONTENT => Ok(StepOutcome::Created),
            StatusCode::CONFLICT => Ok(StepOutcome::AlreadyExists),
            StatusCode::BAD_REQUEST => {
                // Lakekeeper v0.15.1 uses HTTP 400 for this specific terminal state.
                let (status, kind) = parse_error(response).await;
                if kind.as_deref() == Some(BOOTSTRAPPED) {
                    Ok(StepOutcome::AlreadyExists)
                } else {
                    Err(api_error(op, status, kind))
                }
            }
            _ => Err(response_error(op, response).await),
        }
    }

    pub(crate) async fn warehouse_id(&self, name: &str) -> Result<Option<String>> {
        let op = "list warehouses";
        let response = send(self.http.get(self.url(WAREHOUSES)?), op).await?;
        let list: Warehouses = response_json(response, op).await?;
        Ok(list
            .warehouses
            .into_iter()
            .find(|entry| entry.name == name)
            .map(|entry| entry.warehouse_id))
    }

    pub(crate) async fn ensure_warehouse(
        &self,
        name: &str,
        expected: &CreateWarehouseRequest<'_>,
    ) -> Result<StepOutcome> {
        let op = "create warehouse";
        if let Some(id) = self.warehouse_id(name).await? {
            return self.verify_warehouse(&id, expected).await;
        }
        let response = send(self.http.post(self.url(WAREHOUSES)?).json(expected), op).await?;
        match response.status() {
            StatusCode::CREATED => {
                let warehouse: Warehouse = response_json(response, op).await?;
                warehouse.verify(&warehouse.warehouse_id, expected)?;
                Ok(StepOutcome::Created)
            }
            StatusCode::CONFLICT => {
                // Another initializer may have created it after the lookup.
                if let Some(id) = self.warehouse_id(name).await? {
                    self.verify_warehouse(&id, expected).await
                } else {
                    Err(response_error(op, response).await)
                }
            }
            _ => Err(response_error(op, response).await),
        }
    }

    async fn verify_warehouse(
        &self,
        id: &str,
        expected: &CreateWarehouseRequest<'_>,
    ) -> Result<StepOutcome> {
        let op = "get warehouse";
        let response = send(
            self.http
                .get(self.url(&["management", "v1", "warehouse", id])?),
            op,
        )
        .await?;
        let warehouse: Warehouse = response_json(response, op).await?;
        warehouse.verify(id, expected)
    }

    pub(crate) async fn ensure_namespace(&self, id: &str, namespace: &str) -> Result<StepOutcome> {
        let op = "create namespace";
        let response = send(
            self.http
                .post(self.url(&["catalog", "v1", id, "namespaces"])?)
                .json(&CreateNamespaceRequest {
                    namespace: [namespace],
                }),
            op,
        )
        .await?;
        match response.status() {
            StatusCode::OK | StatusCode::CREATED => Ok(StepOutcome::Created),
            StatusCode::CONFLICT => {
                let op = "get existing namespace";
                let response = send(
                    self.http
                        .get(self.url(&["catalog", "v1", id, "namespaces", namespace])?),
                    op,
                )
                .await?;
                if response.status().is_success() {
                    Ok(StepOutcome::AlreadyExists)
                } else {
                    Err(response_error(op, response).await)
                }
            }
            _ => Err(response_error(op, response).await),
        }
    }

    fn url(&self, path: &[&str]) -> Result<Url> {
        api_url(self.base, path, "Lakekeeper")
    }
}

async fn send(request: RequestBuilder, operation: &'static str) -> Result<Response> {
    request.send().await.map_err(|source| InitError::Http {
        operation,
        source: source.without_url(),
    })
}

async fn response_json<T: DeserializeOwned>(
    response: Response,
    operation: &'static str,
) -> Result<T> {
    if !response.status().is_success() {
        return Err(response_error(operation, response).await);
    }
    response.json().await.map_err(|source| InitError::Http {
        operation,
        source: source.without_url(),
    })
}

async fn parse_error(response: Response) -> (StatusCode, Option<String>) {
    let status = response.status();
    let kind = response
        .json::<ApiErrorBody>()
        .await
        .ok()
        .map(|body| body.error.kind)
        .filter(|kind| {
            !kind.is_empty()
                && kind.len() <= 100
                && kind
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        });
    (status, kind)
}

fn api_error(operation: &'static str, status: StatusCode, kind: Option<String>) -> InitError {
    InitError::Api {
        operation,
        status,
        kind: kind.map_or_else(String::new, |kind| format!(" ({kind})")),
    }
}

async fn response_error(operation: &'static str, response: Response) -> InitError {
    let (status, kind) = parse_error(response).await;
    api_error(operation, status, kind)
}

#[cfg(test)]
mod tests;
