//! The Lakekeeper side: read-only lookups for planning, idempotent resource creation
//! (reusing `rdl-init`), and table registration.
//!
//! Registration calls `POST /catalog/v1/{warehouse-id}/namespaces/{ns}/register`
//! directly with `reqwest`, because iceberg-rust's `RestCatalog::register_table`
//! cannot pass `overwrite: true` (docs/research.md M3).

use async_trait::async_trait;
use rdl_common::Config;
use reqwest::{Response, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{MigrateError, Result};

/// Format versions a warehouse accepts when nothing else is configured
/// (Lakekeeper v0.15.1 migration `warehouse_format_version_policy`: `{1,2,3}`).
pub const DEFAULT_ALLOWED_FORMAT_VERSIONS: [u8; 3] = [1, 2, 3];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WarehouseInfo {
    pub id: String,
    pub bucket: Option<String>,
    pub allowed_format_versions: Vec<u8>,
}

/// A table that exists in the target catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetTable {
    pub metadata_location: Option<String>,
    pub uuid: String,
}

/// A table identity in a warehouse, as listed with its UUID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedTable {
    pub namespace: String,
    pub name: String,
    pub uuid: String,
}

#[async_trait]
pub trait TargetCatalog: Send + Sync {
    /// Name of the warehouse that holds tables stored in `bucket`.
    fn warehouse_name_for(&self, bucket: &str) -> String;
    async fn warehouse(&self, name: &str) -> Result<Option<WarehouseInfo>>;
    async fn namespace_exists(&self, warehouse_id: &str, namespace: &str) -> Result<bool>;
    async fn load_table(
        &self,
        warehouse_id: &str,
        namespace: &str,
        name: &str,
    ) -> Result<Option<TargetTable>>;
    /// All active tables of a warehouse with their UUIDs.
    async fn list_tables(&self, warehouse_id: &str) -> Result<Vec<ListedTable>>;
    /// Idempotently create the bucket, the warehouse for it, and the namespace.
    /// Returns which of the three were created.
    async fn ensure_resources(&self, bucket: &str, namespace: &str) -> Result<[bool; 3]>;
    async fn register(
        &self,
        warehouse_id: &str,
        namespace: &str,
        name: &str,
        metadata_location: &str,
        overwrite: bool,
    ) -> Result<()>;
}

/// Lakekeeper reached through the `rdl` project configuration.
pub struct Lakekeeper {
    config: Config,
}

impl Lakekeeper {
    pub fn new(config: Config) -> Self {
        Self { config }
    }

    fn url(&self, segments: &[&str]) -> Result<Url> {
        let mut url = self.config.lakekeeper_url.clone();
        url.path_segments_mut()
            .map_err(|_| MigrateError::Catalog {
                operation: "build URL",
                message: "invalid RDL_LAKEKEEPER_URL".into(),
            })?
            .pop_if_empty()
            .extend(segments);
        Ok(url)
    }

    async fn get_json(
        &self,
        operation: &'static str,
        url: Url,
        query: &[(&str, &str)],
    ) -> Result<Option<Value>> {
        let response = self
            .config
            .http()
            .get(url)
            .query(query)
            .send()
            .await
            .map_err(|error| http_error(operation, error))?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        json(operation, response).await.map(Some)
    }
}

fn http_error(operation: &'static str, error: reqwest::Error) -> MigrateError {
    MigrateError::Catalog {
        operation,
        message: error.without_url().to_string(),
    }
}

async fn json(operation: &'static str, response: Response) -> Result<Value> {
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|error| http_error(operation, error))?;
    if !status.is_success() {
        return Err(MigrateError::Catalog {
            operation,
            message: format!("HTTP {status}: {}", error_summary(&body)),
        });
    }
    serde_json::from_str(&body).map_err(|error| MigrateError::Catalog {
        operation,
        message: format!("invalid JSON response: {error}"),
    })
}

/// `type: message` from an Iceberg REST error body, bounded in length.
fn error_summary(body: &str) -> String {
    let parsed: Option<Value> = serde_json::from_str(body).ok();
    let summary = parsed
        .as_ref()
        .and_then(|value| value.get("error"))
        .map(|error| {
            format!(
                "{}: {}",
                error["type"].as_str().unwrap_or("error"),
                error["message"].as_str().unwrap_or("")
            )
        })
        .unwrap_or_else(|| body.to_owned());
    summary.chars().take(500).collect()
}

fn format_versions(value: &Value) -> Option<Vec<u8>> {
    let versions = value.as_array()?;
    versions
        .iter()
        .map(|version| match version {
            Value::Number(number) => number.as_u64().and_then(|n| u8::try_from(n).ok()),
            Value::String(text) => text.trim_start_matches(['v', 'V']).parse().ok(),
            _ => None,
        })
        .collect()
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct RegisterRequest<'a> {
    name: &'a str,
    metadata_location: &'a str,
    overwrite: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct ListTablesPage {
    identifiers: Vec<TableIdentifier>,
    #[serde(default)]
    table_uuids: Option<Vec<String>>,
    #[serde(default)]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct TableIdentifier {
    namespace: Vec<String>,
    name: String,
}

#[async_trait]
impl TargetCatalog for Lakekeeper {
    fn warehouse_name_for(&self, bucket: &str) -> String {
        if bucket == rdl_init::lakekeeper::DEFAULT_BUCKET {
            self.config.warehouse.clone()
        } else {
            bucket.to_owned()
        }
    }

    async fn warehouse(&self, name: &str) -> Result<Option<WarehouseInfo>> {
        let operation = "list warehouses";
        let Some(list) = self
            .get_json(
                operation,
                self.url(&["management", "v1", "warehouse"])?,
                &[],
            )
            .await?
        else {
            return Ok(None);
        };
        let Some(id) = list["warehouses"].as_array().and_then(|entries| {
            entries
                .iter()
                .find(|entry| entry["name"].as_str() == Some(name))
                .and_then(|entry| entry["warehouse-id"].as_str())
                .map(str::to_owned)
        }) else {
            return Ok(None);
        };
        let Some(details) = self
            .get_json(
                "get warehouse",
                self.url(&["management", "v1", "warehouse", &id])?,
                &[],
            )
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(WarehouseInfo {
            bucket: details["storage-profile"]["bucket"]
                .as_str()
                .map(str::to_owned),
            allowed_format_versions: format_versions(&details["allowed-format-versions"])
                .unwrap_or_else(|| DEFAULT_ALLOWED_FORMAT_VERSIONS.to_vec()),
            id,
        }))
    }

    async fn namespace_exists(&self, warehouse_id: &str, namespace: &str) -> Result<bool> {
        Ok(self
            .get_json(
                "get namespace",
                self.url(&["catalog", "v1", warehouse_id, "namespaces", namespace])?,
                &[],
            )
            .await?
            .is_some())
    }

    async fn load_table(
        &self,
        warehouse_id: &str,
        namespace: &str,
        name: &str,
    ) -> Result<Option<TargetTable>> {
        let Some(table) = self
            .get_json(
                "load table",
                self.url(&[
                    "catalog",
                    "v1",
                    warehouse_id,
                    "namespaces",
                    namespace,
                    "tables",
                    name,
                ])?,
                &[],
            )
            .await?
        else {
            return Ok(None);
        };
        let uuid =
            table["metadata"]["table-uuid"]
                .as_str()
                .ok_or_else(|| MigrateError::Catalog {
                    operation: "load table",
                    message: "response has no metadata.table-uuid".into(),
                })?;
        Ok(Some(TargetTable {
            metadata_location: table["metadata-location"].as_str().map(str::to_owned),
            uuid: uuid.to_ascii_lowercase(),
        }))
    }

    async fn list_tables(&self, warehouse_id: &str) -> Result<Vec<ListedTable>> {
        let mut namespaces = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut query = Vec::new();
            if let Some(token) = &token {
                query.push(("pageToken", token.as_str()));
            }
            let page = self
                .get_json(
                    "list namespaces",
                    self.url(&["catalog", "v1", warehouse_id, "namespaces"])?,
                    &query,
                )
                .await?
                .unwrap_or(Value::Null);
            if let Some(entries) = page["namespaces"].as_array() {
                for entry in entries {
                    if let Some(parts) = entry.as_array() {
                        let parts: Vec<&str> = parts.iter().filter_map(Value::as_str).collect();
                        // Iceberg REST joins multi-level namespaces with 0x1F in paths.
                        namespaces.push(parts.join("\u{1f}"));
                    }
                }
            }
            token = page["next-page-token"].as_str().map(str::to_owned);
            if token.is_none() {
                break;
            }
        }

        let mut tables = Vec::new();
        for namespace in namespaces {
            let mut token: Option<String> = None;
            loop {
                let mut query = vec![("returnUuids", "true")];
                if let Some(token) = &token {
                    query.push(("pageToken", token.as_str()));
                }
                let Some(value) = self
                    .get_json(
                        "list tables",
                        self.url(&[
                            "catalog",
                            "v1",
                            warehouse_id,
                            "namespaces",
                            &namespace,
                            "tables",
                        ])?,
                        &query,
                    )
                    .await?
                else {
                    break;
                };
                let page: ListTablesPage =
                    serde_json::from_value(value).map_err(|error| MigrateError::Catalog {
                        operation: "list tables",
                        message: format!("invalid response: {error}"),
                    })?;
                let uuids = page.table_uuids.unwrap_or_default();
                if uuids.len() != page.identifiers.len() {
                    return Err(MigrateError::Catalog {
                        operation: "list tables",
                        message: "response did not include one table UUID per table".into(),
                    });
                }
                for (identifier, uuid) in page.identifiers.into_iter().zip(uuids) {
                    tables.push(ListedTable {
                        namespace: identifier.namespace.join("\u{1f}"),
                        name: identifier.name,
                        uuid: uuid.to_ascii_lowercase(),
                    });
                }
                token = page.next_page_token;
                if token.is_none() {
                    break;
                }
            }
        }
        Ok(tables)
    }

    async fn ensure_resources(&self, bucket: &str, namespace: &str) -> Result<[bool; 3]> {
        use rdl_init::StepOutcome::Created;
        let bucket_created = rdl_init::ensure_bucket(&self.config, bucket).await? == Created;
        let warehouse = self.warehouse_name_for(bucket);
        let warehouse_created = if bucket == rdl_init::lakekeeper::DEFAULT_BUCKET {
            // The `lake` warehouse belongs to `rdl init`; reuse it, never redefine it.
            if self.warehouse(&warehouse).await?.is_none() {
                return Err(MigrateError::Catalog {
                    operation: "find warehouse",
                    message: format!("warehouse {warehouse} does not exist; run `rdl init`"),
                });
            }
            false
        } else {
            rdl_init::ensure_warehouse_for_bucket(&self.config, bucket).await? == Created
        };
        let namespace_created =
            rdl_init::ensure_namespace_in(&self.config, &warehouse, namespace).await? == Created;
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
        let operation = "register table";
        let response = self
            .config
            .http()
            .post(self.url(&[
                "catalog",
                "v1",
                warehouse_id,
                "namespaces",
                namespace,
                "register",
            ])?)
            .json(&RegisterRequest {
                name,
                metadata_location,
                overwrite,
            })
            .send()
            .await
            .map_err(|error| http_error(operation, error))?;
        json(operation, response).await.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_format_versions() {
        assert_eq!(
            format_versions(&serde_json::json!([1, 2, 3])),
            Some(vec![1, 2, 3])
        );
        assert_eq!(format_versions(&serde_json::json!(["v2"])), Some(vec![2]));
        assert_eq!(format_versions(&Value::Null), None);
    }

    #[test]
    fn summarizes_rest_errors() {
        let body = r#"{"error":{"type":"AlreadyExistsException","message":"taken","code":409}}"#;
        assert_eq!(error_summary(body), "AlreadyExistsException: taken");
        assert_eq!(error_summary("plain"), "plain");
    }
}
