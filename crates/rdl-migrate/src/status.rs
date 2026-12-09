//! `rdl migrate status`: a read-only view of every planned table (task card T28).
//!
//! For each table: the plan status, the last result in the run journal, the target
//! now (registered? at the planned metadata location?), the source now (has its
//! `metadata_location` moved on?), and the last validation result. It also lists
//! multipart uploads left unfinished on the target buckets (for example by an
//! object copy that failed while others were in flight, T27 report); they are only
//! listed, never aborted. Nothing is written anywhere.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    error::Result,
    plan::Plan,
    run::journal_path,
    source::TableSource,
    store::{MultipartUpload, TargetStore},
    target::TargetCatalog,
    validate::{ValidationReport, validation_path},
};

/// The last journal record of a table.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalState {
    /// `status` of the last `table` event (`migrated`, `blocked`, ...).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_unix_ms: Option<u64>,
    /// `result` of the last `register` event (`ok` or the error).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_register: Option<String>,
    pub objects_copied: u64,
    pub bytes_copied: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetNow {
    pub registered: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata_location: Option<String>,
    /// Registered at the plan's mapped metadata location.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matches_plan: Option<bool>,
    /// The registered table has the plan's table UUID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uuid_matches: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceNow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata_location: Option<String>,
    /// The source `metadata_location` differs from the plan (re-plan needed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advanced: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationState {
    pub passed: bool,
    pub started_at_unix_ms: u64,
    /// Status per level (`pass`, `fail`, `error`).
    pub levels: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableState {
    pub database: String,
    pub table: String,
    pub plan_status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_table: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal: Option<JournalState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<TargetNow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<SourceNow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation: Option<ValidationState>,
}

impl TableState {
    pub fn qualified_name(&self) -> String {
        format!("{}.{}", self.database, self.table)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusReport {
    pub plan: String,
    pub tables: Vec<TableState>,
    /// Unfinished multipart uploads on the target buckets of the plan.
    pub incomplete_multipart_uploads: Vec<MultipartUpload>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
}

/// Fold the run journal into the last state per `db.table`.
pub fn read_journal(text: &str) -> BTreeMap<String, JournalState> {
    let mut states: BTreeMap<String, JournalState> = BTreeMap::new();
    for line in text.lines() {
        let Ok(event) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let Some(table) = event["table"].as_str() else {
            continue;
        };
        let state = states.entry(table.to_owned()).or_default();
        let text = |key: &str| event[key].as_str().map(str::to_owned);
        match event["event"].as_str() {
            Some("table") => {
                state.last_status = text("status");
                state.last_reason = text("reason");
                state.last_run_unix_ms = event["ts_unix_ms"].as_u64();
            }
            Some("register") => state.last_register = text("result"),
            Some("copy") => {
                state.objects_copied += 1;
                state.bytes_copied += event["bytes"].as_u64().unwrap_or(0);
            }
            _ => {}
        }
    }
    states
}

/// Everything `status` reads.
pub struct StatusContext<'a> {
    /// `Err` when the source catalog cannot be opened; reported per table.
    pub source: std::result::Result<&'a TableSource, String>,
    pub target_store: &'a dyn TargetStore,
    pub catalog: &'a dyn TargetCatalog,
}

/// Collect the status of every table of `plan`. Read-only.
pub async fn plan_status(
    ctx: &StatusContext<'_>,
    plan: &Plan,
    plan_path: &Path,
) -> Result<StatusReport> {
    let mut errors = Vec::new();
    let journal = match std::fs::read_to_string(journal_path(plan_path)) {
        Ok(text) => read_journal(&text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
        Err(error) => {
            errors.push(format!("journal: {error}"));
            BTreeMap::new()
        }
    };
    let validation: Option<ValidationReport> = match std::fs::read(validation_path(plan_path)) {
        Ok(bytes) => match serde_json::from_slice(&bytes) {
            Ok(report) => Some(report),
            Err(error) => {
                errors.push(format!("validation report: {error}"));
                None
            }
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            errors.push(format!("validation report: {error}"));
            None
        }
    };

    let mut warehouses = BTreeMap::new();
    let mut buckets = BTreeSet::new();
    let mut tables = Vec::new();
    for table in &plan.tables {
        let qualified = table.qualified_name();
        let mut state = TableState {
            database: table.database.clone(),
            table: table.table.clone(),
            plan_status: table.status.as_str().to_owned(),
            plan_reason: table.reason.clone(),
            target_table: table.target.as_ref().map(|target| {
                format!("{}.{}.{}", target.warehouse, target.namespace, target.table)
            }),
            journal: journal.get(&qualified).cloned(),
            target: None,
            source: None,
            validation: validation.as_ref().and_then(|report| {
                report
                    .tables
                    .iter()
                    .find(|entry| entry.database == table.database && entry.table == table.table)
                    .filter(|entry| entry.validated)
                    .map(|entry| ValidationState {
                        passed: entry.passed(),
                        started_at_unix_ms: report.started_at_unix_ms,
                        levels: entry
                            .levels
                            .iter()
                            .map(|level| {
                                (
                                    level.level.as_str().to_owned(),
                                    level.status.as_str().to_owned(),
                                )
                            })
                            .collect(),
                    })
            }),
        };

        if let Some(location) = &table.source_metadata_location {
            state.source = Some(match &ctx.source {
                Err(error) => SourceNow {
                    error: Some(error.clone()),
                    ..SourceNow::default()
                },
                Ok(source) => match source.table(&table.database, &table.table).await {
                    Ok(current) => {
                        let current = current
                            .as_ref()
                            .and_then(|current| current.metadata_location())
                            .map(str::to_owned);
                        SourceNow {
                            advanced: Some(current.as_deref() != Some(location.as_str())),
                            metadata_location: current,
                            error: None,
                        }
                    }
                    Err(error) => SourceNow {
                        error: Some(error.to_string()),
                        ..SourceNow::default()
                    },
                },
            });
        }

        if let Some(target) = &table.target {
            buckets.insert(target.bucket.clone());
            if !warehouses.contains_key(&target.warehouse) {
                let info = ctx.catalog.warehouse(&target.warehouse).await;
                warehouses.insert(target.warehouse.clone(), info.map_err(|e| e.to_string()));
            }
            state.target = Some(match &warehouses[&target.warehouse] {
                Err(error) => TargetNow {
                    error: Some(error.clone()),
                    ..TargetNow::default()
                },
                Ok(None) => TargetNow::default(),
                Ok(Some(info)) => match ctx
                    .catalog
                    .load_table(&info.id, &target.namespace, &target.table)
                    .await
                {
                    Ok(None) => TargetNow::default(),
                    Ok(Some(found)) => {
                        let planned = table
                            .mapped_metadata_location
                            .as_ref()
                            .or(table.source_metadata_location.as_ref());
                        TargetNow {
                            registered: true,
                            matches_plan: planned
                                .map(|planned| found.metadata_location.as_ref() == Some(planned)),
                            uuid_matches: table
                                .table_uuid
                                .as_ref()
                                .map(|uuid| uuid.to_ascii_lowercase() == found.uuid),
                            metadata_location: found.metadata_location,
                            error: None,
                        }
                    }
                    Err(error) => TargetNow {
                        error: Some(error.to_string()),
                        ..TargetNow::default()
                    },
                },
            });
        }
        tables.push(state);
    }

    let mut uploads = Vec::new();
    for bucket in buckets {
        match ctx.target_store.bucket_exists(&bucket).await {
            Ok(false) => continue,
            Ok(true) => {}
            Err(error) => {
                errors.push(format!("bucket {bucket}: {error}"));
                continue;
            }
        }
        match ctx.target_store.list_multipart_uploads(&bucket).await {
            Ok(found) => uploads.extend(found),
            Err(error) => errors.push(format!("list multipart uploads in {bucket}: {error}")),
        }
    }
    Ok(StatusReport {
        plan: plan_path.display().to_string(),
        tables,
        incomplete_multipart_uploads: uploads,
        errors,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_keeps_the_last_state_per_table() {
        let text = r#"{"event":"copy","table":"mig.t","path":"s3://lake/a","bytes":10,"ts_unix_ms":1}
{"event":"table","table":"mig.t","status":"blocked","reason":"target-object-conflict","ts_unix_ms":2}
not json
{"event":"copy","table":"mig.t","path":"s3://lake/b","bytes":5,"ts_unix_ms":3}
{"event":"register","table":"mig.t","result":"ok","ts_unix_ms":4}
{"event":"table","table":"mig.t","status":"migrated","reason":null,"ts_unix_ms":5}
{"event":"table","table":"mig.u","status":"stale","reason":"moved","ts_unix_ms":6}
"#;
        let states = read_journal(text);
        let t = &states["mig.t"];
        assert_eq!(t.last_status.as_deref(), Some("migrated"));
        assert_eq!(t.last_reason, None);
        assert_eq!(t.last_run_unix_ms, Some(5));
        assert_eq!(t.last_register.as_deref(), Some("ok"));
        assert_eq!((t.objects_copied, t.bytes_copied), (2, 15));
        assert_eq!(states["mig.u"].last_status.as_deref(), Some("stale"));
    }
}
