use std::{env, fs, path::Path, time::Duration};

use rdl_common::Config;
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};
use tokio_postgres::{Client, NoTls, error::SqlState};

use crate::{HEALTH_INTERVAL, InitError, Result, StepOutcome};

/// Default value for RisingWave's per-sink `enable_compaction` switch.
/// Matches T02 Q6 (`IcebergConfig::enable_compaction` defaults to `false` in v3.1.2)
/// so external `iceberg-compaction` (T11) does not collide with RisingWave's built-in compactor.
pub const RISINGWAVE_DEFAULT_ENABLE_COMPACTION: bool = false;

const DEFAULT_RISINGWAVE_ADDR: &str = "127.0.0.1:4566";
const ORDERS_SQL_REL_PATH: &str = "deploy/sql/risingwave/orders.sql";
const ORDERS_SOURCE_NAME: &str = "orders_rw_source";
const ORDERS_SINK_NAME: &str = "orders_rw_sink";

pub async fn step_stream_risingwave(config: &Config, root: &Path) -> Result<StepOutcome> {
    let sql_path = root.join(ORDERS_SQL_REL_PATH);
    let raw_sql = fs::read_to_string(&sql_path).map_err(|source| InitError::RisingWaveSqlIo {
        path: sql_path,
        source,
    })?;
    let enable_compaction = resolve_enable_compaction()?;
    let mut statements = split_sql_statements(&raw_sql);
    if statements.is_empty() {
        return Err(InitError::RisingWaveConfig(
            "orders.sql contains no executable SQL statements".into(),
        ));
    }
    apply_compaction_switch(&mut statements, enable_compaction)?;

    let (host, port) = resolve_risingwave_addr()?;
    let client = connect_when_ready(&host, port, config.health_timeout).await?;

    let source_exists =
        relation_exists(&client, "rw_catalog.rw_sources", ORDERS_SOURCE_NAME).await?;
    let sink_exists = relation_exists(&client, "rw_catalog.rw_sinks", ORDERS_SINK_NAME).await?;
    if source_exists && sink_exists {
        return Ok(StepOutcome::AlreadyExists);
    }

    let mut created_any = false;
    for statement in &statements {
        match client.batch_execute(statement).await {
            Ok(()) => created_any = true,
            Err(error) if is_already_exists(&error) => {
                tracing::debug!(error = %error, "RisingWave object already exists; skipping");
            }
            Err(error) => {
                return Err(InitError::RisingWaveQuery {
                    operation: "execute orders.sql",
                    message: pg_error_message(&error),
                });
            }
        }
    }

    Ok(if created_any {
        StepOutcome::Created
    } else {
        StepOutcome::AlreadyExists
    })
}

fn resolve_risingwave_addr() -> Result<(String, u16)> {
    let raw = match env::var("RDL_RISINGWAVE_ADDR") {
        Ok(value) if !value.trim().is_empty() => value,
        Ok(_) | Err(env::VarError::NotPresent) => DEFAULT_RISINGWAVE_ADDR.to_owned(),
        Err(env::VarError::NotUnicode(_)) => {
            return Err(InitError::RisingWaveConfig(
                "RDL_RISINGWAVE_ADDR must be valid Unicode".into(),
            ));
        }
    };
    parse_host_port(&raw)
}

fn parse_host_port(addr: &str) -> Result<(String, u16)> {
    let trimmed = addr.trim();
    let (host, port_str) = trimmed.rsplit_once(':').ok_or_else(|| {
        InitError::RisingWaveConfig(format!("invalid RisingWave address '{trimmed}'"))
    })?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    if host.is_empty() {
        return Err(InitError::RisingWaveConfig(format!(
            "missing host in RisingWave address '{trimmed}'"
        )));
    }
    let port = port_str.parse::<u16>().map_err(|_| {
        InitError::RisingWaveConfig(format!("invalid port in RisingWave address '{trimmed}'"))
    })?;
    if port == 0 {
        return Err(InitError::RisingWaveConfig(
            "RisingWave port must be non-zero".into(),
        ));
    }
    Ok((host.to_owned(), port))
}

fn resolve_enable_compaction() -> Result<bool> {
    match env::var("RDL_RISINGWAVE_ENABLE_COMPACTION") {
        Ok(value) => parse_bool_flag(&value),
        Err(env::VarError::NotPresent) => Ok(RISINGWAVE_DEFAULT_ENABLE_COMPACTION),
        Err(env::VarError::NotUnicode(_)) => Err(InitError::RisingWaveConfig(
            "RDL_RISINGWAVE_ENABLE_COMPACTION must be valid Unicode".into(),
        )),
    }
}

fn parse_bool_flag(value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        other => Err(InitError::RisingWaveConfig(format!(
            "invalid boolean value '{other}' for RDL_RISINGWAVE_ENABLE_COMPACTION"
        ))),
    }
}

fn apply_compaction_switch(statements: &mut [String], enabled: bool) -> Result<()> {
    let target_false = "enable_compaction = 'false'";
    let target_true = "enable_compaction = 'true'";
    let replacement = if enabled { target_true } else { target_false };
    for statement in statements {
        if statement.contains(target_false) {
            *statement = statement.replacen(target_false, replacement, 1);
            return Ok(());
        }
        if statement.contains(target_true) {
            *statement = statement.replacen(target_true, replacement, 1);
            return Ok(());
        }
    }
    Err(InitError::RisingWaveConfig(
        "orders.sql must explicitly configure enable_compaction".into(),
    ))
}

async fn connect_when_ready(host: &str, port: u16, wait_limit: Duration) -> Result<Client> {
    let started = Instant::now();
    timeout(wait_limit, async {
        let mut poll = interval(HEALTH_INTERVAL);
        poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            poll.tick().await;
            let mut cfg = tokio_postgres::Config::new();
            cfg.host(host)
                .port(port)
                .user("root")
                .dbname("dev")
                .connect_timeout(Duration::from_secs(4));
            match cfg.connect(NoTls).await {
                Ok((client, connection)) => {
                    tokio::spawn(async move {
                        if let Err(error) = connection.await {
                            tracing::debug!(error = %error, "RisingWave connection closed");
                        }
                    });
                    if is_cluster_ready(&client).await {
                        tracing::debug!(
                            elapsed = ?started.elapsed(),
                            "RisingWave frontend and compute are ready"
                        );
                        break client;
                    }
                }
                Err(error) => {
                    tracing::debug!(error = %error, "RisingWave is not ready yet");
                }
            }
        }
    })
    .await
    .map_err(|_| InitError::Unhealthy {
        service: "RisingWave",
        timeout: wait_limit,
    })
}

async fn is_cluster_ready(client: &Client) -> bool {
    if client.simple_query("SELECT 1").await.is_err() {
        return false;
    }
    match client
        .query_one(
            "SELECT count(*) FROM rw_catalog.rw_worker_nodes \
             WHERE type = 'WORKER_TYPE_COMPUTE_NODE' AND state = 'RUNNING'",
            &[],
        )
        .await
    {
        Ok(row) => row.try_get::<_, i64>(0).is_ok_and(|count| count > 0),
        Err(error) => {
            tracing::debug!(error = %error, "RisingWave worker node check failed");
            false
        }
    }
}

async fn relation_exists(client: &Client, catalog_table: &'static str, name: &str) -> Result<bool> {
    let sql = format!("SELECT 1 FROM {catalog_table} WHERE name = $1 LIMIT 1");
    let rows = client
        .query(&sql, &[&name])
        .await
        .map_err(|error| InitError::RisingWaveQuery {
            operation: "check existing streaming objects",
            message: pg_error_message(&error),
        })?;
    Ok(!rows.is_empty())
}

fn is_already_exists(error: &tokio_postgres::Error) -> bool {
    error.code().is_some_and(|code| {
        matches!(
            *code,
            SqlState::DUPLICATE_OBJECT | SqlState::DUPLICATE_TABLE
        )
    })
}

fn pg_error_message(error: &tokio_postgres::Error) -> String {
    if let Some(db) = error.as_db_error() {
        db.message().to_owned()
    } else {
        error.to_string()
    }
}

/// Split a SQL script into individual executable statements while respecting
/// single-quoted string literals, `--` line comments, and `/* ... */` block comments.
pub(crate) fn split_sql_statements(sql: &str) -> Vec<String> {
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut chars = sql.chars().peekable();
    let mut in_single_quote = false;
    let mut in_line_comment = false;
    let mut block_comment_depth: usize = 0;

    while let Some(ch) = chars.next() {
        if in_line_comment {
            if ch == '\n' {
                in_line_comment = false;
                current.push(ch);
            }
            continue;
        }
        if block_comment_depth > 0 {
            if ch == '/' && chars.peek() == Some(&'*') {
                chars.next();
                block_comment_depth += 1;
            } else if ch == '*' && chars.peek() == Some(&'/') {
                chars.next();
                block_comment_depth -= 1;
            }
            continue;
        }
        if in_single_quote {
            current.push(ch);
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    if let Some(escaped) = chars.next() {
                        current.push(escaped);
                    }
                } else {
                    in_single_quote = false;
                }
            }
            continue;
        }

        if ch == '-' && chars.peek() == Some(&'-') {
            chars.next();
            in_line_comment = true;
            continue;
        }
        if ch == '/' && chars.peek() == Some(&'*') {
            chars.next();
            block_comment_depth = 1;
            continue;
        }
        if ch == '\'' {
            in_single_quote = true;
            current.push(ch);
            continue;
        }
        if ch == ';' {
            let trimmed = current.trim();
            if !trimmed.is_empty() {
                statements.push(trimmed.to_owned());
            }
            current.clear();
            continue;
        }
        current.push(ch);
    }

    let trailing = current.trim();
    if !trailing.is_empty() {
        statements.push(trailing.to_owned());
    }
    statements
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_orders_sql_into_source_and_sink() {
        let sql = include_str!("../../../deploy/sql/risingwave/orders.sql");
        let stmts = split_sql_statements(sql);
        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].starts_with("CREATE SOURCE IF NOT EXISTS orders_rw_source"));
        assert!(stmts[1].starts_with("CREATE SINK IF NOT EXISTS orders_rw_sink"));
        assert!(stmts[1].contains("commit_checkpoint_interval = 60"));
        assert!(stmts[1].contains("enable_compaction = 'false'"));
        assert!(stmts[1].contains("catalog.type = 'rest'"));
        assert!(stmts[1].contains("warehouse.path = 'lake'"));
        assert!(stmts[1].contains("database.name = 'demo'"));
        assert!(stmts[1].contains("table.name = 'orders_rw'"));
    }

    #[test]
    fn splitter_ignores_comments_and_quoted_semicolons() {
        let script = r#"
            -- leading ; comment
            CREATE SOURCE s (a VARCHAR) WITH (x = 'semi;colon''s');
            /* block ; comment */
            CREATE SINK k FROM s WITH (y = 'ok');
            -- trailing comment only
        "#;
        let stmts = split_sql_statements(script);
        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].contains("'semi;colon''s'"));
        assert!(stmts[1].contains("'ok'"));
    }

    #[test]
    fn compaction_switch_defaults_false_and_can_toggle() {
        const { assert!(!RISINGWAVE_DEFAULT_ENABLE_COMPACTION) };
        let sql = include_str!("../../../deploy/sql/risingwave/orders.sql");
        let mut stmts = split_sql_statements(sql);
        apply_compaction_switch(&mut stmts, true).unwrap();
        assert!(stmts[1].contains("enable_compaction = 'true'"));
        assert!(!stmts[1].contains("enable_compaction = 'false'"));
        apply_compaction_switch(&mut stmts, false).unwrap();
        assert!(stmts[1].contains("enable_compaction = 'false'"));
        assert!(apply_compaction_switch(&mut ["SELECT 1".into()], false).is_err());
    }

    #[test]
    fn parses_host_port_and_booleans() {
        assert_eq!(
            parse_host_port("127.0.0.1:4566").unwrap(),
            ("127.0.0.1".into(), 4566)
        );
        assert_eq!(parse_host_port("[::1]:4566").unwrap(), ("::1".into(), 4566));
        assert!(parse_host_port("127.0.0.1").is_err());
        assert!(parse_host_port("127.0.0.1:0").is_err());
        assert!(parse_host_port(":4566").is_err());
        assert!(parse_bool_flag("true").unwrap());
        assert!(!parse_bool_flag("false").unwrap());
        assert!(parse_bool_flag("maybe").is_err());
    }
}
