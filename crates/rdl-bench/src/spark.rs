use std::{
    path::Path,
    process::Stdio,
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::mpsc,
};

use crate::{BenchError, plan::StackConfig};

const CLEARED_ENV_KEYS: [&str; 12] = [
    "MINIO_IMAGE",
    "POSTGRES_IMAGE",
    "HIVE_METASTORE_IMAGE",
    "SPARK_IMAGE",
    "LAKEKEEPER_IMAGE",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "LAKEKEEPER__PG_ENCRYPTION_KEY",
    "MINIO_ROOT_USER",
    "MINIO_ROOT_PASSWORD",
    "RUSTFS_ACCESS_KEY",
    "RUSTFS_SECRET_KEY",
];

/// Output and timing captured from one query executed inside a persistent `spark-sql` session.
#[derive(Clone, Debug)]
pub struct SparkQueryOutput {
    /// Pure TSV rows emitted to stdout (excludes echoed prompts, SQL, and sentinel).
    pub tsv: String,
    /// Pure query execution time (ms) from Spark's `Time taken:` (excluding JVM startup and sentinel).
    pub exec_ms: f64,
    /// End-to-end wall time (ms) measured by Rust for this statement.
    pub wall_ms: f64,
}

/// Persistent `spark-sql` session running inside Stack J's `spark` container.
///
/// A single JVM + `SparkSession` is started once and reused sequentially across queries so that
/// `exec_ms` reflects query execution rather than per-query JVM startup.
pub struct SparkSession {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr_rx: mpsc::UnboundedReceiver<String>,
    stderr_task: tokio::task::JoinHandle<()>,
    seq: u64,
    pub session_start_ms: f64,
}

impl SparkSession {
    /// Launch a persistent `spark-sql` session inside the Stack J `spark` container and wait
    /// until the JVM + Iceberg `HiveCatalog` are ready to execute SQL.
    pub async fn start(
        repo_root: &Path,
        compose_project: &str,
        env_path: &Path,
        limits_override_path: &Path,
        config: StackConfig,
        extra_confs: &[String],
        startup_timeout: Duration,
    ) -> Result<Self, BenchError> {
        let props_file = match config {
            StackConfig::Default => "/etc/rdl-spark/default.conf",
            StackConfig::Tuned => "/etc/rdl-spark/tuned.conf",
        };

        let started = Instant::now();
        let mut cmd = Command::new("docker");
        cmd.current_dir(repo_root)
            .args(["compose", "--env-file"])
            .arg(env_path)
            .args([
                "-p",
                compose_project,
                "-f",
                "bench/stacks/j/compose.yaml",
                "-f",
            ])
            .arg(limits_override_path)
            .args([
                "exec",
                "-T",
                "spark",
                "/opt/spark/bin/spark-sql",
                "--silent",
                "--properties-file",
                props_file,
            ]);
        for conf in extra_confs {
            cmd.args(["--conf", conf]);
        }
        for key in CLEARED_ENV_KEYS {
            cmd.env_remove(key);
        }
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = cmd.spawn().map_err(|source| BenchError::Command {
            command: "docker compose exec spark-sql".into(),
            message: source.to_string(),
        })?;

        let stdin = child.stdin.take().ok_or_else(|| BenchError::Command {
            command: "spark-sql".into(),
            message: "failed to capture stdin".into(),
        })?;
        let stdout = child.stdout.take().ok_or_else(|| BenchError::Command {
            command: "spark-sql".into(),
            message: "failed to capture stdout".into(),
        })?;
        let stderr = child.stderr.take().ok_or_else(|| BenchError::Command {
            command: "spark-sql".into(),
            message: "failed to capture stderr".into(),
        })?;

        let (stderr_tx, stderr_rx) = mpsc::unbounded_channel();
        let stderr_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            let mut line = String::new();
            while let Ok(n) = reader.read_line(&mut line).await {
                if n == 0 {
                    break;
                }
                let _ = stderr_tx.send(std::mem::take(&mut line));
            }
        });

        let mut session = Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            stderr_rx,
            stderr_task,
            seq: 0,
            session_start_ms: 0.0,
        };

        // Wait for SparkSession + Iceberg HiveCatalog initialization via a lightweight readiness probe.
        session
            .execute_raw("SELECT '__RDL_SPARK_READY__'", startup_timeout)
            .await
            .map_err(|e| BenchError::Spark(format!("Spark session failed to start: {e}")))?;
        session.session_start_ms = started.elapsed().as_secs_f64() * 1_000.0;
        Ok(session)
    }

    /// Execute a single SQL statement inside the active Spark session with a hard timeout.
    pub async fn execute(
        &mut self,
        sql: &str,
        query_timeout: Duration,
    ) -> Result<SparkQueryOutput, BenchError> {
        self.execute_raw(sql, query_timeout).await
    }

    async fn execute_raw(
        &mut self,
        sql: &str,
        query_timeout: Duration,
    ) -> Result<SparkQueryOutput, BenchError> {
        self.seq += 1;
        let marker = format!("__RDL_QUERY_DONE_{}__", self.seq);
        let sentinel_sql = format!("SELECT '{marker}';");

        // Drain any stale stderr lines emitted before this statement.
        while self.stderr_rx.try_recv().is_ok() {}

        let stmt = normalize_statement_termination(sql);
        let input_lines: Vec<String> = stmt.lines().map(str::to_owned).collect();
        let payload = format!("{stmt}\n{sentinel_sql}\n");

        let wall_start = Instant::now();
        self.stdin
            .write_all(payload.as_bytes())
            .await
            .map_err(|e| {
                BenchError::Spark(format!("failed writing SQL to spark-sql stdin: {e}"))
            })?;
        self.stdin
            .flush()
            .await
            .map_err(|e| BenchError::Spark(format!("failed flushing spark-sql stdin: {e}")))?;

        let read_fut = async {
            let mut raw_lines = Vec::new();
            let mut line = String::new();
            loop {
                line.clear();
                let n = self.stdout.read_line(&mut line).await.map_err(|e| {
                    BenchError::Spark(format!("failed reading spark-sql stdout: {e}"))
                })?;
                if n == 0 {
                    let stderr_tail = self.drain_stderr_briefly().await;
                    return Err(BenchError::Spark(format!(
                        "spark-sql exited unexpectedly before sentinel (stderr: {stderr_tail})"
                    )));
                }
                let trimmed_end = line.trim_end_matches(['\r', '\n']);
                if trimmed_end == marker {
                    break;
                }
                raw_lines.push(trimmed_end.to_owned());
            }
            Ok::<Vec<String>, BenchError>(raw_lines)
        };

        let raw_lines = tokio::time::timeout(query_timeout, read_fut)
            .await
            .map_err(|_| {
                BenchError::Spark(format!(
                    "query timed out after {}s",
                    query_timeout.as_secs()
                ))
            })??;
        let wall_ms = wall_start.elapsed().as_secs_f64() * 1_000.0;

        let stderr_lines = self.collect_stderr_for_statement().await;

        if let Some(error_msg) = detect_spark_error(&stderr_lines) {
            return Err(BenchError::Spark(error_msg));
        }

        // Spark prints `Time taken: X.XXX seconds` once for the user query and once for the sentinel.
        // The first `Time taken:` belongs strictly to the user query (excluding sentinel execution).
        let time_takens = extract_time_taken_ms(&stderr_lines);
        let exec_ms = if time_takens.len() >= 2 {
            time_takens[0]
        } else {
            // Non-DML statements like `USE hms.demo` or `CREATE NAMESPACE` may or may not emit a
            // separate `Time taken:`; fall back to wall_ms if only the sentinel reported timing.
            wall_ms
        };

        let data_lines = strip_spark_interactive_echo(&raw_lines, &input_lines, &sentinel_sql);
        let mut tsv = data_lines.join("\n");
        if !tsv.is_empty() {
            tsv.push('\n');
        }

        Ok(SparkQueryOutput {
            tsv,
            exec_ms,
            wall_ms,
        })
    }

    async fn collect_stderr_for_statement(&mut self) -> Vec<String> {
        let mut lines = Vec::new();
        while let Ok(line) = self.stderr_rx.try_recv() {
            lines.push(line);
        }
        // Wait briefly (up to 300ms) for both the query's and sentinel's `Time taken:` lines
        // (or an error plus the sentinel's `Time taken:`) so nothing bleeds into the next query.
        let deadline = Instant::now() + Duration::from_millis(300);
        while Instant::now() < deadline {
            let time_count = extract_time_taken_ms(&lines).len();
            let has_error = detect_spark_error(&lines).is_some();
            if time_count >= 2 || (has_error && time_count >= 1) {
                while let Ok(line) = self.stderr_rx.try_recv() {
                    lines.push(line);
                }
                break;
            }
            match tokio::time::timeout(Duration::from_millis(30), self.stderr_rx.recv()).await {
                Ok(Some(line)) => lines.push(line),
                _ => break,
            }
        }
        lines
    }

    async fn drain_stderr_briefly(&mut self) -> String {
        let mut lines = Vec::new();
        let deadline = Instant::now() + Duration::from_millis(200);
        while Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_millis(40), self.stderr_rx.recv()).await {
                Ok(Some(line)) => lines.push(line.trim().to_owned()),
                _ => break,
            }
        }
        if lines.is_empty() {
            "<empty>".into()
        } else {
            lines.join(" | ")
        }
    }

    /// Gracefully close the persistent `spark-sql` session.
    pub async fn close(mut self) {
        let _ = self.stdin.write_all(b"QUIT;\n").await;
        let _ = self.stdin.flush().await;
        drop(self.stdin);
        let _ = tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await;
        let _ = self.child.kill().await;
        self.stderr_task.abort();
    }
}

/// Ensure a SQL statement ends with `;` without modifying its SQL text or semantics.
pub fn normalize_statement_termination(sql: &str) -> String {
    let trimmed = sql.trim_end();
    if trimmed.ends_with(';') {
        trimmed.to_owned()
    } else {
        format!("{trimmed};")
    }
}

/// Strip interactive `spark-sql (...)> <input>` / `         > <input>` echoed lines from stdout
/// while leaving all pure TSV result rows untouched.
pub fn strip_spark_interactive_echo(
    raw_stdout_lines: &[String],
    input_lines: &[String],
    sentinel_sql: &str,
) -> Vec<String> {
    let mut data_lines = Vec::new();
    let mut echo_idx = 0usize;

    for line in raw_stdout_lines {
        if echo_idx < input_lines.len() && is_echoed_spark_prompt(line, &input_lines[echo_idx]) {
            echo_idx += 1;
            continue;
        }
        if is_echoed_spark_prompt(line, sentinel_sql) {
            continue;
        }
        data_lines.push(line.clone());
    }

    data_lines
}

fn is_echoed_spark_prompt(line: &str, expected_input: &str) -> bool {
    // Match `spark-sql (<db>)> <text>` or continuation `<spaces>> <text>` (and empty prompt lines).
    if let Some(rest) = line.strip_prefix("spark-sql (")
        && let Some((_, after)) = rest.split_once(")>")
    {
        let after = after.strip_prefix(' ').unwrap_or(after);
        return after == expected_input;
    }
    if let Some((prefix, after)) = line.split_once('>')
        && !prefix.is_empty()
        && prefix.bytes().all(|b| b == b' ')
    {
        let after = after.strip_prefix(' ').unwrap_or(after);
        return after == expected_input;
    }
    false
}

/// Extract all `Time taken: <seconds> seconds` durations (converted to ms) from Spark stderr lines.
pub fn extract_time_taken_ms(stderr_lines: &[String]) -> Vec<f64> {
    let mut out = Vec::new();
    for line in stderr_lines {
        if let Some(idx) = line.find("Time taken:") {
            let rest = &line[idx + "Time taken:".len()..];
            if let Some(secs_str) = rest.split_whitespace().next()
                && let Ok(secs) = secs_str.parse::<f64>()
                && secs.is_finite()
                && secs >= 0.0
            {
                out.push(secs * 1_000.0);
            }
        }
    }
    out
}

/// Detect query execution errors emitted by Spark 4.1 SQL CLI on stderr.
pub fn detect_spark_error(stderr_lines: &[String]) -> Option<String> {
    let mut matched = Vec::new();
    for line in stderr_lines {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        // Ignore harmless Spark/JVM/Hive history startup notices and timing summaries.
        if trimmed.starts_with("WARNING:")
            || trimmed.starts_with("Setting default log level")
            || trimmed.starts_with("To adjust logging level")
            || trimmed.starts_with("Spark Web UI available")
            || trimmed.starts_with("Spark master:")
            || trimmed.starts_with("Time taken:")
            || trimmed.starts_with("spark-sql")
            || trimmed.contains("WARN SparkSQLCLIDriver: Directory for Hive history file")
        {
            continue;
        }
        if trimmed.contains("Error in query:")
            || trimmed.contains("SQLSTATE:")
            || trimmed.contains("AnalysisException")
            || trimmed.contains("ParseException")
            || trimmed.contains("SparkException")
            || trimmed.contains("OutOfMemoryError")
            || trimmed.contains(" ERROR ")
            || trimmed.starts_with("Error:")
            || starts_with_spark_error_class(trimmed)
        {
            matched.push(trimmed.to_owned());
        }
    }
    if matched.is_empty() {
        None
    } else {
        Some(matched.into_iter().take(4).collect::<Vec<_>>().join(" | "))
    }
}

fn starts_with_spark_error_class(line: &str) -> bool {
    let Some(rest) = line.strip_prefix('[') else {
        return false;
    };
    let Some((code, _)) = rest.split_once(']') else {
        return false;
    };
    !code.is_empty()
        && code
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_' || b == b'.')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_spark_time_taken_in_milliseconds() {
        let lines = vec![
            "Time taken: 1.432 seconds, Fetched 4 row(s)\n".to_owned(),
            "Time taken: 0.041 seconds, Fetched 1 row(s)\n".to_owned(),
        ];
        let times = extract_time_taken_ms(&lines);
        assert_eq!(times.len(), 2);
        assert!((times[0] - 1432.0).abs() < 1e-6);
        assert!((times[1] - 41.0).abs() < 1e-6);
    }

    #[test]
    fn detects_spark_41_query_errors_and_ignores_benign_stderr() {
        let ok_lines = vec![
            "WARNING: Using incubator modules: jdk.incubator.vector\n".to_owned(),
            "Setting default log level to \"WARN\".\n".to_owned(),
            "26/12/05 21:50:48 WARN SparkSQLCLIDriver: Directory for Hive history file: /nonexistent does not exist.\n".to_owned(),
            "Time taken: 2.500 seconds, Fetched 10 row(s)\n".to_owned(),
        ];
        assert!(detect_spark_error(&ok_lines).is_none());

        let err_lines = vec![
            "[TABLE_OR_VIEW_NOT_FOUND] The table or view `nonexistent_table_xyz` cannot be found.\n".to_owned(),
            "SQLSTATE: 42P01; line 1 pos 14;\n".to_owned(),
            "Time taken: 0.086 seconds, Fetched 1 row(s)\n".to_owned(),
        ];
        let err = detect_spark_error(&err_lines).expect("Spark 4.1 error should be detected");
        assert!(err.contains("TABLE_OR_VIEW_NOT_FOUND"));
    }

    #[test]
    fn strips_spark_interactive_prompts_and_keeps_pure_tsv_rows() {
        let sql = "-- comment line\nselect\n    1,\n    'hello';";
        let input_lines: Vec<String> = sql.lines().map(str::to_owned).collect();
        let sentinel_sql = "SELECT '__RDL_QUERY_DONE_1__';";
        let raw_stdout = vec![
            "spark-sql (demo)> -- comment line".to_owned(),
            "spark-sql (demo)> select".to_owned(),
            "                >     1,".to_owned(),
            "                >     'hello';".to_owned(),
            "1\thello".to_owned(),
            "spark-sql (demo)> SELECT '__RDL_QUERY_DONE_1__';".to_owned(),
        ];
        let data = strip_spark_interactive_echo(&raw_stdout, &input_lines, sentinel_sql);
        assert_eq!(data, vec!["1\thello"]);
    }

    #[test]
    fn normalizes_sql_semicolon_without_rewriting_query() {
        assert_eq!(normalize_statement_termination("SELECT 1"), "SELECT 1;");
        assert_eq!(
            normalize_statement_termination("SELECT 1;  \n"),
            "SELECT 1;"
        );
    }
}
