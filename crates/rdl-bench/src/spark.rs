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

/// Category of an unexpected non-data line recognized and filtered inside the BEGIN/END frame.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilteredLineKind {
    /// Spark, JVM, Log4j, Hadoop, or SLF4J log/notice line emitted on stdout.
    Log,
    /// Residual or misplaced interactive `spark-sql` prompt line (bare prompt, double prompt,
    /// or prompt appearing after result rows started other than the END sentinel echo).
    PromptResidual,
}

impl FilteredLineKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Log => "log",
            Self::PromptResidual => "prompt_residual",
        }
    }
}

/// One unexpected non-data line recognized inside the BEGIN/END frame and preserved for diagnostics.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FilteredSparkLine {
    pub kind: FilteredLineKind,
    pub line: String,
}

/// Parsed output extracted strictly between explicit `BEGIN` and `END` frame markers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FramedSparkOutput {
    /// Candidate TSV result lines inside `[BEGIN, END]` (unrecognized lines are never dropped).
    pub data_lines: Vec<String>,
    /// Unexpected non-data lines (logs or prompt residuals) recognized inside `[BEGIN, END]`.
    pub filtered_non_data: Vec<FilteredSparkLine>,
}

/// Output and timing captured from one query executed inside a persistent `spark-sql` session.
#[derive(Clone, Debug)]
pub struct SparkQueryOutput {
    /// Pure TSV rows emitted to stdout between explicit BEGIN and END markers.
    pub tsv: String,
    /// Pure query execution time (ms) from Spark's `Time taken:` (excluding JVM startup and sentinels).
    pub exec_ms: f64,
    /// End-to-end wall time (ms) measured by Rust for this statement.
    pub wall_ms: f64,
    /// Complete raw stdout lines captured for this statement (for FAIL/MISMATCH archival).
    pub raw_stdout: Vec<String>,
    /// Complete raw stderr lines captured for this statement (for FAIL/MISMATCH archival).
    pub raw_stderr: Vec<String>,
    /// Unexpected non-data lines (logs or residual prompts) recognized inside the BEGIN/END frame.
    pub filtered_non_data: Vec<FilteredSparkLine>,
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
    last_raw_stdout: Vec<String>,
    last_raw_stderr: Vec<String>,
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
            // `spill` is an R-only configuration; Spark never runs with it.
            StackConfig::Default | StackConfig::Spill | StackConfig::Joins => {
                "/etc/rdl-spark/default.conf"
            }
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
            last_raw_stdout: Vec::new(),
            last_raw_stderr: Vec::new(),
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

    /// Raw stdout lines captured during the most recent `execute` call (including partial output
    /// collected before a timeout, EOF, or Spark error).
    pub fn last_raw_stdout(&self) -> &[String] {
        &self.last_raw_stdout
    }

    /// Raw stderr lines captured during the most recent `execute` call.
    pub fn last_raw_stderr(&self) -> &[String] {
        &self.last_raw_stderr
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
        let begin_marker = format!("__RDL_BEGIN_{}__", self.seq);
        let end_marker = format!("__RDL_QUERY_DONE_{}__", self.seq);
        let begin_sql = format!("SELECT '{begin_marker}';");
        let end_sql = format!("SELECT '{end_marker}';");

        self.last_raw_stdout.clear();
        self.last_raw_stderr.clear();

        // Drain any stale stderr lines emitted before this statement.
        while self.stderr_rx.try_recv().is_ok() {}

        let overall_start = Instant::now();

        // Phase 1: emit explicit BEGIN frame marker and synchronize stdout/stderr before timing
        // the user query so any leftover output from an earlier statement is strictly outside the frame.
        let begin_payload = format!("{begin_sql}\n");
        self.stdin
            .write_all(begin_payload.as_bytes())
            .await
            .map_err(|e| {
                BenchError::Spark(format!(
                    "failed writing BEGIN sentinel to spark-sql stdin: {e}"
                ))
            })?;
        self.stdin.flush().await.map_err(|e| {
            BenchError::Spark(format!(
                "failed flushing BEGIN sentinel to spark-sql stdin: {e}"
            ))
        })?;

        self.read_stdout_until_marker(&begin_marker, query_timeout, "BEGIN")
            .await?;
        let begin_stderr = self.collect_stderr_until_times(1).await;
        self.last_raw_stderr.extend(begin_stderr.iter().cloned());
        if let Some(error_msg) = detect_spark_error(&begin_stderr) {
            return Err(BenchError::Spark(format!(
                "BEGIN sentinel failed: {error_msg}"
            )));
        }

        // Phase 2: send user SQL + explicit END marker and capture output strictly within the frame.
        let stmt = normalize_statement_termination(sql);
        let payload = format!("{stmt}\n{end_sql}\n");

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

        let remaining_timeout = query_timeout.saturating_sub(overall_start.elapsed());
        self.read_stdout_until_marker(&end_marker, remaining_timeout, "END")
            .await?;
        let wall_ms = wall_start.elapsed().as_secs_f64() * 1_000.0;

        let query_stderr = self.collect_stderr_until_times(2).await;
        self.last_raw_stderr.extend(query_stderr.iter().cloned());

        if let Some(error_msg) = detect_spark_error(&query_stderr) {
            return Err(BenchError::Spark(error_msg));
        }

        // Spark prints `Time taken: X.XXX seconds` once for the user query and once for the END sentinel.
        // The first `Time taken:` in `query_stderr` belongs strictly to the user query.
        let time_takens = extract_time_taken_ms(&query_stderr);
        let exec_ms = if time_takens.len() >= 2 {
            time_takens[0]
        } else {
            // Non-DML statements like `USE hms.demo` or `CREATE NAMESPACE` may or may not emit a
            // separate `Time taken:`; fall back to wall_ms if only the sentinel reported timing.
            wall_ms
        };

        let framed =
            parse_framed_spark_stdout(&self.last_raw_stdout, &begin_marker, &end_marker, &end_sql)?;
        let mut tsv = framed.data_lines.join("\n");
        if !tsv.is_empty() {
            tsv.push('\n');
        }

        Ok(SparkQueryOutput {
            tsv,
            exec_ms,
            wall_ms,
            raw_stdout: self.last_raw_stdout.clone(),
            raw_stderr: self.last_raw_stderr.clone(),
            filtered_non_data: framed.filtered_non_data,
        })
    }

    async fn read_stdout_until_marker(
        &mut self,
        marker: &str,
        timeout: Duration,
        label: &str,
    ) -> Result<(), BenchError> {
        let mut eof_hit = false;
        let read_result = tokio::time::timeout(timeout, async {
            let mut line = String::new();
            loop {
                line.clear();
                let n = self.stdout.read_line(&mut line).await.map_err(|e| {
                    BenchError::Spark(format!("failed reading spark-sql stdout: {e}"))
                })?;
                if n == 0 {
                    eof_hit = true;
                    return Ok(());
                }
                let trimmed_end = line.trim_end_matches(['\r', '\n']).to_owned();
                let is_marker = trimmed_end == marker;
                self.last_raw_stdout.push(trimmed_end);
                if is_marker {
                    return Ok(());
                }
            }
        })
        .await;

        match read_result {
            Err(_) => {
                let drained = self.drain_stderr_lines_briefly().await;
                self.last_raw_stderr.extend(drained);
                Err(BenchError::Spark(format!(
                    "query timed out waiting for {label} marker after {}s",
                    timeout.as_secs()
                )))
            }
            Ok(Err(err)) => {
                let drained = self.drain_stderr_lines_briefly().await;
                self.last_raw_stderr.extend(drained);
                Err(err)
            }
            Ok(Ok(())) if eof_hit => {
                let drained = self.drain_stderr_lines_briefly().await;
                let stderr_tail = format_stderr_tail(&drained);
                self.last_raw_stderr.extend(drained);
                Err(BenchError::Spark(format!(
                    "spark-sql exited unexpectedly before {label} marker (stderr: {stderr_tail})"
                )))
            }
            Ok(Ok(())) => Ok(()),
        }
    }

    async fn collect_stderr_until_times(&mut self, expected_times: usize) -> Vec<String> {
        let mut lines = Vec::new();
        while let Ok(line) = self.stderr_rx.try_recv() {
            lines.push(line);
        }
        // Wait briefly (up to 300ms) for the expected `Time taken:` lines
        // (or an error plus the sentinel's `Time taken:`) so nothing bleeds into the next query.
        let deadline = Instant::now() + Duration::from_millis(300);
        while Instant::now() < deadline {
            let time_count = extract_time_taken_ms(&lines).len();
            let has_error = detect_spark_error(&lines).is_some();
            if time_count >= expected_times || (has_error && time_count >= 1) {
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

    async fn drain_stderr_lines_briefly(&mut self) -> Vec<String> {
        let mut lines = Vec::new();
        while let Ok(line) = self.stderr_rx.try_recv() {
            lines.push(line);
        }
        let deadline = Instant::now() + Duration::from_millis(200);
        while Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_millis(40), self.stderr_rx.recv()).await {
                Ok(Some(line)) => lines.push(line),
                _ => break,
            }
        }
        lines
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

fn format_stderr_tail(lines: &[String]) -> String {
    let trimmed: Vec<&str> = lines
        .iter()
        .map(|l| l.trim())
        .filter(|l| !l.is_empty())
        .collect();
    if trimmed.is_empty() {
        "<empty>".into()
    } else {
        trimmed.join(" | ")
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PromptLineClass {
    /// Expected `spark-sql (...)> <sql>` or `<spaces>> <sql>` echoed before result rows.
    NormalEcho,
    /// Expected `spark-sql (...)> SELECT '__RDL_QUERY_DONE_<n>__';` echoed after result rows.
    EndSentinelEcho,
    /// Bare prompt (`spark-sql (demo)>`) or duplicated prompt (`spark-sql (demo)> spark-sql (demo)> ...`).
    Residual,
}

/// Extract query result rows strictly between `begin_marker` and `end_marker`.
///
/// Any stdout outside `[begin_marker, end_marker]` is discarded. Inside the frame, interactive
/// `spark-sql` prompts and recognized Spark/JVM log lines are identified structurally without
/// relying on sequential SQL echo matching. Recognized logs and residual/misplaced prompts are
/// recorded in [`FramedSparkOutput::filtered_non_data`] for diagnostics; any unrecognized line
/// is preserved verbatim in [`FramedSparkOutput::data_lines`] so downstream TSV parsing reports
/// `FAIL` rather than silently dropping rows.
pub fn parse_framed_spark_stdout(
    raw_stdout_lines: &[String],
    begin_marker: &str,
    end_marker: &str,
    end_sentinel_sql: &str,
) -> Result<FramedSparkOutput, BenchError> {
    let begin_idx = raw_stdout_lines
        .iter()
        .position(|line| line == begin_marker)
        .ok_or_else(|| {
            BenchError::Spark(format!(
                "missing BEGIN frame marker `{begin_marker}` in spark-sql stdout"
            ))
        })?;

    let after_begin = &raw_stdout_lines[begin_idx + 1..];
    let end_rel = after_begin
        .iter()
        .position(|line| line == end_marker)
        .ok_or_else(|| {
            BenchError::Spark(format!(
                "missing END frame marker `{end_marker}` in spark-sql stdout"
            ))
        })?;

    let frame_lines = &after_begin[..end_rel];
    let mut data_lines = Vec::new();
    let mut filtered_non_data = Vec::new();
    let mut seen_data_row = false;

    for line in frame_lines {
        if is_spark_log_line(line) {
            filtered_non_data.push(FilteredSparkLine {
                kind: FilteredLineKind::Log,
                line: line.clone(),
            });
            continue;
        }

        if let Some(prompt_class) = classify_spark_prompt_line(line, end_sentinel_sql) {
            match prompt_class {
                PromptLineClass::EndSentinelEcho => {}
                PromptLineClass::Residual => {
                    filtered_non_data.push(FilteredSparkLine {
                        kind: FilteredLineKind::PromptResidual,
                        line: line.clone(),
                    });
                }
                PromptLineClass::NormalEcho => {
                    if seen_data_row {
                        filtered_non_data.push(FilteredSparkLine {
                            kind: FilteredLineKind::PromptResidual,
                            line: line.clone(),
                        });
                    }
                }
            }
            continue;
        }

        if line.is_empty() {
            continue;
        }

        seen_data_row = true;
        data_lines.push(line.clone());
    }

    Ok(FramedSparkOutput {
        data_lines,
        filtered_non_data,
    })
}

/// Returns `true` if `line` is structurally an interactive `spark-sql` primary or continuation prompt.
///
/// Lines containing `\t` never match so a TSV data row cannot be accidentally dropped.
pub fn is_spark_prompt_line(line: &str) -> bool {
    classify_spark_prompt_line(line, "").is_some()
}

fn classify_spark_prompt_line(line: &str, end_sentinel_sql: &str) -> Option<PromptLineClass> {
    if line.contains('\t') {
        return None;
    }

    // Primary prompt: `spark-sql (<db>)>` or `spark-sql>`
    let after_primary = if let Some(rest) = line.strip_prefix("spark-sql (") {
        let (db, after) = rest.split_once(")>")?;
        if db.is_empty()
            || !db
                .bytes()
                .all(|b| b.is_ascii_graphic() && b != b'(' && b != b')')
        {
            return None;
        }
        if !after.is_empty() && !after.starts_with(' ') {
            return None;
        }
        Some(after)
    } else if let Some(after) = line.strip_prefix("spark-sql>") {
        if !after.is_empty() && !after.starts_with(' ') {
            return None;
        }
        Some(after)
    } else {
        None
    };

    if let Some(after) = after_primary {
        let payload = after.trim();
        if payload.is_empty() {
            return Some(PromptLineClass::Residual);
        }
        if !end_sentinel_sql.is_empty() && payload == end_sentinel_sql {
            return Some(PromptLineClass::EndSentinelEcho);
        }
        if payload.starts_with("spark-sql (") || payload.starts_with("spark-sql>") {
            return Some(PromptLineClass::Residual);
        }
        return Some(PromptLineClass::NormalEcho);
    }

    // Continuation prompt: `<spaces>>` or `<spaces>> <text>`
    if let Some((prefix, after)) = line.split_once('>')
        && !prefix.is_empty()
        && prefix.bytes().all(|b| b == b' ')
        && (after.is_empty() || after.starts_with(' '))
    {
        if after.trim().is_empty() {
            return Some(PromptLineClass::Residual);
        }
        return Some(PromptLineClass::NormalEcho);
    }

    None
}

/// Returns `true` if `line` is unambiguously a Spark, JVM, Log4j, Hadoop, or SLF4J log/notice line.
///
/// Lines containing `\t` never match so TSV data rows cannot be misclassified as logs.
pub fn is_spark_log_line(line: &str) -> bool {
    if line.contains('\t') {
        return false;
    }
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return false;
    }

    if is_timestamped_log4j_line(trimmed) || is_jvm_xlog_line(trimmed) {
        return true;
    }

    if trimmed.starts_with("WARNING: ")
        || trimmed.starts_with("SLF4J: ")
        || trimmed.starts_with("log4j:WARN ")
        || trimmed.starts_with("log4j:ERROR ")
        || trimmed.starts_with("Setting default log level to ")
        || trimmed.starts_with("To adjust logging level use ")
        || trimmed.starts_with("Spark Web UI available at ")
        || trimmed.starts_with("Spark master: ")
        || trimmed.starts_with("Ivy Default Cache set to: ")
        || trimmed.starts_with(":: loading settings :: ")
    {
        return true;
    }

    if let Some(rest) = trimmed.strip_prefix("Time taken:")
        && rest.contains("seconds")
        && rest
            .split_whitespace()
            .next()
            .is_some_and(|tok| tok.parse::<f64>().is_ok())
    {
        return true;
    }

    false
}

fn is_timestamped_log4j_line(line: &str) -> bool {
    let bytes = line.as_bytes();
    // Format 1: `YY/MM/DD HH:MM:SS <LEVEL> ...`
    if bytes.len() >= 21
        && bytes[0].is_ascii_digit()
        && bytes[1].is_ascii_digit()
        && bytes[2] == b'/'
        && bytes[3].is_ascii_digit()
        && bytes[4].is_ascii_digit()
        && bytes[5] == b'/'
        && bytes[6].is_ascii_digit()
        && bytes[7].is_ascii_digit()
        && bytes[8] == b' '
        && bytes[9].is_ascii_digit()
        && bytes[10].is_ascii_digit()
        && bytes[11] == b':'
        && bytes[12].is_ascii_digit()
        && bytes[13].is_ascii_digit()
        && bytes[14] == b':'
        && bytes[15].is_ascii_digit()
        && bytes[16].is_ascii_digit()
        && bytes[17] == b' '
        && starts_with_log_level(&line[18..])
    {
        return true;
    }

    // Format 2: `YYYY-MM-DD HH:MM:SS[,mmm] <LEVEL> ...`
    if bytes.len() >= 23
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[4] == b'-'
        && bytes[5].is_ascii_digit()
        && bytes[6].is_ascii_digit()
        && bytes[7] == b'-'
        && bytes[8].is_ascii_digit()
        && bytes[9].is_ascii_digit()
        && (bytes[10] == b' ' || bytes[10] == b'T')
        && bytes[11].is_ascii_digit()
        && bytes[12].is_ascii_digit()
        && bytes[13] == b':'
        && bytes[14].is_ascii_digit()
        && bytes[15].is_ascii_digit()
        && bytes[16] == b':'
        && bytes[17].is_ascii_digit()
        && bytes[18].is_ascii_digit()
    {
        let mut rest = &line[19..];
        if let Some(after_sep) = rest.strip_prefix(',').or_else(|| rest.strip_prefix('.')) {
            let digits_end = after_sep.bytes().take_while(u8::is_ascii_digit).count();
            rest = &after_sep[digits_end..];
        }
        if let Some(after_space) = rest.strip_prefix(' ') {
            return starts_with_log_level(after_space.trim_start());
        }
    }

    false
}

fn starts_with_log_level(s: &str) -> bool {
    s.starts_with("INFO ")
        || s.starts_with("WARN ")
        || s.starts_with("ERROR ")
        || s.starts_with("DEBUG ")
        || s.starts_with("TRACE ")
        || s.starts_with("FATAL ")
}

fn is_jvm_xlog_line(line: &str) -> bool {
    let Some(rest) = line.strip_prefix('[') else {
        return false;
    };
    let Some((uptime, after_uptime)) = rest.split_once("][") else {
        return false;
    };
    let Some(num) = uptime.strip_suffix('s') else {
        return false;
    };
    if num.parse::<f64>().is_err() {
        return false;
    }
    let Some((level, _)) = after_uptime.split_once(']') else {
        return false;
    };
    matches!(
        level.trim(),
        "info" | "warning" | "error" | "debug" | "trace"
    )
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
    fn frames_normal_q21_output_and_discards_outside_markers() -> Result<(), BenchError> {
        let begin_marker = "__RDL_BEGIN_4__";
        let end_marker = "__RDL_QUERY_DONE_4__";
        let end_sql = "SELECT '__RDL_QUERY_DONE_4__';";
        let raw_stdout = vec![
            "stale_line_from_previous_statement".to_owned(),
            "spark-sql (demo)> SELECT '__RDL_BEGIN_4__';".to_owned(),
            begin_marker.to_owned(),
            "spark-sql (demo)> -- Source: TPC-H Specification v3.0.1, Query 21".to_owned(),
            "spark-sql (demo)> select".to_owned(),
            "                >     s_name,".to_owned(),
            "                >     count(*) as numwait".to_owned(),
            "                > limit 100;".to_owned(),
            "Supplier#000002829\t20".to_owned(),
            "Supplier#000005808\t18".to_owned(),
            "spark-sql (demo)> SELECT '__RDL_QUERY_DONE_4__';".to_owned(),
            end_marker.to_owned(),
            "trailing_noise_after_end".to_owned(),
        ];

        let parsed = parse_framed_spark_stdout(&raw_stdout, begin_marker, end_marker, end_sql)?;
        assert_eq!(
            parsed.data_lines,
            vec!["Supplier#000002829\t20", "Supplier#000005808\t18"]
        );
        assert!(parsed.filtered_non_data.is_empty());
        Ok(())
    }

    #[test]
    fn handles_constructed_t15_root_cause_and_never_drops_unrecognized_rows()
    -> Result<(), BenchError> {
        use crate::{adapter::from_spark_tsv, compare::ColumnType};

        let begin_marker = "__RDL_BEGIN_12__";
        let end_marker = "__RDL_QUERY_DONE_12__";
        let end_sql = "SELECT '__RDL_QUERY_DONE_12__';";
        let q21_cols = [ColumnType::Text, ColumnType::Integer];

        // Case 1: Constructed T15 root cause where a bare/duplicated prompt or stdout notice
        // precedes row 0 (under the old sequential `input_lines[echo_idx]` stripper, this shifted
        // echo alignment and leaked a 1-column non-data line as row 0 -> `expected 2 columns, got 1`).
        let constructed_glitch = vec![
            "spark-sql (demo)> SELECT '__RDL_BEGIN_12__';".to_owned(),
            begin_marker.to_owned(),
            "spark-sql (demo)> ".to_owned(),
            "spark-sql (demo)> spark-sql (demo)> select".to_owned(),
            "                >     s_name,".to_owned(),
            "                >     count(*) as numwait".to_owned(),
            "                > limit 100;".to_owned(),
            "Supplier#000002829\t20".to_owned(),
            "Supplier#000005808\t18".to_owned(),
            "spark-sql (demo)> SELECT '__RDL_QUERY_DONE_12__';".to_owned(),
            end_marker.to_owned(),
        ];
        let parsed =
            parse_framed_spark_stdout(&constructed_glitch, begin_marker, end_marker, end_sql)?;
        assert_eq!(
            parsed.data_lines,
            vec!["Supplier#000002829\t20", "Supplier#000005808\t18"]
        );
        assert_eq!(parsed.filtered_non_data.len(), 2);
        assert_eq!(
            parsed.filtered_non_data[0].kind,
            FilteredLineKind::PromptResidual
        );
        assert_eq!(
            parsed.filtered_non_data[1].kind,
            FilteredLineKind::PromptResidual
        );
        let tsv = format!("{}\n", parsed.data_lines.join("\n"));
        let rs = from_spark_tsv(&tsv, &q21_cols, false)?;
        assert_eq!(rs.rows.len(), 2);

        // Case 2: Unrecognized 1-column line inside the frame MUST NOT be skipped;
        // downstream TSV parsing must still fail with `malformed result row 0`.
        let unrecognized = vec![
            begin_marker.to_owned(),
            "spark-sql (demo)> select s_name, count(*) from supplier;".to_owned(),
            "UNRECOGNIZED_SINGLE_COLUMN_LINE".to_owned(),
            "Supplier#000002829\t20".to_owned(),
            "spark-sql (demo)> SELECT '__RDL_QUERY_DONE_12__';".to_owned(),
            end_marker.to_owned(),
        ];
        let parsed_unrec =
            parse_framed_spark_stdout(&unrecognized, begin_marker, end_marker, end_sql)?;
        assert_eq!(
            parsed_unrec.data_lines,
            vec!["UNRECOGNIZED_SINGLE_COLUMN_LINE", "Supplier#000002829\t20"]
        );
        assert!(parsed_unrec.filtered_non_data.is_empty());
        let err = from_spark_tsv(&parsed_unrec.data_lines.join("\n"), &q21_cols, false)
            .expect_err("unrecognized 1-column row must produce FAIL, never be skipped");
        assert!(matches!(err, BenchError::ParseRow { row: 0, .. }));

        // Case 3: A tab-delimited line prefixed with prompt text MUST NOT be dropped as a prompt.
        let glued_row = vec![
            begin_marker.to_owned(),
            "spark-sql (demo)> Supplier#000002829\t20".to_owned(),
            end_marker.to_owned(),
        ];
        let parsed_glued =
            parse_framed_spark_stdout(&glued_row, begin_marker, end_marker, end_sql)?;
        assert_eq!(
            parsed_glued.data_lines,
            vec!["spark-sql (demo)> Supplier#000002829\t20"]
        );
        Ok(())
    }

    #[test]
    fn handles_multiline_sql_echo_misalignment() -> Result<(), BenchError> {
        let begin_marker = "__RDL_BEGIN_7__";
        let end_marker = "__RDL_QUERY_DONE_7__";
        let end_sql = "SELECT '__RDL_QUERY_DONE_7__';";

        // Simulates stale echoed lines before BEGIN, missing/reordered SQL echo lines,
        // mixed primary/continuation prompts, a bare prompt residual, and a stray prompt
        // appearing after the result rows started.
        let raw_stdout = vec![
            "spark-sql (demo)> -- leftover from previous query".to_owned(),
            "                > order by s_name;".to_owned(),
            "spark-sql (demo)> SELECT '__RDL_BEGIN_7__';".to_owned(),
            begin_marker.to_owned(),
            "spark-sql (default)> select".to_owned(),
            "spark-sql (demo)>     s_name,".to_owned(),
            "                > ".to_owned(),
            "                > limit 100;".to_owned(),
            "Supplier#000002829\t20".to_owned(),
            "spark-sql (demo)> ".to_owned(),
            "Supplier#000005808\t18".to_owned(),
            "spark-sql (demo)> -- stray echo after data".to_owned(),
            "spark-sql (demo)> SELECT '__RDL_QUERY_DONE_7__';".to_owned(),
            end_marker.to_owned(),
        ];

        let parsed = parse_framed_spark_stdout(&raw_stdout, begin_marker, end_marker, end_sql)?;
        assert_eq!(
            parsed.data_lines,
            vec!["Supplier#000002829\t20", "Supplier#000005808\t18"]
        );
        assert_eq!(parsed.filtered_non_data.len(), 3);
        assert!(
            parsed
                .filtered_non_data
                .iter()
                .all(|entry| entry.kind == FilteredLineKind::PromptResidual)
        );
        Ok(())
    }

    #[test]
    fn recognizes_and_records_log_lines_mixed_into_result_region() -> Result<(), BenchError> {
        use crate::{adapter::from_spark_tsv, compare::ColumnType};

        let begin_marker = "__RDL_BEGIN_9__";
        let end_marker = "__RDL_QUERY_DONE_9__";
        let end_sql = "SELECT '__RDL_QUERY_DONE_9__';";

        let raw_stdout = vec![
            "spark-sql (demo)> SELECT '__RDL_BEGIN_9__';".to_owned(),
            begin_marker.to_owned(),
            "spark-sql (demo)> select s_name, count(*) as numwait from supplier group by s_name;"
                .to_owned(),
            "Supplier#000002829\t20".to_owned(),
            "26/12/06 14:42:11 WARN TaskSetManager: Stage 12 contains a task of very large size (1234 KiB)."
                .to_owned(),
            "2026-12-06 14:42:11,456 INFO BlockManager: Removing RDD 42".to_owned(),
            "WARNING: An illegal reflective access operation has occurred".to_owned(),
            "[12.345s][info][gc] GC(4) Pause Young (Normal) 512M->128M(1024M) 14.2ms".to_owned(),
            "SLF4J: Actual binding is of type [org.apache.logging.slf4j.Log4jLoggerFactory]"
                .to_owned(),
            "Time taken: 11.202 seconds, Fetched 2 row(s)".to_owned(),
            "Supplier#000005808\t18".to_owned(),
            "spark-sql (demo)> SELECT '__RDL_QUERY_DONE_9__';".to_owned(),
            end_marker.to_owned(),
        ];

        let parsed = parse_framed_spark_stdout(&raw_stdout, begin_marker, end_marker, end_sql)?;
        assert_eq!(
            parsed.data_lines,
            vec!["Supplier#000002829\t20", "Supplier#000005808\t18"]
        );
        assert_eq!(parsed.filtered_non_data.len(), 6);
        assert!(
            parsed
                .filtered_non_data
                .iter()
                .all(|entry| entry.kind == FilteredLineKind::Log)
        );

        let tsv = format!("{}\n", parsed.data_lines.join("\n"));
        let rs = from_spark_tsv(&tsv, &[ColumnType::Text, ColumnType::Integer], false)?;
        assert_eq!(rs.rows.len(), 2);
        Ok(())
    }

    #[test]
    fn handles_empty_query_result_cleanly() -> Result<(), BenchError> {
        use crate::{adapter::from_spark_tsv, compare::ColumnType};

        let begin_marker = "__RDL_BEGIN_10__";
        let end_marker = "__RDL_QUERY_DONE_10__";
        let end_sql = "SELECT '__RDL_QUERY_DONE_10__';";

        let raw_stdout = vec![
            "spark-sql (demo)> SELECT '__RDL_BEGIN_10__';".to_owned(),
            begin_marker.to_owned(),
            "spark-sql (demo)> select s_name, count(*)".to_owned(),
            "                > from supplier".to_owned(),
            "                > where 1 = 0".to_owned(),
            "                > group by s_name;".to_owned(),
            "spark-sql (demo)> SELECT '__RDL_QUERY_DONE_10__';".to_owned(),
            end_marker.to_owned(),
        ];

        let parsed = parse_framed_spark_stdout(&raw_stdout, begin_marker, end_marker, end_sql)?;
        assert!(parsed.data_lines.is_empty());
        assert!(parsed.filtered_non_data.is_empty());

        let rs = from_spark_tsv("", &[ColumnType::Text, ColumnType::Integer], false)?;
        assert!(rs.rows.is_empty());
        assert_eq!(rs.columns.len(), 2);
        Ok(())
    }

    #[test]
    fn rejects_missing_begin_or_end_frame_markers() {
        let missing_begin = vec![
            "Supplier#000002829\t20".to_owned(),
            "__RDL_QUERY_DONE_1__".to_owned(),
        ];
        assert!(
            parse_framed_spark_stdout(
                &missing_begin,
                "__RDL_BEGIN_1__",
                "__RDL_QUERY_DONE_1__",
                "SELECT '__RDL_QUERY_DONE_1__';"
            )
            .is_err()
        );

        let missing_end = vec![
            "__RDL_BEGIN_1__".to_owned(),
            "Supplier#000002829\t20".to_owned(),
        ];
        assert!(
            parse_framed_spark_stdout(
                &missing_end,
                "__RDL_BEGIN_1__",
                "__RDL_QUERY_DONE_1__",
                "SELECT '__RDL_QUERY_DONE_1__';"
            )
            .is_err()
        );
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
