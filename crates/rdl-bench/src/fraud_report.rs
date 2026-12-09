//! Recognise fraud benchmark result directories (T33) in `rdl bench report` and render their
//! tables as Markdown. Charts for the fraud benchmark are T37's job.

use std::{fs, path::Path};

use crate::{BenchError, report::GeneratedReport, report::ReportOptions};

/// Tables written by `rdl bench fraud run`, in report order.
pub const FRAUD_TABLES: [(&str, &str); 7] = [
    ("fraud_throughput.csv", "Throughput and checks"),
    ("fraud_latency.csv", "Decision latency (W1)"),
    ("fraud_freshness.csv", "Feature freshness (W1)"),
    ("fraud_detection.csv", "Detection"),
    ("fraud_alerts.csv", "Alert latency (W2)"),
    ("fraud_check.csv", "Consistency check"),
    ("resources.csv", "Resources (raw samples; see file)"),
];

/// A directory is a fraud result when its `manifest.json` has `"kind": "fraud"`.
pub fn is_fraud_results(dir: &Path) -> bool {
    fs::read_to_string(dir.join("manifest.json"))
        .ok()
        .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
        .is_some_and(|v| v.get("kind").and_then(|k| k.as_str()) == Some("fraud"))
}

fn csv_to_markdown(path: &Path) -> Result<String, BenchError> {
    let mut r = csv::Reader::from_path(path).map_err(|e| BenchError::Csv(e.to_string()))?;
    let headers: Vec<String> = r
        .headers()
        .map_err(|e| BenchError::Csv(e.to_string()))?
        .iter()
        .map(str::to_owned)
        .collect();
    let mut out = format!(
        "| {} |\n|{}\n",
        headers.join(" | "),
        " --- |".repeat(headers.len())
    );
    for rec in r.records() {
        let rec = rec.map_err(|e| BenchError::Csv(e.to_string()))?;
        let cells: Vec<&str> = rec.iter().collect();
        out.push_str(&format!("| {} |\n", cells.join(" | ")));
    }
    Ok(out)
}

pub fn generate_fraud_report(options: &ReportOptions) -> Result<GeneratedReport, BenchError> {
    let dir = &options.results_dir;
    let manifest: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(dir.join("manifest.json")).map_err(|source| BenchError::Io {
            path: dir.join("manifest.json"),
            source,
        })?,
    )
    .map_err(|e| BenchError::Json(e.to_string()))?;
    let field = |k: &str| {
        manifest
            .get(k)
            .map_or_else(String::new, |v| v.to_string().trim_matches('"').to_owned())
    };
    let mut md = String::from("# Fraud benchmark results\n\n");
    md.push_str(&format!(
        "- group: {}\n- workload: {}\n- source: {}\n- CPU layout: {} (stack {}, load {}, taskset {})\n- sampler: {}\n- git: {}\n\n",
        manifest.pointer("/group/name").and_then(|v| v.as_str()).unwrap_or(""),
        field("workload"),
        field("source"),
        field("layout"),
        field("stack_cpus"),
        field("load_cpus"),
        field("taskset"),
        field("sampler"),
        field("git_commit"),
    ));
    for (file, title) in FRAUD_TABLES {
        let path = dir.join(file);
        if !path.is_file() {
            continue;
        }
        md.push_str(&format!("## {title}\n\n"));
        if file == "resources.csv" {
            md.push_str("Per-container 1 s samples are in `resources.csv` (phases: warmup / measure / drain).\n\n");
            continue;
        }
        md.push_str(&csv_to_markdown(&path)?);
        md.push('\n');
    }
    fs::create_dir_all(&options.output_dir).map_err(|source| BenchError::Io {
        path: options.output_dir.clone(),
        source,
    })?;
    let readme_path = options.output_dir.join("README.md");
    fs::write(&readme_path, md).map_err(|source| BenchError::Io {
        path: readme_path.clone(),
        source,
    })?;
    Ok(GeneratedReport {
        readme_path,
        chart_paths: Vec::new(),
        comparison: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_fraud_tables() -> Result<(), BenchError> {
        let dir = tempfile::tempdir().map_err(|source| BenchError::Io {
            path: "tmp".into(),
            source,
        })?;
        let p = dir.path();
        let io = |path: &Path, e| BenchError::Io {
            path: path.to_path_buf(),
            source: e,
        };
        fs::write(
            p.join("manifest.json"),
            r#"{"kind":"fraud","group":{"name":"ref"},"workload":"w1","source":"synthetic"}"#,
        )
        .map_err(|e| io(p, e))?;
        fs::write(
            p.join("fraud_check.csv"),
            "group,table,status\nref,w1_bucket,MATCH\n",
        )
        .map_err(|e| io(p, e))?;
        assert!(is_fraud_results(p));
        let opts = ReportOptions::new(p.to_path_buf(), p.join("report"));
        let r = generate_fraud_report(&opts)?;
        let text = fs::read_to_string(&r.readme_path).map_err(|e| io(p, e))?;
        assert!(text.contains("| ref | w1_bucket | MATCH |"));
        assert!(text.contains("- group: ref"));
        assert!(!is_fraud_results(&p.join("report")));
        Ok(())
    }
}
