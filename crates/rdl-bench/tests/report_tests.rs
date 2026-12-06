use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

use rdl_bench::{
    ReportOptions, compare_runs, format_comparison_markdown, generate_report, load_run,
};

fn fixtures_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

/// Extract structural SVG summary (element counts and `<text>` payloads) without pixel comparison.
#[derive(Debug, Eq, PartialEq)]
struct SvgStructure {
    root_width: String,
    root_height: String,
    tag_counts: BTreeMap<String, usize>,
    texts: Vec<String>,
}

fn inspect_svg_structure(svg: &str) -> SvgStructure {
    assert!(
        svg.trim_start().starts_with("<svg"),
        "SVG must start with <svg"
    );
    assert!(
        svg.trim_end().ends_with("</svg>"),
        "SVG must end with </svg>"
    );

    let root_width = extract_attr(svg, "width").unwrap_or_default();
    let root_height = extract_attr(svg, "height").unwrap_or_default();

    let mut tag_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut texts = Vec::new();
    let bytes = svg.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i] == b'<' {
            let start = i + 1;
            if start < bytes.len()
                && bytes[start] != b'/'
                && bytes[start] != b'!'
                && bytes[start] != b'?'
            {
                let mut end = start;
                while end < bytes.len()
                    && !bytes[end].is_ascii_whitespace()
                    && bytes[end] != b'>'
                    && bytes[end] != b'/'
                {
                    end += 1;
                }
                let tag = &svg[start..end];
                if !tag.is_empty() {
                    *tag_counts.entry(tag.to_owned()).or_insert(0) += 1;
                }
                if tag == "text"
                    && let Some(gt_rel) = svg[end..].find('>')
                {
                    let content_start = end + gt_rel + 1;
                    if let Some(close_rel) = svg[content_start..].find("</text>") {
                        let content = svg[content_start..content_start + close_rel].trim();
                        if !content.is_empty() {
                            texts.push(content.to_owned());
                        }
                    }
                }
            }
        }
        i += 1;
    }

    SvgStructure {
        root_width,
        root_height,
        tag_counts,
        texts,
    }
}

fn extract_attr(svg: &str, attr: &str) -> Option<String> {
    let needle = format!("{attr}=\"");
    let pos = svg.find(&needle)?;
    let rest = &svg[pos + needle.len()..];
    let end = rest.find('"')?;
    Some(rest[..end].to_owned())
}

#[test]
fn fixtures_are_within_1mb_limit() {
    for name in ["local_run1", "local_run2"] {
        let dir = fixtures_root().join(name);
        let total_bytes: u64 = fs::read_dir(&dir)
            .expect("read fixture dir")
            .map(|e| e.expect("entry").metadata().expect("meta").len())
            .sum();
        assert!(
            total_bytes < 1024 * 1024,
            "fixture {name} exceeds 1 MB ({total_bytes} bytes)"
        );
    }
}

#[test]
fn report_generates_all_svg_charts_and_matches_structural_snapshot_on_local_run2() {
    let run2 = fixtures_root().join("local_run2");
    let out_dir = tempfile::tempdir().expect("tempdir");

    let mut opts = ReportOptions::new(run2, out_dir.path().to_path_buf());
    opts.compare_dir = Some(fixtures_root().join("local_run1"));

    let generated = generate_report(&opts).expect("generate report");

    assert_eq!(generated.chart_paths.len(), 3);
    assert!(generated.readme_path.exists());

    // 1. Structural snapshot for memory.svg
    let mem_svg =
        fs::read_to_string(out_dir.path().join("charts/memory.svg")).expect("read memory.svg");
    let mem = inspect_svg_structure(&mem_svg);
    assert_eq!(mem.root_width, "960");
    assert_eq!(mem.root_height, "520");
    assert!(
        mem.tag_counts.get("rect").copied().unwrap_or(0) >= 12,
        "memory.svg should contain bars for idle & peak across all 4 stack/configs + legend"
    );
    for required in [
        "Idle and Peak Memory by Stack and Scale (Light = Idle, Solid = Peak)",
        "Memory (MiB)",
        "TPC-H Scale",
        "SF1",
        "R (RustFS)",
        "M (MinIO)",
        "J (Spark tuned)",
        "J (Spark default)",
    ] {
        assert!(
            mem.texts.iter().any(|t| t == required),
            "memory.svg missing text `{required}`; got {:?}",
            mem.texts
        );
    }

    // 2. Structural snapshot for cold_start.svg (bars + error bars)
    let cold_svg = fs::read_to_string(out_dir.path().join("charts/cold_start.svg"))
        .expect("read cold_start.svg");
    let cold = inspect_svg_structure(&cold_svg);
    assert_eq!(cold.root_width, "920");
    assert_eq!(cold.root_height, "480");
    assert!(
        cold.tag_counts.get("rect").copied().unwrap_or(0) >= 8,
        "cold_start.svg should have 4 bars + legend"
    );
    // ErrorBar renders vertical stem + top/bottom caps as polylines/circles
    assert!(
        cold.tag_counts.get("polyline").copied().unwrap_or(0) >= 12,
        "cold_start.svg should render min-max error-bar whiskers and caps"
    );
    for required in [
        "Cold Start Time by Stack and Scale (Bars = Median, Whiskers = Min–Max)",
        "Cold Start (s)",
        "SF1",
        "R (RustFS)",
        "M (MinIO)",
        "J (Spark tuned)",
        "J (Spark default)",
    ] {
        assert!(
            cold.texts.iter().any(|t| t == required),
            "cold_start.svg missing text `{required}`"
        );
    }

    // 3. Structural snapshot for tpch_latency_sf1.svg (22 queries, log Y-axis, all 4 series)
    let lat_svg = fs::read_to_string(out_dir.path().join("charts/tpch_latency_sf1.svg"))
        .expect("read tpch_latency_sf1.svg");
    let lat = inspect_svg_structure(&lat_svg);
    assert_eq!(lat.root_width, "1480");
    assert_eq!(lat.root_height, "640");
    // 22 queries * 4 series = 88 data bars + background + legend rects
    assert!(
        lat.tag_counts.get("rect").copied().unwrap_or(0) >= 88,
        "tpch_latency_sf1.svg should contain >= 88 bars, got {:?}",
        lat.tag_counts.get("rect")
    );
    for qid in 1..=22u8 {
        let qname = format!("q{qid:02}");
        assert!(
            lat.texts.iter().any(|t| t == &qname),
            "tpch_latency_sf1.svg missing query label `{qname}`"
        );
    }
    // Log-scale powers of 10 on Y axis
    for tick in ["100", "1000", "10000"] {
        assert!(
            lat.texts.iter().any(|t| t == tick),
            "tpch_latency_sf1.svg missing log tick `{tick}`; texts={:?}",
            lat.texts
        );
    }
    assert!(
        lat.texts
            .iter()
            .any(|t| t == "Warm Median Exec Latency (ms, log scale)")
    );
    // Clean run2 has zero FAIL/MISMATCH markers
    assert!(!lat.texts.iter().any(|t| t == "FAIL" || t == "MISMATCH"));

    // 4. Verify README.md required sections and neutral tone
    let readme = fs::read_to_string(&generated.readme_path).expect("read README.md");
    for section in [
        "## Machine Specification",
        "Intel(R) N100",
        "## Methodology",
        "[DESIGN.md](../docs/DESIGN.md)",
        "## Charts",
        "charts/memory.svg",
        "charts/cold_start.svg",
        "charts/tpch_latency_sf1.svg",
        "## Summary",
        "## Artifact Volume and CPU Seconds",
        "## Reproducibility Comparison",
        "## How to Reproduce",
        "## Known Limitations",
    ] {
        assert!(
            readme.contains(section),
            "generated README.md missing `{section}`"
        );
    }

    // 5. Determinism check: regenerating into a second dir produces identical SVG structure
    let out_dir_2 = tempfile::tempdir().expect("tempdir2");
    let mut opts2 = ReportOptions::new(
        fixtures_root().join("local_run2"),
        out_dir_2.path().to_path_buf(),
    );
    opts2.compare_dir = Some(fixtures_root().join("local_run1"));
    generate_report(&opts2).expect("generate report 2");
    for rel in [
        "charts/memory.svg",
        "charts/cold_start.svg",
        "charts/tpch_latency_sf1.svg",
    ] {
        let s1 = inspect_svg_structure(&fs::read_to_string(out_dir.path().join(rel)).expect("r1"));
        let s2 =
            inspect_svg_structure(&fs::read_to_string(out_dir_2.path().join(rel)).expect("r2"));
        assert_eq!(s1, s2, "SVG structure for {rel} must be deterministic");
    }
}

#[test]
fn report_marks_fail_in_local_run1_and_handles_multi_scale_with_mismatch_and_fail() {
    // Part A: local_run1 has 1 real FAIL (j/default round 4 q21) -> must be marked on SVG.
    let out1 = tempfile::tempdir().expect("tempdir");
    let opts1 = ReportOptions::new(
        fixtures_root().join("local_run1"),
        out1.path().to_path_buf(),
    );
    generate_report(&opts1).expect("generate run1 report");
    let run1_lat = inspect_svg_structure(
        &fs::read_to_string(out1.path().join("charts/tpch_latency_sf1.svg")).expect("read svg"),
    );
    assert!(
        run1_lat.texts.iter().any(|t| t == "FAIL"),
        "local_run1 tpch_latency_sf1.svg must annotate FAIL for j/default q21"
    );

    // Part B: Construct a synthetic multi-scale (SF1 + SF10) directory containing both MISMATCH and FAIL.
    let multi_dir = tempfile::tempdir().expect("multi_dir");
    let base = fixtures_root().join("local_run2");

    // Copy manifest with scales ["1", "10"]
    let manifest_raw = fs::read_to_string(base.join("manifest.json")).expect("read manifest");
    let manifest_multi = manifest_raw.replace(
        "\"scales\": [\n      \"1\"\n    ]",
        "\"scales\": [\n      \"1\",\n      \"10\"\n    ]",
    );
    fs::write(multi_dir.path().join("manifest.json"), manifest_multi).expect("write manifest");

    // Duplicate summary.csv rows for scale 10 (scaled up)
    let summary_raw = fs::read_to_string(base.join("summary.csv")).expect("read summary");
    let mut summary_multi = summary_raw.clone();
    for line in summary_raw.lines().skip(1) {
        if line.trim().is_empty() {
            continue;
        }
        let mut fields: Vec<String> = line.split(',').map(str::to_owned).collect();
        fields[2] = "10".to_owned();
        if let Ok(v) = fields[20].parse::<f64>() {
            fields[20] = format!("{:.3}", v * 8.5);
        }
        summary_multi.push_str(&fields.join(","));
        summary_multi.push('\n');
    }
    fs::write(multi_dir.path().join("summary.csv"), summary_multi).expect("write summary");

    // Duplicate queries.csv for scale 10, injecting a MISMATCH on q03 (j/default) and FAIL on q09 (j/tuned)
    let queries_raw = fs::read_to_string(base.join("queries.csv")).expect("read queries");
    let mut queries_multi = queries_raw.clone();
    for line in queries_raw.lines().skip(1) {
        if line.trim().is_empty() {
            continue;
        }
        let mut fields: Vec<String> = line.split(',').map(str::to_owned).collect();
        fields[2] = "10".to_owned();
        if fields[0] == "j" && fields[1] == "default" && fields[4] == "q03" {
            fields[5] = "MISMATCH".to_owned();
        } else if fields[0] == "j" && fields[1] == "tuned" && fields[4] == "q09" {
            fields[5] = "FAIL".to_owned();
            fields[7] = String::new();
        } else if let Ok(v) = fields[7].parse::<f64>() {
            fields[7] = format!("{:.3}", v * 8.5);
        }
        queries_multi.push_str(&fields.join(","));
        queries_multi.push('\n');
    }
    fs::write(multi_dir.path().join("queries.csv"), queries_multi).expect("write queries");

    let out_multi = tempfile::tempdir().expect("out_multi");
    let opts_multi = ReportOptions::new(
        multi_dir.path().to_path_buf(),
        out_multi.path().to_path_buf(),
    );
    let generated = generate_report(&opts_multi).expect("generate multi-scale report");

    // Must generate 4 charts: memory.svg, cold_start.svg, tpch_latency_sf1.svg, tpch_latency_sf10.svg
    assert_eq!(generated.chart_paths.len(), 4);
    assert!(
        out_multi
            .path()
            .join("charts/tpch_latency_sf1.svg")
            .exists()
    );
    assert!(
        out_multi
            .path()
            .join("charts/tpch_latency_sf10.svg")
            .exists()
    );

    let mem_multi = inspect_svg_structure(
        &fs::read_to_string(out_multi.path().join("charts/memory.svg")).expect("read mem"),
    );
    assert!(mem_multi.texts.iter().any(|t| t == "SF1"));
    assert!(mem_multi.texts.iter().any(|t| t == "SF10"));

    let sf10_lat = inspect_svg_structure(
        &fs::read_to_string(out_multi.path().join("charts/tpch_latency_sf10.svg"))
            .expect("read sf10"),
    );
    assert!(
        sf10_lat.texts.iter().any(|t| t == "MISMATCH"),
        "SF10 chart must annotate MISMATCH"
    );
    assert!(
        sf10_lat.texts.iter().any(|t| t == "FAIL"),
        "SF10 chart must annotate FAIL"
    );
    assert!(
        sf10_lat
            .texts
            .iter()
            .any(|t| t.contains("MISMATCH=") && t.contains("FAIL=")),
        "SF10 chart caption must report MISMATCH and FAIL counts"
    );

    let readme = fs::read_to_string(&generated.readme_path).expect("read multi README");
    assert!(readme.contains("SF1, SF10"));
    assert!(readme.contains("charts/tpch_latency_sf10.svg"));
}

#[test]
fn compare_runs_computes_deviations_and_flags_over_15_percent() {
    let run2 = load_run(&fixtures_root().join("local_run2")).expect("load run2");
    let run1 = load_run(&fixtures_root().join("local_run1")).expect("load run1");

    let cmp = compare_runs(&run2, &run1);

    // 4 stack/config combinations on SF1
    assert_eq!(cmp.warm_rounds.len(), 4);
    // 4 stack/config * 22 queries = 88 query comparisons
    assert_eq!(cmp.queries.len(), 88);

    // T15 run1 vs run2 warm round totals were all within ~7% (< 15%)
    assert_eq!(
        cmp.warm_round_exceeding_count(),
        0,
        "T15 run1 vs run2 warm round medians should all be within 15%: {:?}",
        cmp.warm_rounds
    );

    // Verify Markdown formatting contains headers and flagged items (if any) or OK
    let md = format_comparison_markdown(&cmp);
    assert!(md.contains("### Warm Round Total Median Deviation"));
    assert!(md.contains("### Per-Query Warm Median Deviation (ms)"));
    assert!(md.contains("| SF1 | r | default |"));
    assert!(md.contains("| SF1 | j | tuned |"));
    assert!(md.contains("| SF1 | j | default |"));
    assert!(md.contains("| SF1 | m | default |"));

    // Verify > 15% flagging with a controlled synthetic perturbation
    let mut perturbed = run2.clone();
    for row in &mut perturbed.summary {
        if row.stack == "r" && row.config == "default" {
            row.warm_round_total_ms_median = row.warm_round_total_ms_median.map(|v| v * 1.25);
        }
    }
    for row in &mut perturbed.queries {
        if row.stack == "r" && row.config == "default" && row.query == "q01" && row.round >= 1 {
            row.exec_ms = row.exec_ms.map(|v| v * 0.70);
        }
    }
    let cmp_perturbed = compare_runs(&run2, &perturbed);
    assert_eq!(cmp_perturbed.warm_round_exceeding_count(), 1);
    let r_warm = cmp_perturbed
        .warm_rounds
        .iter()
        .find(|r| r.stack == "r" && r.config == "default")
        .expect("r/default warm row");
    assert!(r_warm.exceeds_threshold);
    assert!((r_warm.deviation_pct.unwrap_or(0.0) - 25.0).abs() < 1e-6);

    assert_eq!(cmp_perturbed.query_exceeding_count(), 1);
    let r_q01 = cmp_perturbed
        .queries
        .iter()
        .find(|r| r.stack == "r" && r.config == "default" && r.query == "q01")
        .expect("r/default q01 row");
    assert!(r_q01.exceeds_threshold);
    assert!((r_q01.deviation_pct.unwrap_or(0.0) - (-30.0)).abs() < 1e-6);

    let md_perturbed = format_comparison_markdown(&cmp_perturbed);
    assert!(md_perturbed.contains("**> 15%**"));
}
