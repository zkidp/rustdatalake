use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, OpenOptions},
    io::Write,
    net::{SocketAddr, TcpListener as StdTcpListener},
    ops::Range,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, ensure};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, body::Incoming, service::service_fn};
use hyper_util::rt::TokioIo;
use iceberg::{Catalog, NamespaceIdent, TableIdent, io::FileIO};
use rdl_bench::{
    BenchProfile, LockedImages, QUERY_TIMEOUT, QueryStatus, ResultSet, StackKind, TPCH_QUERIES,
    TpchQuery, compare_results, default_answers_dir, ensure_sf1_answer_with_client,
    from_arrow_batches, from_tpch_answer, load_query_sql,
};
use rdl_common::Config;
use rdl_init::S3HealthPath;
use rdl_loader::{Scale, WriteOptions};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Mutex as AsyncMutex,
};

const TABLES: [&str; 8] = [
    "region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem",
];

// Required queries from T20: large-gap (Q03, Q14, Q19, Q20, Q21), small-gap (Q04, Q18),
// plus Q06 as a pure single-table lineitem scan canary.
const TARGET_QUERY_IDS: [u8; 8] = [3, 4, 6, 14, 18, 19, 20, 21];
const WARM_RUNS: usize = 3;
const RELAXED_CPUS: f64 = 2.0;
const BASELINE_CPUS: f64 = 0.75;
const TARGET_PARTITIONS: usize = 2;
const IDLE_PROBE_SECS: u64 = 10;
const AB_POST_WARM_IDLE_SECS: u64 = 60;
const T24_IDLE_DURATION_SECS: u64 = 180;
const T24_IDLE_SAMPLE_INTERVAL_SECS: u64 = 10;
const T24_RECLAIM_TOLERANCE_BYTES: u64 = 5 * 1024 * 1024;
const T24_STAGE_SUMMARY_PATH: &str = "/var/log/rustfs/get-stage-summary.log";
const T24_STAGE_SUMMARY_TMPFS: &str = "/var/log/rustfs:uid=10001,gid=10001,mode=0755";
const T24_STAGE_FLUSH_WAIT_SECS: u64 = 7;

const OVERRIDDEN_ENV_KEYS: [&str; 17] = [
    "RDL_ENV_FILE",
    "RDL_S3_ENDPOINT",
    "RDL_WAREHOUSE_S3_ENDPOINT",
    "RDL_LAKEKEEPER_URL",
    "RDL_WAREHOUSE",
    "RDL_NAMESPACE",
    "RDL_S3_HEALTH_PATH",
    "RUSTFS_ACCESS_KEY",
    "RUSTFS_SECRET_KEY",
    "RUSTFS_IMAGE",
    "MINIO_IMAGE",
    "POSTGRES_IMAGE",
    "LAKEKEEPER_IMAGE",
    "MINIO_ROOT_USER",
    "MINIO_ROOT_PASSWORD",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
];

#[derive(Clone, Copy, Debug, Default)]
struct CgroupCpuStat {
    usage_usec: u64,
    user_usec: u64,
    system_usec: u64,
    nr_periods: u64,
    nr_throttled: u64,
    throttled_usec: u64,
}

impl CgroupCpuStat {
    fn delta(&self, before: &Self) -> Self {
        Self {
            usage_usec: self.usage_usec.saturating_sub(before.usage_usec),
            user_usec: self.user_usec.saturating_sub(before.user_usec),
            system_usec: self.system_usec.saturating_sub(before.system_usec),
            nr_periods: self.nr_periods.saturating_sub(before.nr_periods),
            nr_throttled: self.nr_throttled.saturating_sub(before.nr_throttled),
            throttled_usec: self.throttled_usec.saturating_sub(before.throttled_usec),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct CgroupMemStat {
    current_bytes: u64,
    anon_bytes: u64,
    file_bytes: u64,
    slab_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct CgroupIoStat {
    rbytes: u64,
    wbytes: u64,
    rios: u64,
    wios: u64,
}

impl CgroupIoStat {
    fn delta(&self, before: &Self) -> Self {
        Self {
            rbytes: self.rbytes.saturating_sub(before.rbytes),
            wbytes: self.wbytes.saturating_sub(before.wbytes),
            rios: self.rios.saturating_sub(before.rios),
            wios: self.wios.saturating_sub(before.wios),
        }
    }
}

#[derive(Clone, Debug)]
struct CgroupPaths {
    dir: PathBuf,
}

impl CgroupPaths {
    fn for_container(container_id: &str) -> Option<Self> {
        let candidates = [
            PathBuf::from(format!(
                "/sys/fs/cgroup/system.slice/docker-{container_id}.scope"
            )),
            PathBuf::from(format!("/sys/fs/cgroup/docker/{container_id}")),
        ];
        candidates
            .into_iter()
            .find(|p| p.join("cpu.stat").exists())
            .map(|dir| Self { dir })
    }

    fn read_cpu_max(&self) -> Option<String> {
        fs::read_to_string(self.dir.join("cpu.max"))
            .ok()
            .map(|s| s.trim().to_owned())
    }

    fn read_cpu_stat(&self) -> Option<CgroupCpuStat> {
        let content = fs::read_to_string(self.dir.join("cpu.stat")).ok()?;
        let mut stat = CgroupCpuStat::default();
        for line in content.lines() {
            let mut parts = line.split_whitespace();
            let (Some(k), Some(v)) = (parts.next(), parts.next()) else {
                continue;
            };
            let Ok(val) = v.parse::<u64>() else {
                continue;
            };
            match k {
                "usage_usec" => stat.usage_usec = val,
                "user_usec" => stat.user_usec = val,
                "system_usec" => stat.system_usec = val,
                "nr_periods" => stat.nr_periods = val,
                "nr_throttled" => stat.nr_throttled = val,
                "throttled_usec" => stat.throttled_usec = val,
                _ => {}
            }
        }
        Some(stat)
    }

    fn read_mem_stat(&self) -> Option<CgroupMemStat> {
        let current_bytes = fs::read_to_string(self.dir.join("memory.current"))
            .ok()?
            .trim()
            .parse::<u64>()
            .ok()?;
        let mut stat = CgroupMemStat {
            current_bytes,
            ..Default::default()
        };
        if let Ok(content) = fs::read_to_string(self.dir.join("memory.stat")) {
            for line in content.lines() {
                let mut parts = line.split_whitespace();
                let (Some(k), Some(v)) = (parts.next(), parts.next()) else {
                    continue;
                };
                let Ok(val) = v.parse::<u64>() else {
                    continue;
                };
                match k {
                    "anon" => stat.anon_bytes = val,
                    "file" => stat.file_bytes = val,
                    "slab" => stat.slab_bytes = val,
                    _ => {}
                }
            }
        }
        Some(stat)
    }

    fn read_io_stat(&self) -> Option<CgroupIoStat> {
        let content = fs::read_to_string(self.dir.join("io.stat")).ok()?;
        let mut stat = CgroupIoStat::default();
        for line in content.lines() {
            for token in line.split_whitespace().skip(1) {
                let Some((k, v)) = token.split_once('=') else {
                    continue;
                };
                let Ok(val) = v.parse::<u64>() else {
                    continue;
                };
                match k {
                    "rbytes" => stat.rbytes = stat.rbytes.saturating_add(val),
                    "wbytes" => stat.wbytes = stat.wbytes.saturating_add(val),
                    "rios" => stat.rios = stat.rios.saturating_add(val),
                    "wios" => stat.wios = stat.wios.saturating_add(val),
                    _ => {}
                }
            }
        }
        Some(stat)
    }
}

#[derive(Clone, Debug)]
struct SingleRunMetrics {
    plan_ms: f64,
    exec_ms: f64,
    wall_ms: f64,
    cpu: Option<CgroupCpuStat>,
    io: Option<CgroupIoStat>,
}

#[derive(Clone, Debug)]
struct QueryBenchRow {
    query: String,
    cold_wall_ms: f64,
    warm_exec_median_ms: f64,
    warm_plan_median_ms: f64,
    warm_wall_median_ms: f64,
    warm_wall_min_ms: f64,
    warm_wall_max_ms: f64,
    warm_cpu_median_ms: Option<f64>,
    warm_user_median_ms: Option<f64>,
    warm_sys_median_ms: Option<f64>,
    warm_nr_periods_median: Option<u64>,
    warm_nr_throttled_median: Option<u64>,
    warm_throttled_median_ms: Option<f64>,
    warm_io_rbytes_median: Option<u64>,
    status: QueryStatus,
}

#[derive(Clone, Debug)]
struct HttpRecord {
    query_tag: String,
    client_conn_id: u64,
    upstream_conn_id: u64,
    upstream_reused: bool,
    method: String,
    path: String,
    query_str: Option<String>,
    range: Option<String>,
    req_connection: Option<String>,
    status: u16,
    http_version: String,
    resp_content_length: Option<String>,
    resp_transfer_encoding: Option<String>,
    resp_connection: Option<String>,
    resp_server: Option<String>,
    resp_accept_ranges: Option<String>,
    resp_bytes: u64,
    ttfb_us: u64,
    total_us: u64,
}

#[derive(Clone, Debug)]
struct CapturedRangeRead {
    table: String,
    file_basename: String,
    range: Range<u64>,
}

#[derive(Clone, Debug)]
struct ReplayResult {
    label: String,
    cpus: f64,
    concurrency: usize,
    requests: usize,
    total_bytes: u64,
    wall_ms: f64,
    throughput_mib_s: f64,
    p50_ms: f64,
    p90_ms: f64,
    p99_ms: f64,
    max_ms: f64,
    cpu: Option<CgroupCpuStat>,
    io: Option<CgroupIoStat>,
}

#[derive(Clone, Debug)]
struct StackReport {
    stack_name: &'static str,
    seed_s: f64,
    idle_cpu: Option<CgroupCpuStat>,
    mem_after_seed: Option<CgroupMemStat>,
    mem_after_warm: Option<CgroupMemStat>,
    exp_075: Vec<QueryBenchRow>,
    exp_200: Vec<QueryBenchRow>,
    proxy_records: Vec<HttpRecord>,
    replay_results: Vec<ReplayResult>,
    sweep_results: Vec<ReplayResult>,
}

#[test]
#[ignore = "requires Docker Compose, cgroup v2 (rdl-dev), and SF1 TPC-H reference answers"]
fn it_objstore_perf() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let profile = BenchProfile::load(&repo.join("bench/profiles/local.toml"))
        .context("load bench/profiles/local.toml")?;
    let locked = LockedImages::load_from_project(&repo).context("load versions.lock")?;

    let mut stack_r = PerfStack::new(&repo, &profile, &locked, StackKind::R, &[], None)?;
    let mut stack_m = PerfStack::new(&repo, &profile, &locked, StackKind::M, &[], None)?;

    let proxy_r_listener = StdTcpListener::bind("127.0.0.1:0")?;
    proxy_r_listener.set_nonblocking(true)?;
    let proxy_r_url = format!("http://{}", proxy_r_listener.local_addr()?);

    let proxy_m_listener = StdTcpListener::bind("127.0.0.1:0")?;
    proxy_m_listener.set_nonblocking(true)?;
    let proxy_m_url = format!("http://{}", proxy_m_listener.local_addr()?);

    // Load all Config variants on the single main thread before creating the Tokio runtime.
    let cfg_r_direct = stack_r.load_config(&[])?;
    let cfg_r_proxy = stack_r.load_config(&[("RDL_S3_ENDPOINT", &proxy_r_url)])?;
    let cfg_m_direct = stack_m.load_config(&[])?;
    let cfg_m_proxy = stack_m.load_config(&[("RDL_S3_ENDPOINT", &proxy_m_url)])?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let target_queries = runtime.block_on(load_target_queries(&repo))?;

    println!("================================================================");
    println!("T20: RustFS vs MinIO Performance Investigation (SF1)");
    println!(
        "target_partitions={TARGET_PARTITIONS}, baseline_cpus={BASELINE_CPUS}, relaxed_cpus={RELAXED_CPUS}"
    );
    println!("================================================================\n");

    // Run Stack R completely first, then tear down cleanly before starting Stack M
    // so there is zero cross-stack interference on 4-core rdl-dev.
    let mut captured_trace: Vec<CapturedRangeRead> = Vec::new();
    let report_r = {
        let res = (|| -> Result<StackReport> {
            stack_r.up()?;
            let cid = stack_r.objstore_container_id()?;
            let cgroup = CgroupPaths::for_container(&cid);
            runtime.block_on(run_stack_suite(
                "R (RustFS)",
                &stack_r,
                &cid,
                cgroup.as_ref(),
                &cfg_r_direct,
                &cfg_r_proxy,
                proxy_r_listener,
                "127.0.0.1:9000".parse()?,
                S3HealthPath::RustFs,
                &target_queries,
                &mut captured_trace,
                true,
            ))
        })();
        let teardown = stack_r.down();
        let report = res?;
        teardown?;
        report
    };

    ensure!(
        !captured_trace.is_empty(),
        "expected non-empty captured Parquet range-GET trace from Stack R"
    );

    let report_m = {
        let res = (|| -> Result<StackReport> {
            stack_m.up()?;
            let cid = stack_m.objstore_container_id()?;
            let cgroup = CgroupPaths::for_container(&cid);
            runtime.block_on(run_stack_suite(
                "M (MinIO)",
                &stack_m,
                &cid,
                cgroup.as_ref(),
                &cfg_m_direct,
                &cfg_m_proxy,
                proxy_m_listener,
                "127.0.0.1:19000".parse()?,
                S3HealthPath::Minio,
                &target_queries,
                &mut captured_trace,
                false,
            ))
        })();
        let teardown = stack_m.down();
        let report = res?;
        teardown?;
        report
    };

    print_comparison_summary(&report_r, &report_m);
    Ok(())
}

#[derive(Clone, Copy, Debug, Default)]
struct ProcFaultStat {
    minflt: u64,
    majflt: u64,
}

impl ProcFaultStat {
    fn delta(&self, before: &Self) -> Self {
        Self {
            minflt: self.minflt.saturating_sub(before.minflt),
            majflt: self.majflt.saturating_sub(before.majflt),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct MemSnapshot {
    cgroup_current_bytes: Option<u64>,
    cgroup_anon_bytes: Option<u64>,
    cgroup_file_bytes: Option<u64>,
    rss_anon_bytes: Option<u64>,
    vm_rss_bytes: Option<u64>,
}

fn container_host_pid(container_id: &str) -> Option<u32> {
    let out = Command::new("docker")
        .args(["inspect", "--format", "{{.State.Pid}}", container_id])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let pid: u32 = String::from_utf8_lossy(&out.stdout).trim().parse().ok()?;
    (pid > 0).then_some(pid)
}

fn parse_proc_stat_faults(content: &str) -> Option<ProcFaultStat> {
    // `/proc/<pid>/stat` field 2 is `(comm)` which may contain spaces or parens,
    // so split after the last `')'`. Field 10 (`minflt`) is index 7 after `')'`,
    // and field 12 (`majflt`) is index 9.
    let (_, rest) = content.rsplit_once(')')?;
    let mut fields = rest.split_whitespace();
    let minflt = fields.nth(7)?.parse::<u64>().ok()?;
    let majflt = fields.nth(1)?.parse::<u64>().ok()?;
    Some(ProcFaultStat { minflt, majflt })
}

fn read_proc_faults(host_pid: u32) -> Option<ProcFaultStat> {
    let content = fs::read_to_string(format!("/proc/{host_pid}/stat")).ok()?;
    parse_proc_stat_faults(&content)
}

fn parse_proc_status_kib(content: &str, key: &str) -> Option<u64> {
    for line in content.lines() {
        let Some(rest) = line.strip_prefix(key) else {
            continue;
        };
        let kib = rest.split_whitespace().next()?.parse::<u64>().ok()?;
        return Some(kib.saturating_mul(1024));
    }
    None
}

fn read_mem_snapshot(cgroup: Option<&CgroupPaths>, host_pid: Option<u32>) -> MemSnapshot {
    let cg_mem = cgroup.and_then(CgroupPaths::read_mem_stat);
    let status_text =
        host_pid.and_then(|pid| fs::read_to_string(format!("/proc/{pid}/status")).ok());
    let rss_anon_bytes = status_text
        .as_deref()
        .and_then(|s| parse_proc_status_kib(s, "RssAnon:"));
    let vm_rss_bytes = status_text
        .as_deref()
        .and_then(|s| parse_proc_status_kib(s, "VmRSS:"));
    MemSnapshot {
        cgroup_current_bytes: cg_mem.map(|m| m.current_bytes),
        cgroup_anon_bytes: cg_mem.map(|m| m.anon_bytes),
        cgroup_file_bytes: cg_mem.map(|m| m.file_bytes),
        rss_anon_bytes,
        vm_rss_bytes,
    }
}

fn format_mib_opt(bytes: Option<u64>) -> String {
    bytes.map_or_else(|| "-".into(), |b| format!("{:.1}", b as f64 / 1048576.0))
}

#[derive(Clone, Debug)]
struct ProcIoDelta {
    rchar: u64,
    wchar: u64,
    syscr: u64,
    syscw: u64,
    read_bytes: u64,
    voluntary_cs: u64,
    nonvoluntary_cs: u64,
}

fn read_container_proc_io(container_id: &str) -> Option<ProcIoDelta> {
    let out = Command::new("docker")
        .args([
            "exec",
            container_id,
            "/bin/sh",
            "-c",
            "cat /proc/1/io 2>/dev/null; grep -E '^(voluntary|nonvoluntary)_ctxt_switches' /proc/1/status 2>/dev/null",
        ])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut s = ProcIoDelta {
        rchar: 0,
        wchar: 0,
        syscr: 0,
        syscw: 0,
        read_bytes: 0,
        voluntary_cs: 0,
        nonvoluntary_cs: 0,
    };
    for line in text.lines() {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let Ok(val) = v.trim().parse::<u64>() else {
            continue;
        };
        match k.trim() {
            "rchar" => s.rchar = val,
            "wchar" => s.wchar = val,
            "syscr" => s.syscr = val,
            "syscw" => s.syscw = val,
            "read_bytes" => s.read_bytes = val,
            "voluntary_ctxt_switches" => s.voluntary_cs = val,
            "nonvoluntary_ctxt_switches" => s.nonvoluntary_cs = val,
            _ => {}
        }
    }
    Some(s)
}

impl ProcIoDelta {
    fn delta(&self, before: &Self) -> Self {
        Self {
            rchar: self.rchar.saturating_sub(before.rchar),
            wchar: self.wchar.saturating_sub(before.wchar),
            syscr: self.syscr.saturating_sub(before.syscr),
            syscw: self.syscw.saturating_sub(before.syscw),
            read_bytes: self.read_bytes.saturating_sub(before.read_bytes),
            voluntary_cs: self.voluntary_cs.saturating_sub(before.voluntary_cs),
            nonvoluntary_cs: self.nonvoluntary_cs.saturating_sub(before.nonvoluntary_cs),
        }
    }
}

struct AbCellSpec {
    name: &'static str,
    kind: StackKind,
    cpus: f64,
    extra_env: &'static [(&'static str, &'static str)],
}

struct AbCellSummary {
    name: &'static str,
    cpus: f64,
    sum_exec_ms: f64,
    sum_cpu_ms: f64,
    sum_user_ms: f64,
    sum_sys_ms: f64,
    sum_throttled_ms: f64,
    proxy_ttfb_p50_ms: f64,
    proxy_total_p50_ms: f64,
    q8_direct_minflt: Option<u64>,
    q8_warm1_minflt: Option<u64>,
    q8_warm1_reqs: usize,
    q8_warm1_range_reqs: usize,
    sweep_4m_wall_ms: f64,
    sweep_4m_user_ms: f64,
    sweep_4m_sys_ms: f64,
    sweep_4m_minflt: Option<u64>,
    sweep_4m_proc_io: Option<ProcIoDelta>,
    mem_after_seed: MemSnapshot,
    mem_after_warm: MemSnapshot,
    mem_after_idle_60s: MemSnapshot,
    mem_after_sweep: MemSnapshot,
}

const T20_AB_CELLS: [AbCellSpec; 10] = [
    AbCellSpec {
        name: "R_baseline_0.75",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[],
    },
    AbCellSpec {
        name: "R_direct_read_copy",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("RUSTFS_OBJECT_MMAP_READ_METHOD", "direct_read_copy")],
    },
    AbCellSpec {
        name: "R_mmap_disabled",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("RUSTFS_OBJECT_MMAP_READ_ENABLE", "false")],
    },
    AbCellSpec {
        name: "R_buffer_analytics",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("RUSTFS_BUFFER_PROFILE", "DataAnalytics")],
    },
    AbCellSpec {
        name: "R_console_off",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("RUSTFS_CONSOLE_ENABLE", "false")],
    },
    AbCellSpec {
        name: "R_codec_streaming",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[
            ("RUSTFS_GET_CODEC_STREAMING_ROLLOUT", "on"),
            ("RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE", "true"),
        ],
    },
    AbCellSpec {
        name: "R_skip_bitrot_diag",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("RUSTFS_OBJECT_GET_SKIP_BITROT_VERIFY", "true")],
    },
    AbCellSpec {
        name: "R_fresh_2.00_cpu",
        kind: StackKind::R,
        cpus: RELAXED_CPUS,
        extra_env: &[],
    },
    AbCellSpec {
        name: "M_baseline_0.75",
        kind: StackKind::M,
        cpus: BASELINE_CPUS,
        extra_env: &[],
    },
    AbCellSpec {
        name: "M_fresh_2.00_cpu",
        kind: StackKind::M,
        cpus: RELAXED_CPUS,
        extra_env: &[],
    },
];

// T23: RustFS mimalloc purge_delay A/B matrix (10 primary cells + 2 noise-estimate repeats).
const T23_AB_CELLS: [AbCellSpec; 12] = [
    AbCellSpec {
        name: "R_baseline_0.75",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[],
    },
    AbCellSpec {
        name: "R_purge_10_0.75",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("MIMALLOC_PURGE_DELAY", "10")],
    },
    AbCellSpec {
        name: "R_purge_100_0.75",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("MIMALLOC_PURGE_DELAY", "100")],
    },
    AbCellSpec {
        name: "R_purge_1000_0.75",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("MIMALLOC_PURGE_DELAY", "1000")],
    },
    AbCellSpec {
        name: "R_purge_never_0.75",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("MIMALLOC_PURGE_DELAY", "-1")],
    },
    AbCellSpec {
        name: "R_purge_never_drc_0.75",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[
            ("MIMALLOC_PURGE_DELAY", "-1"),
            ("RUSTFS_OBJECT_MMAP_READ_METHOD", "direct_read_copy"),
        ],
    },
    AbCellSpec {
        name: "M_baseline_0.75",
        kind: StackKind::M,
        cpus: BASELINE_CPUS,
        extra_env: &[],
    },
    AbCellSpec {
        name: "R_fresh_2.00",
        kind: StackKind::R,
        cpus: RELAXED_CPUS,
        extra_env: &[],
    },
    AbCellSpec {
        name: "R_fresh_purge_never_2.00",
        kind: StackKind::R,
        cpus: RELAXED_CPUS,
        extra_env: &[("MIMALLOC_PURGE_DELAY", "-1")],
    },
    AbCellSpec {
        name: "M_fresh_2.00",
        kind: StackKind::M,
        cpus: RELAXED_CPUS,
        extra_env: &[],
    },
    AbCellSpec {
        name: "R_baseline_0.75_rep2",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[],
    },
    AbCellSpec {
        name: "R_purge_never_0.75_rep2",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("MIMALLOC_PURGE_DELAY", "-1")],
    },
];

// T24 Step 2: Idle memory timeline matrix (7 primary cells + 2 noise-estimate repeats, SF1 @ 0.75 CPU).
const T24_IDLE_CELLS: [AbCellSpec; 9] = [
    AbCellSpec {
        name: "R_purge_0",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[],
    },
    AbCellSpec {
        name: "R_purge_10",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("MIMALLOC_PURGE_DELAY", "10")],
    },
    AbCellSpec {
        name: "R_purge_100",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("MIMALLOC_PURGE_DELAY", "100")],
    },
    AbCellSpec {
        name: "R_purge_1000",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("MIMALLOC_PURGE_DELAY", "1000")],
    },
    AbCellSpec {
        name: "R_purge_1000_noreclaim",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[
            ("MIMALLOC_PURGE_DELAY", "1000"),
            ("RUSTFS_ALLOCATOR_RECLAIM_ENABLED", "false"),
        ],
    },
    AbCellSpec {
        name: "R_purge_0_noreclaim",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("RUSTFS_ALLOCATOR_RECLAIM_ENABLED", "false")],
    },
    AbCellSpec {
        name: "M_baseline",
        kind: StackKind::M,
        cpus: BASELINE_CPUS,
        extra_env: &[],
    },
    AbCellSpec {
        name: "R_purge_100_rep2",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("MIMALLOC_PURGE_DELAY", "100")],
    },
    AbCellSpec {
        name: "R_purge_1000_rep2",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[("MIMALLOC_PURGE_DELAY", "1000")],
    },
];

// T24 Step 3: 4 MiB x 30 single-stream range-GET fault & stage-summary attribution cells.
const T24_STAGE_CELLS: [AbCellSpec; 3] = [
    AbCellSpec {
        name: "R_stage_mmap_copy",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[
            ("RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_ENABLED", "true"),
            ("RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_SAMPLE_RATE", "1"),
            ("RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_INTERVAL_SECS", "5"),
        ],
    },
    AbCellSpec {
        name: "R_stage_direct_read_copy",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[
            ("RUSTFS_OBJECT_MMAP_READ_METHOD", "direct_read_copy"),
            ("RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_ENABLED", "true"),
            ("RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_SAMPLE_RATE", "1"),
            ("RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_INTERVAL_SECS", "5"),
        ],
    },
    AbCellSpec {
        name: "R_stage_purge_never",
        kind: StackKind::R,
        cpus: BASELINE_CPUS,
        extra_env: &[
            ("MIMALLOC_PURGE_DELAY", "-1"),
            ("RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_ENABLED", "true"),
            ("RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_SAMPLE_RATE", "1"),
            ("RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_INTERVAL_SECS", "5"),
        ],
    },
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct T24TimelineSample {
    elapsed_secs: u64,
    cgroup_anon_bytes: Option<u64>,
    rss_anon_bytes: Option<u64>,
    proc_minflt: Option<u64>,
}

#[derive(Clone, Debug)]
struct T24IdleCellResult {
    name: &'static str,
    post_seed: Vec<T24TimelineSample>,
    post_read: Vec<T24TimelineSample>,
    query_sum_exec_ms: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct GetStageSummaryRow {
    path: String,
    stage: String,
    object_class: String,
    size_bucket: String,
    sampled_count: u64,
    duration_ns: u64,
}

#[derive(Clone, Debug)]
struct T24StageCellResult {
    name: &'static str,
    sweep_wall_ms: f64,
    sweep_user_ms: f64,
    sweep_sys_ms: f64,
    sweep_io_rbytes: Option<u64>,
    sweep_minflt: Option<u64>,
    sweep_majflt: Option<u64>,
    summary_file_present: bool,
    has_fault_fields: bool,
    stage_rows: Vec<GetStageSummaryRow>,
    raw_summary_lines: Vec<String>,
}

#[test]
#[ignore = "requires Docker Compose, cgroup v2 (rdl-dev), and SF1 TPC-H reference answers"]
fn it_objstore_perf_ab() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let profile = BenchProfile::load(&repo.join("bench/profiles/local.toml"))
        .context("load bench/profiles/local.toml")?;
    let locked = LockedImages::load_from_project(&repo).context("load versions.lock")?;

    let suite = std::env::var("RDL_AB_SUITE").unwrap_or_else(|_| "all".to_owned());
    if suite == "t24" {
        return run_t24_suite(&repo, &profile, &locked);
    }
    let cells: Vec<&'static AbCellSpec> = match suite.as_str() {
        "t20" => T20_AB_CELLS.iter().collect(),
        "t23" => T23_AB_CELLS.iter().collect(),
        "all" => T20_AB_CELLS.iter().chain(T23_AB_CELLS.iter()).collect(),
        other => anyhow::bail!("unknown RDL_AB_SUITE={other:?} (expected t20, t23, t24, or all)"),
    };

    // Prepare all stack configs on the single main thread before creating the Tokio runtime.
    let mut prepared = Vec::with_capacity(cells.len());
    for cell in &cells {
        let stack = PerfStack::new(
            &repo,
            &profile,
            &locked,
            cell.kind,
            cell.extra_env,
            Some(cell.cpus),
        )?;
        let proxy_listener = StdTcpListener::bind("127.0.0.1:0")?;
        proxy_listener.set_nonblocking(true)?;
        let proxy_url = format!("http://{}", proxy_listener.local_addr()?);
        let cfg_direct = stack.load_config(&[])?;
        let cfg_proxy = stack.load_config(&[("RDL_S3_ENDPOINT", &proxy_url)])?;
        prepared.push((*cell, stack, proxy_listener, cfg_direct, cfg_proxy));
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let target_queries = runtime.block_on(load_target_queries(&repo))?;

    println!("================================================================");
    println!(
        "Object-Store A/B Matrix (suite={suite}, cells={})",
        prepared.len()
    );
    println!("================================================================\n");

    let mut summaries = Vec::with_capacity(prepared.len());
    for (cell, mut stack, proxy_listener, cfg_direct, cfg_proxy) in prepared {
        let upstream: SocketAddr = match cell.kind {
            StackKind::R => "127.0.0.1:9000".parse()?,
            StackKind::M => "127.0.0.1:19000".parse()?,
            StackKind::J => anyhow::bail!("unsupported stack J"),
        };
        let health = match cell.kind {
            StackKind::R => S3HealthPath::RustFs,
            StackKind::M => S3HealthPath::Minio,
            StackKind::J => anyhow::bail!("unsupported stack J"),
        };

        let cell_res = (|| -> Result<AbCellSummary> {
            stack.up()?;
            let cid = stack.objstore_container_id()?;
            let cgroup = CgroupPaths::for_container(&cid);
            let host_pid = container_host_pid(&cid);
            runtime.block_on(async {
                println!(
                    "--- Cell: {} (cpus={:.2}, env={:?}, cpu.max={:?}, pid={:?}) ---",
                    cell.name,
                    cell.cpus,
                    cell.extra_env,
                    cgroup.as_ref().and_then(CgroupPaths::read_cpu_max),
                    host_pid
                );
                rdl_init::step_buckets_with_health(&cfg_direct, &health).await?;
                rdl_init::step_bootstrap(&cfg_direct).await?;
                rdl_init::step_warehouse(&cfg_direct).await?;
                rdl_init::step_namespace(&cfg_direct).await?;
                let _ = rdl_loader::write_tpch(
                    &cfg_direct,
                    Scale::Sf1,
                    &cfg_direct.namespace,
                    WriteOptions::default(),
                )
                .await?;
                let inventory = collect_table_inventory(&cfg_direct).await?;
                let mem_after_seed = read_mem_snapshot(cgroup.as_ref(), host_pid);

                // 1. Direct 8-query measurement (1 cold + 3 warm) + minflt delta.
                let faults_q8_before = host_pid.and_then(read_proc_faults);
                let rows =
                    run_direct_queries(&cfg_direct, cgroup.as_ref(), &target_queries).await?;
                let faults_q8_after = host_pid.and_then(read_proc_faults);
                let q8_direct_minflt = match (faults_q8_before, faults_q8_after) {
                    (Some(a), Some(b)) => Some(b.delta(&a).minflt),
                    _ => None,
                };
                print_query_table(cell.name, &rows);
                let sum_exec_ms: f64 = rows.iter().map(|r| r.warm_exec_median_ms).sum();
                let sum_cpu_ms: f64 = rows.iter().filter_map(|r| r.warm_cpu_median_ms).sum();
                let sum_user_ms: f64 = rows.iter().filter_map(|r| r.warm_user_median_ms).sum();
                let sum_sys_ms: f64 = rows.iter().filter_map(|r| r.warm_sys_median_ms).sum();
                let sum_throttled_ms: f64 =
                    rows.iter().filter_map(|r| r.warm_throttled_median_ms).sum();

                let mem_after_warm = read_mem_snapshot(cgroup.as_ref(), host_pid);
                println!(
                    "  Memory after seed: cgroup_anon={} MiB, RssAnon={} MiB, cgroup_total={} MiB, file={} MiB",
                    format_mib_opt(mem_after_seed.cgroup_anon_bytes),
                    format_mib_opt(mem_after_seed.rss_anon_bytes),
                    format_mib_opt(mem_after_seed.cgroup_current_bytes),
                    format_mib_opt(mem_after_seed.cgroup_file_bytes),
                );
                println!(
                    "  Memory after warm: cgroup_anon={} MiB, RssAnon={} MiB, cgroup_total={} MiB, file={} MiB",
                    format_mib_opt(mem_after_warm.cgroup_anon_bytes),
                    format_mib_opt(mem_after_warm.rss_anon_bytes),
                    format_mib_opt(mem_after_warm.cgroup_current_bytes),
                    format_mib_opt(mem_after_warm.cgroup_file_bytes),
                );

                // Wait 60s idle after warm queries to measure memory retention / reclaim.
                for elapsed in [20u64, 40, AB_POST_WARM_IDLE_SECS] {
                    tokio::time::sleep(Duration::from_secs(20)).await;
                    let snap = read_mem_snapshot(cgroup.as_ref(), host_pid);
                    println!(
                        "  Memory idle +{elapsed}s: cgroup_anon={} MiB, RssAnon={} MiB, VmRSS={} MiB",
                        format_mib_opt(snap.cgroup_anon_bytes),
                        format_mib_opt(snap.rss_anon_bytes),
                        format_mib_opt(snap.vm_rss_bytes),
                    );
                }
                let mem_after_idle_60s = read_mem_snapshot(cgroup.as_ref(), host_pid);

                // 2. Proxy warm-round TTFB & Total latency + exact 1-warm-pass minflt delta.
                let proxy = start_keepalive_timing_proxy(proxy_listener, upstream)?;
                let ctx_proxy = connect_with_partitions(&cfg_proxy, TARGET_PARTITIONS).await?;
                for (q, sql, expected) in &target_queries {
                    let res =
                        tokio::time::timeout(QUERY_TIMEOUT, rdl_sql::run_query(&ctx_proxy, sql))
                            .await??;
                    let actual = from_arrow_batches(&res.batches)?;
                    ensure!(matches!(
                        compare_results(expected, &actual, q.order),
                        QueryStatus::Match
                    ));
                }
                proxy.clear();
                let faults_warm1_before = host_pid.and_then(read_proc_faults);
                for (q, sql, expected) in &target_queries {
                    proxy.set_tag(q.name);
                    let res =
                        tokio::time::timeout(QUERY_TIMEOUT, rdl_sql::run_query(&ctx_proxy, sql))
                            .await??;
                    let actual = from_arrow_batches(&res.batches)?;
                    ensure!(matches!(
                        compare_results(expected, &actual, q.order),
                        QueryStatus::Match
                    ));
                }
                let faults_warm1_after = host_pid.and_then(read_proc_faults);
                let q8_warm1_minflt = match (faults_warm1_before, faults_warm1_after) {
                    (Some(a), Some(b)) => Some(b.delta(&a).minflt),
                    _ => None,
                };
                let recs = proxy.take();
                let q8_warm1_reqs = recs.len();
                let mut ttfbs: Vec<f64> = recs
                    .iter()
                    .filter(|r| r.method == "GET" && r.range.is_some())
                    .map(|r| r.ttfb_us as f64 / 1000.0)
                    .collect();
                let q8_warm1_range_reqs = ttfbs.len();
                let mut totals: Vec<f64> = recs
                    .iter()
                    .filter(|r| r.method == "GET" && r.range.is_some())
                    .map(|r| r.total_us as f64 / 1000.0)
                    .collect();
                ttfbs.sort_by(f64::total_cmp);
                totals.sort_by(f64::total_cmp);
                let proxy_ttfb_p50_ms = percentile_sorted(&ttfbs, 0.50);
                let proxy_total_p50_ms = percentile_sorted(&totals, 0.50);
                println!(
                    "  8q minflt: direct(1c+3w)={:?}, warm1={:?} (reqs={}, range_reqs={}, per_req={:.1}, per_range={:.1})",
                    q8_direct_minflt,
                    q8_warm1_minflt,
                    q8_warm1_reqs,
                    q8_warm1_range_reqs,
                    q8_warm1_minflt.unwrap_or(0) as f64 / q8_warm1_reqs.max(1) as f64,
                    q8_warm1_minflt.unwrap_or(0) as f64 / q8_warm1_range_reqs.max(1) as f64,
                );

                // 3. 30x 4 MiB single-stream sweep with minflt + /proc/1/io delta.
                let fio = inventory
                    .file_ios
                    .get("lineitem")
                    .context("missing lineitem FileIO")?
                    .clone();
                let (s3_path, file_size) = inventory
                    .by_table
                    .get("lineitem")
                    .and_then(|m| m.values().max_by_key(|(_, sz)| *sz))
                    .context("missing lineitem parquet file")?
                    .clone();
                let len = 4 * 1024 * 1024u64;
                let usable = file_size.saturating_sub(len).max(1);
                let tasks: Vec<_> = (0..30usize)
                    .map(|i| {
                        let off = ((i as u64) * 1_048_573) % usable;
                        (fio.clone(), s3_path.clone(), off..(off + len))
                    })
                    .collect();
                let proc_before = read_container_proc_io(&cid);
                let faults_sweep_before = host_pid.and_then(read_proc_faults);
                let sweep = run_range_tasks(
                    &format!("{} 4MiB", cell.name),
                    tasks,
                    cgroup.as_ref(),
                    cell.cpus,
                    1,
                )
                .await?;
                let faults_sweep_after = host_pid.and_then(read_proc_faults);
                let proc_after = read_container_proc_io(&cid);
                let mem_after_sweep = read_mem_snapshot(cgroup.as_ref(), host_pid);
                let sweep_4m_minflt = match (faults_sweep_before, faults_sweep_after) {
                    (Some(a), Some(b)) => Some(b.delta(&a).minflt),
                    _ => None,
                };
                let sweep_4m_proc_io = match (proc_before, proc_after) {
                    (Some(a), Some(b)) => Some(b.delta(&a)),
                    _ => None,
                };
                if let Some(ref pio) = sweep_4m_proc_io {
                    println!(
                        "  4MiB x30 /proc/1/io: rchar={:.1}MiB, wchar={:.1}MiB, syscr={}, syscw={}, disk_rbytes={:.1}MiB, vol_cs={}, nonvol_cs={}",
                        pio.rchar as f64 / 1048576.0,
                        pio.wchar as f64 / 1048576.0,
                        pio.syscr,
                        pio.syscw,
                        pio.read_bytes as f64 / 1048576.0,
                        pio.voluntary_cs,
                        pio.nonvoluntary_cs,
                    );
                }
                let sweep_4m_user_ms = sweep.cpu.map_or(0.0, |c| c.user_usec as f64 / 1000.0);
                let sweep_4m_sys_ms = sweep.cpu.map_or(0.0, |c| c.system_usec as f64 / 1000.0);
                println!(
                    "  4MiB x30 wall={:.1}ms, user={:.1}ms, sys={:.1}ms, minflt={:?} ({:.1}/req), post_sweep_anon={} MiB, RssAnon={} MiB",
                    sweep.wall_ms,
                    sweep_4m_user_ms,
                    sweep_4m_sys_ms,
                    sweep_4m_minflt,
                    sweep_4m_minflt.unwrap_or(0) as f64 / 30.0,
                    format_mib_opt(mem_after_sweep.cgroup_anon_bytes),
                    format_mib_opt(mem_after_sweep.rss_anon_bytes),
                );

                Ok(AbCellSummary {
                    name: cell.name,
                    cpus: cell.cpus,
                    sum_exec_ms,
                    sum_cpu_ms,
                    sum_user_ms,
                    sum_sys_ms,
                    sum_throttled_ms,
                    proxy_ttfb_p50_ms,
                    proxy_total_p50_ms,
                    q8_direct_minflt,
                    q8_warm1_minflt,
                    q8_warm1_reqs,
                    q8_warm1_range_reqs,
                    sweep_4m_wall_ms: sweep.wall_ms,
                    sweep_4m_user_ms,
                    sweep_4m_sys_ms,
                    sweep_4m_minflt,
                    sweep_4m_proc_io,
                    mem_after_seed,
                    mem_after_warm,
                    mem_after_idle_60s,
                    mem_after_sweep,
                })
            })
        })();
        let teardown = stack.down();
        let summary = cell_res?;
        teardown?;
        summaries.push(summary);
    }

    println!("\n================================================================");
    println!("A/B MATRIX SUMMARY — PERFORMANCE & CPU (suite={suite})");
    println!("================================================================");
    println!(
        "| Cell | CPUs | 8q Exec Sum (ms) | Obj CPU (ms) | User/Sys (ms) | Throttled (ms) | GET TTFB p50 (ms) | GET Total p50 (ms) | 4MiB x30 Wall (ms) | 4MiB User/Sys (ms) | 4MiB syscr/syscw | 4MiB vol_cs |"
    );
    println!("| --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | --- | --- | ---: |");
    for s in &summaries {
        let (sys_io_s, vcs_s) = match &s.sweep_4m_proc_io {
            Some(p) => (
                format!("{}/{}", p.syscr, p.syscw),
                format!("{}", p.voluntary_cs),
            ),
            None => ("-".into(), "-".into()),
        };
        println!(
            "| {} | {:.2} | {:.1} | {:.1} | {:.1}/{:.1} | {:.1} | {:.2} | {:.2} | {:.1} | {:.1}/{:.1} | {} | {} |",
            s.name,
            s.cpus,
            s.sum_exec_ms,
            s.sum_cpu_ms,
            s.sum_user_ms,
            s.sum_sys_ms,
            s.sum_throttled_ms,
            s.proxy_ttfb_p50_ms,
            s.proxy_total_p50_ms,
            s.sweep_4m_wall_ms,
            s.sweep_4m_user_ms,
            s.sweep_4m_sys_ms,
            sys_io_s,
            vcs_s,
        );
    }

    println!("\n================================================================");
    println!("A/B MATRIX SUMMARY — MINOR PAGE FAULTS & MEMORY (suite={suite})");
    println!("================================================================");
    println!(
        "| Cell | 8q Direct minflt (1c+3w) | 8q Warm1 minflt (per req / per range) | 4MiB x30 minflt (/req) | Seed anon/RssAnon (MiB) | Warm anon/RssAnon (MiB) | Idle+60s anon/RssAnon (MiB) | PostSweep anon/RssAnon (MiB) |"
    );
    println!("| --- | ---: | --- | --- | --- | --- | --- | --- |");
    for s in &summaries {
        let q8_dir_s = s
            .q8_direct_minflt
            .map_or_else(|| "-".into(), |v| v.to_string());
        let q8_w1_s = s.q8_warm1_minflt.map_or_else(
            || "-".into(),
            |v| {
                format!(
                    "{v} ({:.1} / {:.1})",
                    v as f64 / s.q8_warm1_reqs.max(1) as f64,
                    v as f64 / s.q8_warm1_range_reqs.max(1) as f64,
                )
            },
        );
        let sw_mf_s = s
            .sweep_4m_minflt
            .map_or_else(|| "-".into(), |v| format!("{v} ({:.1})", v as f64 / 30.0));
        println!(
            "| {} | {} | {} | {} | {}/{} | {}/{} | {}/{} | {}/{} |",
            s.name,
            q8_dir_s,
            q8_w1_s,
            sw_mf_s,
            format_mib_opt(s.mem_after_seed.cgroup_anon_bytes),
            format_mib_opt(s.mem_after_seed.rss_anon_bytes),
            format_mib_opt(s.mem_after_warm.cgroup_anon_bytes),
            format_mib_opt(s.mem_after_warm.rss_anon_bytes),
            format_mib_opt(s.mem_after_idle_60s.cgroup_anon_bytes),
            format_mib_opt(s.mem_after_idle_60s.rss_anon_bytes),
            format_mib_opt(s.mem_after_sweep.cgroup_anon_bytes),
            format_mib_opt(s.mem_after_sweep.rss_anon_bytes),
        );
    }
    Ok(())
}

fn run_t24_suite(repo: &Path, profile: &BenchProfile, locked: &LockedImages) -> Result<()> {
    let suite_t0 = Instant::now();

    // Prepare all PerfStack configs on the single main thread before creating the Tokio runtime.
    let mut prepared_idle = Vec::with_capacity(T24_IDLE_CELLS.len());
    for cell in &T24_IDLE_CELLS {
        let stack = PerfStack::new(
            repo,
            profile,
            locked,
            cell.kind,
            cell.extra_env,
            Some(cell.cpus),
        )?;
        let cfg_direct = stack.load_config(&[])?;
        prepared_idle.push((cell, stack, cfg_direct));
    }

    let mut prepared_stage = Vec::with_capacity(T24_STAGE_CELLS.len());
    for cell in &T24_STAGE_CELLS {
        let stack = PerfStack::new_with_tmpfs(
            repo,
            profile,
            locked,
            cell.kind,
            cell.extra_env,
            Some(cell.cpus),
            Some(T24_STAGE_SUMMARY_TMPFS),
        )?;
        let cfg_direct = stack.load_config(&[])?;
        prepared_stage.push((cell, stack, cfg_direct));
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let target_queries = runtime.block_on(load_target_queries(repo))?;

    println!("================================================================");
    println!(
        "T24 Suite: Idle Memory Reclaim ({} cells, {}s x2) + Stage Fault Attribution ({} cells)",
        prepared_idle.len(),
        T24_IDLE_DURATION_SECS,
        prepared_stage.len(),
    );
    println!("================================================================\n");

    // ---------- Step 2: Idle Memory Timelines ----------
    let mut idle_results = Vec::with_capacity(prepared_idle.len());
    for (cell, mut stack, cfg_direct) in prepared_idle {
        let health = match cell.kind {
            StackKind::R => S3HealthPath::RustFs,
            StackKind::M => S3HealthPath::Minio,
            StackKind::J => anyhow::bail!("unsupported stack J"),
        };

        let cell_res = (|| -> Result<T24IdleCellResult> {
            stack.up()?;
            let cid = stack.objstore_container_id()?;
            let cgroup = CgroupPaths::for_container(&cid);
            let host_pid = container_host_pid(&cid);
            runtime.block_on(async {
                println!(
                    "--- T24 Step 2 Cell: {} (cpus={:.2}, env={:?}, cpu.max={:?}, pid={:?}) ---",
                    cell.name,
                    cell.cpus,
                    cell.extra_env,
                    cgroup.as_ref().and_then(CgroupPaths::read_cpu_max),
                    host_pid
                );
                rdl_init::step_buckets_with_health(&cfg_direct, &health).await?;
                rdl_init::step_bootstrap(&cfg_direct).await?;
                rdl_init::step_warehouse(&cfg_direct).await?;
                rdl_init::step_namespace(&cfg_direct).await?;
                let _ = rdl_loader::write_tpch(
                    &cfg_direct,
                    Scale::Sf1,
                    &cfg_direct.namespace,
                    WriteOptions::default(),
                )
                .await?;

                let post_seed = sample_idle_timeline(
                    cell.name,
                    "post_seed",
                    cgroup.as_ref(),
                    host_pid,
                    T24_IDLE_DURATION_SECS,
                    T24_IDLE_SAMPLE_INTERVAL_SECS,
                )
                .await;

                let rows =
                    run_direct_queries(&cfg_direct, cgroup.as_ref(), &target_queries).await?;
                print_query_table(cell.name, &rows);
                let query_sum_exec_ms: f64 = rows.iter().map(|r| r.warm_exec_median_ms).sum();

                let post_read = sample_idle_timeline(
                    cell.name,
                    "post_read",
                    cgroup.as_ref(),
                    host_pid,
                    T24_IDLE_DURATION_SECS,
                    T24_IDLE_SAMPLE_INTERVAL_SECS,
                )
                .await;

                Ok(T24IdleCellResult {
                    name: cell.name,
                    post_seed,
                    post_read,
                    query_sum_exec_ms,
                })
            })
        })();
        let teardown = stack.down();
        let res = cell_res?;
        teardown?;
        idle_results.push(res);
    }

    // ---------- Step 3: Stage Fault Attribution (4 MiB x 30) ----------
    let mut stage_results = Vec::with_capacity(prepared_stage.len());
    for (cell, mut stack, cfg_direct) in prepared_stage {
        let cell_res = (|| -> Result<T24StageCellResult> {
            stack.up()?;
            let cid = stack.objstore_container_id()?;
            let cgroup = CgroupPaths::for_container(&cid);
            let host_pid = container_host_pid(&cid);
            runtime.block_on(async {
                println!(
                    "--- T24 Step 3 Cell: {} (cpus={:.2}, env={:?}, cpu.max={:?}, pid={:?}) ---",
                    cell.name,
                    cell.cpus,
                    cell.extra_env,
                    cgroup.as_ref().and_then(CgroupPaths::read_cpu_max),
                    host_pid
                );
                rdl_init::step_buckets_with_health(&cfg_direct, &S3HealthPath::RustFs).await?;
                rdl_init::step_bootstrap(&cfg_direct).await?;
                rdl_init::step_warehouse(&cfg_direct).await?;
                rdl_init::step_namespace(&cfg_direct).await?;
                let _ = rdl_loader::write_tpch(
                    &cfg_direct,
                    Scale::Sf1,
                    &cfg_direct.namespace,
                    WriteOptions::default(),
                )
                .await?;
                let inventory = collect_table_inventory(&cfg_direct).await?;

                // Wait one flush interval so seed/inventory stage observations flush before sweep.
                tokio::time::sleep(Duration::from_secs(T24_STAGE_FLUSH_WAIT_SECS)).await;
                let before_lines = read_container_stage_summary_lines(&cid)
                    .map_or(0, |lines| lines.len());

                let fio = inventory
                    .file_ios
                    .get("lineitem")
                    .context("missing lineitem FileIO")?
                    .clone();
                let (s3_path, file_size) = inventory
                    .by_table
                    .get("lineitem")
                    .and_then(|m| m.values().max_by_key(|(_, sz)| *sz))
                    .context("missing lineitem parquet file")?
                    .clone();
                let len = 4 * 1024 * 1024u64;
                let usable = file_size.saturating_sub(len).max(1);
                let tasks: Vec<_> = (0..30usize)
                    .map(|i| {
                        let off = ((i as u64) * 1_048_573) % usable;
                        (fio.clone(), s3_path.clone(), off..(off + len))
                    })
                    .collect();

                let faults_before = host_pid.and_then(read_proc_faults);
                let sweep = run_range_tasks(
                    &format!("{} 4MiB", cell.name),
                    tasks,
                    cgroup.as_ref(),
                    cell.cpus,
                    1,
                )
                .await?;
                let faults_after = host_pid.and_then(read_proc_faults);

                // Wait for the periodic stage summary writer to flush post-sweep rows.
                tokio::time::sleep(Duration::from_secs(T24_STAGE_FLUSH_WAIT_SECS)).await;
                let after_lines_opt = read_container_stage_summary_lines(&cid);
                let summary_file_present = after_lines_opt.is_some();
                let new_lines: Vec<String> = after_lines_opt
                    .map(|lines| {
                        lines
                            .into_iter()
                            .skip(before_lines)
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                let joined = new_lines.join("\n");
                let stage_rows = parse_get_stage_summary_log(&joined);
                let has_fault_fields = summary_has_fault_fields(&joined);

                let (sweep_minflt, sweep_majflt) = match (faults_before, faults_after) {
                    (Some(a), Some(b)) => {
                        let d = b.delta(&a);
                        (Some(d.minflt), Some(d.majflt))
                    }
                    _ => (None, None),
                };
                let sweep_user_ms = sweep.cpu.map_or(0.0, |c| c.user_usec as f64 / 1000.0);
                let sweep_sys_ms = sweep.cpu.map_or(0.0, |c| c.system_usec as f64 / 1000.0);
                let sweep_io_rbytes = sweep.io.map(|io| io.rbytes);

                println!(
                    "  {} 4MiB x30: wall={:.1}ms, user={:.1}ms, sys={:.1}ms, io_rbytes={} MiB, minflt={:?} ({:.1}/req), majflt={:?}, summary_file={}, new_lines={}, fault_fields={}",
                    cell.name,
                    sweep.wall_ms,
                    sweep_user_ms,
                    sweep_sys_ms,
                    format_mib_opt(sweep_io_rbytes),
                    sweep_minflt,
                    sweep_minflt.unwrap_or(0) as f64 / 30.0,
                    sweep_majflt,
                    summary_file_present,
                    new_lines.len(),
                    has_fault_fields,
                );

                Ok(T24StageCellResult {
                    name: cell.name,
                    sweep_wall_ms: sweep.wall_ms,
                    sweep_user_ms,
                    sweep_sys_ms,
                    sweep_io_rbytes,
                    sweep_minflt,
                    sweep_majflt,
                    summary_file_present,
                    has_fault_fields,
                    stage_rows,
                    raw_summary_lines: new_lines,
                })
            })
        })();
        let teardown = stack.down();
        let res = cell_res?;
        teardown?;
        stage_results.push(res);
    }

    print_t24_idle_summary(&idle_results);
    print_t24_stage_summary(&stage_results);
    println!(
        "\nT24 Suite total wall time: {:.1}s ({:.1} min)",
        suite_t0.elapsed().as_secs_f64(),
        suite_t0.elapsed().as_secs_f64() / 60.0,
    );
    Ok(())
}

async fn sample_idle_timeline(
    cell_name: &str,
    phase: &str,
    cgroup: Option<&CgroupPaths>,
    host_pid: Option<u32>,
    duration_secs: u64,
    interval_secs: u64,
) -> Vec<T24TimelineSample> {
    let steps = duration_secs / interval_secs;
    let mut out = Vec::with_capacity((steps + 1) as usize);
    let anchor = tokio::time::Instant::now();
    for step in 0..=steps {
        let elapsed = step * interval_secs;
        if step > 0 {
            tokio::time::sleep_until(anchor + Duration::from_secs(elapsed)).await;
        }
        let mem = read_mem_snapshot(cgroup, host_pid);
        let faults = host_pid.and_then(read_proc_faults);
        let sample = T24TimelineSample {
            elapsed_secs: elapsed,
            cgroup_anon_bytes: mem.cgroup_anon_bytes,
            rss_anon_bytes: mem.rss_anon_bytes,
            proc_minflt: faults.map(|f| f.minflt),
        };
        println!(
            "  [{cell_name} {phase} +{elapsed:>3}s] anon={} MiB, RssAnon={} MiB, minflt={}",
            format_mib_opt(sample.cgroup_anon_bytes),
            format_mib_opt(sample.rss_anon_bytes),
            sample
                .proc_minflt
                .map_or_else(|| "-".into(), |v| v.to_string()),
        );
        out.push(sample);
    }
    out
}

fn find_reclaim_time_secs(
    cell_timeline: &[T24TimelineSample],
    baseline_timeline: &[T24TimelineSample],
    tolerance_bytes: u64,
) -> Option<u64> {
    for sample in cell_timeline {
        let Some(cell_anon) = sample.cgroup_anon_bytes else {
            continue;
        };
        let Some(base_anon) = baseline_timeline
            .iter()
            .find(|b| b.elapsed_secs == sample.elapsed_secs)
            .and_then(|b| b.cgroup_anon_bytes)
        else {
            continue;
        };
        if cell_anon <= base_anon.saturating_add(tolerance_bytes) {
            return Some(sample.elapsed_secs);
        }
    }
    None
}

fn read_container_stage_summary_lines(container_id: &str) -> Option<Vec<String>> {
    let out = Command::new("docker")
        .args(["exec", container_id, "cat", T24_STAGE_SUMMARY_PATH])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    Some(
        text.lines()
            .filter(|l| !l.trim().is_empty())
            .map(str::to_owned)
            .collect(),
    )
}

fn parse_get_stage_summary_log(content: &str) -> Vec<GetStageSummaryRow> {
    let mut agg: BTreeMap<(String, String, String, String), (u64, u64)> = BTreeMap::new();
    for line in content.lines() {
        for field in line.split('\t') {
            let Some(stages) = field.strip_prefix("stages=") else {
                continue;
            };
            for entry in stages.split(';') {
                if entry.trim().is_empty() {
                    continue;
                }
                let mut parts = entry.split('|');
                let (
                    Some(path),
                    Some(stage),
                    Some(object_class),
                    Some(size_bucket),
                    Some(cnt_s),
                    Some(dur_s),
                ) = (
                    parts.next(),
                    parts.next(),
                    parts.next(),
                    parts.next(),
                    parts.next(),
                    parts.next(),
                )
                else {
                    continue;
                };
                let (Ok(cnt), Ok(dur)) = (cnt_s.parse::<u64>(), dur_s.parse::<u64>()) else {
                    continue;
                };
                let slot = agg
                    .entry((
                        path.to_owned(),
                        stage.to_owned(),
                        object_class.to_owned(),
                        size_bucket.to_owned(),
                    ))
                    .or_insert((0, 0));
                slot.0 = slot.0.saturating_add(cnt);
                slot.1 = slot.1.saturating_add(dur);
            }
        }
    }
    agg.into_iter()
        .map(
            |((path, stage, object_class, size_bucket), (sampled_count, duration_ns))| {
                GetStageSummaryRow {
                    path,
                    stage,
                    object_class,
                    size_bucket,
                    sampled_count,
                    duration_ns,
                }
            },
        )
        .collect()
}

fn summary_has_fault_fields(content: &str) -> bool {
    let lower = content.to_ascii_lowercase();
    lower.contains("fault") || lower.contains("minflt") || lower.contains("majflt")
}

fn print_t24_idle_summary(results: &[T24IdleCellResult]) {
    let baseline = results.iter().find(|r| r.name == "R_purge_0");

    println!("\n================================================================");
    println!("T24 STEP 2 SUMMARY — IDLE MEMORY RECLAIM OVERVIEW");
    println!("================================================================");
    println!(
        "| Cell | 8q Exec Sum (ms) | Seed +0s anon (MiB) | Seed Reclaim Time (<=R_purge_0+5MiB) | Seed +180s anon/RssAnon (MiB) | Read +0s anon (MiB) | Read Reclaim Time (<=R_purge_0+5MiB) | Read +180s anon/RssAnon (MiB) |"
    );
    println!("| --- | ---: | ---: | ---: | --- | ---: | ---: | --- |");
    for r in results {
        let seed_0 = r.post_seed.first().and_then(|s| s.cgroup_anon_bytes);
        let seed_180 = r.post_seed.last();
        let read_0 = r.post_read.first().and_then(|s| s.cgroup_anon_bytes);
        let read_180 = r.post_read.last();
        let seed_rec = baseline.and_then(|b| {
            find_reclaim_time_secs(&r.post_seed, &b.post_seed, T24_RECLAIM_TOLERANCE_BYTES)
        });
        let read_rec = baseline.and_then(|b| {
            find_reclaim_time_secs(&r.post_read, &b.post_read, T24_RECLAIM_TOLERANCE_BYTES)
        });
        let fmt_rec =
            |v: Option<u64>| v.map_or_else(|| "未回落 (>180s)".into(), |s| format!("{s}s"));
        println!(
            "| {} | {:.1} | {} | {} | {}/{} | {} | {} | {}/{} |",
            r.name,
            r.query_sum_exec_ms,
            format_mib_opt(seed_0),
            fmt_rec(seed_rec),
            format_mib_opt(seed_180.and_then(|s| s.cgroup_anon_bytes)),
            format_mib_opt(seed_180.and_then(|s| s.rss_anon_bytes)),
            format_mib_opt(read_0),
            fmt_rec(read_rec),
            format_mib_opt(read_180.and_then(|s| s.cgroup_anon_bytes)),
            format_mib_opt(read_180.and_then(|s| s.rss_anon_bytes)),
        );
    }

    for (phase_title, getter) in [
        (
            "POST-SEED IDLE TIMELINE (anon MiB / RssAnon MiB / cum minflt)",
            (|r: &T24IdleCellResult| r.post_seed.as_slice())
                as fn(&T24IdleCellResult) -> &[T24TimelineSample],
        ),
        (
            "POST-READ IDLE TIMELINE (anon MiB / RssAnon MiB / cum minflt)",
            (|r: &T24IdleCellResult| r.post_read.as_slice())
                as fn(&T24IdleCellResult) -> &[T24TimelineSample],
        ),
    ] {
        println!("\n### T24 {phase_title}");
        let mut header = String::from("| t(s) |");
        let mut sep = String::from("| ---: |");
        for r in results {
            header.push_str(&format!(" {} |", r.name));
            sep.push_str(" --- |");
        }
        println!("{header}");
        println!("{sep}");
        let sample_count = results.first().map_or(0, |r| getter(r).len());
        for idx in 0..sample_count {
            let t = results
                .first()
                .and_then(|r| getter(r).get(idx))
                .map_or(0, |s| s.elapsed_secs);
            let mut row = format!("| {t} |");
            for r in results {
                if let Some(s) = getter(r).get(idx) {
                    row.push_str(&format!(
                        " {}/{}/{} |",
                        format_mib_opt(s.cgroup_anon_bytes),
                        format_mib_opt(s.rss_anon_bytes),
                        s.proc_minflt.map_or_else(|| "-".into(), |v| v.to_string()),
                    ));
                } else {
                    row.push_str(" - |");
                }
            }
            println!("{row}");
        }
    }
}

fn print_t24_stage_summary(results: &[T24StageCellResult]) {
    println!("\n================================================================");
    println!("T24 STEP 3 SUMMARY — 4 MiB x 30 FAULT & STAGE ATTRIBUTION");
    println!("================================================================");
    println!(
        "| Cell | Wall (ms) | User/Sys (ms) | IO rbytes (MiB) | Total minflt (/req) | majflt | Stage Summary File | Has Fault Fields |"
    );
    println!("| --- | ---: | --- | ---: | ---: | ---: | --- | --- |");
    for r in results {
        let mf_s = r
            .sweep_minflt
            .map_or_else(|| "-".into(), |v| format!("{v} ({:.1})", v as f64 / 30.0));
        let maj_s = r.sweep_majflt.map_or_else(|| "-".into(), |v| v.to_string());
        println!(
            "| {} | {:.1} | {:.1}/{:.1} | {} | {} | {} | {} ({} lines) | {} |",
            r.name,
            r.sweep_wall_ms,
            r.sweep_user_ms,
            r.sweep_sys_ms,
            format_mib_opt(r.sweep_io_rbytes),
            mf_s,
            maj_s,
            r.summary_file_present,
            r.raw_summary_lines.len(),
            r.has_fault_fields,
        );
    }

    for r in results {
        println!(
            "\n#### Stage Summary Rows: {} (duration-only; page-fault counters not exported to local summary)",
            r.name
        );
        if r.stage_rows.is_empty() {
            println!("  (no stage summary rows captured)");
            continue;
        }
        println!(
            "| Path | Stage | Object Class | Size Bucket | Sampled Count | Total Duration (ms) | Avg (ms/sample) |"
        );
        println!("| --- | --- | --- | --- | ---: | ---: | ---: |");
        for row in &r.stage_rows {
            let total_ms = row.duration_ns as f64 / 1_000_000.0;
            let avg_ms = total_ms / row.sampled_count.max(1) as f64;
            println!(
                "| {} | {} | {} | {} | {} | {:.3} | {:.3} |",
                row.path,
                row.stage,
                row.object_class,
                row.size_bucket,
                row.sampled_count,
                total_ms,
                avg_ms,
            );
        }
    }
}

#[test]
fn parse_proc_parsers_handle_linux_stat_and_status() {
    let stat = "12345 (rustfs worker) S 1 1 1 0 -1 4194560 8890 0 3 0 12 8 0 0 20 0 13 0";
    let faults = parse_proc_stat_faults(stat).expect("parse stat");
    assert_eq!(faults.minflt, 8890);
    assert_eq!(faults.majflt, 3);

    let status =
        "Name:\trustfs\nVmRSS:\t   41200 kB\nRssAnon:\t   22420 kB\nRssFile:\t   18780 kB\n";
    assert_eq!(
        parse_proc_status_kib(status, "RssAnon:"),
        Some(22420 * 1024)
    );
    assert_eq!(parse_proc_status_kib(status, "VmRSS:"), Some(41200 * 1024));
}

#[test]
fn t24_stage_summary_parser_and_reclaim_helper_work() {
    let log = "\
timestamp_ms=1796663179488\tsample_rate=1\tstage_count=3\tstages=legacy_duplex|decode|range|gt_1mib|4|30000000;legacy_duplex|stripe_read|||16|8000000;s3_handler|first_byte|||4|50000000\n\
timestamp_ms=1796663184488\tsample_rate=1\tstage_count=2\tstages=legacy_duplex|decode|range|gt_1mib|2|14388397;legacy_duplex|stripe_read|||8|4813984\n";
    let rows = parse_get_stage_summary_log(log);
    assert_eq!(rows.len(), 3);
    assert!(!summary_has_fault_fields(log));
    let decode = rows
        .iter()
        .find(|r| r.path == "legacy_duplex" && r.stage == "decode")
        .expect("decode row");
    assert_eq!(decode.object_class, "range");
    assert_eq!(decode.size_bucket, "gt_1mib");
    assert_eq!(decode.sampled_count, 6);
    assert_eq!(decode.duration_ns, 44_388_397);
    let stripe = rows
        .iter()
        .find(|r| r.path == "legacy_duplex" && r.stage == "stripe_read")
        .expect("stripe_read row");
    assert_eq!(stripe.sampled_count, 24);
    assert_eq!(stripe.duration_ns, 12_813_984);

    let mib = 1024 * 1024u64;
    let base = vec![
        T24TimelineSample {
            elapsed_secs: 0,
            cgroup_anon_bytes: Some(26 * mib),
            rss_anon_bytes: Some(25 * mib),
            proc_minflt: Some(100),
        },
        T24TimelineSample {
            elapsed_secs: 90,
            cgroup_anon_bytes: Some(25 * mib),
            rss_anon_bytes: Some(24 * mib),
            proc_minflt: Some(100),
        },
        T24TimelineSample {
            elapsed_secs: 180,
            cgroup_anon_bytes: Some(25 * mib),
            rss_anon_bytes: Some(24 * mib),
            proc_minflt: Some(100),
        },
    ];
    let reclaimed = vec![
        T24TimelineSample {
            elapsed_secs: 0,
            cgroup_anon_bytes: Some(50 * mib),
            rss_anon_bytes: Some(49 * mib),
            proc_minflt: Some(100),
        },
        T24TimelineSample {
            elapsed_secs: 90,
            cgroup_anon_bytes: Some(29 * mib),
            rss_anon_bytes: Some(28 * mib),
            proc_minflt: Some(100),
        },
        T24TimelineSample {
            elapsed_secs: 180,
            cgroup_anon_bytes: Some(26 * mib),
            rss_anon_bytes: Some(25 * mib),
            proc_minflt: Some(100),
        },
    ];
    let never = vec![
        T24TimelineSample {
            elapsed_secs: 0,
            cgroup_anon_bytes: Some(50 * mib),
            rss_anon_bytes: Some(49 * mib),
            proc_minflt: Some(100),
        },
        T24TimelineSample {
            elapsed_secs: 90,
            cgroup_anon_bytes: Some(50 * mib),
            rss_anon_bytes: Some(49 * mib),
            proc_minflt: Some(100),
        },
        T24TimelineSample {
            elapsed_secs: 180,
            cgroup_anon_bytes: Some(49 * mib),
            rss_anon_bytes: Some(48 * mib),
            proc_minflt: Some(100),
        },
    ];
    assert_eq!(
        find_reclaim_time_secs(&reclaimed, &base, T24_RECLAIM_TOLERANCE_BYTES),
        Some(90)
    );
    assert_eq!(
        find_reclaim_time_secs(&never, &base, T24_RECLAIM_TOLERANCE_BYTES),
        None
    );
}

async fn load_target_queries(repo: &Path) -> Result<Vec<(&'static TpchQuery, String, ResultSet)>> {
    let queries_dir = repo.join("bench/queries/tpch");
    let answers_dir = default_answers_dir(repo);
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .context("build HTTP client for reference answers")?;
    let mut out = Vec::with_capacity(TARGET_QUERY_IDS.len());
    for id in TARGET_QUERY_IDS {
        let query = TPCH_QUERIES
            .iter()
            .find(|q| q.id == id)
            .with_context(|| format!("missing TPC-H query Q{id:02}"))?;
        let sql = load_query_sql(&queries_dir, query)?;
        let answer_text = ensure_sf1_answer_with_client(&http, &answers_dir, query).await?;
        let expected = from_tpch_answer(&answer_text, query.columns)?;
        out.push((query, sql, expected));
    }
    Ok(out)
}

struct TableFileInventory {
    /// table_name -> (file_basename -> (s3_path, file_size_bytes))
    by_table: HashMap<String, HashMap<String, (String, u64)>>,
    /// file_basename -> table_name (or (table_uuid_segment, file_basename) -> table_name)
    path_suffix_to_table: HashMap<(String, String), String>,
    /// FileIO per table (carries Lakekeeper vended credentials)
    file_ios: HashMap<String, FileIO>,
}

async fn collect_table_inventory(config: &Config) -> Result<TableFileInventory> {
    let catalog = rdl_sql::connect_catalog(config).await?;
    let mut by_table: HashMap<String, HashMap<String, (String, u64)>> = HashMap::new();
    let mut path_suffix_to_table: HashMap<(String, String), String> = HashMap::new();
    let mut file_ios: HashMap<String, FileIO> = HashMap::new();

    for table_name in TABLES {
        let ident = TableIdent::new(
            NamespaceIdent::new(config.namespace.clone()),
            table_name.to_owned(),
        );
        let table = catalog.load_table(&ident).await?;
        file_ios.insert(table_name.to_owned(), table.file_io().clone());
        let scan = table.scan().build()?;
        let tasks: Vec<_> = scan.plan_files().await?.try_collect().await?;
        let mut files = HashMap::new();
        for task in tasks {
            let s3_path = task.data_file_path().to_owned();
            let file_size = task.length();
            let basename = s3_path.rsplit('/').next().unwrap_or(&s3_path).to_owned();
            // Extract table UUID segment (`.../<table_uuid>/data/<file>`).
            let segments: Vec<&str> = s3_path.split('/').collect();
            let table_seg = if segments.len() >= 3 {
                segments[segments.len() - 3].to_owned()
            } else {
                String::new()
            };
            path_suffix_to_table.insert((table_seg, basename.clone()), table_name.to_owned());
            files.insert(basename, (s3_path, file_size));
        }
        by_table.insert(table_name.to_owned(), files);
    }

    Ok(TableFileInventory {
        by_table,
        path_suffix_to_table,
        file_ios,
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_stack_suite(
    stack_name: &'static str,
    stack: &PerfStack,
    container_id: &str,
    cgroup: Option<&CgroupPaths>,
    cfg_direct: &Config,
    cfg_proxy: &Config,
    proxy_listener: StdTcpListener,
    upstream_addr: SocketAddr,
    health: S3HealthPath,
    queries: &[(&'static TpchQuery, String, ResultSet)],
    captured_trace: &mut Vec<CapturedRangeRead>,
    should_capture_trace: bool,
) -> Result<StackReport> {
    println!("================ {stack_name} ================");
    if let Some(cg) = cgroup {
        println!(
            "  cgroup dir: {}, cpu.max: {:?}",
            cg.dir.display(),
            cg.read_cpu_max()
        );
    } else {
        println!("  cgroup v2 path not found for container {container_id}");
    }

    rdl_init::step_buckets_with_health(cfg_direct, &health).await?;
    rdl_init::step_bootstrap(cfg_direct).await?;
    rdl_init::step_warehouse(cfg_direct).await?;
    rdl_init::step_namespace(cfg_direct).await?;

    let seed_t0 = Instant::now();
    let seed_reports = rdl_loader::write_tpch(
        cfg_direct,
        Scale::Sf1,
        &cfg_direct.namespace,
        WriteOptions::default(),
    )
    .await?;
    let seed_s = seed_t0.elapsed().as_secs_f64();
    let total_rows: u64 = seed_reports.iter().map(|r| r.rows).sum();
    println!("  Seeded SF1 ({total_rows} rows across 8 tables) in {seed_s:.2}s");

    let inventory = collect_table_inventory(cfg_direct).await?;
    let lineitem_sizes: Vec<(String, u64)> = inventory
        .by_table
        .get("lineitem")
        .map(|m| {
            let mut v: Vec<_> = m.iter().map(|(k, (_, sz))| (k.clone(), *sz)).collect();
            v.sort();
            v
        })
        .unwrap_or_default();
    println!("  lineitem parquet files: {lineitem_sizes:?}");

    // H3 diagnostics: container runtime & on-disk inspection + idle CPU probe.
    inspect_container_runtime(stack_name, container_id, stack.kind);
    let mem_after_seed = cgroup.and_then(CgroupPaths::read_mem_stat);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let idle_cpu_t0 = cgroup.and_then(CgroupPaths::read_cpu_stat);
    tokio::time::sleep(Duration::from_secs(IDLE_PROBE_SECS)).await;
    let idle_cpu_t1 = cgroup.and_then(CgroupPaths::read_cpu_stat);
    let idle_cpu = match (idle_cpu_t0, idle_cpu_t1) {
        (Some(a), Some(b)) => Some(b.delta(&a)),
        _ => None,
    };
    if let Some(ic) = idle_cpu {
        println!(
            "  Idle {IDLE_PROBE_SECS}s CPU: usage={:.2}ms (user={:.2}ms, sys={:.2}ms, throttled={}/{:.2}ms)",
            ic.usage_usec as f64 / 1000.0,
            ic.user_usec as f64 / 1000.0,
            ic.system_usec as f64 / 1000.0,
            ic.nr_throttled,
            ic.throttled_usec as f64 / 1000.0
        );
    }

    // Experiment A: 0.75 CPU baseline, direct connection.
    println!("\n--- {stack_name}: Experiment A (0.75 CPU, direct, tp={TARGET_PARTITIONS}) ---");
    let exp_075 = run_direct_queries(cfg_direct, cgroup, queries).await?;
    print_query_table(&format!("{stack_name} @ 0.75 CPU"), &exp_075);
    let mem_after_warm = cgroup.and_then(CgroupPaths::read_mem_stat);
    if let (Some(m0), Some(m1)) = (mem_after_seed, mem_after_warm) {
        println!(
            "  Memory after seed: total={:.1} MiB (anon={:.1}, file={:.1}, slab={:.1})",
            m0.current_bytes as f64 / 1048576.0,
            m0.anon_bytes as f64 / 1048576.0,
            m0.file_bytes as f64 / 1048576.0,
            m0.slab_bytes as f64 / 1048576.0,
        );
        println!(
            "  Memory after warm: total={:.1} MiB (anon={:.1}, file={:.1}, slab={:.1})",
            m1.current_bytes as f64 / 1048576.0,
            m1.anon_bytes as f64 / 1048576.0,
            m1.file_bytes as f64 / 1048576.0,
            m1.slab_bytes as f64 / 1048576.0,
        );
    }

    // Experiment B: 2.0 CPU control (H1), direct connection.
    println!(
        "\n--- {stack_name}: Experiment B ({RELAXED_CPUS:.2} CPU control, direct, tp={TARGET_PARTITIONS}) ---"
    );
    update_container_cpus(container_id, RELAXED_CPUS)?;
    if let Some(cg) = cgroup {
        println!("  Updated cpu.max -> {:?}", cg.read_cpu_max());
    }
    let exp_200 = run_direct_queries(cfg_direct, cgroup, queries).await?;
    print_query_table(&format!("{stack_name} @ {RELAXED_CPUS:.2} CPU"), &exp_200);
    update_container_cpus(container_id, BASELINE_CPUS)?;

    // Experiment C: Keep-alive timing & header proxy @ 0.75 CPU (H2 + H4).
    println!("\n--- {stack_name}: Experiment C (0.75 CPU, keep-alive proxy, H2+H4) ---");
    let proxy = start_keepalive_timing_proxy(proxy_listener, upstream_addr)?;
    let ctx_proxy = connect_with_partitions(cfg_proxy, TARGET_PARTITIONS).await?;
    // Warm-up round (populates Parquet footer cache so warm round matches T15 warm rounds).
    proxy.set_tag("cold_warmup");
    for (q, sql, expected) in queries {
        let res = tokio::time::timeout(QUERY_TIMEOUT, rdl_sql::run_query(&ctx_proxy, sql))
            .await
            .context("proxy warmup timeout")??;
        let actual = from_arrow_batches(&res.batches)?;
        let status = compare_results(expected, &actual, q.order);
        ensure!(
            matches!(status, QueryStatus::Match),
            "{stack_name} proxy warmup {} failed: {status:?}",
            q.name
        );
    }
    proxy.clear();

    // Measured warm round through proxy.
    for (q, sql, expected) in queries {
        proxy.set_tag(q.name);
        let res = tokio::time::timeout(QUERY_TIMEOUT, rdl_sql::run_query(&ctx_proxy, sql))
            .await
            .context("proxy warm timeout")??;
        let actual = from_arrow_batches(&res.batches)?;
        let status = compare_results(expected, &actual, q.order);
        ensure!(
            matches!(status, QueryStatus::Match),
            "{stack_name} proxy warm {} failed: {status:?}",
            q.name
        );
    }
    let proxy_records = proxy.take();
    print_proxy_report(stack_name, &proxy_records);

    if should_capture_trace {
        *captured_trace = extract_captured_range_reads(&proxy_records, &inventory);
        println!(
            "  Captured {} Parquet range-GETs for identical microbenchmark replay",
            captured_trace.len()
        );
    }

    // Experiment D: Pure object-store microbenchmark replay (no DataFusion) @ 0.75 CPU & 2.0 CPU.
    println!("\n--- {stack_name}: Experiment D (Pure Object-Store Replay, H2) ---");
    let mut replay_results = Vec::new();
    for &cpus in &[BASELINE_CPUS, RELAXED_CPUS] {
        update_container_cpus(container_id, cpus)?;
        for &conc in &[1usize, 2, 4] {
            let r = replay_captured_trace(
                &format!("{stack_name} trace"),
                captured_trace,
                &inventory,
                cgroup,
                cpus,
                conc,
            )
            .await?;
            replay_results.push(r);
        }
    }
    print_replay_table(&format!("{stack_name} Trace Replay"), &replay_results);

    // Synthetic range-size sweep @ 2.0 CPU, concurrency=1 to separate fixed per-request vs per-byte cost.
    println!(
        "\n--- {stack_name}: Experiment D2 (Range-Size Sweep @ {RELAXED_CPUS:.2} CPU, conc=1) ---"
    );
    update_container_cpus(container_id, RELAXED_CPUS)?;
    let sweep_results = run_range_size_sweep(stack_name, &inventory, cgroup, RELAXED_CPUS).await?;
    print_replay_table(&format!("{stack_name} Range-Size Sweep"), &sweep_results);
    update_container_cpus(container_id, BASELINE_CPUS)?;

    // Check logs generated during queries (H3).
    inspect_container_logs_after_run(stack_name, container_id, stack.kind);

    Ok(StackReport {
        stack_name,
        seed_s,
        idle_cpu,
        mem_after_seed,
        mem_after_warm,
        exp_075,
        exp_200,
        proxy_records,
        replay_results,
        sweep_results,
    })
}

async fn connect_with_partitions(
    config: &Config,
    partitions: usize,
) -> Result<rdl_sql::SessionContext> {
    let ctx = rdl_sql::connect(config).await?;
    let _ = ctx
        .sql(&format!(
            "SET datafusion.execution.target_partitions = {partitions}"
        ))
        .await?
        .collect()
        .await?;
    let actual_tp = ctx.state().config().target_partitions();
    ensure!(
        actual_tp == partitions,
        "failed to set target_partitions={partitions}, got {actual_tp}"
    );
    Ok(ctx)
}

async fn run_direct_queries(
    config: &Config,
    cgroup: Option<&CgroupPaths>,
    queries: &[(&'static TpchQuery, String, ResultSet)],
) -> Result<Vec<QueryBenchRow>> {
    let ctx = connect_with_partitions(config, TARGET_PARTITIONS).await?;
    let mut rows = Vec::with_capacity(queries.len());

    for (q, sql, expected) in queries {
        let cold = execute_one_measured(&ctx, q, sql, expected, cgroup).await?;
        let mut warm_runs = Vec::with_capacity(WARM_RUNS);
        for _ in 0..WARM_RUNS {
            warm_runs.push(execute_one_measured(&ctx, q, sql, expected, cgroup).await?);
        }

        let mut walls: Vec<f64> = warm_runs.iter().map(|r| r.wall_ms).collect();
        let mut execs: Vec<f64> = warm_runs.iter().map(|r| r.exec_ms).collect();
        let mut plans: Vec<f64> = warm_runs.iter().map(|r| r.plan_ms).collect();
        walls.sort_by(f64::total_cmp);
        execs.sort_by(f64::total_cmp);
        plans.sort_by(f64::total_cmp);

        let warm_cpu_median_ms = median_f64_opt(
            warm_runs
                .iter()
                .filter_map(|r| r.cpu.map(|c| c.usage_usec as f64 / 1000.0)),
        );
        let warm_user_median_ms = median_f64_opt(
            warm_runs
                .iter()
                .filter_map(|r| r.cpu.map(|c| c.user_usec as f64 / 1000.0)),
        );
        let warm_sys_median_ms = median_f64_opt(
            warm_runs
                .iter()
                .filter_map(|r| r.cpu.map(|c| c.system_usec as f64 / 1000.0)),
        );
        let warm_nr_periods_median =
            median_u64_opt(warm_runs.iter().filter_map(|r| r.cpu.map(|c| c.nr_periods)));
        let warm_nr_throttled_median = median_u64_opt(
            warm_runs
                .iter()
                .filter_map(|r| r.cpu.map(|c| c.nr_throttled)),
        );
        let warm_throttled_median_ms = median_f64_opt(
            warm_runs
                .iter()
                .filter_map(|r| r.cpu.map(|c| c.throttled_usec as f64 / 1000.0)),
        );
        let warm_io_rbytes_median =
            median_u64_opt(warm_runs.iter().filter_map(|r| r.io.map(|i| i.rbytes)));

        rows.push(QueryBenchRow {
            query: q.name.to_owned(),
            cold_wall_ms: cold.wall_ms,
            warm_exec_median_ms: median_sorted_f64(&execs),
            warm_plan_median_ms: median_sorted_f64(&plans),
            warm_wall_median_ms: median_sorted_f64(&walls),
            warm_wall_min_ms: walls[0],
            warm_wall_max_ms: *walls.last().unwrap_or(&walls[0]),
            warm_cpu_median_ms,
            warm_user_median_ms,
            warm_sys_median_ms,
            warm_nr_periods_median,
            warm_nr_throttled_median,
            warm_throttled_median_ms,
            warm_io_rbytes_median,
            status: QueryStatus::Match,
        });
    }

    Ok(rows)
}

async fn execute_one_measured(
    ctx: &rdl_sql::SessionContext,
    q: &TpchQuery,
    sql: &str,
    expected: &ResultSet,
    cgroup: Option<&CgroupPaths>,
) -> Result<SingleRunMetrics> {
    let cpu_before = cgroup.and_then(CgroupPaths::read_cpu_stat);
    let io_before = cgroup.and_then(CgroupPaths::read_io_stat);
    let t0 = Instant::now();
    let res = tokio::time::timeout(QUERY_TIMEOUT, rdl_sql::run_query(ctx, sql))
        .await
        .with_context(|| format!("query {} timed out", q.name))??;
    let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let cpu_after = cgroup.and_then(CgroupPaths::read_cpu_stat);
    let io_after = cgroup.and_then(CgroupPaths::read_io_stat);

    let actual = from_arrow_batches(&res.batches)?;
    let status = compare_results(expected, &actual, q.order);
    ensure!(
        matches!(status, QueryStatus::Match),
        "query {} result mismatch: {status:?}",
        q.name
    );

    let cpu = match (cpu_before, cpu_after) {
        (Some(a), Some(b)) => Some(b.delta(&a)),
        _ => None,
    };
    let io = match (io_before, io_after) {
        (Some(a), Some(b)) => Some(b.delta(&a)),
        _ => None,
    };

    Ok(SingleRunMetrics {
        plan_ms: res.plan_ms,
        exec_ms: res.exec_ms,
        wall_ms,
        cpu,
        io,
    })
}

fn extract_captured_range_reads(
    records: &[HttpRecord],
    inventory: &TableFileInventory,
) -> Vec<CapturedRangeRead> {
    let mut out = Vec::new();
    for rec in records {
        if rec.method != "GET" || !rec.path.ends_with(".parquet") {
            continue;
        }
        let Some(range_hdr) = rec.range.as_deref() else {
            continue;
        };
        let Some(range) = parse_http_range_header(range_hdr) else {
            continue;
        };
        let segments: Vec<&str> = rec.path.split('/').collect();
        let basename = segments.last().copied().unwrap_or_default().to_owned();
        let table_seg = if segments.len() >= 3 {
            segments[segments.len() - 3].to_owned()
        } else {
            String::new()
        };
        if let Some(table) = inventory
            .path_suffix_to_table
            .get(&(table_seg, basename.clone()))
        {
            out.push(CapturedRangeRead {
                table: table.clone(),
                file_basename: basename,
                range,
            });
        }
    }
    out
}

fn parse_http_range_header(hdr: &str) -> Option<Range<u64>> {
    let spec = hdr.strip_prefix("bytes=")?;
    let (start_s, end_s) = spec.split_once('-')?;
    let start: u64 = start_s.trim().parse().ok()?;
    let end_inclusive: u64 = end_s.trim().parse().ok()?;
    Some(start..end_inclusive.saturating_add(1))
}

async fn replay_captured_trace(
    label: &str,
    trace: &[CapturedRangeRead],
    inventory: &TableFileInventory,
    cgroup: Option<&CgroupPaths>,
    cpus: f64,
    concurrency: usize,
) -> Result<ReplayResult> {
    // Resolve every trace item to (FileIO, s3_path, Range<u64>) before timing.
    let mut tasks = Vec::with_capacity(trace.len());
    for item in trace {
        let fio = inventory
            .file_ios
            .get(&item.table)
            .with_context(|| format!("missing FileIO for table {}", item.table))?
            .clone();
        let (s3_path, _) = inventory
            .by_table
            .get(&item.table)
            .and_then(|m| m.get(&item.file_basename))
            .with_context(|| {
                format!(
                    "missing file {} for table {}",
                    item.file_basename, item.table
                )
            })?
            .clone();
        tasks.push((fio, s3_path, item.range.clone()));
    }

    run_range_tasks(label, tasks, cgroup, cpus, concurrency).await
}

async fn run_range_size_sweep(
    stack_name: &str,
    inventory: &TableFileInventory,
    cgroup: Option<&CgroupPaths>,
    cpus: f64,
) -> Result<Vec<ReplayResult>> {
    let fio = inventory
        .file_ios
        .get("lineitem")
        .context("missing lineitem FileIO")?
        .clone();
    let (s3_path, file_size) = inventory
        .by_table
        .get("lineitem")
        .and_then(|m| m.values().max_by_key(|(_, sz)| *sz))
        .context("missing lineitem parquet file")?
        .clone();

    let sizes: &[(&str, u64, usize)] = &[
        ("4 KiB", 4 * 1024, 100),
        ("64 KiB", 64 * 1024, 100),
        ("256 KiB", 256 * 1024, 100),
        ("1 MiB", 1024 * 1024, 80),
        ("4 MiB", 4 * 1024 * 1024, 30),
    ];

    let mut results = Vec::with_capacity(sizes.len());
    for &(size_label, len, count) in sizes {
        let usable = file_size.saturating_sub(len).max(1);
        let mut tasks = Vec::with_capacity(count);
        for i in 0..count {
            let offset = ((i as u64) * 1_048_573) % usable;
            tasks.push((fio.clone(), s3_path.clone(), offset..(offset + len)));
        }
        let r = run_range_tasks(
            &format!("{stack_name} {size_label}"),
            tasks,
            cgroup,
            cpus,
            1,
        )
        .await?;
        results.push(r);
    }
    Ok(results)
}

async fn run_range_tasks(
    label: &str,
    tasks: Vec<(FileIO, String, Range<u64>)>,
    cgroup: Option<&CgroupPaths>,
    cpus: f64,
    concurrency: usize,
) -> Result<ReplayResult> {
    let requests = tasks.len();
    // Pre-open FileRead handles per unique s3_path to avoid per-call metadata setup.
    let mut readers: HashMap<String, Arc<dyn iceberg::io::FileRead>> = HashMap::new();
    for (fio, path, _) in &tasks {
        if !readers.contains_key(path) {
            let reader = fio.new_input(path)?.reader().await?;
            readers.insert(path.clone(), Arc::from(reader));
        }
    }
    let readers = Arc::new(readers);

    let cpu_before = cgroup.and_then(CgroupPaths::read_cpu_stat);
    let io_before = cgroup.and_then(CgroupPaths::read_io_stat);
    let wall_t0 = Instant::now();

    let outcomes: Vec<(f64, u64)> =
        futures::stream::iter(tasks.into_iter().map(|(_, path, range)| {
            let readers = readers.clone();
            async move {
                let reader = readers
                    .get(&path)
                    .ok_or_else(|| anyhow!("missing reader for {path}"))?;
                let t0 = Instant::now();
                let bytes = reader.read(range.clone()).await?;
                let ms = t0.elapsed().as_secs_f64() * 1000.0;
                ensure!(
                    bytes.len() as u64 == range.end - range.start,
                    "short read on {path} {range:?}: got {}",
                    bytes.len()
                );
                Ok::<(f64, u64), anyhow::Error>((ms, bytes.len() as u64))
            }
        }))
        .buffer_unordered(concurrency)
        .try_collect()
        .await?;

    let wall_ms = wall_t0.elapsed().as_secs_f64() * 1000.0;
    let cpu_after = cgroup.and_then(CgroupPaths::read_cpu_stat);
    let io_after = cgroup.and_then(CgroupPaths::read_io_stat);

    let total_bytes: u64 = outcomes.iter().map(|(_, b)| *b).sum();
    let mut lats: Vec<f64> = outcomes.iter().map(|(ms, _)| *ms).collect();
    lats.sort_by(f64::total_cmp);

    let throughput_mib_s = (total_bytes as f64 / 1048576.0) / (wall_ms / 1000.0).max(1e-9);
    let cpu = match (cpu_before, cpu_after) {
        (Some(a), Some(b)) => Some(b.delta(&a)),
        _ => None,
    };
    let io = match (io_before, io_after) {
        (Some(a), Some(b)) => Some(b.delta(&a)),
        _ => None,
    };

    Ok(ReplayResult {
        label: label.to_owned(),
        cpus,
        concurrency,
        requests,
        total_bytes,
        wall_ms,
        throughput_mib_s,
        p50_ms: percentile_sorted(&lats, 0.50),
        p90_ms: percentile_sorted(&lats, 0.90),
        p99_ms: percentile_sorted(&lats, 0.99),
        max_ms: *lats.last().unwrap_or(&0.0),
        cpu,
        io,
    })
}

fn update_container_cpus(container_id: &str, cpus: f64) -> Result<()> {
    let cpus_str = format!("{cpus:.2}");
    let out = Command::new("docker")
        .args(["update", "--cpus", &cpus_str, container_id])
        .output()
        .context("run docker update --cpus")?;
    ensure!(
        out.status.success(),
        "docker update --cpus {cpus_str} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}

fn inspect_container_runtime(stack_name: &str, container_id: &str, kind: StackKind) {
    println!("  [H3 Runtime Inspection for {stack_name}]");
    let pid_out = Command::new("docker")
        .args(["inspect", "--format", "{{.State.Pid}}", container_id])
        .output();
    if let Ok(out) = pid_out
        && out.status.success()
    {
        let pid = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if let Ok(status) = fs::read_to_string(format!("/proc/{pid}/status")) {
            let threads = status
                .lines()
                .find(|l| l.starts_with("Threads:"))
                .unwrap_or("Threads: ?");
            let vmrss = status
                .lines()
                .find(|l| l.starts_with("VmRSS:"))
                .unwrap_or("VmRSS: ?");
            println!("    PID={pid}, {threads}, {vmrss}");
        }
    }
    let shell_cmd = match kind {
        StackKind::R => {
            "ls -la /data 2>/dev/null | head -n 15; echo '---sample parquet dir---'; find /data/lake -maxdepth 5 2>/dev/null | head -n 20; echo '---logs dir---'; ls -la /logs 2>/dev/null || true"
        }
        StackKind::M => {
            "ls -la /data 2>/dev/null | head -n 15; echo '---sample parquet dir---'; find /data/lake -maxdepth 5 2>/dev/null | head -n 20"
        }
        StackKind::J => return,
    };
    if let Ok(out) = Command::new("docker")
        .args(["exec", container_id, "/bin/sh", "-c", shell_cmd])
        .output()
    {
        let stdout = String::from_utf8_lossy(&out.stdout);
        for line in stdout.lines().take(30) {
            println!("    {line}");
        }
    }
}

fn inspect_container_logs_after_run(stack_name: &str, container_id: &str, kind: StackKind) {
    println!("  [H3 Post-Run Logs for {stack_name}]");
    if let Ok(out) = Command::new("docker").args(["logs", container_id]).output() {
        let stdout_lines = String::from_utf8_lossy(&out.stdout).lines().count();
        let stderr_lines = String::from_utf8_lossy(&out.stderr).lines().count();
        println!("    docker logs: stdout_lines={stdout_lines}, stderr_lines={stderr_lines}");
    }
    if kind == StackKind::R
        && let Ok(out) = Command::new("docker")
            .args([
                "exec",
                container_id,
                "/bin/sh",
                "-c",
                "ls -la /logs 2>/dev/null; wc -l /logs/* 2>/dev/null || true",
            ])
            .output()
    {
        for line in String::from_utf8_lossy(&out.stdout).lines().take(15) {
            println!("    /logs: {line}");
        }
    }
}

// ---------- Keep-Alive Timing & Header Inspection Proxy ----------

struct KeepAliveTimingProxy {
    records: Arc<Mutex<Vec<HttpRecord>>>,
    current_tag: Arc<Mutex<String>>,
}

impl KeepAliveTimingProxy {
    fn set_tag(&self, tag: &str) {
        if let Ok(mut guard) = self.current_tag.lock() {
            *guard = tag.to_owned();
        }
    }

    fn clear(&self) {
        if let Ok(mut guard) = self.records.lock() {
            guard.clear();
        }
    }

    fn take(&self) -> Vec<HttpRecord> {
        self.records
            .lock()
            .map_or_else(|_| Vec::new(), |mut guard| std::mem::take(&mut *guard))
    }
}

type UpstreamSlot =
    Arc<AsyncMutex<Option<(u64, hyper::client::conn::http1::SendRequest<Full<Bytes>>)>>>;

fn start_keepalive_timing_proxy(
    std_listener: StdTcpListener,
    upstream: SocketAddr,
) -> Result<KeepAliveTimingProxy> {
    let listener = TcpListener::from_std(std_listener)?;
    let records = Arc::new(Mutex::new(Vec::<HttpRecord>::new()));
    let current_tag = Arc::new(Mutex::new(String::from("init")));
    let next_client_id = Arc::new(AtomicU64::new(1));
    let next_upstream_id = Arc::new(AtomicU64::new(1));

    let records_bg = records.clone();
    let tag_bg = current_tag.clone();

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let _ = stream.set_nodelay(true);
            let client_conn_id = next_client_id.fetch_add(1, Ordering::Relaxed);
            let records_conn = records_bg.clone();
            let tag_conn = tag_bg.clone();
            let upstream_id_gen = next_upstream_id.clone();
            let upstream_slot: UpstreamSlot = Arc::new(AsyncMutex::new(None));

            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let service = service_fn(move |req: Request<Incoming>| {
                    let records_req = records_conn.clone();
                    let tag_req = tag_conn.clone();
                    let slot = upstream_slot.clone();
                    let uid_gen = upstream_id_gen.clone();
                    async move {
                        forward_keepalive_request(
                            req,
                            upstream,
                            client_conn_id,
                            slot,
                            uid_gen,
                            tag_req,
                            records_req,
                        )
                        .await
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .preserve_header_case(true)
                    .keep_alive(true)
                    .serve_connection(io, service)
                    .await;
            });
        }
    });

    Ok(KeepAliveTimingProxy {
        records,
        current_tag,
    })
}

async fn forward_keepalive_request(
    req: Request<Incoming>,
    upstream: SocketAddr,
    client_conn_id: u64,
    upstream_slot: UpstreamSlot,
    upstream_id_gen: Arc<AtomicU64>,
    current_tag: Arc<Mutex<String>>,
    records: Arc<Mutex<Vec<HttpRecord>>>,
) -> std::result::Result<Response<Full<Bytes>>, hyper::Error> {
    let query_tag = current_tag
        .lock()
        .map_or_else(|_| String::new(), |g| g.clone());
    let method = req.method().as_str().to_owned();
    let path = req.uri().path().to_owned();
    let query_str = req.uri().query().map(str::to_owned);
    let range = req
        .headers()
        .get("range")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let req_connection = req
        .headers()
        .get("connection")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    let (parts, body) = req.into_parts();
    let req_bytes = body.collect().await?.to_bytes();

    let mut slot = upstream_slot.lock().await;
    let mut upstream_reused = false;
    let mut need_connect = true;
    if let Some((_, ref mut sender)) = *slot {
        if sender.ready().await.is_ok() {
            need_connect = false;
            upstream_reused = true;
        } else {
            *slot = None;
        }
    }
    if need_connect {
        let Ok(stream) = TcpStream::connect(upstream).await else {
            return Ok(Response::builder()
                .status(502)
                .body(Full::new(Bytes::from_static(b"bad gateway")))
                .unwrap_or_else(|_| Response::new(Full::new(Bytes::new()))));
        };
        let _ = stream.set_nodelay(true);
        let (sender, conn) = hyper::client::conn::http1::Builder::new()
            .preserve_header_case(true)
            .handshake(TokioIo::new(stream))
            .await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let uid = upstream_id_gen.fetch_add(1, Ordering::Relaxed);
        *slot = Some((uid, sender));
    }

    let Some((upstream_conn_id, sender)) = slot.as_mut() else {
        return Ok(Response::builder()
            .status(502)
            .body(Full::new(Bytes::from_static(b"bad gateway")))
            .unwrap_or_else(|_| Response::new(Full::new(Bytes::new()))));
    };
    let uid = *upstream_conn_id;
    let out_req = Request::from_parts(parts, Full::new(req_bytes));

    let t0 = Instant::now();
    let resp = sender.send_request(out_req).await?;
    let ttfb_us = t0.elapsed().as_micros() as u64;

    let status = resp.status().as_u16();
    let http_version = format!("{:?}", resp.version());
    let resp_content_length = resp
        .headers()
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let resp_transfer_encoding = resp
        .headers()
        .get("transfer-encoding")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let resp_connection = resp
        .headers()
        .get("connection")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let resp_server = resp
        .headers()
        .get("server")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let resp_accept_ranges = resp
        .headers()
        .get("accept-ranges")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    let (resp_parts, resp_body) = resp.into_parts();
    let resp_bytes = resp_body.collect().await?.to_bytes();
    let total_us = t0.elapsed().as_micros() as u64;
    let byte_len = resp_bytes.len() as u64;

    if resp_connection
        .as_deref()
        .is_some_and(|v| v.eq_ignore_ascii_case("close"))
    {
        *slot = None;
    }
    drop(slot);

    if let Ok(mut guard) = records.lock() {
        guard.push(HttpRecord {
            query_tag,
            client_conn_id,
            upstream_conn_id: uid,
            upstream_reused,
            method,
            path,
            query_str,
            range,
            req_connection,
            status,
            http_version,
            resp_content_length,
            resp_transfer_encoding,
            resp_connection,
            resp_server,
            resp_accept_ranges,
            resp_bytes: byte_len,
            ttfb_us,
            total_us,
        });
    }

    Ok(Response::from_parts(resp_parts, Full::new(resp_bytes)))
}

// ---------- Reporting Helpers ----------

fn print_query_table(title: &str, rows: &[QueryBenchRow]) {
    println!("\n### {title}");
    println!(
        "| Query | Cold (ms) | Warm Exec Med (ms) | Warm Plan Med (ms) | Warm Wall Med [min..max] (ms) | Obj CPU Med (ms) | User/Sys (ms) | Throttled/Periods | Throttled (ms) | IO Read (MiB) | Status |"
    );
    println!("| --- | ---: | ---: | ---: | --- | ---: | --- | --- | ---: | ---: | --- |");
    let mut sum_exec = 0.0;
    let mut sum_wall = 0.0;
    let mut sum_cpu = 0.0;
    let mut sum_user = 0.0;
    let mut sum_sys = 0.0;
    let mut sum_throt_ms = 0.0;
    let mut sum_throt_cnt = 0u64;
    let mut sum_periods = 0u64;
    let mut sum_rbytes = 0u64;

    for r in rows {
        sum_exec += r.warm_exec_median_ms;
        sum_wall += r.warm_wall_median_ms;
        if let Some(c) = r.warm_cpu_median_ms {
            sum_cpu += c;
        }
        if let Some(u) = r.warm_user_median_ms {
            sum_user += u;
        }
        if let Some(s) = r.warm_sys_median_ms {
            sum_sys += s;
        }
        if let Some(t) = r.warm_throttled_median_ms {
            sum_throt_ms += t;
        }
        if let Some(n) = r.warm_nr_throttled_median {
            sum_throt_cnt += n;
        }
        if let Some(p) = r.warm_nr_periods_median {
            sum_periods += p;
        }
        if let Some(rb) = r.warm_io_rbytes_median {
            sum_rbytes += rb;
        }
        let cpu_s = r
            .warm_cpu_median_ms
            .map_or_else(|| "-".into(), |v| format!("{v:.1}"));
        let us_s = match (r.warm_user_median_ms, r.warm_sys_median_ms) {
            (Some(u), Some(s)) => format!("{u:.1}/{s:.1}"),
            _ => "-".into(),
        };
        let th_cnt_s = match (r.warm_nr_throttled_median, r.warm_nr_periods_median) {
            (Some(t), Some(p)) => format!("{t}/{p}"),
            _ => "-".into(),
        };
        let th_ms_s = r
            .warm_throttled_median_ms
            .map_or_else(|| "-".into(), |v| format!("{v:.1}"));
        let io_s = r
            .warm_io_rbytes_median
            .map_or_else(|| "-".into(), |v| format!("{:.2}", v as f64 / 1048576.0));
        println!(
            "| {} | {:.1} | {:.1} | {:.1} | {:.1} [{:.1}..{:.1}] | {} | {} | {} | {} | {} | {:?} |",
            r.query,
            r.cold_wall_ms,
            r.warm_exec_median_ms,
            r.warm_plan_median_ms,
            r.warm_wall_median_ms,
            r.warm_wall_min_ms,
            r.warm_wall_max_ms,
            cpu_s,
            us_s,
            th_cnt_s,
            th_ms_s,
            io_s,
            r.status,
        );
    }
    println!(
        "| **SUM (8q)** | - | **{sum_exec:.1}** | - | **{sum_wall:.1}** | **{sum_cpu:.1}** | **{sum_user:.1}/{sum_sys:.1}** | **{sum_throt_cnt}/{sum_periods}** | **{sum_throt_ms:.1}** | **{:.2}** | **8/8** |",
        sum_rbytes as f64 / 1048576.0
    );
}

fn classify_request(rec: &HttpRecord) -> &'static str {
    if rec.method == "HEAD" {
        "HEAD"
    } else if rec.method == "GET" && rec.range.is_some() {
        "GET-Range"
    } else if rec.method == "GET"
        && rec
            .query_str
            .as_deref()
            .is_some_and(|q| q.contains("list-type") || q.contains("prefix"))
    {
        "LIST"
    } else if rec.method == "GET" {
        "GET-Full"
    } else {
        "OTHER"
    }
}

fn print_proxy_report(stack_name: &str, records: &[HttpRecord]) {
    println!("\n### {stack_name}: HTTP Proxy Request Breakdown (Warm Round, 8 Queries)");
    let mut by_kind: BTreeMap<&'static str, Vec<&HttpRecord>> = BTreeMap::new();
    for r in records {
        by_kind.entry(classify_request(r)).or_default().push(r);
    }
    println!(
        "| Req Type | Count | Total MiB | TTFB p50/p90/p99 (ms) | Total p50/p90/p99/max (ms) | Chunked | Content-Length | Conn-Close |"
    );
    println!("| --- | ---: | ---: | --- | --- | ---: | ---: | ---: |");
    for (kind, recs) in &by_kind {
        let bytes: u64 = recs.iter().map(|r| r.resp_bytes).sum();
        let mut ttfbs: Vec<f64> = recs.iter().map(|r| r.ttfb_us as f64 / 1000.0).collect();
        let mut totals: Vec<f64> = recs.iter().map(|r| r.total_us as f64 / 1000.0).collect();
        ttfbs.sort_by(f64::total_cmp);
        totals.sort_by(f64::total_cmp);
        let chunked = recs
            .iter()
            .filter(|r| {
                r.resp_transfer_encoding
                    .as_deref()
                    .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"))
            })
            .count();
        let has_cl = recs
            .iter()
            .filter(|r| r.resp_content_length.is_some())
            .count();
        let conn_close = recs
            .iter()
            .filter(|r| {
                r.resp_connection
                    .as_deref()
                    .is_some_and(|v| v.eq_ignore_ascii_case("close"))
            })
            .count();
        println!(
            "| {kind} | {} | {:.2} | {:.2}/{:.2}/{:.2} | {:.2}/{:.2}/{:.2}/{:.2} | {chunked} | {has_cl} | {conn_close} |",
            recs.len(),
            bytes as f64 / 1048576.0,
            percentile_sorted(&ttfbs, 0.50),
            percentile_sorted(&ttfbs, 0.90),
            percentile_sorted(&ttfbs, 0.99),
            percentile_sorted(&totals, 0.50),
            percentile_sorted(&totals, 0.90),
            percentile_sorted(&totals, 0.99),
            *totals.last().unwrap_or(&0.0),
        );
    }

    let unique_client_conns: std::collections::HashSet<u64> =
        records.iter().map(|r| r.client_conn_id).collect();
    let unique_upstream_conns: std::collections::HashSet<u64> =
        records.iter().map(|r| r.upstream_conn_id).collect();
    let reused_count = records.iter().filter(|r| r.upstream_reused).count();
    println!(
        "  Connections: total_reqs={}, unique_client_conns={}, unique_upstream_conns={}, upstream_reused={}/{}",
        records.len(),
        unique_client_conns.len(),
        unique_upstream_conns.len(),
        reused_count,
        records.len(),
    );

    if let Some(sample) = records
        .iter()
        .find(|r| r.method == "GET" && r.range.is_some())
    {
        println!(
            "  Sample GET-Range headers: http={}, status={}, server={:?}, content-length={:?}, transfer-encoding={:?}, connection={:?}, accept-ranges={:?}, req_conn={:?}",
            sample.http_version,
            sample.status,
            sample.resp_server,
            sample.resp_content_length,
            sample.resp_transfer_encoding,
            sample.resp_connection,
            sample.resp_accept_ranges,
            sample.req_connection,
        );
    }

    // Per-query request count & total bytes table
    println!("\n#### {stack_name}: Per-Query HTTP Requests (Warm Round)");
    println!(
        "| Query | Reqs | GET-Range | MiB | p50 (ms) | p90 (ms) | p99 (ms) | Sum Req Time (ms) |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    let mut by_q: BTreeMap<&str, Vec<&HttpRecord>> = BTreeMap::new();
    for r in records {
        by_q.entry(r.query_tag.as_str()).or_default().push(r);
    }
    for (q, recs) in by_q {
        let range_cnt = recs.iter().filter(|r| r.range.is_some()).count();
        let bytes: u64 = recs.iter().map(|r| r.resp_bytes).sum();
        let mut totals: Vec<f64> = recs.iter().map(|r| r.total_us as f64 / 1000.0).collect();
        let sum_ms: f64 = totals.iter().sum();
        totals.sort_by(f64::total_cmp);
        println!(
            "| {q} | {} | {range_cnt} | {:.2} | {:.2} | {:.2} | {:.2} | {:.1} |",
            recs.len(),
            bytes as f64 / 1048576.0,
            percentile_sorted(&totals, 0.50),
            percentile_sorted(&totals, 0.90),
            percentile_sorted(&totals, 0.99),
            sum_ms,
        );
    }
}

fn print_replay_table(title: &str, rows: &[ReplayResult]) {
    println!("\n### {title}");
    println!(
        "| Case | CPUs | Conc | Reqs | MiB | Wall (ms) | MiB/s | p50/p90/p99/max (ms) | Obj CPU (ms) | User/Sys (ms) | CPU ms/req | CPU ms/MiB | Throttled (ms) | IO rbytes (MiB) |"
    );
    println!(
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- | ---: | ---: | ---: | ---: |"
    );
    for r in rows {
        let mib = r.total_bytes as f64 / 1048576.0;
        let (cpu_s, us_s, cpu_per_req, cpu_per_mib, throt_s) = match r.cpu {
            Some(c) => {
                let cpu_ms = c.usage_usec as f64 / 1000.0;
                (
                    format!("{cpu_ms:.1}"),
                    format!(
                        "{:.1}/{:.1}",
                        c.user_usec as f64 / 1000.0,
                        c.system_usec as f64 / 1000.0
                    ),
                    format!("{:.3}", cpu_ms / r.requests.max(1) as f64),
                    format!("{:.3}", cpu_ms / mib.max(1e-6)),
                    format!("{:.1}", c.throttled_usec as f64 / 1000.0),
                )
            }
            None => ("-".into(), "-".into(), "-".into(), "-".into(), "-".into()),
        };
        let io_s = r.io.map_or_else(
            || "-".into(),
            |i| format!("{:.2}", i.rbytes as f64 / 1048576.0),
        );
        println!(
            "| {} | {:.2} | {} | {} | {:.2} | {:.1} | {:.1} | {:.2}/{:.2}/{:.2}/{:.2} | {} | {} | {} | {} | {} | {} |",
            r.label,
            r.cpus,
            r.concurrency,
            r.requests,
            mib,
            r.wall_ms,
            r.throughput_mib_s,
            r.p50_ms,
            r.p90_ms,
            r.p99_ms,
            r.max_ms,
            cpu_s,
            us_s,
            cpu_per_req,
            cpu_per_mib,
            throt_s,
            io_s,
        );
    }
}

fn print_comparison_summary(r: &StackReport, m: &StackReport) {
    println!("\n================================================================");
    println!(
        "SIDE-BY-SIDE COMPARISON: {} vs {}",
        r.stack_name, m.stack_name
    );
    println!("================================================================");
    println!("Seed time: R={:.2}s, M={:.2}s", r.seed_s, m.seed_s);
    if let (Some(rm), Some(mm)) = (r.mem_after_seed, m.mem_after_seed) {
        println!(
            "Seed memory: R={:.1} MiB (anon {:.1}, file {:.1}, slab {:.1}) | M={:.1} MiB (anon {:.1}, file {:.1}, slab {:.1})",
            rm.current_bytes as f64 / 1048576.0,
            rm.anon_bytes as f64 / 1048576.0,
            rm.file_bytes as f64 / 1048576.0,
            rm.slab_bytes as f64 / 1048576.0,
            mm.current_bytes as f64 / 1048576.0,
            mm.anon_bytes as f64 / 1048576.0,
            mm.file_bytes as f64 / 1048576.0,
            mm.slab_bytes as f64 / 1048576.0,
        );
    }
    if let (Some(ri), Some(mi)) = (r.idle_cpu, m.idle_cpu) {
        println!(
            "Idle {IDLE_PROBE_SECS}s CPU: R={:.2}ms (user {:.2}/sys {:.2}), M={:.2}ms (user {:.2}/sys {:.2})",
            ri.usage_usec as f64 / 1000.0,
            ri.user_usec as f64 / 1000.0,
            ri.system_usec as f64 / 1000.0,
            mi.usage_usec as f64 / 1000.0,
            mi.user_usec as f64 / 1000.0,
            mi.system_usec as f64 / 1000.0,
        );
    }
    if let (Some(rm), Some(mm)) = (r.mem_after_warm, m.mem_after_warm) {
        println!(
            "Warm memory: R={:.1} MiB (anon {:.1}, file {:.1}, slab {:.1}) | M={:.1} MiB (anon {:.1}, file {:.1}, slab {:.1})",
            rm.current_bytes as f64 / 1048576.0,
            rm.anon_bytes as f64 / 1048576.0,
            rm.file_bytes as f64 / 1048576.0,
            rm.slab_bytes as f64 / 1048576.0,
            mm.current_bytes as f64 / 1048576.0,
            mm.anon_bytes as f64 / 1048576.0,
            mm.file_bytes as f64 / 1048576.0,
            mm.slab_bytes as f64 / 1048576.0,
        );
    }

    println!("\n### H1 Comparison: 0.75 CPU vs 2.00 CPU (Warm Exec Median ms)");
    println!(
        "| Query | R@0.75 | M@0.75 | R/M@0.75 | R@2.00 | M@2.00 | R/M@2.00 | R_CPU@0.75 | M_CPU@0.75 | R_Throt@0.75 | M_Throt@0.75 |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    let (mut sr75, mut sm75, mut sr20, mut sm20) = (0.0, 0.0, 0.0, 0.0);
    let (mut srcpu, mut smcpu, mut srth, mut smth) = (0.0, 0.0, 0.0, 0.0);
    for i in 0..r.exp_075.len() {
        let r75 = &r.exp_075[i];
        let m75 = &m.exp_075[i];
        let r20 = &r.exp_200[i];
        let m20 = &m.exp_200[i];
        sr75 += r75.warm_exec_median_ms;
        sm75 += m75.warm_exec_median_ms;
        sr20 += r20.warm_exec_median_ms;
        sm20 += m20.warm_exec_median_ms;
        let rc = r75.warm_cpu_median_ms.unwrap_or(0.0);
        let mc = m75.warm_cpu_median_ms.unwrap_or(0.0);
        let rt = r75.warm_throttled_median_ms.unwrap_or(0.0);
        let mt = m75.warm_throttled_median_ms.unwrap_or(0.0);
        srcpu += rc;
        smcpu += mc;
        srth += rt;
        smth += mt;
        println!(
            "| {} | {:.1} | {:.1} | {:.2}x | {:.1} | {:.1} | {:.2}x | {:.1} | {:.1} | {:.1} | {:.1} |",
            r75.query,
            r75.warm_exec_median_ms,
            m75.warm_exec_median_ms,
            r75.warm_exec_median_ms / m75.warm_exec_median_ms.max(1e-6),
            r20.warm_exec_median_ms,
            m20.warm_exec_median_ms,
            r20.warm_exec_median_ms / m20.warm_exec_median_ms.max(1e-6),
            rc,
            mc,
            rt,
            mt,
        );
    }
    println!(
        "| **SUM** | **{sr75:.1}** | **{sm75:.1}** | **{:.2}x** | **{sr20:.1}** | **{sm20:.1}** | **{:.2}x** | **{srcpu:.1}** | **{smcpu:.1}** | **{srth:.1}** | **{smth:.1}** |",
        sr75 / sm75.max(1e-6),
        sr20 / sm20.max(1e-6),
    );

    println!("\n### H2 Trace Replay Side-by-Side (R vs M)");
    println!(
        "| CPUs | Conc | R Wall (ms) | M Wall (ms) | R/M Wall | R p50/p99 (ms) | M p50/p99 (ms) | R CPU (ms) | M CPU (ms) | R/M CPU |"
    );
    println!("| ---: | ---: | ---: | ---: | ---: | --- | --- | ---: | ---: | ---: |");
    for (rr, mr) in r.replay_results.iter().zip(m.replay_results.iter()) {
        let rc = rr.cpu.map_or(0.0, |c| c.usage_usec as f64 / 1000.0);
        let mc = mr.cpu.map_or(0.0, |c| c.usage_usec as f64 / 1000.0);
        println!(
            "| {:.2} | {} | {:.1} | {:.1} | {:.2}x | {:.2}/{:.2} | {:.2}/{:.2} | {:.1} | {:.1} | {:.2}x |",
            rr.cpus,
            rr.concurrency,
            rr.wall_ms,
            mr.wall_ms,
            rr.wall_ms / mr.wall_ms.max(1e-6),
            rr.p50_ms,
            rr.p99_ms,
            mr.p50_ms,
            mr.p99_ms,
            rc,
            mc,
            rc / mc.max(1e-6),
        );
    }

    println!("\n### H2 Range-Size Sweep Side-by-Side (2.00 CPU, Conc=1)");
    println!(
        "| Range Size | R Wall (ms) | M Wall (ms) | R/M | R p50 (ms) | M p50 (ms) | R CPU ms/req | M CPU ms/req | R User/Sys (ms) | M User/Sys (ms) |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |");
    for (rs, ms) in r.sweep_results.iter().zip(m.sweep_results.iter()) {
        let sz = rs.label.strip_prefix("R (RustFS) ").unwrap_or(&rs.label);
        let rc_req = rs.cpu.map_or(0.0, |c| {
            (c.usage_usec as f64 / 1000.0) / rs.requests.max(1) as f64
        });
        let mc_req = ms.cpu.map_or(0.0, |c| {
            (c.usage_usec as f64 / 1000.0) / ms.requests.max(1) as f64
        });
        let rus = rs.cpu.map_or_else(
            || "-".into(),
            |c| {
                format!(
                    "{:.1}/{:.1}",
                    c.user_usec as f64 / 1000.0,
                    c.system_usec as f64 / 1000.0
                )
            },
        );
        let mus = ms.cpu.map_or_else(
            || "-".into(),
            |c| {
                format!(
                    "{:.1}/{:.1}",
                    c.user_usec as f64 / 1000.0,
                    c.system_usec as f64 / 1000.0
                )
            },
        );
        println!(
            "| {sz} | {:.1} | {:.1} | {:.2}x | {:.2} | {:.2} | {:.3} | {:.3} | {rus} | {mus} |",
            rs.wall_ms,
            ms.wall_ms,
            rs.wall_ms / ms.wall_ms.max(1e-6),
            rs.p50_ms,
            ms.p50_ms,
            rc_req,
            mc_req,
        );
    }

    println!(
        "\nProxy request counts: R={} total ({} GET-Range), M={} total ({} GET-Range)",
        r.proxy_records.len(),
        r.proxy_records
            .iter()
            .filter(|x| x.method == "GET" && x.range.is_some())
            .count(),
        m.proxy_records.len(),
        m.proxy_records
            .iter()
            .filter(|x| x.method == "GET" && x.range.is_some())
            .count(),
    );
}

fn median_sorted_f64(sorted: &[f64]) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let mid = sorted.len() / 2;
    if sorted.len().is_multiple_of(2) {
        f64::midpoint(sorted[mid - 1], sorted[mid])
    } else {
        sorted[mid]
    }
}

fn median_f64_opt(iter: impl Iterator<Item = f64>) -> Option<f64> {
    let mut vals: Vec<f64> = iter.collect();
    if vals.is_empty() {
        return None;
    }
    vals.sort_by(f64::total_cmp);
    Some(median_sorted_f64(&vals))
}

fn median_u64_opt(iter: impl Iterator<Item = u64>) -> Option<u64> {
    let mut vals: Vec<u64> = iter.collect();
    if vals.is_empty() {
        return None;
    }
    vals.sort_unstable();
    Some(vals[vals.len() / 2])
}

fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

// ---------- Compose Stack Harness (Stack R & Stack M with local.toml limits) ----------

struct PerfStack {
    repo: PathBuf,
    kind: StackKind,
    compose_file: &'static str,
    objstore_service: &'static str,
    directory: PathBuf,
    project: String,
    limits_path: PathBuf,
    needs_cleanup: bool,
}

impl PerfStack {
    fn new(
        repo: &Path,
        profile: &BenchProfile,
        locked: &LockedImages,
        kind: StackKind,
        extra_service_env: &[(&str, &str)],
        objstore_cpus_override: Option<f64>,
    ) -> Result<Self> {
        Self::new_with_tmpfs(
            repo,
            profile,
            locked,
            kind,
            extra_service_env,
            objstore_cpus_override,
            None,
        )
    }

    fn new_with_tmpfs(
        repo: &Path,
        profile: &BenchProfile,
        locked: &LockedImages,
        kind: StackKind,
        extra_service_env: &[(&str, &str)],
        objstore_cpus_override: Option<f64>,
        extra_tmpfs: Option<&str>,
    ) -> Result<Self> {
        let random = Command::new("openssl")
            .args(["rand", "-hex", "86"])
            .output()
            .context("run openssl rand")?;
        ensure!(random.status.success(), "openssl rand failed");
        let random = std::str::from_utf8(&random.stdout)?.trim();
        ensure!(
            random.len() == 172 && random.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid openssl rand output"
        );
        let project = format!("rdl-objperf-{}-{}", kind.as_str(), &random[..12]);
        let directory = std::env::temp_dir().join(&project);
        fs::create_dir_all(&directory)?;

        let (compose_file, objstore_service, s3_ep, wh_ep, lk_url, health_path) = match kind {
            StackKind::R => (
                "deploy/compose.yaml",
                "rustfs",
                "http://127.0.0.1:9000",
                "http://rustfs:9000",
                "http://127.0.0.1:8181",
                "/health/ready",
            ),
            StackKind::M => (
                "bench/stacks/m/compose.yaml",
                "minio",
                "http://127.0.0.1:19000",
                "http://minio:9000",
                "http://127.0.0.1:18181",
                "/minio/health/ready",
            ),
            StackKind::J => anyhow::bail!("PerfStack only supports R and M"),
        };

        let limits_path = directory.join("compose.limits.yaml");
        let mut limits_yaml = profile.compose_limits_yaml(kind)?;
        if let Some(cpus) = objstore_cpus_override {
            let needle = format!("  {objstore_service}:\n    cpus: {:.2}\n", BASELINE_CPUS);
            let replacement = format!("  {objstore_service}:\n    cpus: {cpus:.2}\n");
            if limits_yaml.contains(&needle) {
                limits_yaml = limits_yaml.replace(&needle, &replacement);
            }
        }
        if !extra_service_env.is_empty() {
            let mut env_block = String::from("    environment:\n");
            for (k, v) in extra_service_env {
                env_block.push_str(&format!("      {k}: \"{v}\"\n"));
            }
            let needle = format!("  {objstore_service}:\n");
            if let Some(pos) = limits_yaml.find(&needle) {
                let insert_at = pos + needle.len();
                limits_yaml.insert_str(insert_at, &env_block);
            }
        }
        if let Some(tmpfs_spec) = extra_tmpfs {
            let tmpfs_block = format!("    tmpfs:\n      - \"{tmpfs_spec}\"\n");
            let needle = format!("  {objstore_service}:\n");
            if let Some(pos) = limits_yaml.find(&needle) {
                let insert_at = pos + needle.len();
                limits_yaml.insert_str(insert_at, &tmpfs_block);
            }
        }
        fs::write(&limits_path, limits_yaml)?;

        let env_path = directory.join(".env");
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut env_file = options.open(&env_path)?;
        for (k, v) in locked.env_pairs_for(kind)? {
            writeln!(env_file, "{k}={v}")?;
        }
        let s3_access = format!("rdl{}", &random[112..128]);
        let s3_secret = &random[132..172];
        writeln!(env_file, "POSTGRES_USER=rdl_objperf")?;
        writeln!(env_file, "POSTGRES_PASSWORD={}", &random[16..64])?;
        writeln!(
            env_file,
            "LAKEKEEPER__PG_ENCRYPTION_KEY={}",
            &random[64..112]
        )?;
        writeln!(env_file, "RUSTFS_ACCESS_KEY={s3_access}")?;
        writeln!(env_file, "RUSTFS_SECRET_KEY={s3_secret}")?;
        writeln!(env_file, "MINIO_ROOT_USER={s3_access}")?;
        writeln!(env_file, "MINIO_ROOT_PASSWORD={s3_secret}")?;
        writeln!(env_file, "RDL_S3_ENDPOINT={s3_ep}")?;
        writeln!(env_file, "RDL_WAREHOUSE_S3_ENDPOINT={wh_ep}")?;
        writeln!(env_file, "RDL_LAKEKEEPER_URL={lk_url}")?;
        writeln!(env_file, "RDL_S3_HEALTH_PATH={health_path}")?;
        writeln!(env_file, "RDL_WAREHOUSE=lake")?;
        writeln!(env_file, "RDL_NAMESPACE=demo")?;

        Ok(Self {
            repo: repo.to_path_buf(),
            kind,
            compose_file,
            objstore_service,
            directory,
            project,
            limits_path,
            needs_cleanup: false,
        })
    }

    fn env_path(&self) -> PathBuf {
        self.directory.join(".env")
    }

    fn load_config(&self, overrides: &[(&str, &str)]) -> Result<Config> {
        let mut saved: Vec<(&str, Option<std::ffi::OsString>)> = OVERRIDDEN_ENV_KEYS
            .iter()
            .map(|&k| (k, std::env::var_os(k)))
            .collect();
        for &(k, _) in overrides {
            if !OVERRIDDEN_ENV_KEYS.contains(&k) {
                saved.push((k, std::env::var_os(k)));
            }
        }

        // SAFETY: Called on the single test main thread before creating the Tokio runtime.
        unsafe {
            for &k in &OVERRIDDEN_ENV_KEYS {
                std::env::remove_var(k);
            }
            std::env::set_var("RDL_ENV_FILE", self.env_path());
            for &(k, v) in overrides {
                std::env::set_var(k, v);
            }
        }
        let result = Config::from_env().context("load PerfStack Config");
        // SAFETY: Restoring env on the single test main thread.
        unsafe {
            for (k, prev) in saved {
                match prev {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
            }
        }
        result
    }

    fn compose_output(&self, args: &[&str]) -> Result<std::process::Output> {
        let mut cmd = Command::new("docker");
        cmd.current_dir(&self.repo)
            .args(["compose", "--env-file"])
            .arg(self.env_path())
            .args(["-p", &self.project, "-f", self.compose_file, "-f"])
            .arg(&self.limits_path)
            .args(args);
        for key in OVERRIDDEN_ENV_KEYS {
            cmd.env_remove(key);
        }
        cmd.output().context("run docker compose")
    }

    fn compose(&self, args: &[&str]) -> Result<()> {
        let output = self.compose_output(args)?;
        ensure!(
            output.status.success(),
            "docker compose {args:?} failed with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(())
    }

    fn objstore_container_id(&self) -> Result<String> {
        let ps = self.compose_output(&["ps", "-q", self.objstore_service])?;
        ensure!(
            ps.status.success(),
            "docker compose ps -q {} failed",
            self.objstore_service
        );
        let short_id = std::str::from_utf8(&ps.stdout)?.trim().to_owned();
        ensure!(!short_id.is_empty(), "empty container id");
        let inspect = Command::new("docker")
            .args(["inspect", "--format", "{{.Id}}", &short_id])
            .output()
            .context("docker inspect objstore")?;
        ensure!(inspect.status.success(), "docker inspect failed");
        Ok(std::str::from_utf8(&inspect.stdout)?.trim().to_owned())
    }

    fn up(&mut self) -> Result<()> {
        self.needs_cleanup = true;
        self.compose(&["up", "-d", "--wait", "--wait-timeout", "180"])
    }

    fn down(&mut self) -> Result<()> {
        self.needs_cleanup = false;
        self.compose(&["down", "-v"])
    }
}

impl Drop for PerfStack {
    fn drop(&mut self) {
        if self.needs_cleanup {
            let _ = self.down();
        }
        let _ = fs::remove_dir_all(&self.directory);
    }
}
