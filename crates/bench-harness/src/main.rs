mod sampler;
mod stats;
mod workload;

use clap::{Parser, Subcommand};
use mock_upstream::{spawn_mock_upstream, MockConfig};
use proxy_types::{RetryPolicy, RouteConfigDto, RoutesConfigFileDto};
use rusqlite::Connection;
use sampler::{ProcessSample, ProcessSampler};
use stats::{mann_whitney_u, ols_regression, quantiles};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use workload::{run_workload, WorkloadConfig, WorkloadResult};

#[derive(Debug, Parser)]
#[command(name = "bench-harness", about = "Memory, CPU, latency, and DB integrity benchmark harness")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run a soak benchmark on Rust llm-proxy against mock-upstream (memory leak OLS, latency, DB audit)
    Soak {
        #[arg(long, default_value_t = 1800)]
        duration: u64,

        #[arg(long, default_value_t = 120)]
        warmup: u64,

        #[arg(long, default_value_t = 12)]
        concurrency: usize,

        #[arg(long, default_value_t = 0.08)]
        fault_rate: f64,

        #[arg(long, default_value = "target/bench_results")]
        output_dir: PathBuf,

        #[arg(long)]
        rust_bin: Option<PathBuf>,
    },

    /// Run live A/B comparison between two proxy binaries against mock-upstream
    CompareLive {
        #[arg(long, default_value_t = 1800)]
        duration: u64,

        #[arg(long, default_value_t = 120)]
        warmup: u64,

        #[arg(long, default_value_t = 12)]
        concurrency: usize,

        #[arg(long, default_value_t = 0.08)]
        fault_rate: f64,

        #[arg(long, default_value = "target/bench_results")]
        output_dir: PathBuf,

        #[arg(long)]
        baseline_bin: PathBuf,

        #[arg(long)]
        candidate_bin: Option<PathBuf>,
    },

    /// Record process memory/CPU/handle samples for an existing PID to CSV
    Record {
        #[arg(long)]
        pid: u32,

        #[arg(long)]
        output: PathBuf,

        #[arg(long, default_value_t = 60)]
        duration: u64,

        #[arg(long, default_value_t = 1.0)]
        interval: f64,
    },

    /// Compare two recorded sample CSV files
    Compare {
        file1: PathBuf,
        file2: PathBuf,
    },
}

#[derive(Debug, Clone, Default)]
struct DbAudit {
    api_calls_count: i64,
    proxy_calls_count: i64,
    absorbed_429_sum: i64,
    input_tokens_sum: i64,
    output_tokens_sum: i64,
    error: Option<String>,
}

struct TargetRunOutput {
    samples: Vec<ProcessSample>,
    workload: WorkloadResult,
    db_audit: DbAudit,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Soak {
            duration,
            warmup,
            concurrency,
            fault_rate,
            output_dir,
            rust_bin,
        } => {
            run_soak(duration, warmup, concurrency, fault_rate, output_dir, rust_bin).await?;
        }
        Commands::CompareLive {
            duration,
            warmup,
            concurrency,
            fault_rate,
            output_dir,
            baseline_bin,
            candidate_bin,
        } => {
            run_compare_live(
                duration,
                warmup,
                concurrency,
                fault_rate,
                output_dir,
                baseline_bin,
                candidate_bin,
            )
            .await?;
        }
        Commands::Record {
            pid,
            output,
            duration,
            interval,
        } => {
            run_record(pid, &output, duration, interval).await?;
        }
        Commands::Compare { file1, file2 } => {
            run_compare_csvs(&file1, &file2)?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_proxy_binary(
    bin_path: &Path,
    mock_base_url: &str,
    duration: u64,
    warmup: u64,
    concurrency: usize,
    seed: u64,
    label: &str,
) -> Result<TargetRunOutput, Box<dyn std::error::Error>> {
    let run_dir = std::env::temp_dir().join(format!("bench_{}_{}", label.to_lowercase(), uuid::Uuid::new_v4()));
    let db_path = setup_isolated_env(&run_dir, mock_base_url)?;
    let port = pick_free_port()?;
    let log_file = File::create(run_dir.join("proxy.log"))?;
    let log_err = log_file.try_clone()?;

    println!("[bench-harness] Launching {label} ({}) on port {port}...", bin_path.display());
    let mut cmd = Command::new(bin_path);
    cmd.arg("--no-dash-gate")
        .arg("--port")
        .arg(port.to_string())
        .arg("--host")
        .arg("127.0.0.1")
        .arg("--db")
        .arg(&db_path)
        .arg("--pid-file")
        .arg(run_dir.join(".proxy.pid"))
        .env("LLM_PROXY_REPO_ROOT", &run_dir)
        .env("TELEMETRY_DB_PATH", &db_path)
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err));

    let out = execute_target_run(cmd, port, &db_path, duration, warmup, concurrency, seed, label).await;
    let _ = fs::remove_dir_all(&run_dir);
    out
}

async fn run_soak(
    duration: u64,
    warmup: u64,
    concurrency: usize,
    fault_rate: f64,
    output_dir: PathBuf,
    rust_bin: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(&output_dir)?;

    let mock = spawn_mock_upstream(MockConfig {
        port: 0,
        fault_rate,
        ..Default::default()
    })
    .await?;
    println!(
        "[bench-harness] mock-upstream listening at {} (fault_rate={:.3})",
        mock.base_url(),
        fault_rate
    );

    let repo_root = find_repo_root();
    let rust_exe = rust_bin.unwrap_or_else(|| find_rust_bin(&repo_root));
    let seed = 0xDEAD_BEEF_CAFE_BABEu64;

    let rs_run = run_proxy_binary(
        &rust_exe,
        &mock.base_url(),
        duration,
        warmup,
        concurrency,
        seed,
        "Rust",
    )
    .await?;
    write_samples_csv(&output_dir.join("rust_samples.csv"), &rs_run.samples)?;

    mock.shutdown();

    let report = build_soak_report(&rs_run, duration, warmup, concurrency, fault_rate);
    let report_path = output_dir.join("soak_report.md");
    fs::write(&report_path, &report)?;

    println!("\n{report}");
    println!(
        "[bench-harness] Artifacts written to {}",
        output_dir.display()
    );
    Ok(())
}

async fn run_compare_live(
    duration: u64,
    warmup: u64,
    concurrency: usize,
    fault_rate: f64,
    output_dir: PathBuf,
    baseline_bin: PathBuf,
    candidate_bin: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(&output_dir)?;

    let mock = spawn_mock_upstream(MockConfig {
        port: 0,
        fault_rate,
        ..Default::default()
    })
    .await?;
    println!(
        "[bench-harness] mock-upstream listening at {} (fault_rate={:.3})",
        mock.base_url(),
        fault_rate
    );

    let repo_root = find_repo_root();
    let cand_exe = candidate_bin.unwrap_or_else(|| find_rust_bin(&repo_root));
    let seed = 0xDEAD_BEEF_CAFE_BABEu64;

    let base_run = run_proxy_binary(
        &baseline_bin,
        &mock.base_url(),
        duration,
        warmup,
        concurrency,
        seed,
        "Baseline",
    )
    .await?;
    write_samples_csv(&output_dir.join("baseline_samples.csv"), &base_run.samples)?;

    mock.reset_stats();

    let cand_run = run_proxy_binary(
        &cand_exe,
        &mock.base_url(),
        duration,
        warmup,
        concurrency,
        seed,
        "Candidate",
    )
    .await?;
    write_samples_csv(&output_dir.join("candidate_samples.csv"), &cand_run.samples)?;

    mock.shutdown();

    let report = build_comparison_report(&base_run, &cand_run, duration, warmup, concurrency, fault_rate);
    let report_path = output_dir.join("comparison_report.md");
    fs::write(&report_path, &report)?;

    println!("\n{report}");
    println!(
        "[bench-harness] Artifacts written to {}",
        output_dir.display()
    );
    Ok(())
}

struct ChildGuard(Option<Child>);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut c) = self.0.take() {
            terminate_child(&mut c);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_target_run(
    mut cmd: Command,
    port: u16,
    db_path: &Path,
    duration: u64,
    warmup: u64,
    concurrency: usize,
    seed: u64,
    label: &str,
) -> Result<TargetRunOutput, Box<dyn std::error::Error>> {
    let mut child = ChildGuard(Some(
        cmd.spawn()
            .map_err(|e| format!("Failed spawning {label} proxy: {e}"))?,
    ));
    let pid = child.0.as_ref().unwrap().id();

    let health_url = format!("http://127.0.0.1:{port}/health");
    if let Err(e) = wait_for_health(&health_url, Duration::from_secs(30), child.0.as_mut().unwrap()).await {
        return Err(e.into());
    }
    println!("[bench-harness] {label} proxy ready (pid={pid})");

    let stop_flag = Arc::new(AtomicBool::new(false));
    let samples = Arc::new(Mutex::new(Vec::<ProcessSample>::new()));

    let sampler_handle = {
        let stop_flag = Arc::clone(&stop_flag);
        let samples = Arc::clone(&samples);
        tokio::spawn(async move {
            let mut sampler = match ProcessSampler::new(pid) {
                Ok(s) => s,
                Err(_) => return,
            };
            while !stop_flag.load(Ordering::Relaxed) {
                if let Ok(s) = sampler.sample() {
                    samples.lock().await.push(s);
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
    };

    let wl_cfg = WorkloadConfig {
        duration_secs: duration,
        warmup_secs: warmup,
        concurrency,
        seed,
        proxy_base_url: format!("http://127.0.0.1:{port}"),
    };
    let wl_res = run_workload(&wl_cfg).await;

    stop_flag.store(true, Ordering::Relaxed);
    let _ = sampler_handle.await;

    let workload = wl_res?;

    if let Some(ref mut ch) = child.0 {
        if let Ok(Some(exit_st)) = ch.try_wait() {
            eprintln!("[bench-harness] WARNING: {label} proxy exited prematurely during workload with {exit_st}");
            let log_p = db_path.parent().unwrap_or(db_path).parent().unwrap_or(db_path).join("proxy.log");
            if let Ok(txt) = fs::read_to_string(&log_p) {
                let tail: Vec<&str> = txt.lines().rev().take(30).collect();
                for l in tail.into_iter().rev() {
                    eprintln!("  [{label} log] {l}");
                }
            }
        }
    }

    // Allow background DB writer to commit final WAL batch before termination
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(child);
    tokio::time::sleep(Duration::from_millis(250)).await;

    let collected_samples = samples.lock().await.clone();
    let db_audit = audit_sqlite_db(db_path);

    Ok(TargetRunOutput {
        samples: collected_samples,
        workload,
        db_audit,
    })
}

fn setup_isolated_env(dir: &Path, mock_base_url: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let data_dir = dir.join("data");
    fs::create_dir_all(&data_dir)?;
    fs::write(dir.join(".env"), "")?;

    let default_route = RouteConfigDto {
        id: "default".to_string(),
        name: "Mock Upstream".to_string(),
        pattern: ".*".to_string(),
        upstream_url: mock_base_url.to_string(),
        max_concurrent: 8,
        slot_cooldown_ms: 20,
        retry_policy: RetryPolicy {
            max_retries: 3,
            ..RetryPolicy::default()
        },
        is_default: true,
        ..RouteConfigDto::default()
    };

    let routes_cfg = RoutesConfigFileDto {
        default_route,
        routes: Vec::new(),
    };
    let routes_json = serde_json::to_string_pretty(&routes_cfg)?;
    fs::write(data_dir.join("model_routes.json"), routes_json)?;

    Ok(data_dir.join("llm_telemetry.db"))
}

async fn wait_for_health(
    url: &str,
    timeout: Duration,
    child: &mut Child,
) -> Result<(), String> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .map_err(|e| format!("Failed creating health client: {e}"))?;
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(Some(status)) = child.try_wait() {
            return Err(format!("Proxy exited prematurely with status {status}"));
        }
        if let Ok(resp) = client.get(url).send().await {
            if resp.status().is_success() {
                return Ok(());
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    Err(format!("Timed out waiting for health check at {url}"))
}

fn terminate_child(child: &mut Child) {
    let pid = child.id();
    #[cfg(windows)]
    {
        let _ = Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    #[cfg(unix)]
    {
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn audit_sqlite_db(db_path: &Path) -> DbAudit {
    if !db_path.exists() {
        return DbAudit {
            error: Some(format!("DB file missing: {}", db_path.display())),
            ..Default::default()
        };
    }
    let conn = match Connection::open(db_path) {
        Ok(c) => c,
        Err(e) => {
            return DbAudit {
                error: Some(format!("Failed opening DB: {e}")),
                ..Default::default()
            };
        }
    };

    let api_calls_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM api_calls", [], |r| r.get(0))
        .unwrap_or(0);
    let proxy_calls_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM proxy_calls", [], |r| r.get(0))
        .unwrap_or(0);
    let absorbed_429_sum: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(absorbed_429), 0) FROM proxy_calls",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let input_tokens_sum: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(input_tokens), 0) FROM api_calls",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let output_tokens_sum: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(output_tokens), 0) FROM api_calls",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);

    DbAudit {
        api_calls_count,
        proxy_calls_count,
        absorbed_429_sum,
        input_tokens_sum,
        output_tokens_sum,
        error: None,
    }
}

fn build_soak_report(
    rs: &TargetRunOutput,
    duration: u64,
    warmup: u64,
    concurrency: usize,
    fault_rate: f64,
) -> String {
    let meas: Vec<&ProcessSample> = rs
        .samples
        .iter()
        .filter(|s| s.elapsed_s >= warmup as f64)
        .collect();

    let xs: Vec<f64> = meas.iter().map(|s| s.elapsed_s).collect();
    let ys: Vec<f64> = meas.iter().map(|s| s.private_mb).collect();
    let ols = ols_regression(&xs, &ys);
    let h_delta = handle_delta(&meas);
    let total_reqs = rs.workload.warmup_requests + rs.workload.measurement.total_requests;
    let cpu_per_1k = cpu_ms_per_1k(&rs.samples, total_reqs);
    let oh = quantiles(&rs.workload.measurement.ttfb_overhead_ms);
    let rss_peak = meas.iter().map(|s| s.rss_mb).fold(0.0_f64, f64::max);

    format!(
        "# Rust `llm-proxy` Soak Benchmark Report\n\n\
        - **Duration**: {duration}s (warmup {warmup}s)\n\
        - **Concurrency**: {concurrency}\n\
        - **Mock Fault Rate**: {fault_rate:.3}\n\n\
        ## Memory & Resource Usage (Measurement Window)\n\n\
        | Metric | Rust `llm-proxy` |\n\
        | --- | ---: |\n\
        | Peak RSS (MB) | {rss_peak:.2} |\n\
        | PrivateBytes OLS Slope (MB/hr) | {slope:.4} |\n\
        | Slope 95% CI (MB/hr) | [{ci_lo:.4}, {ci_hi:.4}] |\n\
        | Slope p-value ($R^2$) | {p:.4e} ({r2:.3}) |\n\
        | Handle Delta | {h_delta} |\n\
        | CPU ms / 1k reqs | {cpu_per_1k:.2} |\n\n\
        ## Proxy-Added TTFB Overhead (ms)\n\n\
        | Quantile | Rust `llm-proxy` |\n\
        | --- | ---: |\n\
        | min | {min:.2} |\n\
        | p50 | {p50:.2} |\n\
        | p90 | {p90:.2} |\n\
        | p95 | {p95:.2} |\n\
        | p99 | {p99:.2} |\n\
        | p99.9 | {p999:.2} |\n\
        | max | {max:.2} |\n\
        | mean | {mean:.2} |\n\n\
        ## Workload & SQLite DB Integrity Audit\n\n\
        | Metric | Rust `llm-proxy` |\n\
        | --- | ---: |\n\
        | Total Requests (Warmup + Meas) | {total_reqs} |\n\
        | Measurement 2xx Completed | {ok} |\n\
        | Measurement Failed | {fail} |\n\
        | DB `api_calls` rows | {api} |\n\
        | DB `proxy_calls` rows | {proxy} |\n\
        | DB `absorbed_429` sum | {c429} |\n\
        | DB `input_tokens` sum | {in_tok} |\n\
        | DB `output_tokens` sum | {out_tok} |\n\
        | DB Audit Error | {err} |\n",
        slope = ols.slope_per_hour,
        ci_lo = ols.ci95_low,
        ci_hi = ols.ci95_high,
        p = ols.p_value,
        r2 = ols.r2,
        min = oh.min,
        p50 = oh.p50,
        p90 = oh.p90,
        p95 = oh.p95,
        p99 = oh.p99,
        p999 = oh.p999,
        max = oh.max,
        mean = oh.mean,
        ok = rs.workload.measurement.completed_ok,
        fail = rs.workload.measurement.failed_requests,
        api = rs.db_audit.api_calls_count,
        proxy = rs.db_audit.proxy_calls_count,
        c429 = rs.db_audit.absorbed_429_sum,
        in_tok = rs.db_audit.input_tokens_sum,
        out_tok = rs.db_audit.output_tokens_sum,
        err = rs.db_audit.error.as_deref().unwrap_or("none"),
    )
}

fn build_comparison_report(
    py: &TargetRunOutput,
    rs: &TargetRunOutput,
    duration: u64,
    warmup: u64,
    concurrency: usize,
    fault_rate: f64,
) -> String {
    let py_meas: Vec<&ProcessSample> = py
        .samples
        .iter()
        .filter(|s| s.elapsed_s >= warmup as f64)
        .collect();
    let rs_meas: Vec<&ProcessSample> = rs
        .samples
        .iter()
        .filter(|s| s.elapsed_s >= warmup as f64)
        .collect();

    let py_xs: Vec<f64> = py_meas.iter().map(|s| s.elapsed_s).collect();
    let py_ys: Vec<f64> = py_meas.iter().map(|s| s.private_mb).collect();
    let py_ols = ols_regression(&py_xs, &py_ys);

    let rs_xs: Vec<f64> = rs_meas.iter().map(|s| s.elapsed_s).collect();
    let rs_ys: Vec<f64> = rs_meas.iter().map(|s| s.private_mb).collect();
    let rs_ols = ols_regression(&rs_xs, &rs_ys);

    let py_handle_delta = handle_delta(&py_meas);
    let rs_handle_delta = handle_delta(&rs_meas);

    let py_total_reqs = py.workload.warmup_requests + py.workload.measurement.total_requests;
    let rs_total_reqs = rs.workload.warmup_requests + rs.workload.measurement.total_requests;

    let py_cpu_per_1k = cpu_ms_per_1k(&py.samples, py_total_reqs);
    let rs_cpu_per_1k = cpu_ms_per_1k(&rs.samples, rs_total_reqs);

    let py_oh = quantiles(&py.workload.measurement.ttfb_overhead_ms);
    let rs_oh = quantiles(&rs.workload.measurement.ttfb_overhead_ms);
    let (u_stat, z_score, mw_p) = mann_whitney_u(
        &py.workload.measurement.ttfb_overhead_ms,
        &rs.workload.measurement.ttfb_overhead_ms,
    );

    let py_rss_peak = py_meas.iter().map(|s| s.rss_mb).fold(0.0_f64, f64::max);
    let rs_rss_peak = rs_meas.iter().map(|s| s.rss_mb).fold(0.0_f64, f64::max);

    format!(
        "# Proxy Benchmark Comparison Report\n\n\
        - **Duration**: {duration}s (warmup {warmup}s)\n\
        - **Concurrency**: {concurrency}\n\
        - **Mock Fault Rate**: {fault_rate:.3}\n\n\
        ## Memory & Resource Usage (Measurement Window)\n\n\
        | Metric | Baseline | Candidate |\n\
        | --- | ---: | ---: |\n\
        | Peak RSS (MB) | {py_rss_peak:.2} | {rs_rss_peak:.2} |\n\
        | PrivateBytes OLS Slope (MB/hr) | {py_slope:.4} | {rs_slope:.4} |\n\
        | Slope 95% CI (MB/hr) | [{py_ci_lo:.4}, {py_ci_hi:.4}] | [{rs_ci_lo:.4}, {rs_ci_hi:.4}] |\n\
        | Slope p-value ($R^2$) | {py_p:.4e} ({py_r2:.3}) | {rs_p:.4e} ({rs_r2:.3}) |\n\
        | Handle Delta | {py_handle_delta} | {rs_handle_delta} |\n\
        | CPU ms / 1k reqs | {py_cpu_per_1k:.2} | {rs_cpu_per_1k:.2} |\n\n\
        ## Proxy-Added TTFB Overhead (ms)\n\n\
        | Quantile | Baseline | Candidate |\n\
        | --- | ---: | ---: |\n\
        | min | {py_min:.2} | {rs_min:.2} |\n\
        | p50 | {py_p50:.2} | {rs_p50:.2} |\n\
        | p90 | {py_p90:.2} | {rs_p90:.2} |\n\
        | p95 | {py_p95:.2} | {rs_p95:.2} |\n\
        | p99 | {py_p99:.2} | {rs_p99:.2} |\n\
        | p99.9 | {py_p999:.2} | {rs_p999:.2} |\n\
        | max | {py_max:.2} | {rs_max:.2} |\n\
        | mean | {py_mean:.2} | {rs_mean:.2} |\n\n\
        - **Mann-Whitney U**: $U = {u_stat:.1}$, $z = {z_score:.3}$, $p = {mw_p:.4e}$\n\n\
        ## Workload & SQLite DB Integrity Audit\n\n\
        | Metric | Baseline | Candidate |\n\
        | --- | ---: | ---: |\n\
        | Total Requests (Warmup + Meas) | {py_total_reqs} | {rs_total_reqs} |\n\
        | Measurement 2xx Completed | {py_ok} | {rs_ok} |\n\
        | Measurement Failed | {py_fail} | {rs_fail} |\n\
        | DB `api_calls` rows | {py_api} | {rs_api} |\n\
        | DB `proxy_calls` rows | {py_proxy} | {rs_proxy} |\n\
        | DB `absorbed_429` sum | {py_429} | {rs_429} |\n\
        | DB `input_tokens` sum | {py_in_tok} | {rs_in_tok} |\n\
        | DB `output_tokens` sum | {py_out_tok} | {rs_out_tok} |\n\
        | DB Audit Error | {py_err} | {rs_err} |\n",
        py_slope = py_ols.slope_per_hour,
        rs_slope = rs_ols.slope_per_hour,
        py_ci_lo = py_ols.ci95_low,
        py_ci_hi = py_ols.ci95_high,
        rs_ci_lo = rs_ols.ci95_low,
        rs_ci_hi = rs_ols.ci95_high,
        py_p = py_ols.p_value,
        py_r2 = py_ols.r2,
        rs_p = rs_ols.p_value,
        rs_r2 = rs_ols.r2,
        py_min = py_oh.min,
        rs_min = rs_oh.min,
        py_p50 = py_oh.p50,
        rs_p50 = rs_oh.p50,
        py_p90 = py_oh.p90,
        rs_p90 = rs_oh.p90,
        py_p95 = py_oh.p95,
        rs_p95 = rs_oh.p95,
        py_p99 = py_oh.p99,
        rs_p99 = rs_oh.p99,
        py_p999 = py_oh.p999,
        rs_p999 = rs_oh.p999,
        py_max = py_oh.max,
        rs_max = rs_oh.max,
        py_mean = py_oh.mean,
        rs_mean = rs_oh.mean,
        py_ok = py.workload.measurement.completed_ok,
        rs_ok = rs.workload.measurement.completed_ok,
        py_fail = py.workload.measurement.failed_requests,
        rs_fail = rs.workload.measurement.failed_requests,
        py_api = py.db_audit.api_calls_count,
        rs_api = rs.db_audit.api_calls_count,
        py_proxy = py.db_audit.proxy_calls_count,
        rs_proxy = rs.db_audit.proxy_calls_count,
        py_429 = py.db_audit.absorbed_429_sum,
        rs_429 = rs.db_audit.absorbed_429_sum,
        py_in_tok = py.db_audit.input_tokens_sum,
        rs_in_tok = rs.db_audit.input_tokens_sum,
        py_out_tok = py.db_audit.output_tokens_sum,
        rs_out_tok = rs.db_audit.output_tokens_sum,
        py_err = py.db_audit.error.as_deref().unwrap_or("none"),
        rs_err = rs.db_audit.error.as_deref().unwrap_or("none"),
    )
}

fn handle_delta(samples: &[&ProcessSample]) -> i64 {
    match (samples.first(), samples.last()) {
        (Some(a), Some(b)) => (b.handles as i64) - (a.handles as i64),
        _ => 0,
    }
}

fn cpu_ms_per_1k(samples: &[ProcessSample], total_reqs: u64) -> f64 {
    if total_reqs == 0 {
        return 0.0;
    }
    let total_cpu_ms = samples.last().map(|s| s.cpu_ms_total).unwrap_or(0.0);
    (total_cpu_ms / (total_reqs as f64)) * 1000.0
}

async fn run_record(
    pid: u32,
    output: &Path,
    duration: u64,
    interval: f64,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut sampler = ProcessSampler::new(pid).map_err(std::io::Error::other)?;
    let mut samples = Vec::new();
    let end = Instant::now() + Duration::from_secs(duration);
    let sleep_dur = Duration::from_secs_f64(interval.max(0.05));

    while Instant::now() < end {
        match sampler.sample() {
            Ok(s) => samples.push(s),
            Err(e) => {
                eprintln!("[bench-harness] Sampling stopped: {e}");
                break;
            }
        }
        tokio::time::sleep(sleep_dur).await;
    }

    write_samples_csv(output, &samples)?;
    println!(
        "[bench-harness] Recorded {} samples to {}",
        samples.len(),
        output.display()
    );
    Ok(())
}

fn run_compare_csvs(file1: &Path, file2: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let s1 = read_samples_csv(file1)?;
    let s2 = read_samples_csv(file2)?;

    let xs1: Vec<f64> = s1.iter().map(|s| s.elapsed_s).collect();
    let ys1: Vec<f64> = s1.iter().map(|s| s.private_mb).collect();
    let ols1 = ols_regression(&xs1, &ys1);

    let xs2: Vec<f64> = s2.iter().map(|s| s.elapsed_s).collect();
    let ys2: Vec<f64> = s2.iter().map(|s| s.private_mb).collect();
    let ols2 = ols_regression(&xs2, &ys2);

    let peak1 = s1.iter().map(|s| s.rss_mb).fold(0.0_f64, f64::max);
    let peak2 = s2.iter().map(|s| s.rss_mb).fold(0.0_f64, f64::max);

    let hd1 = s1
        .first()
        .zip(s1.last())
        .map(|(a, b)| b.handles as i64 - a.handles as i64)
        .unwrap_or(0);
    let hd2 = s2
        .first()
        .zip(s2.last())
        .map(|(a, b)| b.handles as i64 - a.handles as i64)
        .unwrap_or(0);

    println!("File 1: {} ({} samples)", file1.display(), s1.len());
    println!(
        "  Peak RSS: {peak1:.2} MB | PrivateBytes slope: {:.4} MB/hr (95% CI [{:.4}, {:.4}], p={:.4e}) | Handle delta: {hd1}",
        ols1.slope_per_hour, ols1.ci95_low, ols1.ci95_high, ols1.p_value
    );
    println!("File 2: {} ({} samples)", file2.display(), s2.len());
    println!(
        "  Peak RSS: {peak2:.2} MB | PrivateBytes slope: {:.4} MB/hr (95% CI [{:.4}, {:.4}], p={:.4e}) | Handle delta: {hd2}",
        ols2.slope_per_hour, ols2.ci95_low, ols2.ci95_high, ols2.p_value
    );
    Ok(())
}

fn write_samples_csv(path: &Path, samples: &[ProcessSample]) -> Result<(), std::io::Error> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let mut f = File::create(path)?;
    writeln!(
        f,
        "elapsed_s,rss_mb,private_mb,cpu_ms_total,cpu_percent,threads,handles"
    )?;
    for s in samples {
        writeln!(
            f,
            "{:.3},{:.3},{:.3},{:.3},{:.2},{},{}",
            s.elapsed_s, s.rss_mb, s.private_mb, s.cpu_ms_total, s.cpu_percent, s.threads, s.handles
        )?;
    }
    Ok(())
}

fn read_samples_csv(path: &Path) -> Result<Vec<ProcessSample>, Box<dyn std::error::Error>> {
    let f = File::open(path)?;
    let reader = BufReader::new(f);
    let mut out = Vec::new();
    for (idx, line) in reader.lines().enumerate() {
        let line = line?;
        if idx == 0 || line.trim().is_empty() {
            continue;
        }
        let cols: Vec<&str> = line.split(',').collect();
        if cols.len() < 7 {
            continue;
        }
        out.push(ProcessSample {
            elapsed_s: cols[0].parse()?,
            rss_mb: cols[1].parse()?,
            private_mb: cols[2].parse()?,
            cpu_ms_total: cols[3].parse()?,
            cpu_percent: cols[4].parse()?,
            threads: cols[5].parse()?,
            handles: cols[6].parse()?,
        });
    }
    Ok(out)
}

fn pick_free_port() -> Result<u16, std::io::Error> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

fn find_repo_root() -> PathBuf {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    for ancestor in cwd.ancestors() {
        if (ancestor.join("Cargo.toml").is_file() && ancestor.join("crates").is_dir())
            || ancestor.join("dashboard").join("server.py").is_file()
        {
            return ancestor.to_path_buf();
        }
    }
    cwd
}

fn find_rust_bin(repo_root: &Path) -> PathBuf {
    let bin_name = if cfg!(windows) {
        "llm-proxy.exe"
    } else {
        "llm-proxy"
    };
    let rel = repo_root
        .join("target")
        .join("release")
        .join(bin_name);
    if rel.is_file() {
        return rel;
    }
    let dbg = repo_root
        .join("target")
        .join("debug")
        .join(bin_name);
    if dbg.is_file() {
        return dbg;
    }
    PathBuf::from(bin_name)
}
