use clap::Parser;
use llm_proxy::auth::ProxyAuthenticator;
use llm_proxy::budget::RollingTokenBudget;
use llm_proxy::dash_gate::{build_dash_gate_router, DashGate, ProxyController};
use llm_proxy::db_writer::{init_db_sync, TelemetryDbWriter};
use llm_proxy::inspector::RawInspector;
use llm_proxy::load_monitor::ServerLoadMonitor;
use llm_proxy::router::ModelRouter;
use llm_proxy::secrets::{default_env_path_for, global_scrubber};
use llm_proxy::state::{AppState, ProxyLogger};
use parking_lot::RwLock;
use proxy_types::{ModelMapping, DEFAULT_UPSTREAM_URL};
use reqwest::Client;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

#[derive(Parser, Debug)]
#[command(name = "llm-proxy", about = "High-efficiency Rust LLM Telemetry Proxy & On-Demand Dashboard Supervisor")]
struct Cli {
    #[arg(long, default_value_t = 9090)]
    port: u16,

    #[arg(long, default_value = "0.0.0.0")]
    host: String,

    #[arg(long)]
    upstream: Option<String>,

    #[arg(long)]
    token_limit: Option<u64>,

    #[arg(long)]
    max_concurrent: Option<usize>,

    #[arg(long)]
    slot_cooldown_ms: Option<u64>,

    #[arg(long)]
    retry_429_max: Option<u32>,

    #[arg(long)]
    db: Option<PathBuf>,

    #[arg(long)]
    pid_file: Option<PathBuf>,

    #[arg(long)]
    routes_file: Option<PathBuf>,

    #[arg(long)]
    env_file: Option<PathBuf>,

    #[arg(long)]
    log_file: Option<PathBuf>,

    #[arg(long)]
    logger_file: Option<PathBuf>,

    #[arg(long)]
    status_api: Option<String>,

    #[arg(long, default_value = "127.0.0.1")]
    dash_host: String,

    #[arg(long, default_value_t = 9118)]
    dash_port: u16,

    #[arg(long, default_value_t = 600)]
    dash_idle_secs: u64,

    #[arg(long, default_value_t = false)]
    no_dash_gate: bool,

    /// Periodic memory telemetry log interval in seconds when built with `--features mem-prof` (0 to disable)
    #[arg(long)]
    mem_log_secs: Option<u64>,
}

fn resolve_repo_root() -> PathBuf {
    for env_key in ["LLM_PROXY_REPO_ROOT", "REPO_ROOT"] {
        if let Ok(v) = std::env::var(env_key) {
            let p = PathBuf::from(v);
            if p.is_dir() {
                return p;
            }
        }
    }
    if let Ok(cwd) = std::env::current_dir() {
        for anc in cwd.ancestors() {
            if (anc.join("Cargo.toml").is_file() && anc.join("crates").is_dir())
                || anc.join("dashboard").join("server.py").is_file()
            {
                return anc.to_path_buf();
            }
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        for anc in exe.ancestors() {
            if (anc.join("Cargo.toml").is_file() && anc.join("crates").is_dir())
                || anc.join("dashboard").join("server.py").is_file()
            {
                return anc.to_path_buf();
            }
        }
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

fn resolve_env_path(cli_env: Option<PathBuf>, routes_path: &Path) -> Option<PathBuf> {
    if cli_env.is_some() {
        return cli_env;
    }
    if let Ok(override_path) = std::env::var("LLM_PROXY_ENV_FILE") {
        if !override_path.trim().is_empty() {
            return Some(PathBuf::from(override_path));
        }
    }
    default_env_path_for(Some(routes_path))
}

fn main() {
    llm_proxy::allocator::configure_low_rss_allocator();
    let cli = Cli::parse();
    let worker_threads = std::thread::available_parallelism()
        .map(|n| n.get().clamp(2, 4))
        .unwrap_or(2);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .max_blocking_threads(8)
        .thread_keep_alive(Duration::from_secs(30))
        .thread_stack_size(1024 * 1024)
        .enable_all()
        .build()
        .expect("Failed building Tokio runtime");
    runtime.block_on(async_main(cli));
}

async fn async_main(cli: Cli) {
    let repo_root = resolve_repo_root();
    let data_dir = repo_root.join("data");

    let db_path = cli
        .db
        .or_else(|| std::env::var("TELEMETRY_DB_PATH").ok().map(PathBuf::from))
        .unwrap_or_else(|| data_dir.join("llm_telemetry.db"));
    let pid_file = cli.pid_file.unwrap_or_else(|| data_dir.join(".proxy.pid"));
    let routes_file = cli
        .routes_file
        .unwrap_or_else(|| data_dir.join("model_routes.json"));
    let env_file = resolve_env_path(cli.env_file, &routes_file);
    let log_file = cli.log_file.or_else(|| Some(data_dir.join("proxy.log")));
    let raw_logger_file = cli
        .logger_file
        .or_else(|| std::env::var("LOGGER_FILE_PATH").ok().map(PathBuf::from))
        .unwrap_or_else(|| repo_root.join("logger").join("payloads.jsonl"));
    let token_budget_file = db_path
        .parent()
        .map(|p| p.join("token_budget.json"))
        .unwrap_or_else(|| data_dir.join("token_budget.json"));

    let scrubber = Arc::clone(global_scrubber());
    let logger = ProxyLogger::new(log_file, Arc::clone(&scrubber));

    if let Err(e) = init_db_sync(&db_path) {
        logger.tlog(&format!("[telemetry] Failed initializing SQLite DB at {}: {e}", db_path.display()));
    }

    let router = Arc::new(ModelRouter::new(Some(routes_file.clone()), env_file.clone()));
    let env_mc = std::env::var("MAX_CONCURRENT").ok().and_then(|v| v.parse().ok());
    let env_cd = std::env::var("CONCURRENCY_SLOT_COOLDOWN_MS").ok().and_then(|v| v.parse().ok());
    let env_retry = std::env::var("RETRY_429_MAX").ok().and_then(|v| v.parse().ok());

    let upstream_override = cli
        .upstream
        .as_deref()
        .filter(|u| !u.is_empty() && *u != DEFAULT_UPSTREAM_URL);
    router.apply_default_overrides(
        cli.max_concurrent.or(env_mc),
        cli.slot_cooldown_ms.or(env_cd),
        cli.retry_429_max.or(env_retry),
        upstream_override,
    );

    let authenticator = Arc::new(ProxyAuthenticator::with_scrubber(
        env_file.clone(),
        Arc::clone(&scrubber),
    ));

    let env_tl = std::env::var("DAILY_TOKEN_LIMIT")
        .ok()
        .and_then(|v| proxy_types::parse_token_limit_str(&v));
    let budget = RollingTokenBudget::from_config(
        cli.token_limit.or(env_tl),
        Some(db_path.clone()),
        Some(token_budget_file),
    );
    budget.spawn_persister();

    let db_writer = Arc::new(
        TelemetryDbWriter::start(&db_path).expect("Failed starting SQLite telemetry writer"),
    );
    let http_client = Client::builder()
        .tcp_nodelay(true)
        .pool_max_idle_per_host(32)
        .pool_idle_timeout(Duration::from_secs(90))
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(Duration::from_secs(30))
        .build()
        .expect("Failed building reqwest client");

    let mapping = ModelMapping::load_from_repo(&repo_root);
    let load_monitor = ServerLoadMonitor::with_client(
        cli.status_api.clone(),
        mapping.clone(),
        http_client.clone(),
    );

    let raw_inspector = RawInspector::new(raw_logger_file, repo_root.clone(), Arc::clone(&scrubber));
    let default_upstream = router.default_upstream_url();

    let state = AppState::new(
        Arc::clone(&router),
        Arc::clone(&authenticator),
        Arc::clone(&budget),
        db_writer.clone(),
        db_path.clone(),
        load_monitor,
        Arc::new(RwLock::new(mapping)),
        http_client,
        raw_inspector,
        Arc::clone(&logger),
        default_upstream.clone(),
        repo_root.clone(),
    );

    let mem_prof_tag = if cfg!(feature = "mem-prof") {
        " + mem-prof"
    } else {
        ""
    };
    logger.tlog(&format!(
        "[telemetry] Rust Proxy starting on {}:{} (system-alloc low-rss{mem_prof_tag} + rustls + rusqlite WAL)",
        cli.host, cli.port
    ));
    #[cfg(not(feature = "mem-prof"))]
    if cli.mem_log_secs.is_some() {
        logger.tlog("[mem-prof] Note: --mem-log-secs was passed, but binary was built without '--features mem-prof' (rebuild via './start.sh build --mem-prof').");
    }
    logger.tlog(&format!("[telemetry] Default route upstream: {default_upstream}"));
    logger.tlog(&format!(
        "[telemetry] Proxy access auth: {}",
        if authenticator.enabled() {
            "ENABLED"
        } else {
            "DISABLED"
        }
    ));
    logger.tlog(&format!("[telemetry] DB: {}", db_path.display()));
    logger.tlog(&format!("[telemetry] PID: {}", std::process::id()));
    let active_cap = budget.daily_limit();
    logger.tlog(&format!(
        "[telemetry] Daily 24h token cap: {}",
        if active_cap == 0 {
            "UNLIMITED (0)".to_string()
        } else {
            format!("{active_cap} tokens ({:.2}M)", active_cap as f64 / 1_000_000.0)
        }
    ));

    let prebound_dash = if !cli.no_dash_gate {
        let dash_addr = format!("{}:{}", cli.dash_host, cli.dash_port);
        match tokio::net::TcpListener::bind(&dash_addr).await {
            Ok(listener) => Some((dash_addr, listener)),
            Err(e) => {
                logger.tlog(&format!(
                    "[dash-gate] FATAL: Could not bind dashboard gatekeeper on {dash_addr}: {e}. Another dashboard or process is already using port {} — stop it first (./start.sh stop) or pass --no-dash-gate.",
                    cli.dash_port
                ));
                budget.flush_to_disk_sync();
                db_writer.flush().await;
                std::process::exit(1);
            }
        }
    } else {
        None
    };

    let proxy_controller = ProxyController::new(
        cli.host.clone(),
        cli.port,
        pid_file.clone(),
        Arc::clone(&state),
    );
    if let Err(e) = proxy_controller.start().await {
        drop(prebound_dash);
        logger.tlog(&format!("[telemetry] FATAL: {e}"));
        budget.flush_to_disk_sync();
        db_writer.flush().await;
        std::process::exit(1);
    }

    let mut dash_reaper_tx: Option<oneshot::Sender<()>> = None;
    let mut dash_server_tx: Option<oneshot::Sender<()>> = None;
    let mut dash_gate_ref: Option<Arc<DashGate>> = None;

    if let Some((dash_addr, listener)) = prebound_dash {
        let gate = DashGate::new(
            repo_root.clone(),
            db_path.clone(),
            cli.dash_idle_secs,
            Arc::clone(&proxy_controller),
            Arc::clone(&state),
        );
        let (r_tx, r_rx) = oneshot::channel();
        gate.spawn_reaper(r_rx);
        dash_reaper_tx = Some(r_tx);

        let (s_tx, s_rx) = oneshot::channel::<()>();
        let dash_app = build_dash_gate_router(Arc::clone(&gate));
        tokio::spawn(async move {
            use axum::serve::ListenerExt;
            let listener = listener.tap_io(|tcp| {
                let _ = tcp.set_nodelay(true);
            });
            let _ = axum::serve(
                listener,
                dash_app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async {
                let _ = s_rx.await;
            })
            .await;
        });
        dash_server_tx = Some(s_tx);
        logger.tlog(&format!(
            "[dash-gate] Lazy dashboard gatekeeper listening on http://{dash_addr} (0 MB idle; auto-kill after {}s)",
            cli.dash_idle_secs
        ));
        dash_gate_ref = Some(gate);
    }

    let (idle_trim_tx, idle_trim_rx) = oneshot::channel::<()>();
    llm_proxy::allocator::spawn_idle_memory_trimmer(Arc::clone(&state), idle_trim_rx);

    #[cfg(feature = "mem-prof")]
    let mem_prof_tx = {
        let interval_secs = cli
            .mem_log_secs
            .or_else(|| {
                std::env::var("LLM_PROXY_MEM_LOG_SECS")
                    .ok()
                    .and_then(|v| v.parse::<u64>().ok())
            })
            .unwrap_or(600);
        llm_proxy::allocator::log_memory_snapshot(&state, "startup");
        if interval_secs > 0 {
            let (tx, rx) = oneshot::channel::<()>();
            llm_proxy::allocator::spawn_memory_profiler(Arc::clone(&state), interval_secs, rx);
            logger.tlog(&format!(
                "[mem-prof] Periodic memory profiler enabled (interval={}s)",
                interval_secs
            ));
            Some(tx)
        } else {
            None
        }
    };

    wait_for_shutdown_signal().await;
    logger.tlog("[telemetry] Shutdown signal received; flushing telemetry and stopping...");

    let _ = idle_trim_tx.send(());

    #[cfg(feature = "mem-prof")]
    if let Some(tx) = mem_prof_tx {
        let _ = tx.send(());
    }

    if let Some(tx) = dash_server_tx {
        let _ = tx.send(());
    }
    if let Some(tx) = dash_reaper_tx {
        let _ = tx.send(());
    }
    if let Some(gate) = dash_gate_ref {
        gate.force_shutdown_child().await;
    }

    let _ = proxy_controller.stop().await;
    let _ = fs::remove_file(&pid_file);
    budget.flush_to_disk_sync();
    db_writer.flush().await;
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
