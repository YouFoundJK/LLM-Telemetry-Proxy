use crate::state::AppState;
use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use bytes::Bytes;
use pin_project_lite::pin_project;
use reqwest::Client;
use serde_json::{json, Value};
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::{oneshot, Mutex};
use tokio::task::JoinHandle;

struct ListenerHandle {
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: JoinHandle<()>,
}

pub struct ProxyController {
    host: String,
    port: u16,
    pid_file: PathBuf,
    state: Arc<AppState>,
    inner: Mutex<Option<ListenerHandle>>,
}

impl ProxyController {
    pub fn new(host: String, port: u16, pid_file: PathBuf, state: Arc<AppState>) -> Arc<Self> {
        Arc::new(Self {
            host,
            port,
            pid_file,
            state,
            inner: Mutex::new(None),
        })
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub async fn is_running(&self) -> bool {
        self.inner.lock().await.is_some()
    }

    pub async fn start(&self) -> Result<(), String> {
        let mut guard = self.inner.lock().await;
        if guard.is_some() {
            return Ok(());
        }
        // Pick up any route edits written to disk while :9090 was stopped
        if let Some(cfg_path) = self.state.router.config_path() {
            if cfg_path.exists() {
                let router = Arc::clone(&self.state.router);
                let _ = tokio::task::spawn_blocking(move || router.load(None)).await;
            }
        }
        let addr = format!("{}:{}", self.host, self.port);
        let listener = tokio::net::TcpListener::bind(&addr)
            .await
            .map_err(|e| format!("Failed to bind proxy on {addr}: {e}"))?;
        let app = crate::build_proxy_router(Arc::clone(&self.state));
        let (tx, rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            use axum::serve::ListenerExt;
            let listener = listener.tap_io(|tcp| {
                let _ = tcp.set_nodelay(true);
            });
            let server = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(async {
                let _ = rx.await;
            });
            let _ = server.await;
        });

        if let Some(parent) = self.pid_file.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let _ = fs::write(&self.pid_file, std::process::id().to_string());
        *guard = Some(ListenerHandle {
            shutdown_tx: Some(tx),
            join,
        });
        self.state
            .tlog(&format!("[telemetry] Proxy listener started on {addr}"));
        Ok(())
    }

    pub async fn stop(&self) -> Result<(), String> {
        let handle = {
            let mut guard = self.inner.lock().await;
            guard.take()
        };
        if let Some(mut h) = handle {
            if let Some(tx) = h.shutdown_tx.take() {
                let _ = tx.send(());
            }
            let _ = tokio::time::timeout(Duration::from_secs(3), h.join).await;
            let _ = fs::remove_file(&self.pid_file);
            self.state.tlog("[telemetry] Proxy listener stopped.");
        }
        Ok(())
    }

    pub async fn restart(&self) -> Result<(), String> {
        self.stop().await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        self.start().await
    }
}

struct DashChild {
    child: Child,
    internal_port: u16,
    client: Client,
}

pub struct DashGate {
    repo_root: PathBuf,
    db_path: PathBuf,
    python_bin: PathBuf,
    idle_timeout: Duration,
    boot_instant: Instant,
    active_connections: AtomicUsize,
    last_activity_ms: AtomicU64,
    child_lock: Mutex<Option<DashChild>>,
    proxy_controller: Arc<ProxyController>,
    app_state: Arc<AppState>,
}

impl DashGate {
    pub fn new(
        repo_root: PathBuf,
        db_path: PathBuf,
        idle_timeout_secs: u64,
        proxy_controller: Arc<ProxyController>,
        app_state: Arc<AppState>,
    ) -> Arc<Self> {
        let python_bin = discover_python(&repo_root);

        Arc::new(Self {
            repo_root,
            db_path,
            python_bin,
            idle_timeout: Duration::from_secs(idle_timeout_secs.max(1)),
            boot_instant: Instant::now(),
            active_connections: AtomicUsize::new(0),
            last_activity_ms: AtomicU64::new(0),
            child_lock: Mutex::new(None),
            proxy_controller,
            app_state,
        })
    }

    fn now_ms(&self) -> u64 {
        self.boot_instant.elapsed().as_millis() as u64
    }

    fn touch_activity(&self) {
        self.last_activity_ms.store(self.now_ms(), Ordering::Release);
    }

    pub fn is_child_running_sync(&self) -> bool {
        if let Ok(mut guard) = self.child_lock.try_lock() {
            if let Some(ref mut dc) = *guard {
                if let Ok(Some(_)) = dc.child.try_wait() {
                    *guard = None;
                    return false;
                }
                return true;
            }
        }
        false
    }

    pub fn spawn_reaper(self: &Arc<Self>, mut shutdown_rx: oneshot::Receiver<()>) {
        let gate = Arc::clone(self);
        let check_interval = if gate.idle_timeout.as_secs() <= 10 {
            Duration::from_millis(500)
        } else {
            Duration::from_secs(10)
        };

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(check_interval) => {
                        gate.reap_if_idle().await;
                    }
                    _ = &mut shutdown_rx => {
                        gate.force_shutdown_child().await;
                        break;
                    }
                }
            }
        });
    }

    async fn reap_if_idle(&self) {
        let mut guard = self.child_lock.lock().await;
        let Some(ref mut dc) = *guard else {
            return;
        };
        if let Ok(Some(_)) = dc.child.try_wait() {
            *guard = None;
            self.cleanup_dashboard_files();
            return;
        }
        if self.active_connections.load(Ordering::Acquire) > 0 {
            return;
        }
        let last = self.last_activity_ms.load(Ordering::Acquire);
        let elapsed_ms = self.now_ms().saturating_sub(last);
        if elapsed_ms >= self.idle_timeout.as_millis() as u64 {
            let pid = dc.child.id();
            self.app_state.tlog(&format!(
                "[dash-gate] Dashboard idle for {:.1}s (active=0); stopping server.py (PID {:?}) to reclaim RAM.",
                elapsed_ms as f64 / 1000.0,
                pid
            ));
            terminate_child(&mut dc.child).await;
            *guard = None;
            self.cleanup_dashboard_files();
            drop(guard);
            let (active_reqs, queued_reqs, _) = self.app_state.router.aggregate_limiter_counts();
            if active_reqs == 0 && queued_reqs == 0 {
                let _ = tokio::task::spawn_blocking(crate::allocator::trim_unused_memory).await;
            }
        }
    }

    pub async fn force_shutdown_child(&self) {
        let mut guard = self.child_lock.lock().await;
        if let Some(ref mut dc) = *guard {
            terminate_child(&mut dc.child).await;
            *guard = None;
            self.cleanup_dashboard_files();
            drop(guard);
            let _ = tokio::task::spawn_blocking(crate::allocator::trim_unused_memory).await;
        }
    }

    fn data_dir(&self) -> PathBuf {
        self.db_path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| self.repo_root.join("data"))
    }

    fn cleanup_dashboard_files(&self) {
        let data_dir = self.data_dir();
        let _ = fs::remove_file(data_dir.join(".dashboard.pid"));
        let _ = fs::remove_file(data_dir.join(".dashboard.port"));
    }

    async fn ensure_child_running(&self) -> Result<(u16, Client), String> {
        let mut guard = self.child_lock.lock().await;
        if let Some(ref mut dc) = *guard {
            if let Ok(None) = dc.child.try_wait() {
                let addr = format!("127.0.0.1:{}", dc.internal_port);
                if tokio::time::timeout(Duration::from_millis(500), TcpStream::connect(&addr))
                    .await
                    .map(|r| r.is_ok())
                    .unwrap_or(false)
                {
                    return Ok((dc.internal_port, dc.client.clone()));
                }
                self.app_state.tlog("[dash-gate] Existing dashboard server.py unresponsive; restarting...");
                terminate_child(&mut dc.child).await;
            }
            *guard = None;
            self.cleanup_dashboard_files();
        }

        let server_py = self.repo_root.join("dashboard").join("server.py");
        if !server_py.is_file() {
            return Err(format!("dashboard/server.py not found at {}", server_py.display()));
        }

        let internal_port = pick_free_loopback_port()?;
        let data_dir = self.data_dir();
        let _ = fs::create_dir_all(&data_dir);
        let dash_log = data_dir.join("dashboard.log");
        let log_file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&dash_log)
            .map_err(|e| format!("Failed opening dashboard log: {e}"))?;
        let log_err = log_file
            .try_clone()
            .map_err(|e| format!("Failed cloning log fd: {e}"))?;

        let mut cmd = Command::new(&self.python_bin);
        cmd.arg(&server_py)
            .arg("--port")
            .arg(internal_port.to_string())
            .arg("--db")
            .arg(&self.db_path)
            .current_dir(self.repo_root.join("dashboard"))
            .env("LLM_PROXY_REPO_ROOT", &self.repo_root)
            .env("REPO_ROOT", &self.repo_root)
            .env("TELEMETRY_DB_PATH", &self.db_path)
            .env("LLM_PROXY_DATA_DIR", &data_dir)
            .env("LLM_PROXY_PORT", self.proxy_controller.port().to_string())
            .env("LOGGER_FILE_PATH", &self.app_state.raw_inspector.logger_file)
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(log_err))
            .kill_on_drop(true);
        if let Some(rp) = self.app_state.router.config_path() {
            cmd.env("LLM_PROXY_ROUTES_FILE", rp);
        }
        if let Some(ep) = self.app_state.router.env_path() {
            cmd.env("LLM_PROXY_ENV_FILE", ep);
        }
        if let Some(lp) = self.app_state.logger.log_path() {
            cmd.env("LLM_PROXY_LOG_FILE", lp);
        }

        self.app_state.tlog(&format!(
            "[dash-gate] Waking on-demand dashboard server.py on 127.0.0.1:{internal_port}..."
        ));

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("Failed spawning {:?}: {e}", self.python_bin))?;

        if let Some(pid) = child.id() {
            let _ = fs::write(data_dir.join(".dashboard.pid"), pid.to_string());
            let _ = fs::write(data_dir.join(".dashboard.port"), internal_port.to_string());
        }

        let deadline = Instant::now() + Duration::from_secs(10);
        let addr = format!("127.0.0.1:{internal_port}");
        loop {
            if let Ok(Some(status)) = child.try_wait() {
                self.cleanup_dashboard_files();
                return Err(format!("dashboard/server.py exited prematurely with {status}"));
            }
            if TcpStream::connect(&addr).await.is_ok() {
                break;
            }
            if Instant::now() >= deadline {
                terminate_child(&mut child).await;
                self.cleanup_dashboard_files();
                return Err("Timed out waiting for dashboard/server.py to bind".to_string());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(2)
            .pool_idle_timeout(Duration::from_secs(15))
            .connect_timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_else(|_| Client::new());
        *guard = Some(DashChild {
            child,
            internal_port,
            client: client.clone(),
        });
        self.touch_activity();
        self.app_state.tlog(&format!(
            "[dash-gate] Dashboard server.py ready on 127.0.0.1:{internal_port}."
        ));
        Ok((internal_port, client))
    }
}

struct DashActivityGuard {
    gate: Arc<DashGate>,
}

impl DashActivityGuard {
    fn new(gate: Arc<DashGate>) -> Self {
        gate.active_connections.fetch_add(1, Ordering::AcqRel);
        gate.touch_activity();
        Self { gate }
    }
}

impl Drop for DashActivityGuard {
    fn drop(&mut self) {
        self.gate.touch_activity();
        self.gate.active_connections.fetch_sub(1, Ordering::AcqRel);
    }
}

pin_project! {
    struct ActivityTrackedStream<S> {
        #[pin]
        inner: S,
        guard: DashActivityGuard,
    }
}

impl<S, E> futures_util::Stream for ActivityTrackedStream<S>
where
    S: futures_util::Stream<Item = Result<Bytes, E>>,
{
    type Item = Result<Bytes, E>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.project();
        let res = this.inner.poll_next(cx);
        if matches!(res, std::task::Poll::Ready(Some(_))) {
            this.guard.gate.touch_activity();
        }
        res
    }
}

use std::pin::Pin;

pub fn build_dash_gate_router(gate: Arc<DashGate>) -> Router {
    Router::new()
        .route("/api/proxy/start", post(handle_proxy_start_intercept))
        .route("/api/proxy/stop", post(handle_proxy_stop_intercept))
        .route("/api/proxy/restart", post(handle_proxy_restart_intercept))
        .route("/api/proxy/clear-logs", post(handle_proxy_clear_logs_intercept))
        .route(
            "/api/proxy/token-budget",
            get(handle_dash_token_budget_get).post(handle_dash_token_budget_post),
        )
        .fallback(any(handle_dash_proxy))
        .with_state(gate)
}

async fn build_gate_proxy_status(gate: &DashGate) -> Value {
    let running = gate.proxy_controller.is_running().await;
    let tb = gate.app_state.budget.get_status();
    json!({
        "running": running,
        "pid": std::process::id(),
        "port": gate.proxy_controller.port(),
        "host": gate.proxy_controller.host(),
        "upstream": gate.app_state.router.default_upstream_url(),
        "token_limit": tb.daily_limit,
        "health_ok": running,
        "token_budget": tb,
    })
}

async fn apply_proxy_control_overrides(gate: &DashGate, body: Option<&Value>) {
    let Some(obj) = body.and_then(|v| v.as_object()) else {
        return;
    };
    if let Some(new_limit) = obj
        .get("token_limit")
        .or_else(|| obj.get("daily_limit"))
        .and_then(proxy_types::parse_token_limit_value)
    {
        let budget = Arc::clone(&gate.app_state.budget);
        let _ = tokio::task::spawn_blocking(move || budget.set_daily_limit(new_limit)).await;
        gate.app_state.tlog(&format!(
            "[telemetry] Daily token cap updated to {new_limit} tokens (persisted to token_budget.json)"
        ));
    }
    let upstream = obj
        .get("upstream")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let max_concurrent = obj
        .get("max_concurrent")
        .and_then(|v| v.as_u64())
        .map(|n| n as usize);
    let slot_cooldown_ms = obj.get("slot_cooldown_ms").and_then(|v| v.as_u64());
    let retry_429_max = obj
        .get("retry_429_max")
        .and_then(|v| v.as_u64())
        .map(|n| n as u32);
    if upstream.is_some()
        || max_concurrent.is_some()
        || slot_cooldown_ms.is_some()
        || retry_429_max.is_some()
    {
        gate.app_state.router.apply_default_overrides(
            max_concurrent,
            slot_cooldown_ms,
            retry_429_max,
            upstream,
        );
    }
}

fn proxy_ctrl_json_response(
    res: Result<(), String>,
    ok_msg: String,
    status: Option<Value>,
) -> Response {
    match res {
        Ok(()) => {
            let mut payload = json!({ "success": true, "message": ok_msg });
            if let Some(st) = status {
                payload["status"] = st;
            }
            (StatusCode::OK, Json(payload)).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "success": false, "error": e })),
        )
            .into_response(),
    }
}

async fn handle_proxy_start_intercept(
    State(gate): State<Arc<DashGate>>,
    body: Option<Json<Value>>,
) -> Response {
    let _guard = DashActivityGuard::new(Arc::clone(&gate));
    let res = gate.proxy_controller.start().await;
    if res.is_ok() {
        apply_proxy_control_overrides(&gate, body.as_ref().map(|b| &b.0)).await;
    }
    let status = if res.is_ok() {
        Some(build_gate_proxy_status(&gate).await)
    } else {
        None
    };
    proxy_ctrl_json_response(
        res,
        format!("Proxy started on port {}.", gate.proxy_controller.port()),
        status,
    )
}

async fn handle_proxy_stop_intercept(State(gate): State<Arc<DashGate>>) -> Response {
    let _guard = DashActivityGuard::new(Arc::clone(&gate));
    proxy_ctrl_json_response(
        gate.proxy_controller.stop().await,
        "Proxy stopped successfully.".to_string(),
        None,
    )
}

async fn handle_proxy_clear_logs_intercept(State(gate): State<Arc<DashGate>>) -> Response {
    let _guard = DashActivityGuard::new(Arc::clone(&gate));
    proxy_ctrl_json_response(
        gate.app_state.logger.clear_log_file(),
        "Proxy logs cleared.".to_string(),
        None,
    )
}

async fn handle_proxy_restart_intercept(
    State(gate): State<Arc<DashGate>>,
    body: Option<Json<Value>>,
) -> Response {
    let _guard = DashActivityGuard::new(Arc::clone(&gate));
    let res = gate.proxy_controller.restart().await;
    if res.is_ok() {
        apply_proxy_control_overrides(&gate, body.as_ref().map(|b| &b.0)).await;
    }
    let status = if res.is_ok() {
        Some(build_gate_proxy_status(&gate).await)
    } else {
        None
    };
    proxy_ctrl_json_response(
        res,
        format!("Proxy restarted on port {}.", gate.proxy_controller.port()),
        status,
    )
}

async fn handle_dash_token_budget_get(State(gate): State<Arc<DashGate>>) -> Response {
    let _guard = DashActivityGuard::new(Arc::clone(&gate));
    Json(serde_json::to_value(gate.app_state.budget.get_status()).unwrap_or_else(|_| json!({})))
        .into_response()
}

async fn handle_dash_token_budget_post(
    State(gate): State<Arc<DashGate>>,
    body: Option<Json<Value>>,
) -> Response {
    let _guard = DashActivityGuard::new(Arc::clone(&gate));
    let new_limit = body
        .as_ref()
        .and_then(|b| b.0.as_object())
        .and_then(|obj| obj.get("token_limit").or_else(|| obj.get("daily_limit")))
        .and_then(proxy_types::parse_token_limit_value);

    let Some(new_limit) = new_limit else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "success": false,
                "error": "Invalid or missing token_limit / daily_limit"
            })),
        )
            .into_response();
    };

    let budget = Arc::clone(&gate.app_state.budget);
    let tb = tokio::task::spawn_blocking(move || budget.set_daily_limit(new_limit))
        .await
        .unwrap_or_else(|_| gate.app_state.budget.get_status());

    gate.app_state.tlog(&format!(
        "[telemetry] [ADMIN ACTION] Daily token cap updated to {new_limit} tokens (persisted to token_budget.json)"
    ));

    let status = build_gate_proxy_status(&gate).await;
    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "token_limit": new_limit,
            "daily_limit": new_limit,
            "token_budget": tb,
            "status": status,
        })),
    )
        .into_response()
}

async fn handle_dash_proxy(State(gate): State<Arc<DashGate>>, req: Request) -> Response {
    let guard = DashActivityGuard::new(Arc::clone(&gate));
    let (port, client) = match gate.ensure_child_running().await {
        Ok(pair) => pair,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error": format!("Dashboard unavailable: {e}")})),
            )
                .into_response();
        }
    };

    let method = req.method().clone();
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());
    let target_url = format!("http://127.0.0.1:{port}{path_and_query}");

    let mut fwd_headers = HeaderMap::new();
    for (k, v) in req.headers().iter() {
        let kl = k.as_str().to_ascii_lowercase();
        if matches!(
            kl.as_str(),
            "host" | "content-length" | "transfer-encoding" | "connection" | "accept-encoding"
        ) {
            continue;
        }
        fwd_headers.append(k.clone(), v.clone());
    }

    let body_bytes = match to_bytes(req.into_body(), 16 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": format!("Bad request body: {e}")})),
            )
                .into_response();
        }
    };

    let mut rb = client.request(method, &target_url);
    for (k, v) in &fwd_headers {
        rb = rb.header(k, v);
    }
    if !body_bytes.is_empty() {
        rb = rb.body(body_bytes);
    }

    let up_resp = match rb.send().await {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error": format!("Dashboard upstream error: {e}")})),
            )
                .into_response();
        }
    };

    let status = StatusCode::from_u16(up_resp.status().as_u16()).unwrap_or(StatusCode::OK);
    let mut out_headers = HeaderMap::new();
    for (k, v) in up_resp.headers().iter() {
        let kl = k.as_str().to_ascii_lowercase();
        if matches!(kl.as_str(), "transfer-encoding" | "connection") {
            continue;
        }
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.as_str().as_bytes()),
            HeaderValue::from_bytes(v.as_bytes()),
        ) {
            out_headers.append(hn, hv);
        }
    }

    let stream = ActivityTrackedStream {
        inner: up_resp.bytes_stream(),
        guard,
    };
    let mut resp = Response::new(Body::from_stream(stream));
    *resp.status_mut() = status;
    *resp.headers_mut() = out_headers;
    resp
}

fn pick_free_loopback_port() -> Result<u16, String> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .map_err(|e| format!("Failed allocating loopback port: {e}"))?;
    let port = listener
        .local_addr()
        .map_err(|e| format!("Failed reading loopback port: {e}"))?
        .port();
    Ok(port)
}

fn discover_python(repo_root: &Path) -> PathBuf {
    if let Ok(env_py) = std::env::var("LLM_PROXY_PYTHON") {
        let p = PathBuf::from(env_py.trim());
        if p.exists() {
            return p;
        }
    }
    let candidates = [
        repo_root.join(".venv").join("bin").join("python3"),
        repo_root.join(".venv").join("bin").join("python"),
        repo_root.join(".venv").join("Scripts").join("python.exe"),
    ];
    for c in candidates {
        if c.is_file() {
            return c;
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let h_py = PathBuf::from(home)
            .join("server")
            .join(".venv")
            .join("bin")
            .join("python3");
        if h_py.is_file() {
            return h_py;
        }
    }
    if cfg!(windows) {
        PathBuf::from("python")
    } else {
        PathBuf::from("python3")
    }
}

async fn terminate_child(child: &mut Child) {
    #[cfg(unix)]
    {
        if let Some(pid) = child.id() {
            // Send SIGTERM cleanly via libc/kill command so aiohttp closes DBs gracefully
            let _ = Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .status()
                .await;
            if tokio::time::timeout(Duration::from_secs(3), child.wait())
                .await
                .is_ok()
            {
                return;
            }
        }
    }
    let _ = child.kill().await;
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
}

pub fn _ensure_value_type_used(_v: Value) {}
