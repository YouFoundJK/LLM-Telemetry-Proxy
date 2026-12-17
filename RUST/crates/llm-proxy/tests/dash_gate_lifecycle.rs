use llm_proxy::auth::ProxyAuthenticator;
use llm_proxy::budget::RollingTokenBudget;
use llm_proxy::dash_gate::{build_dash_gate_router, DashGate, ProxyController};
use llm_proxy::db_writer::{init_db_sync, TelemetryDbWriter};
use llm_proxy::inspector::RawInspector;
use llm_proxy::load_monitor::ServerLoadMonitor;
use llm_proxy::router::ModelRouter;
use llm_proxy::secrets::global_scrubber;
use llm_proxy::state::{AppState, ProxyLogger};
use parking_lot::RwLock;
use proxy_types::ModelMapping;
use reqwest::Client;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use uuid::Uuid;

fn find_repo_root() -> PathBuf {
    let cwd = std::env::current_dir().unwrap();
    for anc in cwd.ancestors() {
        if anc.join("dashboard").join("server.py").is_file() {
            return anc.to_path_buf();
        }
    }
    panic!("Could not locate repository root with dashboard/server.py");
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[tokio::test]
async fn test_dash_gate_lazy_wake_idle_autokill_and_proxy_restart() {
    let repo_root = find_repo_root();
    let tmp_dir = std::env::temp_dir().join(format!("llm_proxy_dash_test_{}", Uuid::new_v4().simple()));
    fs::create_dir_all(&tmp_dir).unwrap();

    let db_path = tmp_dir.join("llm_telemetry.db");
    let routes_path = tmp_dir.join("model_routes.json");
    let env_path = tmp_dir.join(".env");
    let pid_file = tmp_dir.join(".proxy.pid");
    init_db_sync(&db_path).unwrap();

    let scrubber = Arc::clone(global_scrubber());
    let logger = ProxyLogger::new(Some(tmp_dir.join("proxy.log")), Arc::clone(&scrubber));
    let router = Arc::new(ModelRouter::new(Some(routes_path), Some(env_path.clone())));
    let auth = Arc::new(ProxyAuthenticator::with_scrubber(
        Some(env_path),
        Arc::clone(&scrubber),
    ));
    let budget = RollingTokenBudget::new(480_000_000, Some(db_path.clone()), None);
    let db_writer = Arc::new(TelemetryDbWriter::start(&db_path).unwrap());
    let load_monitor = ServerLoadMonitor::new(None, ModelMapping::default());
    let raw_inspector = RawInspector::new(tmp_dir.join("payloads.jsonl"), repo_root.clone(), Arc::clone(&scrubber));

    let state = AppState::new(
        router,
        auth,
        budget,
        db_writer,
        db_path.clone(),
        load_monitor,
        Arc::new(RwLock::new(ModelMapping::default())),
        Client::new(),
        raw_inspector,
        logger,
        "http://127.0.0.1:9999/v1".to_string(),
        repo_root.clone(),
    );

    let proxy_port = free_port();
    let proxy_ctrl = ProxyController::new("127.0.0.1".to_string(), proxy_port, pid_file, Arc::clone(&state));
    proxy_ctrl.start().await.unwrap();

    let gate = DashGate::new(
        repo_root,
        db_path,
        2, // 2-second idle timeout for fast deterministic verification
        Arc::clone(&proxy_ctrl),
        Arc::clone(&state),
    );
    let (reaper_tx, reaper_rx) = oneshot::channel();
    gate.spawn_reaper(reaper_rx);

    let dash_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dash_addr = dash_listener.local_addr().unwrap();
    let dash_app = build_dash_gate_router(Arc::clone(&gate));
    tokio::spawn(async move {
        let _ = axum::serve(
            dash_listener,
            dash_app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    // 1. Cold boot: child must NOT be running
    assert!(!gate.is_child_running_sync());

    let client = Client::builder().timeout(Duration::from_secs(15)).build().unwrap();

    // 2. First request wakes dashboard/server.py on demand
    let resp = client
        .get(format!("http://{dash_addr}/api/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert!(gate.is_child_running_sync());

    // 3. UI proxy restart interception works without killing gatekeeper
    let rst = client
        .post(format!("http://{dash_addr}/api/proxy/restart"))
        .send()
        .await
        .unwrap();
    assert_eq!(rst.status(), 200);
    let ph = client
        .get(format!("http://127.0.0.1:{proxy_port}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(ph.status(), 200);

    // 4. Wait past 2s idle timeout -> reaper must auto-kill server.py
    tokio::time::sleep(Duration::from_millis(3200)).await;
    assert!(
        !gate.is_child_running_sync(),
        "Expected server.py to be auto-killed after 2s inactivity"
    );

    // 5. Subsequent request re-wakes server.py cleanly
    let resp2 = client
        .get(format!("http://{dash_addr}/api/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), 200);
    assert!(gate.is_child_running_sync());

    let _ = reaper_tx.send(());
    gate.force_shutdown_child().await;
    let _ = proxy_ctrl.stop().await;
    let _ = fs::remove_dir_all(&tmp_dir);
}

fn spawn_llm_proxy_collision_check(
    proxy_port: u16,
    dash_port: u16,
    tmp_dir: &std::path::Path,
) -> std::process::ExitStatus {
    let bin = env!("CARGO_BIN_EXE_llm-proxy");
    let db_path = tmp_dir.join("llm_telemetry.db");
    let pid_file = tmp_dir.join(".proxy.pid");
    let routes_file = tmp_dir.join("model_routes.json");
    let log_file = tmp_dir.join("proxy.log");
    let env_file = tmp_dir.join(".env");
    let logger_file = tmp_dir.join("payloads.jsonl");

    let mut child = std::process::Command::new(bin)
        .args([
            "--host",
            "127.0.0.1",
            "--port",
            &proxy_port.to_string(),
            "--dash-host",
            "127.0.0.1",
            "--dash-port",
            &dash_port.to_string(),
        ])
        .arg("--db")
        .arg(&db_path)
        .arg("--pid-file")
        .arg(&pid_file)
        .arg("--routes-file")
        .arg(&routes_file)
        .arg("--log-file")
        .arg(&log_file)
        .arg("--env-file")
        .arg(&env_file)
        .arg("--logger-file")
        .arg(&logger_file)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("Failed spawning llm-proxy binary");

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.try_wait().expect("try_wait failed") {
            return status;
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("llm-proxy did not fail-fast within 5s on port collision");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn test_binary_refuses_half_start_when_dash_port_in_use() {
    let tmp_dir = std::env::temp_dir().join(format!("llm_proxy_dash_col_{}", Uuid::new_v4().simple()));
    fs::create_dir_all(&tmp_dir).unwrap();

    let occupied_dash = TcpListener::bind("127.0.0.1:0").unwrap();
    let dash_port = occupied_dash.local_addr().unwrap().port();
    let free_proxy_port = free_port();

    let status = spawn_llm_proxy_collision_check(free_proxy_port, dash_port, &tmp_dir);
    assert!(
        !status.success(),
        "Expected non-zero exit when dash port {dash_port} is occupied"
    );
    assert!(
        !tmp_dir.join(".proxy.pid").exists(),
        "PID file must not be created on dash port bind failure"
    );
    assert!(
        TcpListener::bind(("127.0.0.1", free_proxy_port)).is_ok(),
        "Proxy port {free_proxy_port} must remain unbound after dash port bind failure"
    );

    drop(occupied_dash);
    let _ = fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_binary_refuses_start_when_proxy_port_in_use() {
    let tmp_dir = std::env::temp_dir().join(format!("llm_proxy_proxy_col_{}", Uuid::new_v4().simple()));
    fs::create_dir_all(&tmp_dir).unwrap();

    let occupied_proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_port = occupied_proxy.local_addr().unwrap().port();
    let free_dash_port = free_port();

    let status = spawn_llm_proxy_collision_check(proxy_port, free_dash_port, &tmp_dir);
    assert!(
        !status.success(),
        "Expected non-zero exit when proxy port {proxy_port} is occupied"
    );
    assert!(
        !tmp_dir.join(".proxy.pid").exists(),
        "PID file must not be created on proxy port bind failure"
    );
    assert!(
        TcpListener::bind(("127.0.0.1", free_dash_port)).is_ok(),
        "Dash port {free_dash_port} must be released after proxy port bind failure"
    );

    drop(occupied_proxy);
    let _ = fs::remove_dir_all(&tmp_dir);
}
