use llm_proxy::auth::ProxyAuthenticator;
use llm_proxy::budget::RollingTokenBudget;
use llm_proxy::build_proxy_router;
use llm_proxy::db_writer::{init_db_sync, TelemetryDbWriter};
use llm_proxy::inspector::RawInspector;
use llm_proxy::load_monitor::ServerLoadMonitor;
use llm_proxy::router::ModelRouter;
use llm_proxy::secrets::global_scrubber;
use llm_proxy::state::{AppState, ProxyLogger};
use mock_upstream::{spawn_mock_upstream, MockConfig};
use parking_lot::RwLock;
use proxy_types::ModelMapping;
use reqwest::Client;
use rusqlite::Connection;
use serde_json::{json, Value};
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

struct TestHarness {
    tmp_dir: PathBuf,
    proxy_url: String,
    db_path: PathBuf,
    routes_path: PathBuf,
    db_writer: Arc<TelemetryDbWriter>,
    mock: mock_upstream::MockServerHandle,
    client: Client,
}

impl Drop for TestHarness {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.tmp_dir);
    }
}

async fn setup_harness(daily_limit: u64, auth_keys: Option<&str>, max_retries: u32) -> TestHarness {
    let tmp_dir = std::env::temp_dir().join(format!("llm_proxy_e2e_{}", Uuid::new_v4().simple()));
    fs::create_dir_all(&tmp_dir).unwrap();

    let mock = spawn_mock_upstream(MockConfig {
        port: 0,
        base_prefill_ms: 5,
        jitter_ms: 5,
        chunk_interval_ms: 2,
        chunks_per_stream: 4,
        fault_rate: 0.0,
    })
    .await
    .unwrap();

    let db_path = tmp_dir.join("llm_telemetry.db");
    let routes_path = tmp_dir.join("model_routes.json");
    let env_path = tmp_dir.join(".env");
    let log_path = tmp_dir.join("proxy.log");
    let logger_file = tmp_dir.join("payloads.jsonl");
    let budget_file = tmp_dir.join("token_budget.json");

    let mut env_content = String::from("LLM_PROXY_KEY_DEFAULT=sk-upstream-secret-99999999\n");
    if let Some(ak) = auth_keys {
        env_content.push_str(&format!("LLM_PROXY_ACCESS_KEYS={ak}\n"));
    }
    fs::write(&env_path, env_content).unwrap();

    let routes_json = json!({
        "default_route": {
            "id": "default",
            "name": "Mock Default",
            "pattern": ".*",
            "upstream_url": mock.base_url(),
            "api_key_env": "LLM_PROXY_KEY_DEFAULT",
            "enabled": true,
            "priority": 0,
            "max_concurrent": 4,
            "slot_cooldown_ms": 10,
            "max_rpm": -1,
            "retry_policy": {
                "enabled": max_retries > 0,
                "max_retries": max_retries,
                "mode": "immediate",
                "retry_on_status": [429, 502, 503, 504, 529],
                "retry_on_empty": true,
                "retry_on_disconnect": true
            },
            "circuit_breaker": {
                "enabled": true,
                "consecutive_failures_threshold": 2,
                "quota_cooldown_seconds": 60.0,
                "outage_cooldown_seconds": 2.0,
                "backoff_multiplier": 1.5,
                "max_cooldown_seconds": 10.0
            },
            "is_default": true
        },
        "routes": []
    });
    fs::write(&routes_path, serde_json::to_string_pretty(&routes_json).unwrap()).unwrap();

    init_db_sync(&db_path).unwrap();
    let scrubber = Arc::clone(global_scrubber());
    let logger = ProxyLogger::new(Some(log_path), Arc::clone(&scrubber));
    let router = Arc::new(ModelRouter::new(Some(routes_path.clone()), Some(env_path.clone())));
    let auth = Arc::new(ProxyAuthenticator::with_scrubber(
        Some(env_path),
        Arc::clone(&scrubber),
    ));
    let budget = RollingTokenBudget::new(daily_limit, Some(db_path.clone()), Some(budget_file));
    let db_writer = Arc::new(TelemetryDbWriter::start(&db_path).unwrap());
    let load_monitor = ServerLoadMonitor::new(Some(mock.status_url()), ModelMapping::default());
    let http_client = Client::builder().build().unwrap();
    let raw_inspector = RawInspector::new(logger_file, tmp_dir.clone(), Arc::clone(&scrubber));

    let state = AppState::new(
        router,
        auth,
        budget,
        Arc::clone(&db_writer),
        db_path.clone(),
        load_monitor,
        Arc::new(RwLock::new(ModelMapping::default())),
        http_client,
        raw_inspector,
        logger,
        mock.base_url(),
        tmp_dir.clone(),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_proxy_router(state);
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    TestHarness {
        tmp_dir,
        proxy_url: format!("http://{addr}"),
        db_path,
        routes_path,
        db_writer,
        mock,
        client: Client::builder().timeout(Duration::from_secs(10)).build().unwrap(),
    }
}

#[tokio::test]
async fn test_e2e_auth_streaming_and_sqlite_persistence() {
    let h = setup_harness(480_000_000, Some("ci:sk-proxy-test-1234567890"), 2).await;

    // 1. Unauthorized without key
    let r401 = h
        .client
        .get(format!("{}/health", h.proxy_url))
        .send()
        .await
        .unwrap();
    assert_eq!(r401.status(), 401);
    assert_eq!(
        r401.headers().get("access-control-allow-origin").and_then(|v| v.to_str().ok()),
        Some("*")
    );

    // 2. Authorized streaming chat completion
    let resp = h
        .client
        .post(format!("{}/v1/chat/completions", h.proxy_url))
        .bearer_auth("sk-proxy-test-1234567890")
        .json(&json!({
            "model": "deepseek-v4-flash",
            "stream": true,
            "messages": [{"role": "user", "content": "Hello Rust proxy"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body_text = resp.text().await.unwrap();
    assert!(body_text.contains("data: [DONE]"));
    assert!(body_text.contains("reasoning_content"));

    h.db_writer.flush().await;
    let conn = Connection::open(&h.db_path).unwrap();
    let api_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM api_calls", [], |r| r.get(0))
        .unwrap();
    let proxy_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM proxy_calls", [], |r| r.get(0))
        .unwrap();
    let ts: String = conn
        .query_row("SELECT timestamp FROM api_calls LIMIT 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(api_cnt, 1);
    assert_eq!(proxy_cnt, 1);
    assert!(ts.ends_with("+00:00"), "timestamp must end with +00:00, got {ts}");

    h.mock.shutdown();
}

#[tokio::test]
async fn test_e2e_self_healing_rewrite_and_persistence() {
    let h = setup_harness(480_000_000, None, 1).await;

    let resp = h
        .client
        .post(format!("{}/v1/chat/completions", h.proxy_url))
        .header("X-Mock-Scenario", "param_400_value")
        .json(&json!({
            "model": "gpt-test",
            "stream": false,
            "reasoning_effort": "minimal",
            "messages": [{"role": "user", "content": "Think carefully"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let rw_hdr = resp
        .headers()
        .get("X-Proxy-Rewrites")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        rw_hdr.contains("reasoning_effort:map"),
        "expected X-Proxy-Rewrites header, got '{rw_hdr}'"
    );

    // Wait briefly for spawn_blocking rewrite persistence
    tokio::time::sleep(Duration::from_millis(150)).await;
    let saved = fs::read_to_string(&h.routes_path).unwrap();
    assert!(
        saved.contains("map_values") && saved.contains("minimal"),
        "expected learned rewrite persisted to model_routes.json: {saved}"
    );

    h.mock.shutdown();
}

#[tokio::test]
async fn test_e2e_token_budget_and_raw_logging_redaction() {
    let h = setup_harness(5, None, 0).await;

    // Enable raw logging
    let tog = h
        .client
        .post(format!("{}/v1/raw-log/toggle", h.proxy_url))
        .json(&json!({"enabled": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(tog.status(), 200);

    // Exceeds tiny 5-token budget
    let resp = h
        .client
        .post(format!("{}/v1/chat/completions", h.proxy_url))
        .header("Authorization", "Bearer sk-client-secret-abcdef123456")
        .json(&json!({
            "model": "deepseek-v4-flash",
            "stream": false,
            "messages": [{"role": "user", "content": "This prompt easily exceeds five tokens in total."}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 429);
    let body = resp.text().await.unwrap();
    assert!(body.contains("DAILY TOKEN BUDGET EXCEEDED"));

    tokio::time::sleep(Duration::from_millis(100)).await;
    let recent = h
        .client
        .get(format!("{}/v1/raw-log/recent?limit=5", h.proxy_url))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let recent_str = recent.to_string();
    assert!(!recent_str.contains("sk-client-secret-abcdef123456"));
    assert!(!recent_str.contains("sk-upstream-secret-99999999"));

    h.mock.shutdown();
}

#[tokio::test]
async fn test_e2e_429_circuit_breaker_and_sse_retry() {
    let h = setup_harness(480_000_000, None, 1).await;

    // Force 429 until circuit opens (threshold=2)
    for _ in 0..2 {
        let r = h
            .client
            .post(format!("{}/v1/chat/completions", h.proxy_url))
            .header("X-Mock-Scenario", "rate_limit_429")
            .json(&json!({
                "model": "deepseek-v4-flash",
                "stream": false,
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 429);
    }

    let routes = h
        .client
        .get(format!("{}/v1/routes", h.proxy_url))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(routes["default_route"]["circuit_state"], "OPEN");

    // Reset cooldown via admin API
    let reset = h
        .client
        .post(format!("{}/v1/routes/default/reset-cooldown", h.proxy_url))
        .send()
        .await
        .unwrap();
    assert_eq!(reset.status(), 200);

    let routes2 = h
        .client
        .get(format!("{}/v1/routes", h.proxy_url))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(routes2["default_route"]["circuit_state"], "CLOSED");

    h.mock.shutdown();
}
