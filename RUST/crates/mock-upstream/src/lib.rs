use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use futures_util::stream;
use proxy_types::extract_request_meta;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MockConfig {
    pub port: u16,
    pub base_prefill_ms: u64,
    pub jitter_ms: u64,
    pub chunk_interval_ms: u64,
    pub chunks_per_stream: usize,
    pub fault_rate: f64,
}

impl Default for MockConfig {
    fn default() -> Self {
        Self {
            port: 9999,
            base_prefill_ms: 40,
            jitter_ms: 40,
            chunk_interval_ms: 12,
            chunks_per_stream: 8,
            fault_rate: 0.0,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MockStatsSnapshot {
    pub total_requests: u64,
    pub chat_requests: u64,
    pub stream_requests: u64,
    pub non_stream_requests: u64,
    pub rate_limit_429: u64,
    pub sse_inline_errors: u64,
    pub empty_streams: u64,
    pub param_400_litellm: u64,
    pub param_400_value: u64,
    pub total_prompt_tokens: u64,
    pub total_completion_tokens: u64,
}

#[derive(Debug, Default)]
struct MockStats {
    total_requests: AtomicU64,
    chat_requests: AtomicU64,
    stream_requests: AtomicU64,
    non_stream_requests: AtomicU64,
    rate_limit_429: AtomicU64,
    sse_inline_errors: AtomicU64,
    empty_streams: AtomicU64,
    param_400_litellm: AtomicU64,
    param_400_value: AtomicU64,
    total_prompt_tokens: AtomicU64,
    total_completion_tokens: AtomicU64,
}

impl MockStats {
    fn snapshot(&self) -> MockStatsSnapshot {
        MockStatsSnapshot {
            total_requests: self.total_requests.load(Ordering::Relaxed),
            chat_requests: self.chat_requests.load(Ordering::Relaxed),
            stream_requests: self.stream_requests.load(Ordering::Relaxed),
            non_stream_requests: self.non_stream_requests.load(Ordering::Relaxed),
            rate_limit_429: self.rate_limit_429.load(Ordering::Relaxed),
            sse_inline_errors: self.sse_inline_errors.load(Ordering::Relaxed),
            empty_streams: self.empty_streams.load(Ordering::Relaxed),
            param_400_litellm: self.param_400_litellm.load(Ordering::Relaxed),
            param_400_value: self.param_400_value.load(Ordering::Relaxed),
            total_prompt_tokens: self.total_prompt_tokens.load(Ordering::Relaxed),
            total_completion_tokens: self.total_completion_tokens.load(Ordering::Relaxed),
        }
    }

    fn reset(&self) {
        self.total_requests.store(0, Ordering::Relaxed);
        self.chat_requests.store(0, Ordering::Relaxed);
        self.stream_requests.store(0, Ordering::Relaxed);
        self.non_stream_requests.store(0, Ordering::Relaxed);
        self.rate_limit_429.store(0, Ordering::Relaxed);
        self.sse_inline_errors.store(0, Ordering::Relaxed);
        self.empty_streams.store(0, Ordering::Relaxed);
        self.param_400_litellm.store(0, Ordering::Relaxed);
        self.param_400_value.store(0, Ordering::Relaxed);
        self.total_prompt_tokens.store(0, Ordering::Relaxed);
        self.total_completion_tokens.store(0, Ordering::Relaxed);
    }
}

#[derive(Clone)]
struct AppState {
    cfg: MockConfig,
    stats: Arc<MockStats>,
}

pub struct MockServerHandle {
    pub addr: SocketAddr,
    stats: Arc<MockStats>,
    shutdown_tx: Mutex<Option<oneshot::Sender<()>>>,
}

impl MockServerHandle {
    pub fn base_url(&self) -> String {
        format!("http://127.0.0.1:{}/v1", self.addr.port())
    }

    pub fn status_url(&self) -> String {
        format!("http://127.0.0.1:{}/status/api/v1/models", self.addr.port())
    }

    pub fn stats(&self) -> MockStatsSnapshot {
        self.stats.snapshot()
    }

    pub fn reset_stats(&self) {
        self.stats.reset();
    }

    pub fn shutdown(&self) {
        if let Ok(mut guard) = self.shutdown_tx.lock() {
            if let Some(tx) = guard.take() {
                let _ = tx.send(());
            }
        }
    }
}

impl Drop for MockServerHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

pub async fn spawn_mock_upstream(cfg: MockConfig) -> std::io::Result<MockServerHandle> {
    let listener = TcpListener::bind(("127.0.0.1", cfg.port)).await?;
    let addr = listener.local_addr()?;
    let stats = Arc::new(MockStats::default());
    let state = AppState {
        cfg,
        stats: Arc::clone(&stats),
    };

    let app = Router::new()
        .route("/v1/chat/completions", post(handle_chat_completions))
        .route("/v1/completions", post(handle_legacy_completions))
        .route("/v1/embeddings", post(handle_embeddings))
        .route("/v1/models", get(handle_models))
        .route("/status/api/v1/models", get(handle_status_models))
        .route("/mock/stats", get(handle_mock_stats))
        .route("/mock/reset", post(handle_mock_reset))
        .with_state(state);

    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let server = axum::serve(listener, app).with_graceful_shutdown(async move {
            let _ = rx.await;
        });
        let _ = server.await;
    });

    Ok(MockServerHandle {
        addr,
        stats,
        shutdown_tx: Mutex::new(Some(tx)),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Normal,
    OkStream,
    OkJson,
    RateLimit429,
    Sse200InlineRateLimit,
    EmptyStream,
    Param400Litellm,
    Param400Value,
    ModelNotFound,
    Quota402,
    SlowFirstByte,
}

impl Scenario {
    fn from_header(headers: &HeaderMap) -> Option<Self> {
        let raw = headers.get("x-mock-scenario")?.to_str().ok()?.trim();
        match raw {
            "ok_stream" => Some(Self::OkStream),
            "ok_json" => Some(Self::OkJson),
            "rate_limit_429" => Some(Self::RateLimit429),
            "sse_200_inline_rate_limit" => Some(Self::Sse200InlineRateLimit),
            "empty_stream" => Some(Self::EmptyStream),
            "param_400_litellm" => Some(Self::Param400Litellm),
            "param_400_value" => Some(Self::Param400Value),
            "model_not_found" => Some(Self::ModelNotFound),
            "quota_402" => Some(Self::Quota402),
            "slow_first_byte" => Some(Self::SlowFirstByte),
            _ => None,
        }
    }

    fn pick_fault(rng: &mut ChaCha8Rng) -> Self {
        let roll: f64 = rng.gen();
        if roll < 0.40 {
            Self::RateLimit429
        } else if roll < 0.60 {
            Self::Sse200InlineRateLimit
        } else if roll < 0.75 {
            Self::EmptyStream
        } else if roll < 0.85 {
            Self::SlowFirstByte
        } else if roll < 0.92 {
            Self::Param400Litellm
        } else if roll < 0.97 {
            Self::Param400Value
        } else {
            Self::ModelNotFound
        }
    }
}

async fn handle_chat_completions(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_completion_impl(state, headers, body, false).await
}

async fn handle_legacy_completions(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_completion_impl(state, headers, body, true).await
}

async fn handle_completion_impl(
    state: AppState,
    headers: HeaderMap,
    body: Bytes,
    is_legacy: bool,
) -> Response {
    let seq = state.stats.total_requests.fetch_add(1, Ordering::Relaxed) + 1;
    state.stats.chat_requests.fetch_add(1, Ordering::Relaxed);

    let (meta, parsed_val) = extract_request_meta(&body);
    let obj = parsed_val.as_ref().and_then(|v| v.as_object());
    let model = meta.model.unwrap_or_else(|| "mock-model".to_string());
    let mut rng = ChaCha8Rng::seed_from_u64(seq);

    let scenario = if let Some(s) = Scenario::from_header(&headers) {
        s
    } else if state.cfg.fault_rate > 0.0 && rng.gen::<f64>() < state.cfg.fault_rate {
        Scenario::pick_fault(&mut rng)
    } else {
        Scenario::Normal
    };

    if scenario == Scenario::Param400Litellm {
        if let Some(map) = obj {
            let has_reasoning = map.contains_key("reasoning_effort");
            let allowed = map
                .get("allowed_openai_params")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .any(|item| item.as_str() == Some("reasoning_effort"))
                })
                .unwrap_or(false);
            if has_reasoning && !allowed {
                state.stats.param_400_litellm.fetch_add(1, Ordering::Relaxed);
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "litellm.UnsupportedParamsError: openai does not support parameters: ['reasoning_effort'] for this model. To drop it, pass drop_params=True or add to allowed_openai_params.",
                    "invalid_request_error",
                    "unsupported_params",
                );
            }
        }
    }

    if scenario == Scenario::Param400Value {
        if let Some(map) = obj {
            let is_minimal = map
                .get("reasoning_effort")
                .and_then(|v| v.as_str())
                .map(|s| s == "minimal")
                .unwrap_or(false);
            if is_minimal {
                state.stats.param_400_value.fetch_add(1, Ordering::Relaxed);
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "Unsupported value: 'reasoning_effort' does not support 'minimal'. Supported values are: 'low', 'medium', 'high'",
                    "invalid_request_error",
                    "unsupported_value",
                );
            }
        }
    }

    match scenario {
        Scenario::RateLimit429 => {
            state.stats.rate_limit_429.fetch_add(1, Ordering::Relaxed);
            let mut resp = json_error(
                StatusCode::TOO_MANY_REQUESTS,
                "Rate limit exceeded, please retry later.",
                "rate_limit_error",
                "rate_limit_exceeded",
            );
            resp.headers_mut()
                .insert("retry-after", HeaderValue::from_static("1"));
            return resp;
        }
        Scenario::ModelNotFound => {
            return json_error(
                StatusCode::NOT_FOUND,
                "The model does not exist",
                "invalid_request_error",
                "model_not_found",
            );
        }
        Scenario::Quota402 => {
            return json_error(
                StatusCode::PAYMENT_REQUIRED,
                "Insufficient quota: exceeded your current quota",
                "insufficient_quota",
                "insufficient_quota",
            );
        }
        _ => {}
    }

    let jitter = if state.cfg.jitter_ms > 0 {
        rng.gen_range(0..=state.cfg.jitter_ms)
    } else {
        0
    };
    let mut prefill_ms = state.cfg.base_prefill_ms.saturating_add(jitter);
    if scenario == Scenario::SlowFirstByte {
        prefill_ms = prefill_ms.saturating_add(250);
    }
    if prefill_ms > 0 {
        tokio::time::sleep(Duration::from_millis(prefill_ms)).await;
    }

    let prompt_tokens = meta.estimated_input_tokens.unwrap_or(24).max(1) as u64;
    let is_stream = match scenario {
        Scenario::OkStream | Scenario::EmptyStream | Scenario::Sse200InlineRateLimit => true,
        Scenario::OkJson => false,
        _ => meta.is_stream,
    };

    if is_stream {
        state.stats.stream_requests.fetch_add(1, Ordering::Relaxed);

        if scenario == Scenario::EmptyStream {
            state.stats.empty_streams.fetch_add(1, Ordering::Relaxed);
            return sse_response(
                prefill_ms,
                stream::iter(vec![Ok::<_, std::convert::Infallible>(Bytes::from_static(
                    b"data: [DONE]\n\n",
                ))]),
            );
        }

        if scenario == Scenario::Sse200InlineRateLimit {
            state.stats.sse_inline_errors.fetch_add(1, Ordering::Relaxed);
            let payload = Bytes::from(
                "data: {\"error\":{\"message\":\"rate_limit_exceeded: too many requests\",\"code\":429}}\n\ndata: [DONE]\n\n",
            );
            return sse_response(
                prefill_ms,
                stream::iter(vec![Ok::<_, std::convert::Infallible>(payload)]),
            );
        }

        let chunks_n = state.cfg.chunks_per_stream.max(1);
        let reasoning_tokens: u64 = 16;
        let completion_tokens: u64 = (chunks_n as u64) * 6 + reasoning_tokens;
        state
            .stats
            .total_prompt_tokens
            .fetch_add(prompt_tokens, Ordering::Relaxed);
        state
            .stats
            .total_completion_tokens
            .fetch_add(completion_tokens, Ordering::Relaxed);

        let chunk_interval = Duration::from_millis(state.cfg.chunk_interval_ms);
        let id = format!("chatcmpl-mock-{seq}");
        let created = chrono::Utc::now().timestamp();

        let mut frames: Vec<Bytes> = Vec::with_capacity(chunks_n + 4);
        if !is_legacy {
            let r1 = json!({
                "id": id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [{
                    "index": 0,
                    "delta": { "role": "assistant", "reasoning_content": "Analyzing request " },
                    "finish_reason": Value::Null
                }]
            });
            frames.push(Bytes::from(format!("data: {r1}\n\n")));
            let r2 = json!({
                "id": id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [{
                    "index": 0,
                    "delta": { "reasoning_content": "and formulating response.\n" },
                    "finish_reason": Value::Null
                }]
            });
            frames.push(Bytes::from(format!("data: {r2}\n\n")));
        }

        let content_snippets = [
            "Here is a concise summary:\n",
            "```rust\n",
            "pub fn answer() -> u64 {\n",
            "    42\n",
            "}\n",
            "```\n",
            "All checks completed ",
            "successfully.\n",
        ];

        for i in 0..chunks_n {
            let piece = content_snippets[i % content_snippets.len()];
            let frame = if is_legacy {
                json!({
                    "id": id,
                    "object": "text_completion",
                    "created": created,
                    "model": model,
                    "choices": [{
                        "index": 0,
                        "text": piece,
                        "finish_reason": Value::Null
                    }]
                })
            } else {
                json!({
                    "id": id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [{
                        "index": 0,
                        "delta": { "content": piece },
                        "finish_reason": Value::Null
                    }]
                })
            };
            frames.push(Bytes::from(format!("data: {frame}\n\n")));
        }

        let final_frame = if is_legacy {
            json!({
                "id": id,
                "object": "text_completion",
                "created": created,
                "model": model,
                "choices": [{
                    "index": 0,
                    "text": "",
                    "finish_reason": "stop"
                }],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                    "completion_tokens_details": {
                        "reasoning_tokens": reasoning_tokens
                    }
                }
            })
        } else {
            json!({
                "id": id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [{
                    "index": 0,
                    "delta": {},
                    "finish_reason": "stop"
                }],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                    "completion_tokens_details": {
                        "reasoning_tokens": reasoning_tokens
                    }
                }
            })
        };
        frames.push(Bytes::from(format!("data: {final_frame}\n\n")));
        frames.push(Bytes::from_static(b"data: [DONE]\n\n"));

        let s = stream::unfold(frames.into_iter(), move |mut iter| async move {
            let next = iter.next()?;
            if !chunk_interval.is_zero() {
                tokio::time::sleep(chunk_interval).await;
            }
            Some((Ok::<_, std::convert::Infallible>(next), iter))
        });

        sse_response(prefill_ms, s)
    } else {
        state
            .stats
            .non_stream_requests
            .fetch_add(1, Ordering::Relaxed);
        let reasoning_tokens: u64 = 16;
        let completion_tokens: u64 = 48;
        state
            .stats
            .total_prompt_tokens
            .fetch_add(prompt_tokens, Ordering::Relaxed);
        state
            .stats
            .total_completion_tokens
            .fetch_add(completion_tokens, Ordering::Relaxed);

        let id = format!("chatcmpl-mock-{seq}");
        let created = chrono::Utc::now().timestamp();
        let body_json = if is_legacy {
            json!({
                "id": id,
                "object": "text_completion",
                "created": created,
                "model": model,
                "choices": [{
                    "index": 0,
                    "text": "Mock completion response.\n```rust\nfn ok() {}\n```",
                    "finish_reason": "stop"
                }],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                    "completion_tokens_details": {
                        "reasoning_tokens": reasoning_tokens
                    }
                }
            })
        } else {
            json!({
                "id": id,
                "object": "chat.completion",
                "created": created,
                "model": model,
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "reasoning_content": "Thought through the prompt.",
                        "content": "Mock chat completion response.\n```rust\nfn ok() {}\n```"
                    },
                    "finish_reason": "stop"
                }],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                    "completion_tokens_details": {
                        "reasoning_tokens": reasoning_tokens
                    }
                }
            })
        };

        let mut resp = Json(body_json).into_response();
        insert_prefill_header(&mut resp, prefill_ms);
        resp
    }
}

async fn handle_embeddings(State(state): State<AppState>, body: Bytes) -> Response {
    state.stats.total_requests.fetch_add(1, Ordering::Relaxed);
    let (meta, _) = extract_request_meta(&body);
    let model = meta.model.unwrap_or_else(|| "mock-embed".to_string());
    let prompt_tokens = meta.estimated_input_tokens.unwrap_or(8).max(1) as u64;
    state
        .stats
        .total_prompt_tokens
        .fetch_add(prompt_tokens, Ordering::Relaxed);

    Json(json!({
        "object": "list",
        "data": [{
            "object": "embedding",
            "index": 0,
            "embedding": [0.125, -0.25, 0.375, -0.5, 0.625, -0.75, 0.875, 0.0625]
        }],
        "model": model,
        "usage": {
            "prompt_tokens": prompt_tokens,
            "total_tokens": prompt_tokens
        }
    }))
    .into_response()
}

async fn handle_models(State(state): State<AppState>) -> Response {
    state.stats.total_requests.fetch_add(1, Ordering::Relaxed);
    let created = chrono::Utc::now().timestamp();
    Json(json!({
        "object": "list",
        "data": [
            {
                "id": "mock-model",
                "object": "model",
                "created": created,
                "owned_by": "mock-upstream"
            },
            {
                "id": "mock-reasoning",
                "object": "model",
                "created": created,
                "owned_by": "mock-upstream"
            }
        ]
    }))
    .into_response()
}

async fn handle_status_models(State(state): State<AppState>) -> Response {
    state.stats.total_requests.fetch_add(1, Ordering::Relaxed);
    Json(json!([
        {
            "model_name": "mock-model",
            "status": "online",
            "latest": {
                "num_requests_running": 1,
                "generation_tokens_rate": 42.5,
                "kv_cache_usage_perc": 0.12,
                "num_requests_waiting": 0
            }
        },
        {
            "model_name": "mock-reasoning",
            "status": "online",
            "latest": {
                "num_requests_running": 0,
                "generation_tokens_rate": 0.0,
                "kv_cache_usage_perc": 0.05,
                "num_requests_waiting": 0
            }
        }
    ]))
    .into_response()
}

async fn handle_mock_stats(State(state): State<AppState>) -> Response {
    Json(state.stats.snapshot()).into_response()
}

async fn handle_mock_reset(State(state): State<AppState>) -> Response {
    state.stats.reset();
    Json(state.stats.snapshot()).into_response()
}

fn json_error(status: StatusCode, message: &str, err_type: &str, code: &str) -> Response {
    (
        status,
        Json(json!({
            "error": {
                "message": message,
                "type": err_type,
                "code": code
            }
        })),
    )
        .into_response()
}

fn insert_prefill_header(resp: &mut Response, prefill_ms: u64) {
    if let Ok(val) = HeaderValue::from_str(&prefill_ms.to_string()) {
        resp.headers_mut().insert("x-mock-prefill-ms", val);
    }
}

fn sse_response<S>(prefill_ms: u64, stream: S) -> Response
where
    S: futures_util::Stream<Item = Result<Bytes, std::convert::Infallible>> + Send + 'static,
{
    let mut resp = Response::new(axum::body::Body::from_stream(stream));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    resp.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache"),
    );
    insert_prefill_header(&mut resp, prefill_ms);
    resp
}
