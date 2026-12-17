use crate::auth::PROXY_KEY_HEADER;
use crate::secrets::SecretScrubber;
use crate::state::AppState;
use axum::body::Body;
use axum::extract::{ConnectInfo, Path as AxumPath, Query, Request, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::middleware::Next;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::stream::Stream;
use proxy_types::{utc_iso_now, RouteLiveDto};
use regex::Regex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;

pub struct RawInspector {
    pub enabled: AtomicBool,
    seq: AtomicU64,
    pub logger_file: PathBuf,
    pub repo_root: PathBuf,
    tx: broadcast::Sender<String>,
    scrubber: Arc<SecretScrubber>,
}

impl RawInspector {
    pub fn new(logger_file: PathBuf, repo_root: PathBuf, scrubber: Arc<SecretScrubber>) -> Arc<Self> {
        let (tx, _) = broadcast::channel(256);
        Arc::new(Self {
            enabled: AtomicBool::new(false),
            seq: AtomicU64::new(0),
            logger_file,
            repo_root,
            tx,
            scrubber,
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    pub fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
    }

    pub fn format_size(bytes_val: u64) -> String {
        if bytes_val < 1024 {
            format!("{bytes_val} B")
        } else if bytes_val < 1024 * 1024 {
            format!("{:.1} KB", bytes_val as f64 / 1024.0)
        } else {
            format!("{:.2} MB", bytes_val as f64 / (1024.0 * 1024.0))
        }
    }

    pub fn rel_path(&self) -> String {
        self.logger_file
            .strip_prefix(&self.repo_root)
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_else(|_| self.logger_file.to_string_lossy().to_string())
    }

    pub fn file_size(&self) -> u64 {
        fs::metadata(&self.logger_file).map(|m| m.len()).unwrap_or(0)
    }

    pub fn sanitize_headers(&self, headers: &HeaderMap) -> serde_json::Map<String, Value> {
        let sensitive = [
            "authorization",
            "api-key",
            "x-api-key",
            "x-auth-token",
            "proxy-authorization",
            "x-proxy-key",
            "cookie",
            "set-cookie",
            "x-goog-api-key",
            "anthropic-api-key",
            "x-openai-api-key",
        ];
        let mut out = serde_json::Map::new();
        for (k, v) in headers.iter() {
            let key_str = k.as_str();
            let k_lower = key_str.to_ascii_lowercase();
            let val_str = v.to_str().unwrap_or("");
            if sensitive.contains(&k_lower.as_str()) {
                let low = val_str.to_ascii_lowercase();
                let masked = if low.starts_with("bearer ") || low.starts_with("basic ") {
                    let prefix_len = if low.starts_with("bearer ") { 7 } else { 6 };
                    let prefix = &val_str[..prefix_len];
                    let token = val_str[prefix_len..].trim();
                    let chars: Vec<char> = token.chars().collect();
                    if chars.len() > 10 {
                        let p: String = chars[..4].iter().collect();
                        let s: String = chars[chars.len() - 4..].iter().collect();
                        format!("{prefix}{p}...{s}")
                    } else {
                        format!("{prefix}***")
                    }
                } else {
                    let chars: Vec<char> = val_str.chars().collect();
                    if chars.len() > 10 {
                        let p: String = chars[..4].iter().collect();
                        let s: String = chars[chars.len() - 4..].iter().collect();
                        format!("{p}...{s}")
                    } else {
                        "***".to_string()
                    }
                };
                out.insert(key_str.to_string(), Value::String(masked));
            } else {
                out.insert(
                    key_str.to_string(),
                    Value::String(self.scrubber.redact_secrets(val_str).into_owned()),
                );
            }
        }
        out
    }

    #[allow(clippy::too_many_arguments)]
    pub fn make_start_record(
        &self,
        req_id: &str,
        path: &str,
        method: &str,
        call_type: &str,
        model: Option<&str>,
        client_ip: &str,
        req_headers: &HeaderMap,
        payload_obj: Option<&Value>,
        is_stream: bool,
        seq: u64,
    ) -> Value {
        let safe_headers = self.sanitize_headers(req_headers);
        let ua = safe_headers
            .get("User-Agent")
            .or_else(|| safe_headers.get("user-agent"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let safe_payload = payload_obj.map(|p| self.scrubber.redact_secrets_in_value(p));
        let (messages, prompt, input, params) = extract_req_parts(safe_payload.as_ref());

        json!({
            "id": req_id,
            "seq": seq,
            "timestamp": utc_iso_now(),
            "status": "in_progress",
            "endpoint": self.scrubber.redact_secrets(path),
            "method": method,
            "call_type": call_type,
            "model": model,
            "client": {
                "ip": client_ip,
                "headers": Value::Object(safe_headers.clone()),
                "user_agent": ua,
            },
            "request": {
                "headers": Value::Object(safe_headers),
                "payload": safe_payload,
                "messages": messages,
                "prompt": prompt,
                "input": input,
                "parameters": params,
            },
            "response": {
                "status_code": Value::Null,
                "headers": {},
                "is_stream": is_stream,
                "ttfb_ms": Value::Null,
                "total_ms": Value::Null,
                "tokens_per_s": Value::Null,
                "usage": {
                    "prompt_tokens": Value::Null,
                    "completion_tokens": Value::Null,
                    "reasoning_tokens": Value::Null,
                    "total_tokens": Value::Null,
                },
                "content": {
                    "text": Value::Null,
                    "reasoning_content": Value::Null,
                    "tool_calls": Value::Null,
                },
                "raw_json": Value::Null,
                "error": Value::Null,
            }
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn make_completed_record(
        &self,
        req_id: &str,
        path: &str,
        method: &str,
        call_type: &str,
        model: Option<&str>,
        client_ip: &str,
        req_headers: &HeaderMap,
        payload_obj: Option<&Value>,
        status_code: Option<u16>,
        resp_headers: &HeaderMap,
        is_stream: bool,
        ttfb_ms: Option<f64>,
        total_ms: Option<f64>,
        tokens_per_s: Option<f64>,
        input_tokens: Option<i64>,
        output_tokens: Option<i64>,
        reasoning_tokens: Option<i64>,
        content_text: Option<&str>,
        reasoning_text: Option<&str>,
        tool_calls: Option<&Value>,
        raw_resp_json: Option<&Value>,
        error: Option<&str>,
        seq: u64,
    ) -> Value {
        let safe_req_headers = self.sanitize_headers(req_headers);
        let safe_resp_headers = self.sanitize_headers(resp_headers);
        let ua = safe_req_headers
            .get("User-Agent")
            .or_else(|| safe_req_headers.get("user-agent"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let safe_payload = payload_obj.map(|p| self.scrubber.redact_secrets_in_value(p));
        let (messages, prompt, input, params) = extract_req_parts(safe_payload.as_ref());
        let total_tokens = if input_tokens.is_some() || output_tokens.is_some() {
            Some(input_tokens.unwrap_or(0) + output_tokens.unwrap_or(0))
        } else {
            None
        };

        json!({
            "id": req_id,
            "seq": seq,
            "timestamp": utc_iso_now(),
            "status": "completed",
            "endpoint": self.scrubber.redact_secrets(path),
            "method": method,
            "call_type": call_type,
            "model": model,
            "client": {
                "ip": client_ip,
                "headers": Value::Object(safe_req_headers.clone()),
                "user_agent": ua,
            },
            "request": {
                "headers": Value::Object(safe_req_headers),
                "payload": safe_payload,
                "messages": messages,
                "prompt": prompt,
                "input": input,
                "parameters": params,
            },
            "response": {
                "status_code": status_code,
                "headers": Value::Object(safe_resp_headers),
                "is_stream": is_stream,
                "ttfb_ms": ttfb_ms.map(|v| (v * 100.0).round() / 100.0),
                "total_ms": total_ms.map(|v| (v * 100.0).round() / 100.0),
                "tokens_per_s": tokens_per_s.map(|v| (v * 100.0).round() / 100.0),
                "usage": {
                    "prompt_tokens": input_tokens,
                    "completion_tokens": output_tokens,
                    "reasoning_tokens": reasoning_tokens,
                    "total_tokens": total_tokens,
                },
                "content": {
                    "text": content_text.map(|s| self.scrubber.redact_secrets(s).into_owned()),
                    "reasoning_content": reasoning_text.map(|s| self.scrubber.redact_secrets(s).into_owned()),
                    "tool_calls": tool_calls.map(|v| self.scrubber.redact_secrets_in_value(v)),
                },
                "raw_json": raw_resp_json.map(|v| self.scrubber.redact_secrets_in_value(v)),
                "error": error.map(|s| self.scrubber.redact_secrets(s).into_owned()),
            }
        })
    }

    pub fn emit_completed(&self, record: Value) {
        if !self.is_enabled() {
            return;
        }
        let Ok(line) = serde_json::to_string(&record) else {
            return;
        };
        if self.tx.receiver_count() > 0 {
            let _ = self.tx.send(line.clone());
        }
        let path = self.logger_file.clone();
        tokio::task::spawn_blocking(move || {
            if let Some(parent) = path.parent() {
                let _ = fs::create_dir_all(parent);
            }
            if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(&path) {
                let _ = writeln!(f, "{line}");
            }
        });
    }

    pub fn broadcast_start(&self, record: Value) {
        if !self.is_enabled() || self.tx.receiver_count() == 0 {
            return;
        }
        if let Ok(line) = serde_json::to_string(&record) {
            let _ = self.tx.send(line);
        }
    }
}

fn extract_req_parts(safe_payload: Option<&Value>) -> (Value, Value, Value, Value) {
    let Some(Value::Object(map)) = safe_payload else {
        return (Value::Null, Value::Null, Value::Null, json!({}));
    };
    let messages = map.get("messages").cloned().unwrap_or(Value::Null);
    let prompt = map.get("prompt").cloned().unwrap_or(Value::Null);
    let input = map.get("input").cloned().unwrap_or(Value::Null);
    let mut params = serde_json::Map::new();
    for (k, v) in map {
        if k != "messages" && k != "prompt" && k != "input" {
            params.insert(k.clone(), v.clone());
        }
    }
    (messages, prompt, input, Value::Object(params))
}

pub fn read_recent_jsonl_lines(file_path: &Path, limit: usize) -> (Vec<Value>, usize) {
    let Ok(meta) = fs::metadata(file_path) else {
        return (Vec::new(), 0);
    };
    let file_size = meta.len();
    if file_size == 0 {
        return (Vec::new(), 0);
    }

    let mut recent_lines: Vec<String> = Vec::new();
    let total_count: usize;

    if file_size < 512 * 1024 {
        let Ok(content) = fs::read_to_string(file_path) else {
            return (Vec::new(), 0);
        };
        let mut all: Vec<String> = content
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(ToString::to_string)
            .collect();
        total_count = all.len();
        let start = all.len().saturating_sub(limit);
        recent_lines.extend(all.drain(start..));
    } else {
        let Ok(mut f) = fs::File::open(file_path) else {
            return (Vec::new(), 0);
        };
        let chunk_size: u64 = 64 * 1024;
        let mut pos = file_size;
        let mut buffer: Vec<u8> = Vec::new();
        let mut found: Vec<String> = Vec::new();

        while pos > 0 && found.len() <= limit + 5 {
            let read_size = chunk_size.min(pos);
            pos -= read_size;
            if f.seek(SeekFrom::Start(pos)).is_err() {
                break;
            }
            let mut chunk = vec![0u8; read_size as usize];
            if f.read_exact(&mut chunk).is_err() {
                break;
            }
            chunk.extend_from_slice(&buffer);
            buffer = chunk;

            let text = String::from_utf8_lossy(&buffer);
            let mut parts: Vec<&str> = text.split('\n').collect();
            let leftover = if pos > 0 && !parts.is_empty() {
                parts.remove(0).as_bytes().to_vec()
            } else {
                Vec::new()
            };
            let mut chunk_lines: Vec<String> = parts
                .into_iter()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect();
            chunk_lines.extend(found);
            found = chunk_lines;
            buffer = leftover;
        }
        total_count = found.len().max(limit);
        let start = found.len().saturating_sub(limit);
        recent_lines.extend(found.into_iter().skip(start));
    }

    let mut entries = Vec::new();
    for line in recent_lines.into_iter().rev() {
        if let Ok(v) = serde_json::from_str::<Value>(&line) {
            entries.push(v);
        }
    }
    (entries, total_count)
}

pub async fn auth_middleware(
    State(state): State<Arc<AppState>>,
    mut req: Request,
    next: Next,
) -> Response {
    if req.method() == Method::OPTIONS || !state.authenticator.enabled() {
        return next.run(req).await;
    }

    let remote_ip = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip().to_string())
        .unwrap_or_else(|| "127.0.0.1".to_string());

    if let Some((label, header)) = state.authenticator.authenticate(req.headers()) {
        req.extensions_mut().insert((label, header));
        next.run(req).await
    } else {
        let n = state.authenticator.note_failure(Some(&remote_ip));
        if n <= 5 || n % 50 == 0 {
            state.tlog(&format!(
                "[telemetry] [PROXY AUTH REJECTED] {} {} from {} (missing or invalid proxy key; {} failure(s) in 10 min)",
                req.method(),
                req.uri().path(),
                remote_ip,
                n
            ));
        }
        let presented = !crate::auth::ProxyAuthenticator::presented_credentials(req.headers()).is_empty();
        let msg = if presented {
            "Invalid proxy API key.".to_string()
        } else {
            format!(
                "Missing proxy API key. Send 'Authorization: Bearer <proxy key>' or '{PROXY_KEY_HEADER}: <proxy key>'."
            )
        };
        let mut resp = (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "error": {
                    "message": msg,
                    "type": "invalid_request_error",
                    "code": "invalid_api_key"
                }
            })),
        )
            .into_response();
        resp.headers_mut().insert(
            "WWW-Authenticate",
            "Bearer realm=\"llm-proxy\"".parse().unwrap(),
        );
        resp
    }
}

pub async fn cors_middleware(req: Request, next: Next) -> Response {
    if req.method() == Method::OPTIONS {
        return Response::builder()
            .status(StatusCode::OK)
            .header("Access-Control-Allow-Origin", "*")
            .header("Access-Control-Allow-Methods", "GET, POST, OPTIONS, PUT, DELETE")
            .header(
                "Access-Control-Allow-Headers",
                "Content-Type, Authorization, X-Requested-With, X-Proxy-Key, x-api-key, api-key",
            )
            .body(Body::empty())
            .unwrap();
    }
    let mut resp = next.run(req).await;
    resp.headers_mut()
        .insert("Access-Control-Allow-Origin", "*".parse().unwrap());
    resp
}

pub async fn handle_health(State(state): State<Arc<AppState>>) -> Json<Value> {
    let budget_status = state.budget.get_status();
    let limiters_summary = state.router.get_all_limiters_stats();
    let mut model_queue = serde_json::Map::new();
    for (model_name, running, waiting) in state
        .load_monitor
        .get_cached_model_queue(&["Deepseek-v4", "Glm-5.2"])
    {
        model_queue.insert(
            model_name,
            json!({
                "running": running,
                "waiting": waiting,
            }),
        );
    }

    let file_size = state.raw_inspector.file_size();
    let default_up = state.router.default_upstream_url();
    let upstream_url = if default_up.is_empty() {
        state.default_upstream.clone()
    } else {
        default_up.clone()
    };

    Json(json!({
        "status": "ok",
        "upstream": upstream_url,
        "router": {
            "default_upstream": default_up,
            "active_rules_count": state.router.active_custom_rules_count(),
            "total_rules_count": state.router.total_custom_rules_count(),
        },
        "db": state.db_path.to_string_lossy(),
        "rate_limiter": state.router.default_limiter().get_stats(),
        "limiters_summary": limiters_summary,
        "token_budget": budget_status,
        "model_queue": Value::Object(model_queue),
        "raw_logging": {
            "enabled": state.raw_inspector.is_enabled(),
            "file_path": state.raw_inspector.logger_file.to_string_lossy(),
            "file_size_bytes": file_size,
            "file_size_formatted": RawInspector::format_size(file_size),
            "subscribers_count": state.raw_inspector.subscriber_count(),
        }
    }))
}

pub async fn handle_routes_get(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(state.router.to_dict(true))
}

pub async fn handle_routes_save(
    State(state): State<Arc<AppState>>,
    Json(data): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let Some(obj) = data.as_object() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "Invalid payload format, expected JSON object"})),
        );
    };

    if let Some(Value::Array(routes)) = obj.get("routes") {
        for r in routes {
            let rname = r.get("name").and_then(|v| v.as_str()).unwrap_or("Rule");
            if let Some(pat) = r.get("pattern").and_then(|v| v.as_str()) {
                if !pat.is_empty() && pat != ".*" && Regex::new(pat).is_err() {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"error": format!("Invalid regex pattern in rule '{rname}'")})),
                    );
                }
            }
            if let Some(ex) = r.get("exclude_pattern").and_then(|v| v.as_str()) {
                if !ex.is_empty() && Regex::new(ex).is_err() {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"error": format!("Invalid exclude regex pattern in rule '{rname}'")})),
                    );
                }
            }
        }
    }

    if let Some(def_ex) = obj
        .get("default_route")
        .and_then(|d| d.get("exclude_pattern"))
        .and_then(|v| v.as_str())
    {
        if !def_ex.is_empty() && Regex::new(def_ex).is_err() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": "Invalid exclude regex pattern in default route"})),
            );
        }
    }

    state.router.update_from_dict(&data);
    let router = Arc::clone(&state.router);
    let saved = tokio::task::spawn_blocking(move || router.save(None))
        .await
        .unwrap_or(false);
    if !saved {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": "Failed to persist routes configuration to disk"})),
        );
    }
    state.tlog("[telemetry] [ADMIN ACTION] Routing configuration updated and saved via API (/v1/routes)");
    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "message": "Routes updated and saved successfully",
            "config": state.router.to_dict(true),
        })),
    )
}

pub async fn handle_routes_test(
    State(state): State<Arc<AppState>>,
    body: Option<Json<Value>>,
) -> Json<Value> {
    let model_name = body
        .as_ref()
        .and_then(|b| b.get("model"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let chain = state.router.resolve_chain(if model_name.is_empty() {
        None
    } else {
        Some(model_name)
    });
    let candidates_list: Vec<Value> = chain
        .iter()
        .map(|c| {
            json!({
                "route_id": c.route_id,
                "route_name": c.route_name,
                "resolved_upstream": c.upstream_url,
                "is_default": c.is_default,
                "pattern_matched": c.pattern_matched,
                "exclude_pattern": c.exclude_pattern,
                "priority": c.priority,
                "strategy": "balanced",
                "max_concurrent": c.max_concurrent,
                "max_rpm": c.max_rpm,
                "has_api_key": c.api_key.is_some(),
            })
        })
        .collect();

    if let Some(res) = chain.first() {
        Json(json!({
            "model": model_name,
            "routing_strategy": "balanced",
            "resolved_upstream": res.upstream_url,
            "route_name": res.route_name,
            "route_id": res.route_id,
            "is_default": res.is_default,
            "pattern_matched": res.pattern_matched,
            "exclude_pattern": res.exclude_pattern,
            "priority": res.priority,
            "strategy": "balanced",
            "max_concurrent": res.max_concurrent,
            "slot_cooldown_ms": res.slot_cooldown_ms,
            "max_rpm": res.max_rpm,
            "timeout": res.timeout,
            "fallback_upstream_url": res.fallback_upstream_url,
            "has_api_key": res.api_key.is_some(),
            "matched_routes_count": chain.len(),
            "candidates": candidates_list,
        }))
    } else {
        Json(json!({
            "model": model_name,
            "routing_strategy": "balanced",
            "resolved_upstream": Value::Null,
            "route_name": Value::Null,
            "route_id": Value::Null,
            "is_default": false,
            "pattern_matched": Value::Null,
            "exclude_pattern": Value::Null,
            "priority": 0,
            "strategy": "inherit",
            "max_concurrent": 0,
            "slot_cooldown_ms": 0,
            "max_rpm": -1,
            "timeout": Value::Null,
            "fallback_upstream_url": Value::Null,
            "has_api_key": false,
            "matched_routes_count": 0,
            "candidates": [],
            "error": "No matching active route (default upstream is disabled or excluded)",
        }))
    }
}

pub async fn handle_route_reset_cooldown(
    State(state): State<Arc<AppState>>,
    AxumPath(route_id): AxumPath<String>,
) -> (StatusCode, Json<Value>) {
    let Some(live): Option<RouteLiveDto> = state.router.get_rule_live(&route_id, true) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": format!("Route '{route_id}' not found")})),
        );
    };
    state.router.reset_circuit(Some(&route_id));
    let updated = state.router.get_rule_live(&route_id, true);
    state.tlog(&format!(
        "[telemetry] [ADMIN ACTION] Circuit breaker cooldown reset for route '{}' ({route_id}) via API",
        live.name
    ));
    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "message": format!("Circuit breaker for route '{}' ({route_id}) has been reset.", live.name),
            "route": updated,
        })),
    )
}

pub async fn handle_raw_log_status(State(state): State<Arc<AppState>>) -> Json<Value> {
    let file_size = state.raw_inspector.file_size();
    Json(json!({
        "enabled": state.raw_inspector.is_enabled(),
        "file_path": state.raw_inspector.logger_file.to_string_lossy(),
        "rel_path": state.raw_inspector.rel_path(),
        "file_size_bytes": file_size,
        "file_size_formatted": RawInspector::format_size(file_size),
        "subscribers_count": state.raw_inspector.subscriber_count(),
    }))
}

pub async fn handle_raw_log_toggle(
    State(state): State<Arc<AppState>>,
    body: Option<Json<Value>>,
) -> Json<Value> {
    let new_val = match body.as_ref().and_then(|b| b.get("enabled")).and_then(|v| v.as_bool()) {
        Some(v) => {
            state.raw_inspector.enabled.store(v, Ordering::Relaxed);
            v
        }
        None => !state.raw_inspector.enabled.fetch_xor(true, Ordering::Relaxed),
    };
    state.tlog(&format!(
        "[telemetry] [ADMIN ACTION] Raw payload inspection toggled to: {}",
        if new_val { "enabled" } else { "disabled" }
    ));
    let file_size = state.raw_inspector.file_size();
    Json(json!({
        "success": true,
        "enabled": new_val,
        "file_path": state.raw_inspector.logger_file.to_string_lossy(),
        "rel_path": state.raw_inspector.rel_path(),
        "file_size_bytes": file_size,
        "file_size_formatted": RawInspector::format_size(file_size),
        "subscribers_count": state.raw_inspector.subscriber_count(),
    }))
}

pub async fn handle_raw_log_recent(
    State(state): State<Arc<AppState>>,
    Query(params): Query<HashMap<String, String>>,
) -> Json<Value> {
    let limit = params
        .get("limit")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(50)
        .clamp(1, 500);
    let path = state.raw_inspector.logger_file.clone();
    let (entries, total_count) =
        tokio::task::spawn_blocking(move || read_recent_jsonl_lines(&path, limit))
            .await
            .unwrap_or_default();
    let file_size = state.raw_inspector.file_size();
    Json(json!({
        "enabled": state.raw_inspector.is_enabled(),
        "total_count": total_count,
        "returned_count": entries.len(),
        "file_size_bytes": file_size,
        "file_size_formatted": RawInspector::format_size(file_size),
        "entries": entries,
    }))
}

pub async fn handle_raw_log_clear(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Value>) {
    let path = state.raw_inspector.logger_file.clone();
    let res = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        if path.exists() {
            let f = OpenOptions::new().write(true).truncate(true).open(&path)?;
            f.sync_all()?;
        }
        Ok(())
    })
    .await;
    match res {
        Ok(Ok(())) => {
            state.tlog("[telemetry] [ADMIN ACTION] Raw payload log file cleared via API");
            (
                StatusCode::OK,
                Json(json!({"success": true, "message": "Logger file cleared successfully."})),
            )
        }
        Ok(Err(e)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"success": false, "error": e.to_string()})),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"success": false, "error": e.to_string()})),
        ),
    }
}

pub async fn handle_raw_log_stream(
    State(state): State<Arc<AppState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.raw_inspector.tx.subscribe();
    let init_payload = json!({
        "type": "connected",
        "enabled": state.raw_inspector.is_enabled(),
        "timestamp": utc_iso_now(),
    })
    .to_string();

    let first = futures_util::stream::once(async move { Ok(Event::default().data(init_payload)) });
    let rest = futures_util::StreamExt::filter_map(
        tokio_stream::wrappers::BroadcastStream::new(rx),
        |item| async move {
            match item {
                Ok(msg) => Some(Ok(Event::default().data(msg))),
                Err(_) => None,
            }
        },
    );
    let stream = futures_util::StreamExt::chain(first, rest);
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("keepalive"))
}

pub async fn handle_token_budget_get(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(serde_json::to_value(state.budget.get_status()).unwrap_or_else(|_| json!({})))
}

pub async fn handle_token_budget_save(
    State(state): State<Arc<AppState>>,
    body: Option<Json<Value>>,
) -> (StatusCode, Json<Value>) {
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
        );
    };

    let budget = Arc::clone(&state.budget);
    let status = tokio::task::spawn_blocking(move || budget.set_daily_limit(new_limit))
        .await
        .unwrap_or_else(|_| state.budget.get_status());

    state.tlog(&format!(
        "[telemetry] [ADMIN ACTION] Daily token cap updated to {new_limit} tokens (persisted to token_budget.json)"
    ));

    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "token_limit": new_limit,
            "daily_limit": new_limit,
            "token_budget": status,
        })),
    )
}
