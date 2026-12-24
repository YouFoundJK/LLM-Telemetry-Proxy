use crate::auth::{apply_upstream_api_key, strip_proxy_credentials, PROXY_KEY_HEADER};
use crate::circuit::CanaryGuard;
use crate::limiter::AcquiredSlot;
use crate::rewriter::{
    classify_upstream_error, describe_rule, rule_signature, suggest_fixes, CompiledRewriter,
    ParamErrorKind, MAX_REPAIRS_PER_ROUTE,
};
use crate::router::RouteCandidate;
use crate::state::AppState;
use crate::stream::{
    evaluate_retry_condition, handle_streaming_upstream, StreamContext, StreamSetupOutcome,
};
use axum::body::{to_bytes, Body};
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use proxy_types::{
    build_upstream_url, calculate_retry_delay, classify_endpoint,
    extract_decision_model_and_tokens, extract_usage_from_value, inject_stream_options_fast,
    is_quota_exhaustion, scan_request_meta_fast, BudgetStatusDto, CallType, RewriteAction,
    RewriteRule, DEFAULT_UPSTREAM_URL,
};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

const MAX_BODY_BYTES: usize = 10 * 1024 * 1024;

fn default_decision_model() -> String {
    std::env::var("LLM_PROXY_DECISION_MODEL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "vllm-sr-d3-flash".to_string())
}

fn rewrite_decision_body(
    forward_body: &Bytes,
    route_res: &RouteCandidate,
    resolved_base: &str,
    method: &Method,
    routing_model: Option<&str>,
) -> Option<Bytes> {
    if forward_body.is_empty() {
        return None;
    }
    let has_upstream_model = route_res.upstream_model.is_some();
    let has_rewriter = route_res.rewriter.is_some();
    let is_vllm_pt = resolved_base.trim_end_matches('/').ends_with("/vllm")
        && *method == Method::POST;
    if !has_upstream_model && !has_rewriter && !is_vllm_pt {
        return None;
    }

    let mut val = serde_json::from_slice::<Value>(forward_body).ok()?;
    if !val.is_object() {
        return None;
    }

    let mut changed = false;
    let mut mapped_top_model: Option<String> = None;

    if let Some(ref target_model) = route_res.upstream_model {
        let trimmed = target_model.trim();
        if !trimmed.is_empty() {
            if let Some(obj) = val.as_object_mut() {
                if let Some(cur) = obj.get("model").and_then(|v| v.as_str()) {
                    if cur != trimmed {
                        obj.insert("model".to_string(), Value::String(trimmed.to_string()));
                        changed = true;
                    }
                    mapped_top_model = Some(trimmed.to_string());
                }
                if let Some(Value::Array(reqs)) = obj.get_mut("requests") {
                    for item in reqs {
                        if let Some(item_obj) = item.as_object_mut() {
                            if let Some(cur) = item_obj.get("model").and_then(|v| v.as_str()) {
                                if cur != trimmed {
                                    item_obj.insert(
                                        "model".to_string(),
                                        Value::String(trimmed.to_string()),
                                    );
                                    changed = true;
                                }
                            }
                        }
                    }
                }
            }
        }
    } else if let Some(ref rw) = route_res.rewriter {
        if rw.rewrite_model_for_decision(&mut val, routing_model) {
            changed = true;
        }
    }

    if is_vllm_pt {
        if let Some(obj) = val.as_object_mut() {
            let needs_top_model = obj
                .get("model")
                .and_then(|v| v.as_str())
                .map(|s| s.trim().is_empty())
                .unwrap_or(true);
            if needs_top_model {
                if let Some(inject) = mapped_top_model
                    .or_else(|| route_res.upstream_model.clone())
                    .or_else(|| routing_model.map(ToString::to_string))
                {
                    obj.insert("model".to_string(), Value::String(inject));
                    changed = true;
                }
            }
        }
    }

    if !changed {
        return None;
    }
    let mut buf = Vec::with_capacity(forward_body.len() + 64);
    serde_json::to_writer(&mut buf, &val).ok()?;
    Some(Bytes::from(buf))
}

#[derive(Clone)]
struct ErrorSnapshot {
    status: u16,
    body: Bytes,
    headers: HeaderMap,
    route_name: String,
}

pub async fn handle_proxy(State(state): State<Arc<AppState>>, req: Request) -> Response {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let path = uri.path().to_string();
    let query = uri.query().map(|q| format!("?{q}")).unwrap_or_default();
    let call_type = classify_endpoint(&path);

    let client_ip = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip().to_string())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    let auth_info = req.extensions().get::<(String, String)>().cloned();
    let req_headers = req.headers().clone();

    let body_bytes = match to_bytes(req.into_body(), MAX_BODY_BYTES).await {
        Ok(b) => b,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": {"message": format!("Failed reading request body: {e}"), "type": "invalid_request_error"}})),
            )
                .into_response();
        }
    };

    if call_type.is_simple_forward() {
        return simple_forward(
            state,
            method,
            path,
            query,
            req_headers,
            body_bytes,
            auth_info,
            call_type,
        )
        .await;
    }

    let is_decision = call_type == CallType::Decision;
    let scan = if is_decision {
        proxy_types::FastRequestScan::default()
    } else {
        scan_request_meta_fast(&body_bytes)
    };
    let mut meta = scan.meta;
    let mut forward_body = body_bytes;
    let mut payload_val: Option<Value> = None;

    if is_decision {
        let (dec_model, dec_tokens) = extract_decision_model_and_tokens(&forward_body, uri.query());
        meta.model = dec_model.or_else(|| Some(default_decision_model()));
        meta.estimated_input_tokens = dec_tokens;
    } else if meta.is_stream && !meta.has_stream_options && scan.is_json_object {
        if !scan.has_stream_options_key {
            if let Some(spliced) = inject_stream_options_fast(&forward_body) {
                forward_body = Bytes::from(spliced);
                meta.has_stream_options = true;
            }
        } else if let Ok(mut v) = serde_json::from_slice::<Value>(&forward_body) {
            if let Some(obj) = v.as_object_mut() {
                obj.insert("stream_options".to_string(), json!({"include_usage": true}));
                let mut buf = Vec::with_capacity(forward_body.len() + 48);
                if serde_json::to_writer(&mut buf, &v).is_ok() {
                    forward_body = Bytes::from(buf);
                    meta.has_stream_options = true;
                }
            }
            payload_val = Some(v);
        }
    }

    let raw_enabled = state.raw_inspector.is_enabled();
    if raw_enabled && payload_val.is_none() && !forward_body.is_empty() {
        payload_val = serde_json::from_slice::<Value>(&forward_body).ok();
    }

    let model = meta.model.clone();
    let mut input_tokens = meta.estimated_input_tokens;
    let is_stream_req = meta.is_stream;

    // Pre-flight 24h token budget enforcement (blocks before dispatching upstream)
    if state.budget.is_exceeded() {
        let bs = state.budget.get_status();
        return budget_exceeded_response(&bs, HeaderMap::new());
    }

    let req_id = format!("req_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let req_seq = state.raw_inspector.next_seq();
    let t_start = Instant::now();

    let route_candidates = state.router.resolve_chain(model.as_deref());
    if route_candidates.is_empty() {
        state.tlog(&format!(
            "[telemetry] [ROUTE REJECTED] req_id={} model={} path={} - no matching active routes",
            req_id,
            model.as_deref().unwrap_or("None"),
            path
        ));
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": {
                    "message": format!(
                        "No active route available for model '{}'. Default upstream is disabled/frozen or excluded, and no candidate routes matched.",
                        model.as_deref().unwrap_or("None")
                    ),
                    "type": "no_active_route",
                    "code": "no_active_route"
                }
            })),
        )
            .into_response();
    }

    let Some((admit_route, admit_limiter, admit_slot, admit_canary)) =
        state.router.select_admission_route(route_candidates.clone())
    else {
        state.tlog(&format!(
            "[telemetry] [CAPACITY REJECTED] req_id={} model={} path={}",
            req_id,
            model.as_deref().unwrap_or("None"),
            path
        ));
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": {
                    "message": format!("No available route capacity for model '{}'.", model.as_deref().unwrap_or("None")),
                    "type": "no_capacity"
                }
            })),
        )
            .into_response();
    };

    if state.raw_inspector.is_enabled() {
        let start_rec = state.raw_inspector.make_start_record(
            &req_id,
            &path,
            method.as_str(),
            call_type.as_str(),
            model.as_deref(),
            &client_ip,
            &req_headers,
            payload_val.as_ref(),
            is_stream_req,
            req_seq,
        );
        state.raw_inspector.broadcast_start(start_rec);
    }

    let mut attempted_ids: HashSet<String> = HashSet::new();
    let mut current_res = admit_route;
    let mut current_limiter = admit_limiter;
    let mut current_slot: Option<AcquiredSlot> = admit_slot;
    let mut current_canary: Option<CanaryGuard> = admit_canary;
    let mut cascade_count: usize = 0;
    let mut prior_error: Option<ErrorSnapshot> = None;
    let mut last_status_code: Option<u16> = None;
    let mut last_route_name;
    let mut last_upstream_url;

    loop {
        let route_res = current_res;
        let target_limiter = current_limiter;
        last_route_name = route_res.route_name.clone();
        attempted_ids.insert(route_res.route_id.clone());
        let has_more_candidates = route_candidates
            .iter()
            .any(|r| !attempted_ids.contains(&r.route_id));

        let resolved_base = if route_res.upstream_url.is_empty() {
            state.default_upstream.clone()
        } else {
            route_res.upstream_url.clone()
        };
        let base_upstream_url = build_upstream_url(&resolved_base, &path);
        last_upstream_url = base_upstream_url.clone();

        let is_einfra = resolved_base.to_ascii_lowercase().contains("e-infra.cz")
            || resolved_base.trim() == DEFAULT_UPSTREAM_URL;
        let (server_running, server_tok_s, server_model) = if is_einfra {
            if let Some((r, ts, sm)) = state.load_monitor.fetch_server_load(model.as_deref()).await {
                (Some(r), Some(ts), Some(sm))
            } else {
                (None, None, None)
            }
        } else {
            (None, None, None)
        };

        let mut route_payload: Option<Value> = None;
        let mut route_body = forward_body.clone();
        let mut applied_rewrites: Vec<RewriteRule> = Vec::new();
        if is_decision {
            if let Some(rewritten) = rewrite_decision_body(
                &forward_body,
                &route_res,
                &resolved_base,
                &method,
                model.as_deref(),
            ) {
                route_body = rewritten;
                state.tlog(&format!(
                    "[telemetry] [DECISION REWRITE] req_id={} model={} route='{}' upstream_model={}",
                    req_id,
                    model.as_deref().unwrap_or("None"),
                    route_res.route_name,
                    route_res.upstream_model.as_deref().unwrap_or("auto")
                ));
            }
        } else if let Some(ref rw) = route_res.rewriter {
            if payload_val.is_none() && !forward_body.is_empty() {
                payload_val = serde_json::from_slice::<Value>(&forward_body).ok();
            }
            if let Some(ref pval) = payload_val {
                if let Some((new_val, fired)) = rw.apply(pval, model.as_deref()) {
                    let mut buf = Vec::with_capacity(forward_body.len() + 64);
                    if serde_json::to_writer(&mut buf, &new_val).is_ok() {
                        route_payload = Some(new_val);
                        route_body = Bytes::from(buf);
                        applied_rewrites = fired;
                        let desc: Vec<String> = applied_rewrites.iter().map(describe_rule).collect();
                        state.tlog(&format!(
                            "[telemetry] [REWRITE APPLIED] req_id={} model={} route='{}' rules=[{}]",
                            req_id,
                            model.as_deref().unwrap_or("None"),
                            route_res.route_name,
                            desc.join(", ")
                        ));
                    }
                }
            }
        }

        let mut pending_learn: Vec<RewriteRule> = Vec::new();
        let mut repair_tried: HashSet<(String, RewriteAction, Option<String>, String)> = HashSet::new();
        let mut repair_count: u32 = 0;
        let mut repair_evidence = String::new();
        let mut cascade_no_penalty = false;
        let mut last_error_snapshot: Option<ErrorSnapshot> = None;

        let upstream_headers =
            prepare_upstream_headers(&req_headers, auth_info.as_ref(), &state, &route_res);

        let max_retries = route_res.retry_policy.effective_max_retries();
        let mut attempt: u32 = 0;
        let mut active_upstream_url = base_upstream_url.clone();
        let mut cascade_to_next = false;
        let mut cascade_reason: Option<String> = None;
        let mut preacquired_slot = current_slot.take();
        let mut active_canary = current_canary.take();

        while attempt <= max_retries {
            if attempt > 0 {
                if let Some(ref fb) = route_res.fallback_upstream_url {
                    active_upstream_url = build_upstream_url(fb, &path);
                    state.tlog(&format!(
                        "[telemetry] [FALLBACK ROUTING] req_id={} attempt {} directed to fallback: {}",
                        req_id,
                        attempt + 1,
                        active_upstream_url
                    ));
                }
            }
            last_upstream_url = active_upstream_url.clone();

            let slot = match preacquired_slot.take() {
                Some(s) => s,
                None => target_limiter.acquire().await,
            };

            let target_with_query = if query.is_empty() {
                active_upstream_url.clone()
            } else {
                format!("{active_upstream_url}{query}")
            };

            let total_dur = Duration::from_secs_f64(route_res.timeout.total.max(0.5));
            let mut req_builder = state
                .http_client
                .request(method.clone(), &target_with_query)
                .timeout(total_dur);
            for (k, v) in &upstream_headers {
                req_builder = req_builder.header(k, v);
            }
            if !route_body.is_empty() {
                req_builder = req_builder.body(route_body.clone());
            }

            let resp_res = req_builder.send().await;
            let mut retry_needed = false;
            let mut retry_delay = 0.0;
            let mut repair_needed = false;

            match resp_res {
                Ok(upstream_resp) => {
                    let status_u16 = upstream_resp.status().as_u16();
                    last_status_code = Some(status_u16);
                    let resp_hdrs = upstream_resp.headers().clone();
                    let content_type = resp_hdrs
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let is_stream_candidate =
                        content_type.contains("text/event-stream") && status_u16 == 200;

                    let mut rewrite_headers: Vec<(String, String)> = Vec::new();
                    if !applied_rewrites.is_empty() || !pending_learn.is_empty() {
                        let combined: Vec<String> = applied_rewrites
                            .iter()
                            .chain(pending_learn.iter())
                            .map(describe_rule)
                            .collect();
                        let joined = combined.join(", ");
                        let capped: String = joined.chars().take(500).collect();
                        rewrite_headers.push(("X-Proxy-Rewrites".to_string(), capped));
                    }

                    if is_stream_candidate {
                        let stream_ctx = StreamContext {
                            state: Arc::clone(&state),
                            limiter: Arc::clone(&target_limiter),
                            slot: Some(slot),
                            canary: active_canary.take(),
                            route_id: route_res.route_id.clone(),
                            route_name: route_res.route_name.clone(),
                            active_upstream_url: active_upstream_url.clone(),
                            attempt,
                            max_retries,
                            retry_policy: route_res.retry_policy.clone(),
                            has_more_candidates,
                            req_id: req_id.clone(),
                            model: model.clone(),
                            path: path.clone(),
                            method: method.as_str().to_string(),
                            call_type,
                            payload: if state.raw_inspector.is_enabled() {
                                payload_val.clone()
                            } else {
                                None
                            },
                            req_headers: if state.raw_inspector.is_enabled() {
                                req_headers.clone()
                            } else {
                                HeaderMap::new()
                            },
                            client_ip: client_ip.clone(),
                            req_seq,
                            t_start,
                            first_byte_timeout_secs: route_res.timeout.first_byte,
                            total_timeout_secs: route_res.timeout.total,
                            server_running,
                            server_tok_s,
                            server_model: server_model.clone(),
                            extra_headers: rewrite_headers,
                            pending_learn: pending_learn.clone(),
                            repair_evidence: repair_evidence.clone(),
                            estimated_input_tokens: input_tokens,
                        };

                        match handle_streaming_upstream(stream_ctx, upstream_resp).await {
                            StreamSetupOutcome::Response(resp) => return resp,
                            StreamSetupOutcome::Retry {
                                delay,
                                reason: _,
                                canary,
                            } => {
                                active_canary = canary;
                                retry_needed = true;
                                retry_delay = delay;
                            }
                            StreamSetupOutcome::ExhaustedCascade { reason, canary } => {
                                active_canary = canary;
                                let (is_q, qr) =
                                    is_quota_exhaustion(Some(status_u16), None, None, Some(&reason));
                                if is_q {
                                    state
                                        .router
                                        .mark_route_quota_exhaustion(&route_res.route_id, &qr);
                                } else {
                                    state
                                        .router
                                        .mark_route_outage_failure(&route_res.route_id, &reason);
                                }
                                cascade_to_next = true;
                                cascade_reason = Some(if is_q { qr } else { reason });
                                break;
                            }
                            StreamSetupOutcome::FirstByteError {
                                status,
                                reason,
                                canary,
                            } => {
                                if let Some(c) = canary {
                                    c.mark_failure(&reason);
                                } else {
                                    state
                                        .router
                                        .mark_route_outage_failure(&route_res.route_id, &reason);
                                }
                                if has_more_candidates {
                                    target_limiter.record_retry_failed();
                                    cascade_to_next = true;
                                    cascade_reason = Some(reason);
                                    break;
                                }
                                log_forward_failure(
                                    &state,
                                    model.as_deref(),
                                    &path,
                                    method.as_str(),
                                    call_type,
                                    input_tokens,
                                    None,
                                    None,
                                    None,
                                    t_start,
                                    status,
                                    &reason,
                                    &route_res.route_name,
                                    &active_upstream_url,
                                    server_running,
                                    server_tok_s,
                                    server_model.as_deref(),
                                    &req_id,
                                    &req_headers,
                                    payload_val.as_ref(),
                                    is_stream_req,
                                    req_seq,
                                    &client_ip,
                                    attempt,
                                    false,
                                );
                                return (
                                    StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                                    Json(json!({"error": {"message": reason, "type": "upstream_network_error"}})),
                                )
                                    .into_response();
                            }
                            StreamSetupOutcome::FirstByteTimeout { msg, canary } => {
                                let err_str = format!("upstream_first_byte_timeout: {msg}");
                                if let Some(c) = canary {
                                    c.mark_failure(&err_str);
                                } else {
                                    state.router.mark_route_outage_failure(&route_res.route_id, &err_str);
                                }
                                if attempt < max_retries && route_res.retry_policy.retry_on_timeout {
                                    target_limiter.record_retry_attempt();
                                    retry_needed = true;
                                    retry_delay = calculate_retry_delay(&route_res.retry_policy, attempt, None);
                                } else if has_more_candidates {
                                    target_limiter.record_retry_failed();
                                    cascade_to_next = true;
                                    cascade_reason = Some(err_str);
                                    break;
                                } else {
                                    log_forward_failure(
                                        &state,
                                        model.as_deref(),
                                        &path,
                                        method.as_str(),
                                        call_type,
                                        input_tokens,
                                        None,
                                        None,
                                        None,
                                        t_start,
                                        504,
                                        &err_str,
                                        &route_res.route_name,
                                        &active_upstream_url,
                                        server_running,
                                        server_tok_s,
                                        server_model.as_deref(),
                                        &req_id,
                                        &req_headers,
                                        payload_val.as_ref(),
                                        is_stream_req,
                                        req_seq,
                                        &client_ip,
                                        attempt,
                                        false,
                                    );
                                    return (
                                        StatusCode::GATEWAY_TIMEOUT,
                                        Json(json!({"error": {"message": format!("Upstream timeout: {err_str}"), "type": "upstream_timeout"}})),
                                    )
                                        .into_response();
                                }
                            }
                        }
                    } else {
                        let resp_bytes = upstream_resp.bytes().await.unwrap_or_default();
                        drop(slot);
                        let ttfb_ms = t_start.elapsed().as_secs_f64() * 1000.0;
                        let t_total = ttfb_ms;
                        let resp_json: Option<Value> = serde_json::from_slice(&resp_bytes).ok();
                        let resp_text_cow = String::from_utf8_lossy(&resp_bytes);

                        if status_u16 >= 400 {
                            last_error_snapshot = Some(ErrorSnapshot {
                                status: status_u16,
                                body: resp_bytes.clone(),
                                headers: resp_hdrs.clone(),
                                route_name: route_res.route_name.clone(),
                            });
                        }

                        if (400..500).contains(&status_u16) {
                            if route_payload.is_none() && payload_val.is_none() && !forward_body.is_empty() {
                                payload_val = serde_json::from_slice::<Value>(&forward_body).ok();
                            }
                            let active_payload = route_payload.as_ref().or(payload_val.as_ref());
                            if let Some(rpayload) = active_payload {
                                if let Some(perr) = classify_upstream_error(
                                    Some(status_u16),
                                    resp_json.as_ref(),
                                    Some(&resp_text_cow),
                                ) {
                                    if perr.kind == ParamErrorKind::ModelNotFound {
                                        if let Some(ref m) = model {
                                            state
                                                .router
                                                .mark_route_model_unsupported(&route_res.route_id, m, 1800.0);
                                        }
                                        if has_more_candidates {
                                            cascade_to_next = true;
                                            cascade_no_penalty = true;
                                            cascade_reason = Some(format!(
                                                "route does not serve model: {}",
                                                perr.snippet.chars().take(120).collect::<String>()
                                            ));
                                            state.tlog(&format!(
                                                "[telemetry] [ROUTE INCOMPATIBLE] req_id={} model={} route='{}' status={} '{}'. Cascading to next candidate (no circuit penalty).",
                                                req_id,
                                                model.as_deref().unwrap_or("None"),
                                                route_res.route_name,
                                                status_u16,
                                                perr.snippet.chars().take(160).collect::<String>()
                                            ));
                                            break;
                                        }
                                        if let Some(ref pe) = prior_error {
                                            state.tlog(&format!(
                                                "[telemetry] [ROUTE INCOMPATIBLE] req_id={} model={} route='{}' does not serve this model and no candidates remain. Returning earlier failure from '{}' (HTTP {}).",
                                                req_id,
                                                model.as_deref().unwrap_or("None"),
                                                route_res.route_name,
                                                pe.route_name,
                                                pe.status
                                            ));
                                            log_forward_failure(
                                                &state,
                                                model.as_deref(),
                                                &path,
                                                method.as_str(),
                                                call_type,
                                                input_tokens,
                                                None,
                                                None,
                                                Some(ttfb_ms),
                                                t_start,
                                                pe.status,
                                                &format!("all_routes_failed: last real error from '{}'", pe.route_name),
                                                &pe.route_name,
                                                &active_upstream_url,
                                                server_running,
                                                server_tok_s,
                                                server_model.as_deref(),
                                                &req_id,
                                                &req_headers,
                                                payload_val.as_ref(),
                                                is_stream_req,
                                                req_seq,
                                                &client_ip,
                                                attempt,
                                                false,
                                            );
                                            let mut p_hdrs = sanitize_upstream_resp_headers(&state, &pe.headers, true);
                                            let note: String = format!(
                                                "later candidates do not serve this model; error from {}",
                                                pe.route_name
                                            )
                                            .chars()
                                            .take(200)
                                            .collect();
                                            if let Ok(hv) = HeaderValue::from_str(&note) {
                                                p_hdrs.insert("X-Proxy-Route-Note", hv);
                                            }
                                            let out_b = redact_error_body(&state, &pe.body);
                                            return build_axum_response(pe.status, p_hdrs, out_b);
                                        }
                                    } else if !is_decision {
                                        let fixes = if (repair_count as usize) < MAX_REPAIRS_PER_ROUTE {
                                            suggest_fixes(&perr, rpayload, &repair_tried, model.as_deref())
                                        } else {
                                            Vec::new()
                                        };
                                        let applied = if !fixes.is_empty() {
                                            CompiledRewriter::compile(&fixes)
                                                .and_then(|rw| rw.apply(rpayload, model.as_deref()))
                                        } else {
                                            None
                                        };
                                        if let Some((new_payload, fired)) = applied {
                                            repair_needed = true;
                                            repair_count += 1;
                                            for fr in &fixes {
                                                repair_tried.insert(rule_signature(fr));
                                            }
                                            let fired_params: HashSet<String> =
                                                fired.iter().map(|r| r.param.clone()).collect();
                                            pending_learn.retain(|p| !fired_params.contains(&p.param));
                                            pending_learn.extend(fired.clone());
                                            route_payload = Some(new_payload.clone());
                                            let mut buf = Vec::with_capacity(route_body.len() + 64);
                                            if serde_json::to_writer(&mut buf, &new_payload).is_ok() {
                                                route_body = Bytes::from(buf);
                                            }
                                            repair_evidence = perr.snippet.clone();
                                            let desc: Vec<String> = fired.iter().map(describe_rule).collect();
                                            state.tlog(&format!(
                                                "[telemetry] [REPAIR ATTEMPT] req_id={} model={} route='{}' status={} kind={:?} fix=[{}] ({}/{}). Error: '{}'",
                                                req_id,
                                                model.as_deref().unwrap_or("None"),
                                                route_res.route_name,
                                                status_u16,
                                                perr.kind,
                                                desc.join(", "),
                                                repair_count,
                                                MAX_REPAIRS_PER_ROUTE,
                                                perr.snippet.chars().take(160).collect::<String>()
                                            ));
                                        } else if has_more_candidates {
                                            cascade_to_next = true;
                                            cascade_no_penalty = true;
                                            cascade_reason = Some(format!(
                                                "unrepairable param error: {}",
                                                perr.snippet.chars().take(120).collect::<String>()
                                            ));
                                            state.tlog(&format!(
                                                "[telemetry] [REPAIR FAILED] req_id={} model={} route='{}' kind={:?} params={:?} - no further fix available. Cascading to next candidate (no circuit penalty).",
                                                req_id,
                                                model.as_deref().unwrap_or("None"),
                                                route_res.route_name,
                                                perr.kind,
                                                perr.params
                                            ));
                                            break;
                                        }
                                    }
                                }
                            }
                        }

                        if !repair_needed {
                            let skip_body_retry = (is_decision || matches!(resp_json, Some(Value::Array(_))))
                                && (200..300).contains(&status_u16);
                            let (b_needed, b_delay, b_reason) = if skip_body_retry {
                                (false, 0.0, None)
                            } else {
                                evaluate_retry_condition(
                                    Some(status_u16),
                                    Some(&resp_hdrs),
                                    resp_json.as_ref(),
                                    Some(&resp_text_cow),
                                    attempt,
                                    &route_res.retry_policy,
                                )
                            };
                            let (is_q, q_reason) = is_quota_exhaustion(
                                Some(status_u16),
                                resp_json.as_ref(),
                                Some(&resp_text_cow),
                                b_reason.as_deref(),
                            );

                            if is_q && has_more_candidates {
                                target_limiter.record_retry_failed();
                                state
                                    .router
                                    .mark_route_quota_exhaustion(&route_res.route_id, &q_reason);
                                state.tlog(&format!(
                                    "[telemetry] [CIRCUIT TRIPPED - QUOTA] req_id={} model={} route='{}' upstream='{}' hard quota limit reached: '{}'. Cascading to next candidate route...",
                                    req_id,
                                    model.as_deref().unwrap_or("None"),
                                    route_res.route_name,
                                    active_upstream_url,
                                    q_reason
                                ));
                                cascade_to_next = true;
                                cascade_reason = Some(q_reason);
                                break;
                            } else if is_q {
                                target_limiter.record_retry_failed();
                                state
                                    .router
                                    .mark_route_quota_exhaustion(&route_res.route_id, &q_reason);
                            } else if b_needed && attempt < max_retries {
                                target_limiter.record_retry_attempt();
                                state.tlog(&format!(
                                    "[telemetry] [RETRY TRIGGERED] req_id={} model={} path={} route='{}' attempt={}/{} status={} reason='{}'. Re-dispatching with delay={:.2}s",
                                    req_id,
                                    model.as_deref().unwrap_or("None"),
                                    path,
                                    route_res.route_name,
                                    attempt + 1,
                                    max_retries + 1,
                                    status_u16,
                                    b_reason.as_deref().unwrap_or(""),
                                    b_delay
                                ));
                                retry_needed = true;
                                retry_delay = b_delay;
                            } else if b_reason.is_some() && attempt >= max_retries && has_more_candidates {
                                let br = b_reason.unwrap_or_default();
                                target_limiter.record_retry_failed();
                                state
                                    .router
                                    .mark_route_outage_failure(&route_res.route_id, &br);
                                cascade_to_next = true;
                                cascade_reason = Some(br);
                                break;
                            } else if let Some(br) = b_reason {
                                if attempt >= max_retries {
                                    target_limiter.record_retry_failed();
                                    state
                                        .router
                                        .mark_route_outage_failure(&route_res.route_id, &br);
                                }
                            }
                        }

                        if !retry_needed && !cascade_to_next && !repair_needed {
                            if attempt > 0 {
                                if (200..300).contains(&status_u16) {
                                    target_limiter.record_retry_absorbed();
                                } else {
                                    target_limiter.record_retry_failed();
                                }
                            }

                            let mut out_headers =
                                sanitize_upstream_resp_headers(&state, &resp_hdrs, status_u16 >= 400);
                            out_headers.insert(
                                "X-Proxy-Retries-Attempted",
                                HeaderValue::from_str(&attempt.to_string()).unwrap(),
                            );
                            out_headers.insert(
                                "X-Proxy-Rate-Limit-Absorbed",
                                HeaderValue::from_static(if attempt > 0 && (200..300).contains(&status_u16) {
                                    "1"
                                } else {
                                    "0"
                                }),
                            );
                            for (k, v) in &rewrite_headers {
                                if let (Ok(hn), Ok(hv)) =
                                    (HeaderName::from_bytes(k.as_bytes()), HeaderValue::from_str(v))
                                {
                                    out_headers.insert(hn, hv);
                                }
                            }

                            let capture_raw = state.raw_inspector.is_enabled();
                            let mut output_tokens: Option<i64> = None;
                            let mut reasoning_tokens: Option<i64> = None;
                            let mut content_byte_len: usize = 0;
                            let mut resp_text: Option<String> = None;
                            let mut resp_reasoning: Option<String> = None;
                            let mut resp_tool_calls: Option<Value> = None;
                            let mut err_msg: Option<String> = None;

                            if let Some(ref rj) = resp_json {
                                let usage = extract_usage_from_value(rj);
                                if usage.prompt_tokens.is_some() {
                                    input_tokens = usage.prompt_tokens;
                                }
                                output_tokens = usage.completion_tokens;
                                reasoning_tokens = usage.reasoning_tokens;

                                if let Some(c0) = rj
                                    .get("choices")
                                    .and_then(|v| v.as_array())
                                    .and_then(|a| a.first())
                                    .and_then(|v| v.as_object())
                                {
                                    let mut content_str: Option<&str> = None;
                                    if let Some(msg) = c0.get("message").and_then(|v| v.as_object()) {
                                        content_str = msg.get("content").and_then(|v| v.as_str());
                                        if capture_raw {
                                            resp_text = content_str.map(ToString::to_string);
                                            resp_reasoning = msg
                                                .get("reasoning_content")
                                                .and_then(|v| v.as_str())
                                                .map(ToString::to_string);
                                            resp_tool_calls = msg.get("tool_calls").cloned();
                                        }
                                    }
                                    if content_str.is_none() {
                                        content_str = c0.get("text").and_then(|v| v.as_str());
                                        if capture_raw {
                                            resp_text = content_str.map(ToString::to_string);
                                        }
                                    }
                                    if let Some(cs) = content_str {
                                        content_byte_len = cs.len();
                                    }
                                }
                                if output_tokens.is_none() && content_byte_len > 0 {
                                    output_tokens = Some(((content_byte_len / 4) as i64).max(1));
                                }

                                if let Some(err_obj) = rj.get("error") {
                                    err_msg = Some(if let Some(eo) = err_obj.as_object() {
                                        eo.get("message")
                                            .or_else(|| eo.get("type"))
                                            .and_then(|v| v.as_str())
                                            .map(ToString::to_string)
                                            .unwrap_or_else(|| err_obj.to_string())
                                    } else {
                                        err_obj.to_string()
                                    });
                                } else if !(200..300).contains(&status_u16) {
                                    if let Some(m) = rj
                                        .get("message")
                                        .or_else(|| rj.get("detail"))
                                        .and_then(|v| v.as_str())
                                    {
                                        err_msg = Some(m.to_string());
                                    }
                                }
                            } else if !(200..300).contains(&status_u16) {
                                err_msg = Some(resp_text_cow.chars().take(200).collect::<String>().trim().to_string());
                            }

                            if err_msg.is_none() && !(200..300).contains(&status_u16) {
                                err_msg = Some(format!("HTTP {status_u16}"));
                            }

                            let (allowed, budget_status) = state.budget.record_and_check(
                                input_tokens.unwrap_or(0).max(0) as u64,
                                output_tokens.unwrap_or(0).max(0) as u64,
                            );
                            if let Ok(hv) = HeaderValue::from_str(&budget_status.total_used.to_string()) {
                                out_headers.insert("X-Token-Budget-Used", hv);
                            }
                            if let Ok(hv) = HeaderValue::from_str(&budget_status.remaining.to_string()) {
                                out_headers.insert("X-Token-Budget-Remaining", hv);
                            }
                            if let Ok(hv) = HeaderValue::from_str(&budget_status.percentage_used.to_string()) {
                                out_headers.insert("X-Token-Budget-Percentage", hv);
                            }
                            if let Ok(hv) = HeaderValue::from_str(&budget_status.daily_limit.to_string()) {
                                out_headers.insert("X-Token-Budget-Limit", hv);
                            }

                            let tokens_per_s = if let Some(out) = output_tokens {
                                if t_total > 0.0 {
                                    Some(out as f64 / (t_total / 1000.0))
                                } else {
                                    None
                                }
                            } else {
                                None
                            };

                            if !allowed {
                                err_msg = Some("token_budget_exceeded".to_string());
                            }

                            let absorbed = if attempt > 0 && (200..300).contains(&status_u16) {
                                1
                            } else {
                                0
                            };

                            state.emit_telemetry_records(
                                true,
                                &req_id,
                                &path,
                                method.as_str(),
                                call_type,
                                model.as_deref(),
                                &client_ip,
                                &req_headers,
                                payload_val.as_ref(),
                                Some(status_u16),
                                &resp_hdrs,
                                false,
                                Some(ttfb_ms),
                                t_total,
                                tokens_per_s,
                                input_tokens,
                                output_tokens,
                                reasoning_tokens,
                                resp_text.as_deref(),
                                resp_reasoning.as_deref(),
                                resp_tool_calls.as_ref(),
                                resp_json.as_ref(),
                                err_msg.as_deref(),
                                Some(&route_res.route_name),
                                &active_upstream_url,
                                server_running,
                                server_tok_s,
                                server_model.as_deref(),
                                attempt,
                                absorbed,
                                1,
                                req_seq,
                            );

                            if !allowed {
                                return budget_exceeded_response(&budget_status, out_headers);
                            }

                            if (200..300).contains(&status_u16) {
                                if let Some(canary) = active_canary.take() {
                                    canary.mark_success();
                                } else {
                                    state.router.mark_route_success(&route_res.route_id);
                                }
                                if !pending_learn.is_empty() {
                                    let router = Arc::clone(&state.router);
                                    let rid = route_res.route_id.clone();
                                    let rules = std::mem::take(&mut pending_learn);
                                    let ev = std::mem::take(&mut repair_evidence);
                                    let added = router.learn_rewrites(Some(&rid), rules, &ev, false);
                                    if !added.is_empty() {
                                        tokio::task::spawn_blocking(move || {
                                            router.merge_learned_into_disk(&rid, &added);
                                        });
                                    }
                                }
                            } else if matches!(status_u16, 502 | 503 | 504 | 529) {
                                if let Some(canary) = active_canary.take() {
                                    canary.mark_failure(&format!("HTTP {status_u16}"));
                                } else {
                                    state
                                        .router
                                        .mark_route_outage_failure(&route_res.route_id, &format!("HTTP {status_u16}"));
                                }
                            }

                            let out_body = if status_u16 >= 400 {
                                redact_error_body(&state, &resp_bytes)
                            } else {
                                resp_bytes
                            };
                            return build_axum_response(status_u16, out_headers, out_body);
                        }
                    }
                }
                Err(net_err) => {
                    drop(slot);
                    let is_timeout = net_err.is_timeout();
                    let can_retry = if is_timeout {
                        route_res.retry_policy.retry_on_timeout
                    } else {
                        route_res.retry_policy.retry_on_disconnect
                    };
                    let net_err_msg = state.scrubber.redact_secrets(&net_err.to_string()).into_owned();
                    if attempt < max_retries && can_retry {
                        target_limiter.record_retry_attempt();
                        retry_needed = true;
                        retry_delay = calculate_retry_delay(&route_res.retry_policy, attempt, None);
                        state.tlog(&format!(
                            "[telemetry] [RETRY TRIGGERED] req_id={} model={} path={} route='{}' connection failure: '{}'. Re-dispatching with delay={:.2}s",
                            req_id,
                            model.as_deref().unwrap_or("None"),
                            path,
                            route_res.route_name,
                            net_err_msg,
                            retry_delay
                        ));
                    } else {
                        if let Some(canary) = active_canary.take() {
                            canary.mark_failure(&net_err_msg);
                        } else {
                            state
                                .router
                                .mark_route_outage_failure(&route_res.route_id, &net_err_msg);
                        }
                        if has_more_candidates {
                            target_limiter.record_retry_failed();
                            cascade_to_next = true;
                            cascade_reason = Some(net_err_msg);
                            break;
                        } else {
                            let final_status = if is_timeout { 504 } else { 502 };
                            let err_type = if is_timeout {
                                "upstream_timeout"
                            } else {
                                "upstream_network_error"
                            };
                            let err_str = format!("{err_type}: {net_err_msg}");
                            log_forward_failure(
                                &state,
                                model.as_deref(),
                                &path,
                                method.as_str(),
                                call_type,
                                input_tokens,
                                None,
                                None,
                                None,
                                t_start,
                                final_status,
                                &err_str,
                                &route_res.route_name,
                                &active_upstream_url,
                                server_running,
                                server_tok_s,
                                server_model.as_deref(),
                                &req_id,
                                &req_headers,
                                payload_val.as_ref(),
                                is_stream_req,
                                req_seq,
                                &client_ip,
                                attempt,
                                false,
                            );
                            return (
                                StatusCode::from_u16(final_status).unwrap_or(StatusCode::BAD_GATEWAY),
                                Json(json!({"error": {"message": err_str, "type": err_type}})),
                            )
                                .into_response();
                        }
                    }
                }
            }

            if repair_needed {
                continue;
            }
            if retry_needed {
                attempt += 1;
                if retry_delay > 0.0 {
                    tokio::time::sleep(Duration::from_secs_f64(retry_delay)).await;
                }
                continue;
            }
            break;
        }

        if cascade_to_next {
            if let Some(snap) = last_error_snapshot {
                let is_not_served = cascade_reason
                    .as_deref()
                    .unwrap_or("")
                    .starts_with("route does not serve model");
                if !is_not_served {
                    prior_error = Some(snap);
                }
            }
            if !cascade_no_penalty {
                if let Some(canary) = active_canary.take() {
                    canary.mark_failure(cascade_reason.as_deref().unwrap_or("retries exhausted"));
                } else {
                    let reason_s = cascade_reason.as_deref().unwrap_or("retries exhausted");
                    let (is_q, qr) = is_quota_exhaustion(last_status_code, None, None, Some(reason_s));
                    if is_q {
                        state
                            .router
                            .mark_route_quota_exhaustion(&route_res.route_id, &qr);
                    } else {
                        state
                            .router
                            .mark_route_outage_failure(&route_res.route_id, reason_s);
                    }
                }
            } else {
                drop(active_canary.take());
            }

            let remaining: Vec<RouteCandidate> = route_candidates
                .iter()
                .filter(|r| !attempted_ids.contains(&r.route_id))
                .cloned()
                .collect();
            if remaining.is_empty() {
                break;
            }
            let Some((next_route, next_lim, next_slot, next_canary)) =
                state.router.select_admission_route(remaining)
            else {
                break;
            };
            cascade_count += 1;
            state.tlog(&format!(
                "[telemetry] [ROUTE FAILOVER] req_id={} route='{}' failed ({}). Dynamically cascading to: '{}' (priority={}, state={})",
                req_id,
                route_res.route_name,
                cascade_reason.as_deref().unwrap_or(""),
                next_route.route_name,
                next_route.priority,
                next_route.circuit_state
            ));
            current_res = next_route;
            current_limiter = next_lim;
            current_slot = next_slot;
            current_canary = next_canary;
            continue;
        }

        break;
    }

    let final_st = last_status_code.unwrap_or(502);
    let exhausted_err = format!(
        "all_routes_exhausted: All candidate routes exhausted without response (last route: {last_route_name})"
    );
    state.tlog(&format!(
        "[telemetry] [ALL ROUTES EXHAUSTED] req_id={} model={} path={} - all {} candidate routes exhausted. Returning HTTP {} to caller.",
        req_id,
        model.as_deref().unwrap_or("None"),
        path,
        cascade_count + 1,
        final_st
    ));
    log_forward_failure(
        &state,
        model.as_deref(),
        &path,
        method.as_str(),
        call_type,
        input_tokens,
        None,
        None,
        None,
        t_start,
        final_st,
        &exhausted_err,
        &last_route_name,
        &last_upstream_url,
        None,
        None,
        None,
        &req_id,
        &req_headers,
        payload_val.as_ref(),
        is_stream_req,
        req_seq,
        &client_ip,
        0,
        false,
    );

    (
        StatusCode::from_u16(final_st).unwrap_or(StatusCode::BAD_GATEWAY),
        Json(json!({
            "error": {
                "message": format!("Upstream route exhausted with no response (last attempted route: '{last_route_name}')"),
                "type": "proxy_error"
            }
        })),
    )
        .into_response()
}

#[allow(clippy::too_many_arguments)]
async fn simple_forward(
    state: Arc<AppState>,
    method: Method,
    path: String,
    query: String,
    req_headers: HeaderMap,
    body_bytes: Bytes,
    auth_info: Option<(String, String)>,
    call_type: CallType,
) -> Response {
    let route_candidates = state.router.resolve_chain(None);
    if route_candidates.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": {
                    "message": "No active route available for this request. Default upstream is disabled/frozen or excluded.",
                    "type": "no_active_route",
                    "code": "no_active_route"
                }
            })),
        )
            .into_response();
    }

    let mut available: Vec<RouteCandidate> = Vec::new();
    let mut cooling: Vec<RouteCandidate> = Vec::new();
    for c in route_candidates {
        if c.circuit.is_available_for_admission() {
            available.push(c);
        } else {
            cooling.push(c);
        }
    }
    available.extend(cooling);
    let route_sequence = available;

    let t_start = Instant::now();
    let mut last_status: Option<u16> = None;

    for (idx, route_res) in route_sequence.iter().enumerate() {
        let resolved_base = if route_res.upstream_url.is_empty() {
            state.default_upstream.clone()
        } else {
            route_res.upstream_url.clone()
        };
        let upstream_url = build_upstream_url(&resolved_base, &path);
        let headers = prepare_upstream_headers(&req_headers, auth_info.as_ref(), &state, route_res);
        let max_retries = route_res.retry_policy.effective_max_retries();
        let mut attempt: u32 = 0;
        let mut cascade_next = false;

        while attempt <= max_retries {
            let slot = route_res.limiter.acquire().await;
            let target = if query.is_empty() {
                upstream_url.clone()
            } else {
                format!("{upstream_url}{query}")
            };
            let total_dur = Duration::from_secs_f64(route_res.timeout.total.max(0.5));
            let mut rb = state.http_client.request(method.clone(), &target).timeout(total_dur);
            for (k, v) in &headers {
                rb = rb.header(k, v);
            }
            if !body_bytes.is_empty() {
                rb = rb.body(body_bytes.clone());
            }

            let res = rb.send().await;

            match res {
                Ok(up_resp) => {
                    let st = up_resp.status().as_u16();
                    last_status = Some(st);
                    let hdrs = up_resp.headers().clone();
                    let body = up_resp.bytes().await.unwrap_or_default();
                    drop(slot);
                    let text_cow = String::from_utf8_lossy(&body);
                    let (sniff_needed, sniff_delay, sniff_reason) = evaluate_retry_condition(
                        Some(st),
                        Some(&hdrs),
                        None,
                        Some(&text_cow),
                        attempt,
                        &route_res.retry_policy,
                    );
                    if sniff_needed && attempt < max_retries {
                        route_res.limiter.record_retry_attempt();
                        attempt += 1;
                        if sniff_delay > 0.0 {
                            tokio::time::sleep(Duration::from_secs_f64(sniff_delay)).await;
                        }
                        continue;
                    } else if sniff_reason.is_some()
                        && attempt >= max_retries
                        && idx + 1 < route_sequence.len()
                    {
                        route_res.limiter.record_retry_failed();
                        cascade_next = true;
                        break;
                    } else {
                        if attempt > 0 {
                            if (200..300).contains(&st) {
                                route_res.limiter.record_retry_absorbed();
                            } else {
                                route_res.limiter.record_retry_failed();
                            }
                        }
                        let t_total = t_start.elapsed().as_secs_f64() * 1000.0;
                        let err = if !(200..300).contains(&st) {
                            Some(format!("HTTP {st}"))
                        } else {
                            None
                        };
                        state.emit_telemetry_records(
                            false,
                            "",
                            &path,
                            method.as_str(),
                            call_type,
                            None,
                            "",
                            &HeaderMap::new(),
                            None,
                            Some(st),
                            &hdrs,
                            false,
                            None,
                            t_total,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            err.as_deref(),
                            Some(&route_res.route_name),
                            &upstream_url,
                            None,
                            None,
                            None,
                            attempt,
                            if attempt > 0 && (200..300).contains(&st) { 1 } else { 0 },
                            0,
                            0,
                        );
                        let mut out_hdrs = sanitize_upstream_resp_headers(&state, &hdrs, st >= 400);
                        out_hdrs.insert(
                            "X-Proxy-Retries-Attempted",
                            HeaderValue::from_str(&attempt.to_string()).unwrap(),
                        );
                        out_hdrs.insert(
                            "X-Proxy-Rate-Limit-Absorbed",
                            HeaderValue::from_static(if attempt > 0 && (200..300).contains(&st) {
                                "1"
                            } else {
                                "0"
                            }),
                        );
                        let out_body = if st >= 400 {
                            redact_error_body(&state, &body)
                        } else {
                            body
                        };
                        return build_axum_response(st, out_hdrs, out_body);
                    }
                }
                Err(_) => {
                    drop(slot);
                    if attempt < max_retries && route_res.retry_policy.retry_on_disconnect {
                        route_res.limiter.record_retry_attempt();
                        let d = calculate_retry_delay(&route_res.retry_policy, attempt, None);
                        attempt += 1;
                        if d > 0.0 {
                            tokio::time::sleep(Duration::from_secs_f64(d)).await;
                        }
                        continue;
                    } else if idx + 1 < route_sequence.len() {
                        route_res.limiter.record_retry_failed();
                        cascade_next = true;
                        break;
                    } else {
                        let t_total = t_start.elapsed().as_secs_f64() * 1000.0;
                        state.emit_telemetry_records(
                            false,
                            "",
                            &path,
                            method.as_str(),
                            call_type,
                            None,
                            "",
                            &HeaderMap::new(),
                            None,
                            Some(502),
                            &HeaderMap::new(),
                            false,
                            None,
                            t_total,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            Some("Upstream connection failure"),
                            Some(&route_res.route_name),
                            &upstream_url,
                            None,
                            None,
                            None,
                            attempt,
                            0,
                            0,
                            0,
                        );
                        return (
                            StatusCode::BAD_GATEWAY,
                            Json(json!({"error": {"message": "Upstream connection failure", "type": "upstream_network_error", "route": route_res.route_name}})),
                        )
                            .into_response();
                    }
                }
            }
        }
        if !cascade_next {
            break;
        }
    }

    (
        StatusCode::from_u16(last_status.unwrap_or(502)).unwrap_or(StatusCode::BAD_GATEWAY),
        Json(json!({"error": {"message": "Upstream route exhausted with no response", "type": "proxy_error"}})),
    )
        .into_response()
}

fn prepare_upstream_headers(
    req_headers: &HeaderMap,
    auth_info: Option<&(String, String)>,
    state: &AppState,
    route_res: &RouteCandidate,
) -> HeaderMap {
    let mut headers = HeaderMap::with_capacity(req_headers.len());
    for (k, v) in req_headers.iter() {
        let kl = k.as_str();
        if matches!(
            kl,
            "host" | "content-length" | "transfer-encoding" | "connection" | "accept-encoding"
        ) {
            continue;
        }
        headers.append(k.clone(), v.clone());
    }
    strip_proxy_credentials(&mut headers, auth_info, Some(&state.authenticator));
    if let Some(ref key) = route_res.api_key {
        apply_upstream_api_key(&mut headers, Some(key.as_str()));
    } else if let Some((_lbl, hdr)) = auth_info {
        if hdr != &PROXY_KEY_HEADER.to_ascii_lowercase() {
            // Keyless route when client authenticated with standard header: proxy key already stripped
        }
    }
    headers
}

fn sanitize_upstream_resp_headers(
    state: &AppState,
    hdrs: &HeaderMap,
    _is_error: bool,
) -> HeaderMap {
    let drop_hdrs = [
        "content-length",
        "content-encoding",
        "transfer-encoding",
        "connection",
        "keep-alive",
        "upgrade",
    ];
    let mut out = HeaderMap::with_capacity(hdrs.len());
    for (k, v) in hdrs.iter() {
        let kl = k.as_str();
        if drop_hdrs.contains(&kl) {
            continue;
        }
        if let Ok(vs) = v.to_str() {
            match state.scrubber.redact_secrets(vs) {
                std::borrow::Cow::Borrowed(_) => {
                    out.append(k.clone(), v.clone());
                }
                std::borrow::Cow::Owned(cleaned) => {
                    if let Ok(hv) = HeaderValue::from_str(&cleaned) {
                        out.append(k.clone(), hv);
                    }
                }
            }
        } else {
            out.append(k.clone(), v.clone());
        }
    }
    out
}

fn redact_error_body(state: &AppState, body: &[u8]) -> Bytes {
    if body.is_empty() {
        return Bytes::new();
    }
    let scrubbed = state.scrubber.redact_known_secrets_bytes(body);
    if let Ok(text) = std::str::from_utf8(&scrubbed) {
        Bytes::from(state.scrubber.redact_secrets(text).into_owned())
    } else {
        Bytes::from(scrubbed.into_owned())
    }
}

fn build_axum_response(status_u16: u16, headers: HeaderMap, body: Bytes) -> Response {
    let mut resp = Response::new(Body::from(body));
    *resp.status_mut() = StatusCode::from_u16(status_u16).unwrap_or(StatusCode::BAD_GATEWAY);
    *resp.headers_mut() = headers;
    resp
}

fn budget_exceeded_response(budget_status: &BudgetStatusDto, mut headers: HeaderMap) -> Response {
    let error_msg = format!(
        "🚫 DAILY TOKEN BUDGET EXCEEDED\n\nUsed: {} tokens ({:.1}% of daily limit)\nLimit: {} tokens/day\nRemaining: {} tokens\n\nToken cap enforced by proxy. Requests blocked until 24h window rolls.",
        budget_status.total_used,
        budget_status.percentage_used,
        budget_status.daily_limit,
        budget_status.remaining
    );
    if let Ok(hv) = HeaderValue::from_str(&budget_status.total_used.to_string()) {
        headers.insert("X-Token-Budget-Used", hv);
    }
    if let Ok(hv) = HeaderValue::from_str(&budget_status.remaining.to_string()) {
        headers.insert("X-Token-Budget-Remaining", hv);
    }
    if let Ok(hv) = HeaderValue::from_str(&budget_status.percentage_used.to_string()) {
        headers.insert("X-Token-Budget-Percentage", hv);
    }
    if let Ok(hv) = HeaderValue::from_str(&budget_status.daily_limit.to_string()) {
        headers.insert("X-Token-Budget-Limit", hv);
    }
    headers.insert("Content-Type", HeaderValue::from_static("application/json"));
    let body_b = Bytes::from(
        json!({"error": {"message": error_msg, "type": "token_budget_exceeded"}}).to_string(),
    );
    build_axum_response(429, headers, body_b)
}

#[allow(clippy::too_many_arguments)]
fn log_forward_failure(
    state: &AppState,
    model: Option<&str>,
    path: &str,
    method: &str,
    call_type: CallType,
    input_tokens: Option<i64>,
    output_tokens: Option<i64>,
    reasoning_tokens: Option<i64>,
    ttfb_ms: Option<f64>,
    t_start: Instant,
    status_code: u16,
    error: &str,
    route_name: &str,
    upstream_url: &str,
    server_running: Option<f64>,
    server_tok_s: Option<f64>,
    server_model: Option<&str>,
    req_id: &str,
    req_headers: &HeaderMap,
    payload: Option<&Value>,
    is_stream_req: bool,
    req_seq: u64,
    client_ip: &str,
    retries_attempted: u32,
    logged: bool,
) {
    let t_total = t_start.elapsed().as_secs_f64() * 1000.0;
    state.emit_telemetry_records(
        true,
        req_id,
        path,
        method,
        call_type,
        model,
        client_ip,
        req_headers,
        payload,
        Some(status_code),
        &HeaderMap::new(),
        is_stream_req,
        ttfb_ms,
        t_total,
        None,
        input_tokens,
        output_tokens,
        reasoning_tokens,
        None,
        None,
        None,
        None,
        Some(error),
        Some(route_name),
        upstream_url,
        server_running,
        server_tok_s,
        server_model,
        retries_attempted,
        0,
        if logged { 1 } else { 0 },
        req_seq,
    );
}
