use crate::circuit::CanaryGuard;
use crate::limiter::{AcquiredSlot, UpstreamConcurrencyLimiter};
use crate::state::AppState;
use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use futures_util::stream::BoxStream;
use futures_util::{Stream, StreamExt};
use pin_project_lite::pin_project;
use proxy_types::{
    calculate_retry_delay, extract_usage_from_usage_obj, parse_retry_after, CallType, RetryPolicy,
    RewriteRule,
};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

const MAX_LINE_BUF_BYTES: usize = 256 * 1024;
const MAX_SNIFF_BYTES: usize = 512 * 1024;
const MAX_SNIFF_CHUNKS: usize = 256;
const MAX_RAW_CAPTURE_BYTES: usize = 512 * 1024;

pub fn evaluate_retry_condition(
    status_code: Option<u16>,
    headers: Option<&HeaderMap>,
    body_json: Option<&Value>,
    body_text: Option<&str>,
    attempt: u32,
    retry_policy: &RetryPolicy,
) -> (bool, f64, Option<String>) {
    if !retry_policy.enabled {
        return (false, 0.0, None);
    }

    let retry_on_empty = retry_policy.retry_on_empty;
    let mut is_retryable = false;
    let mut reason: Option<String> = None;

    if let Some(sc) = status_code {
        if retry_policy.retry_on_status.contains(&sc) {
            is_retryable = true;
            reason = Some(format!("HTTP {sc}"));
        }
    }

    if !is_retryable && retry_on_empty {
        if let Some(txt) = body_text {
            if body_json.is_none() && txt.trim().is_empty() {
                is_retryable = true;
                reason = Some("Empty response returned from upstream (0 bytes)".to_string());
            }
        } else if body_json.is_none() {
            if let Some(hdrs) = headers {
                let cl = hdrs
                    .get("content-length")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                let status_retry = status_code
                    .map(|sc| sc == 200 || retry_policy.retry_on_status.contains(&sc))
                    .unwrap_or(false);
                if cl == "0" && status_retry {
                    is_retryable = true;
                    reason = Some(format!(
                        "HTTP {} with empty body (Content-Length: 0)",
                        status_code.unwrap_or(0)
                    ));
                }
            }
        }
    }

    if !is_retryable && (body_json.is_some() || body_text.is_some()) {
        let mut body_str = String::new();
        if let Some(Value::Object(obj)) = body_json {
            let err_val = match obj.get("error") {
                Some(Value::Object(e)) => format!(
                    "{} {} {}",
                    e.get("message").and_then(|v| v.as_str()).unwrap_or(""),
                    e.get("type").and_then(|v| v.as_str()).unwrap_or(""),
                    e.get("code").and_then(|v| v.as_str()).unwrap_or("")
                ),
                Some(Value::String(s)) => s.clone(),
                _ => String::new(),
            };
            let detail_val = obj.get("detail").and_then(|v| v.as_str()).unwrap_or("");
            let msg_val = obj.get("message").and_then(|v| v.as_str()).unwrap_or("");
            let code_val = obj.get("code").and_then(|v| v.as_str()).unwrap_or("");
            let type_val = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
            let mut choices_val = String::new();

            if let Some(Value::Array(choices)) = obj.get("choices") {
                if choices.is_empty() && retry_on_empty {
                    is_retryable = true;
                    reason = Some("Empty choices list returned from upstream".to_string());
                } else if let Some(Value::Object(c0)) = choices.first() {
                    let msg = c0.get("message").and_then(|v| v.as_object());
                    let delta = c0.get("delta").and_then(|v| v.as_object());
                    let txt = c0.get("text").and_then(|v| v.as_str());

                    let (c_text, r_text, has_tc) = if let Some(m) = msg {
                        (
                            m.get("content").and_then(|v| v.as_str()),
                            m.get("reasoning_content").and_then(|v| v.as_str()),
                            m.get("tool_calls")
                                .map(|v| !v.is_null() && v.as_array().map(|a| !a.is_empty()).unwrap_or(true))
                                .unwrap_or(false),
                        )
                    } else if let Some(d) = delta {
                        (
                            d.get("content").and_then(|v| v.as_str()),
                            d.get("reasoning_content").and_then(|v| v.as_str()),
                            d.get("tool_calls")
                                .map(|v| !v.is_null() && v.as_array().map(|a| !a.is_empty()).unwrap_or(true))
                                .unwrap_or(false),
                        )
                    } else {
                        (txt, None, false)
                    };

                    if let Some(ct) = c_text {
                        choices_val = ct.to_string();
                    }
                    let has_content = c_text.map(|s| !s.trim().is_empty()).unwrap_or(false)
                        || r_text.map(|s| !s.trim().is_empty()).unwrap_or(false)
                        || has_tc;
                    if retry_on_empty && !has_content {
                        is_retryable = true;
                        reason = Some("Empty content/no response returned in upstream choice".to_string());
                    }
                }
            }

            body_str = format!("{err_val} {detail_val} {msg_val} {code_val} {type_val} {choices_val}")
                .to_ascii_lowercase();
        } else if let Some(txt) = body_text {
            body_str = txt.to_ascii_lowercase();
        }

        if !is_retryable && !body_str.is_empty() {
            for pat in &retry_policy.retry_on_body_patterns {
                if body_str.contains(pat.as_str()) {
                    is_retryable = true;
                    reason = Some(format!("Body pattern match: '{pat}'"));
                    break;
                }
            }
        }
    }

    if !is_retryable {
        return (false, 0.0, None);
    }

    let max_retries = retry_policy.effective_max_retries();
    if attempt >= max_retries || max_retries == 0 {
        return (false, 0.0, reason);
    }

    let retry_after_hdr = headers.and_then(|hdrs| {
        for key in ["retry-after", "x-ratelimit-reset-requests", "ratelimit-reset-requests"] {
            if let Some(val) = hdrs.get(key).and_then(|v| v.to_str().ok()) {
                return Some(val);
            }
        }
        None
    });
    let parsed_after = parse_retry_after(retry_after_hdr);
    let delay = calculate_retry_delay(retry_policy, attempt, parsed_after);
    (true, delay, reason)
}

pub enum StreamSetupOutcome {
    Response(Response),
    Retry {
        delay: f64,
        reason: String,
        canary: Option<CanaryGuard>,
    },
    ExhaustedCascade {
        reason: String,
        canary: Option<CanaryGuard>,
    },
    FirstByteTimeout {
        msg: String,
        canary: Option<CanaryGuard>,
    },
    FirstByteError {
        status: u16,
        reason: String,
        canary: Option<CanaryGuard>,
    },
}

pub struct StreamContext {
    pub state: Arc<AppState>,
    pub limiter: Arc<UpstreamConcurrencyLimiter>,
    pub slot: Option<AcquiredSlot>,
    pub canary: Option<CanaryGuard>,
    pub route_id: String,
    pub route_name: String,
    pub active_upstream_url: String,
    pub attempt: u32,
    pub max_retries: u32,
    pub retry_policy: RetryPolicy,
    pub has_more_candidates: bool,
    pub req_id: String,
    pub model: Option<String>,
    pub path: String,
    pub method: String,
    pub call_type: CallType,
    pub payload: Option<Value>,
    pub req_headers: HeaderMap,
    pub client_ip: String,
    pub req_seq: u64,
    pub t_start: Instant,
    pub first_byte_timeout_secs: f64,
    pub total_timeout_secs: f64,
    pub server_running: Option<f64>,
    pub server_tok_s: Option<f64>,
    pub server_model: Option<String>,
    pub extra_headers: Vec<(String, String)>,
    pub pending_learn: Vec<RewriteRule>,
    pub repair_evidence: String,
    pub estimated_input_tokens: Option<i64>,
}

pub async fn handle_streaming_upstream(
    mut ctx: StreamContext,
    upstream_resp: reqwest::Response,
) -> StreamSetupOutcome {
    let status = upstream_resp.status();
    let resp_headers = upstream_resp.headers().clone();
    let content_type = resp_headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("text/event-stream")
        .to_string();

    let mut byte_stream: BoxStream<'static, Result<Bytes, reqwest::Error>> =
        Box::pin(upstream_resp.bytes_stream());

    let mut buffered_chunks: VecDeque<Bytes> = VecDeque::new();
    let mut buffered_bytes: usize = 0;
    let mut sniff_line_buf: Vec<u8> = Vec::with_capacity(4096);
    let mut stream_retry_needed = false;
    let mut stream_delay = 0.0;
    let mut stream_reason: Option<String> = None;
    let mut has_real_content = false;
    let mut first_read_error: Option<String> = None;

    let first_byte_dur = Duration::from_secs_f64(ctx.first_byte_timeout_secs.max(0.5));
    let first_chunk = match tokio::time::timeout(first_byte_dur, byte_stream.next()).await {
        Ok(Some(Ok(chunk))) => Some(chunk),
        Ok(Some(Err(e))) => {
            let err_str = format!("Upstream stream read error: {e}");
            if ctx.attempt < ctx.max_retries && ctx.retry_policy.retry_on_disconnect {
                ctx.limiter.record_retry_attempt();
                let d = calculate_retry_delay(&ctx.retry_policy, ctx.attempt, None);
                return StreamSetupOutcome::Retry {
                    delay: d,
                    reason: err_str,
                    canary: ctx.canary.take(),
                };
            }
            first_read_error = Some(err_str);
            None
        }
        Ok(None) => None,
        Err(_) => {
            ctx.state.tlog(&format!(
                "[telemetry] [TIMEOUT FIRST BYTE] req_id={} model={} upstream stalled for {}s without emitting any token chunk.",
                ctx.req_id,
                ctx.model.as_deref().unwrap_or("None"),
                ctx.first_byte_timeout_secs
            ));
            return StreamSetupOutcome::FirstByteTimeout {
                msg: format!("Upstream first-byte timeout ({}s)", ctx.first_byte_timeout_secs),
                canary: ctx.canary.take(),
            };
        }
    };

    if let Some(err_str) = first_read_error {
        return StreamSetupOutcome::FirstByteError {
            status: 502,
            reason: err_str,
            canary: ctx.canary.take(),
        };
    }

    if let Some(c) = first_chunk {
        if !c.is_empty() {
            buffered_bytes += c.len();
            buffered_chunks.push_back(c.clone());
            feed_sniff_buffer(
                &mut sniff_line_buf,
                &c,
                status.as_u16(),
                &resp_headers,
                ctx.attempt,
                &ctx.retry_policy,
                &mut stream_retry_needed,
                &mut stream_delay,
                &mut stream_reason,
                &mut has_real_content,
            );
        }
    }

    while !stream_retry_needed
        && !has_real_content
        && !buffered_chunks.is_empty()
        && buffered_chunks.len() < MAX_SNIFF_CHUNKS
        && buffered_bytes < MAX_SNIFF_BYTES
    {
        match tokio::time::timeout(first_byte_dur, byte_stream.next()).await {
            Ok(Some(Ok(chunk))) => {
                if !chunk.is_empty() {
                    buffered_bytes += chunk.len();
                    buffered_chunks.push_back(chunk.clone());
                    feed_sniff_buffer(
                        &mut sniff_line_buf,
                        &chunk,
                        status.as_u16(),
                        &resp_headers,
                        ctx.attempt,
                        &ctx.retry_policy,
                        &mut stream_retry_needed,
                        &mut stream_delay,
                        &mut stream_reason,
                        &mut has_real_content,
                    );
                }
            }
            Ok(Some(Err(e))) => {
                if ctx.attempt < ctx.max_retries && ctx.retry_policy.retry_on_disconnect {
                    stream_retry_needed = true;
                    stream_delay = calculate_retry_delay(&ctx.retry_policy, ctx.attempt, None);
                    stream_reason = Some(format!("Upstream stream read error: {e}"));
                }
                break;
            }
            Ok(None) | Err(_) => break,
        }
    }

    if !stream_retry_needed && !has_real_content && !sniff_line_buf.is_empty() {
        let rem = String::from_utf8_lossy(&sniff_line_buf).to_string();
        sniff_complete_line(
            rem.trim(),
            status.as_u16(),
            &resp_headers,
            ctx.attempt,
            &ctx.retry_policy,
            &mut stream_retry_needed,
            &mut stream_delay,
            &mut stream_reason,
            &mut has_real_content,
        );
    }

    if !stream_retry_needed && !has_real_content && ctx.retry_policy.retry_on_empty {
        stream_retry_needed = true;
        stream_delay = calculate_retry_delay(&ctx.retry_policy, ctx.attempt, None);
        stream_reason = Some("Upstream model returned empty content (0 tokens in stream)".to_string());
    }

    if stream_retry_needed && ctx.attempt < ctx.max_retries {
        ctx.limiter.record_retry_attempt();
        let reason_str = stream_reason.unwrap_or_else(|| "Stream retry".to_string());
        ctx.state.tlog(&format!(
            "[telemetry] [RETRY TRIGGERED] req_id={} model={} path={} route='{}' reason='{}' attempt={}/{}. Re-dispatching stream with delay={:.2}s...",
            ctx.req_id,
            ctx.model.as_deref().unwrap_or("None"),
            ctx.path,
            ctx.route_name,
            reason_str,
            ctx.attempt + 1,
            ctx.max_retries + 1,
            stream_delay
        ));
        return StreamSetupOutcome::Retry {
            delay: stream_delay,
            reason: reason_str,
            canary: ctx.canary.take(),
        };
    }

    let exhausted_stream = stream_retry_needed && ctx.attempt >= ctx.max_retries;
    let exhausted_reason = stream_reason
        .clone()
        .unwrap_or_else(|| "Stream retries exhausted".to_string());
    if exhausted_stream {
        ctx.limiter.record_retry_failed();
        ctx.state.tlog(&format!(
            "[telemetry] [RETRIES EXHAUSTED] req_id={} model={} path={} route='{}' all {} stream attempts failed (last reason='{}').",
            ctx.req_id,
            ctx.model.as_deref().unwrap_or("None"),
            ctx.path,
            ctx.route_name,
            ctx.max_retries + 1,
            exhausted_reason
        ));
        if ctx.has_more_candidates {
            return StreamSetupOutcome::ExhaustedCascade {
                reason: exhausted_reason,
                canary: ctx.canary.take(),
            };
        }
    } else if ctx.attempt > 0 {
        ctx.limiter.record_retry_absorbed();
        ctx.state.tlog(&format!(
            "[telemetry] [RETRY ABSORBED] req_id={} model={} path={} route='{}' recovered valid stream output on attempt {}/{}!",
            ctx.req_id,
            ctx.model.as_deref().unwrap_or("None"),
            ctx.path,
            ctx.route_name,
            ctx.attempt + 1,
            ctx.max_retries + 1
        ));
    }

    let mut builder = Response::builder()
        .status(StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::OK))
        .header("Content-Type", content_type)
        .header("Cache-Control", "no-cache")
        .header("Connection", "keep-alive")
        .header("X-Proxy-Retries-Attempted", ctx.attempt.to_string())
        .header(
            "X-Proxy-Rate-Limit-Absorbed",
            if ctx.attempt > 0 && !exhausted_stream {
                "1"
            } else {
                "0"
            },
        );

    for (k, v) in &ctx.extra_headers {
        if let (Ok(hn), Ok(hv)) = (HeaderName::from_bytes(k.as_bytes()), HeaderValue::from_str(v)) {
            builder = builder.header(hn, hv);
        }
    }

    let deadline = if ctx.total_timeout_secs > 0.0 {
        Some(ctx.t_start + Duration::from_secs_f64(ctx.total_timeout_secs))
    } else {
        None
    };

    let capture_raw = ctx.state.raw_inspector.is_enabled();

    let telemetry_stream = TelemetryStream {
        upstream: byte_stream,
        buffered: buffered_chunks,
        line_buf: Vec::with_capacity(4096),
        ctx,
        resp_headers,
        upstream_status: status.as_u16(),
        deadline,
        t_first_byte: None,
        collected_usage: None,
        content_chars: 0,
        collected_content: if capture_raw { Some(String::new()) } else { None },
        collected_reasoning: if capture_raw { Some(String::new()) } else { None },
        stream_error_msg: None,
        midstream_err_to_emit: None,
        eof_sent: false,
        completed: false,
    };

    let resp = builder
        .body(Body::from_stream(telemetry_stream))
        .unwrap_or_else(|_| Response::new(Body::empty()));

    StreamSetupOutcome::Response(resp)
}

#[allow(clippy::too_many_arguments)]
fn feed_sniff_buffer(
    sniff_buf: &mut Vec<u8>,
    chunk: &[u8],
    status_code: u16,
    headers: &HeaderMap,
    attempt: u32,
    retry_policy: &RetryPolicy,
    stream_retry_needed: &mut bool,
    stream_delay: &mut f64,
    stream_reason: &mut Option<String>,
    has_real_content: &mut bool,
) {
    if sniff_buf.len() + chunk.len() <= MAX_SNIFF_BYTES {
        sniff_buf.extend_from_slice(chunk);
    } else {
        sniff_buf.clear();
        return;
    }

    let mut cursor = 0usize;
    while let Some(rel) = sniff_buf[cursor..].iter().position(|&b| b == b'\n') {
        let end = cursor + rel;
        let line_slice = &sniff_buf[cursor..end];
        cursor = end + 1;
        let line = String::from_utf8_lossy(line_slice);
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        sniff_complete_line(
            trimmed,
            status_code,
            headers,
            attempt,
            retry_policy,
            stream_retry_needed,
            stream_delay,
            stream_reason,
            has_real_content,
        );
        if *stream_retry_needed || *has_real_content {
            break;
        }
    }
    if cursor > 0 {
        sniff_buf.drain(..cursor);
    }
}

#[allow(clippy::too_many_arguments)]
fn sniff_complete_line(
    trimmed: &str,
    status_code: u16,
    headers: &HeaderMap,
    attempt: u32,
    retry_policy: &RetryPolicy,
    stream_retry_needed: &mut bool,
    stream_delay: &mut f64,
    stream_reason: &mut Option<String>,
    has_real_content: &mut bool,
) {
    if trimmed.is_empty() {
        return;
    }

    if !trimmed.starts_with("data:") {
        // Ignore SSE comments/event/id/retry lines
        if trimmed.starts_with(':')
            || trimmed.starts_with("event:")
            || trimmed.starts_with("id:")
            || trimmed.starts_with("retry:")
        {
            return;
        }
        let raw_obj: Option<Value> = serde_json::from_str(trimmed).ok();
        let (sn, sd, sr) = evaluate_retry_condition(
            Some(status_code),
            Some(headers),
            raw_obj.as_ref(),
            Some(trimmed),
            attempt,
            retry_policy,
        );
        if sn {
            *stream_retry_needed = true;
            *stream_delay = sd;
            *stream_reason = sr;
        }
        return;
    }

    let Some(data_raw) = trimmed.strip_prefix("data:") else {
        return;
    };
    let data_str = data_raw.trim_start();
    if data_str == "[DONE]" || data_str.is_empty() {
        return;
    }
    let Ok(chunk_data) = serde_json::from_str::<Value>(data_str) else {
        return;
    };
    let Some(obj) = chunk_data.as_object() else {
        return;
    };

    let is_err = obj.contains_key("error")
        || obj.contains_key("detail")
        || (obj.get("message").and_then(|v| v.as_str()).is_some() && !obj.contains_key("choices"));
    if is_err {
        let (sn, sd, sr) = evaluate_retry_condition(
            Some(status_code),
            Some(headers),
            Some(&chunk_data),
            None,
            attempt,
            retry_policy,
        );
        if sn {
            *stream_retry_needed = true;
            *stream_delay = sd;
            *stream_reason = sr;
            return;
        }
    }

    if let Some(Value::Array(choices)) = obj.get("choices") {
        if let Some(Value::Object(c0)) = choices.first() {
            let delta = c0.get("delta").and_then(|v| v.as_object());
            let txt = c0.get("text").and_then(|v| v.as_str());
            let c_str = delta
                .and_then(|d| d.get("content").and_then(|v| v.as_str()))
                .or(txt);
            let r_str = delta.and_then(|d| d.get("reasoning_content").and_then(|v| v.as_str()));
            let t_calls = delta
                .and_then(|d| d.get("tool_calls"))
                .map(|v| !v.is_null() && v.as_array().map(|a| !a.is_empty()).unwrap_or(true))
                .unwrap_or(false);
            let f_call = delta
                .and_then(|d| d.get("function_call"))
                .map(|v| !v.is_null())
                .unwrap_or(false);

            if let Some(cs) = c_str {
                if !cs.trim().is_empty() {
                    let (cn, cd, cr) = evaluate_retry_condition(
                        None,
                        Some(headers),
                        None,
                        Some(cs),
                        attempt,
                        retry_policy,
                    );
                    if cn {
                        *stream_retry_needed = true;
                        *stream_delay = cd;
                        *stream_reason = cr;
                        return;
                    }
                }
            }

            if c_str.map(|s| !s.trim().is_empty()).unwrap_or(false)
                || r_str.map(|s| !s.trim().is_empty()).unwrap_or(false)
                || t_calls
                || f_call
            {
                *has_real_content = true;
            }
        }
    }
}

pin_project! {
    struct TelemetryStream {
        upstream: BoxStream<'static, Result<Bytes, reqwest::Error>>,
        buffered: VecDeque<Bytes>,
        line_buf: Vec<u8>,
        ctx: StreamContext,
        resp_headers: HeaderMap,
        upstream_status: u16,
        deadline: Option<Instant>,
        t_first_byte: Option<Instant>,
        collected_usage: Option<Value>,
        content_chars: usize,
        collected_content: Option<String>,
        collected_reasoning: Option<String>,
        stream_error_msg: Option<String>,
        midstream_err_to_emit: Option<Bytes>,
        eof_sent: bool,
        completed: bool,
    }

    impl PinnedDrop for TelemetryStream {
        fn drop(this: Pin<&mut Self>) {
            let me = this.project();
            if !*me.completed {
                *me.completed = true;
                let t_total = me.ctx.t_start.elapsed().as_secs_f64() * 1000.0;
                let ttfb_ms = me
                    .t_first_byte
                    .unwrap_or_else(Instant::now)
                    .duration_since(me.ctx.t_start)
                    .as_secs_f64()
                    * 1000.0;
                let err_msg = me
                    .stream_error_msg
                    .clone()
                    .unwrap_or_else(|| "client_cancelled: Client disconnected / stream dropped".to_string());
                me.ctx.state.tlog(&format!(
                    "[telemetry] [CLIENT DISCONNECTED] req_id={} model={}: {}",
                    me.ctx.req_id,
                    me.ctx.model.as_deref().unwrap_or("None"),
                    err_msg
                ));
                emit_stream_telemetry(
                    me.ctx,
                    me.resp_headers,
                    499,
                    ttfb_ms,
                    t_total,
                    me.collected_usage.as_ref(),
                    *me.content_chars,
                    me.collected_content.as_deref(),
                    me.collected_reasoning.as_deref(),
                    Some(&err_msg),
                    true,
                );
            }
        }
    }
}

impl TelemetryStream {
    fn parse_sse_line(&mut self, line: &str) {
        let trimmed = line.trim();
        let Some(data_raw) = trimmed.strip_prefix("data:") else {
            return;
        };
        let data_str = data_raw.trim_start();
        if data_str == "[DONE]" || data_str.is_empty() {
            return;
        }

        // Zero-allocation borrowed SSE chunk parser (only allocates on final `usage` or rare `error`).
        struct SseLineVisitor<'a> {
            content_chars: &'a mut usize,
            collected_content: &'a mut Option<String>,
            collected_reasoning: &'a mut Option<String>,
            usage_raw: Option<&'a serde_json::value::RawValue>,
            error_raw: Option<&'a serde_json::value::RawValue>,
        }

        struct ChoicesVisitor<'a> {
            content_chars: &'a mut usize,
            collected_content: &'a mut Option<String>,
            collected_reasoning: &'a mut Option<String>,
        }

        struct ChoiceElem<'a> {
            content_chars: &'a mut usize,
            collected_content: &'a mut Option<String>,
            collected_reasoning: &'a mut Option<String>,
        }

        struct DeltaElem<'a> {
            content_chars: &'a mut usize,
            collected_content: &'a mut Option<String>,
            collected_reasoning: &'a mut Option<String>,
        }

        struct OptCowStr<'a>(Option<std::borrow::Cow<'a, str>>);
        impl<'de> serde::Deserialize<'de> for OptCowStr<'de> {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                struct V;
                impl<'de> serde::de::Visitor<'de> for V {
                    type Value = OptCowStr<'de>;
                    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                        f.write_str("optional string")
                    }
                    fn visit_borrowed_str<E: serde::de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                        Ok(OptCowStr(Some(std::borrow::Cow::Borrowed(v))))
                    }
                    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                        Ok(OptCowStr(Some(std::borrow::Cow::Owned(v.to_string()))))
                    }
                    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                        Ok(OptCowStr(None))
                    }
                    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
                        Ok(OptCowStr(None))
                    }
                    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
                        Ok(OptCowStr(None))
                    }
                    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
                        Ok(OptCowStr(None))
                    }
                    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
                        Ok(OptCowStr(None))
                    }
                    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                        Ok(OptCowStr(None))
                    }
                    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                        while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
                        Ok(OptCowStr(None))
                    }
                }
                d.deserialize_any(V)
            }
        }

        fn push_capped(dst: &mut String, s: &str) {
            if dst.len() < MAX_RAW_CAPTURE_BYTES {
                let rem = MAX_RAW_CAPTURE_BYTES - dst.len();
                let mut end = s.len().min(rem);
                while end > 0 && !s.is_char_boundary(end) {
                    end -= 1;
                }
                dst.push_str(&s[..end]);
            }
        }

        impl<'de> serde::de::DeserializeSeed<'de> for DeltaElem<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
                struct V<'a>(DeltaElem<'a>);
                impl<'de> serde::de::Visitor<'de> for V<'_> {
                    type Value = ();
                    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                        f.write_str("delta object")
                    }
                    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                        while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                            match key.as_ref() {
                                "content" => {
                                    if let OptCowStr(Some(c_val)) = map.next_value::<OptCowStr<'de>>()? {
                                        *self.0.content_chars += c_val.len();
                                        if let Some(ref mut col) = self.0.collected_content {
                                            push_capped(col, c_val.as_ref());
                                        }
                                    }
                                }
                                "reasoning_content" => {
                                    if let OptCowStr(Some(r_val)) = map.next_value::<OptCowStr<'de>>()? {
                                        *self.0.content_chars += r_val.len();
                                        if let Some(ref mut col) = self.0.collected_reasoning {
                                            push_capped(col, r_val.as_ref());
                                        }
                                    }
                                }
                                _ => {
                                    let _: serde::de::IgnoredAny = map.next_value()?;
                                }
                            }
                        }
                        Ok(())
                    }
                    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> { Ok(()) }
                    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<(), E> { Ok(()) }
                    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<(), E> { Ok(()) }
                    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<(), E> { Ok(()) }
                    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<(), E> { Ok(()) }
                    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<(), E> { Ok(()) }
                    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                        Ok(())
                    }
                }
                d.deserialize_any(V(self))
            }
        }

        impl<'de> serde::de::DeserializeSeed<'de> for ChoiceElem<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
                struct V<'a>(ChoiceElem<'a>);
                impl<'de> serde::de::Visitor<'de> for V<'_> {
                    type Value = ();
                    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                        f.write_str("choice object")
                    }
                    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                        while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                            match key.as_ref() {
                                "delta" => {
                                    map.next_value_seed(DeltaElem {
                                        content_chars: self.0.content_chars,
                                        collected_content: self.0.collected_content,
                                        collected_reasoning: self.0.collected_reasoning,
                                    })?;
                                }
                                "text" => {
                                    if let OptCowStr(Some(t_val)) = map.next_value::<OptCowStr<'de>>()? {
                                        *self.0.content_chars += t_val.len();
                                        if let Some(ref mut col) = self.0.collected_content {
                                            push_capped(col, t_val.as_ref());
                                        }
                                    }
                                }
                                _ => {
                                    let _: serde::de::IgnoredAny = map.next_value()?;
                                }
                            }
                        }
                        Ok(())
                    }
                    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> { Ok(()) }
                    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<(), E> { Ok(()) }
                    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<(), E> { Ok(()) }
                    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<(), E> { Ok(()) }
                    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<(), E> { Ok(()) }
                    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<(), E> { Ok(()) }
                    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                        Ok(())
                    }
                }
                d.deserialize_any(V(self))
            }
        }

        impl<'de> serde::de::DeserializeSeed<'de> for ChoicesVisitor<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
                struct V<'a>(ChoicesVisitor<'a>);
                impl<'de> serde::de::Visitor<'de> for V<'_> {
                    type Value = ();
                    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                        f.write_str("choices array")
                    }
                    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                        while seq
                            .next_element_seed(ChoiceElem {
                                content_chars: self.0.content_chars,
                                collected_content: self.0.collected_content,
                                collected_reasoning: self.0.collected_reasoning,
                            })?
                            .is_some()
                        {}
                        Ok(())
                    }
                    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> { Ok(()) }
                    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<(), E> { Ok(()) }
                    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<(), E> { Ok(()) }
                    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<(), E> { Ok(()) }
                    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<(), E> { Ok(()) }
                    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<(), E> { Ok(()) }
                    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                        while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
                        Ok(())
                    }
                }
                d.deserialize_any(V(self))
            }
        }

        impl<'de> serde::de::Visitor<'de> for &mut SseLineVisitor<'de> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("SSE JSON chunk object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    match key.as_ref() {
                        "usage" => {
                            let raw: &'de serde_json::value::RawValue = map.next_value()?;
                            let t = raw.get().trim_start();
                            if t.starts_with('{') {
                                self.usage_raw = Some(raw);
                            }
                        }
                        "choices" => {
                            map.next_value_seed(ChoicesVisitor {
                                content_chars: self.content_chars,
                                collected_content: self.collected_content,
                                collected_reasoning: self.collected_reasoning,
                            })?;
                        }
                        "error" => {
                            let raw: &'de serde_json::value::RawValue = map.next_value()?;
                            if !raw.get().trim_start().starts_with("null") {
                                self.error_raw = Some(raw);
                            }
                        }
                        _ => {
                            let _: serde::de::IgnoredAny = map.next_value()?;
                        }
                    }
                }
                Ok(())
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> { Ok(()) }
            fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        let mut visitor = SseLineVisitor {
            content_chars: &mut self.content_chars,
            collected_content: &mut self.collected_content,
            collected_reasoning: &mut self.collected_reasoning,
            usage_raw: None,
            error_raw: None,
        };
        let mut de = serde_json::Deserializer::from_str(data_str);
        if serde::Deserializer::deserialize_any(&mut de, &mut visitor).is_ok()
            && de.end().is_ok()
        {
            if let Some(ur) = visitor.usage_raw {
                if let Ok(val) = serde_json::from_str::<Value>(ur.get()) {
                    if val.is_object() {
                        self.collected_usage = Some(val);
                    }
                }
            }
            if let Some(er) = visitor.error_raw {
                if let Ok(err_obj) = serde_json::from_str::<Value>(er.get()) {
                    if !err_obj.is_null() {
                        let msg = if let Some(eo) = err_obj.as_object() {
                            eo.get("message")
                                .or_else(|| eo.get("type"))
                                .and_then(|v| v.as_str())
                                .map(ToString::to_string)
                                .unwrap_or_else(|| err_obj.to_string())
                        } else {
                            err_obj.to_string()
                        };
                        self.stream_error_msg = Some(msg);
                    }
                }
            }
        }
    }

    fn parse_sse_chunk(&mut self, chunk: &[u8]) {
        if self.t_first_byte.is_none() {
            self.t_first_byte = Some(Instant::now());
        }
        if self.line_buf.len() + chunk.len() <= MAX_LINE_BUF_BYTES {
            self.line_buf.extend_from_slice(chunk);
        } else {
            self.line_buf.clear();
            return;
        }

        let mut buf = std::mem::take(&mut self.line_buf);
        let mut cursor = 0usize;
        while let Some(rel) = buf[cursor..].iter().position(|&b| b == b'\n') {
            let end = cursor + rel;
            let line_slice = &buf[cursor..end];
            cursor = end + 1;
            match std::str::from_utf8(line_slice) {
                Ok(s) => self.parse_sse_line(s),
                Err(_) => {
                    let cow = String::from_utf8_lossy(line_slice);
                    self.parse_sse_line(&cow);
                }
            }
        }
        if cursor > 0 {
            buf.drain(..cursor);
            if buf.is_empty() && buf.capacity() > 16 * 1024 {
                buf.shrink_to(4096);
            }
        }
        self.line_buf = buf;
    }

    fn flush_line_buf(&mut self) {
        if !self.line_buf.is_empty() {
            let buf = std::mem::take(&mut self.line_buf);
            match std::str::from_utf8(&buf) {
                Ok(s) => self.parse_sse_line(s),
                Err(_) => {
                    let cow = String::from_utf8_lossy(&buf);
                    self.parse_sse_line(&cow);
                }
            }
        }
    }

    fn finalize_normal(&mut self, final_status: u16) {
        if self.completed {
            return;
        }
        self.flush_line_buf();
        self.completed = true;
        let t_total = self.ctx.t_start.elapsed().as_secs_f64() * 1000.0;
        let ttfb_ms = self
            .t_first_byte
            .unwrap_or_else(Instant::now)
            .duration_since(self.ctx.t_start)
            .as_secs_f64()
            * 1000.0;
        let err_ref = self.stream_error_msg.as_deref();
        emit_stream_telemetry(
            &self.ctx,
            &self.resp_headers,
            final_status,
            ttfb_ms,
            t_total,
            self.collected_usage.as_ref(),
            self.content_chars,
            self.collected_content.as_deref(),
            self.collected_reasoning.as_deref(),
            err_ref,
            false,
        );

        if final_status < 400 && self.stream_error_msg.is_none() {
            if let Some(canary) = self.ctx.canary.take() {
                canary.mark_success();
            } else {
                self.ctx.state.router.mark_route_success(&self.ctx.route_id);
            }
            if !self.ctx.pending_learn.is_empty() {
                let router = Arc::clone(&self.ctx.state.router);
                let route_id = self.ctx.route_id.clone();
                let rules = std::mem::take(&mut self.ctx.pending_learn);
                let ev = std::mem::take(&mut self.ctx.repair_evidence);
                let added = router.learn_rewrites(Some(&route_id), rules, &ev, false);
                if !added.is_empty() {
                    tokio::task::spawn_blocking(move || {
                        router.merge_learned_into_disk(&route_id, &added);
                    });
                }
            }
        } else if let Some(canary) = self.ctx.canary.take() {
            canary.mark_failure(err_ref.unwrap_or("stream error"));
        }
        self.ctx.slot.take();
    }
}

impl Stream for TelemetryStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let me = self.get_mut();

        if me.eof_sent {
            return Poll::Ready(None);
        }

        if let Some(err_bytes) = me.midstream_err_to_emit.take() {
            me.eof_sent = true;
            return Poll::Ready(Some(Ok(err_bytes)));
        }

        if let Some(chunk) = me.buffered.pop_front() {
            me.parse_sse_chunk(&chunk);
            return Poll::Ready(Some(Ok(chunk)));
        }

        if let Some(dl) = me.deadline {
            if Instant::now() > dl {
                let err_msg = format!(
                    "upstream_stream_timeout: limit {}s exceeded",
                    me.ctx.total_timeout_secs
                );
                me.stream_error_msg = Some(err_msg.clone());
                me.ctx.state.tlog(&format!(
                    "[telemetry] [UPSTREAM STREAM ERROR] req_id={} model={}: {}",
                    me.ctx.req_id,
                    me.ctx.model.as_deref().unwrap_or("None"),
                    err_msg
                ));
                let sse_err = json!({
                    "error": {
                        "message": format!("Upstream stream error: {err_msg}"),
                        "type": "upstream_stream_error",
                        "code": 504
                    }
                })
                .to_string();
                me.finalize_normal(504);
                me.eof_sent = true;
                return Poll::Ready(Some(Ok(Bytes::from(format!(
                    "data: {sse_err}\n\ndata: [DONE]\n\n"
                )))));
            }
        }

        match me.upstream.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(chunk))) => {
                me.parse_sse_chunk(&chunk);
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(Some(Err(e))) => {
                let scrubbed = me.ctx.state.scrubber.redact_secrets(&e.to_string()).into_owned();
                let err_msg = format!("upstream_network_error: {scrubbed}");
                me.stream_error_msg = Some(err_msg.clone());
                me.ctx.state.tlog(&format!(
                    "[telemetry] [UPSTREAM STREAM ERROR] req_id={} model={}: {}",
                    me.ctx.req_id,
                    me.ctx.model.as_deref().unwrap_or("None"),
                    err_msg
                ));
                let sse_err = json!({
                    "error": {
                        "message": format!("Upstream stream error: {scrubbed}"),
                        "type": "upstream_stream_error",
                        "code": 502
                    }
                })
                .to_string();
                me.finalize_normal(502);
                me.eof_sent = true;
                Poll::Ready(Some(Ok(Bytes::from(format!(
                    "data: {sse_err}\n\ndata: [DONE]\n\n"
                )))))
            }
            Poll::Ready(None) => {
                let st = me.upstream_status;
                me.finalize_normal(st);
                me.eof_sent = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_stream_telemetry(
    ctx: &StreamContext,
    resp_headers: &HeaderMap,
    status_code: u16,
    ttfb_ms: f64,
    t_total: f64,
    collected_usage: Option<&Value>,
    content_chars: usize,
    collected_content: Option<&str>,
    collected_reasoning: Option<&str>,
    error: Option<&str>,
    is_client_cancelled: bool,
) {
    let mut input_tokens = ctx.estimated_input_tokens;
    let mut output_tokens: Option<i64> = None;
    let mut reasoning_tokens: Option<i64> = None;

    if let Some(u) = collected_usage {
        let info = extract_usage_from_usage_obj(u);
        if info.prompt_tokens.is_some() {
            input_tokens = info.prompt_tokens;
        }
        output_tokens = info.completion_tokens;
        reasoning_tokens = info.reasoning_tokens;
        if output_tokens.unwrap_or(0) == 0 && content_chars > 0 {
            output_tokens = Some(((content_chars / 4) as i64).max(1));
        }
    } else if content_chars > 0 {
        output_tokens = Some(((content_chars / 4) as i64).max(1));
    }

    if !is_client_cancelled {
        let in_t = input_tokens.unwrap_or(0).max(0) as u64;
        let out_t = output_tokens.unwrap_or(0).max(0) as u64;
        let _ = ctx.state.budget.record_and_check(in_t, out_t);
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

    let err_str: Option<String> = if let Some(e) = error {
        Some(e.to_string())
    } else if !(200..300).contains(&status_code) {
        Some(format!("HTTP {status_code}"))
    } else {
        None
    };

    ctx.state.emit_telemetry_records(
        true,
        &ctx.req_id,
        &ctx.path,
        &ctx.method,
        ctx.call_type,
        ctx.model.as_deref(),
        &ctx.client_ip,
        &ctx.req_headers,
        ctx.payload.as_ref(),
        Some(status_code),
        resp_headers,
        true,
        Some(ttfb_ms),
        t_total,
        tokens_per_s,
        input_tokens,
        output_tokens,
        reasoning_tokens,
        collected_content,
        collected_reasoning,
        None,
        None,
        err_str.as_deref(),
        Some(&ctx.route_name),
        &ctx.active_upstream_url,
        ctx.server_running,
        ctx.server_tok_s,
        ctx.server_model.as_deref(),
        ctx.attempt,
        if ctx.attempt > 0 && (200..300).contains(&status_code) {
            1
        } else {
            0
        },
        1,
        ctx.req_seq,
    );
}
