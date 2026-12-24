use chrono::{DateTime, Utc};
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

pub const DEFAULT_UPSTREAM_URL: &str = "https://llm.ai.e-infra.cz/v1";

pub const QUOTA_ERROR_PATTERNS: &[&str] = &[
    "quota",
    "free-models-per-day",
    "insufficient_quota",
    "insufficient quota",
    "exceeded your current quota",
    "billing",
    "credit balance",
    "out of credits",
    "zero balance",
    "insufficient funds",
    "monthly quota",
    "daily quota",
    "rate limit exceeded: free-models-per-day",
];

pub const DEFAULT_RETRY_BODY_PATTERNS: &[&str] = &[
    "rate limit",
    "rate_limit",
    "rate_limit_exceeded",
    "api limit",
    "api_limit",
    "api limit exceeded",
    "limit exceeded",
    "please retry",
    "retry later",
    "try again",
    "overloaded",
    "capacity",
    "too many requests",
    "resource exhausted",
    "quota exceeded",
    "temporarily unavailable",
    "max_parallel_requests",
    "concurrency limit",
    "no response was returned",
    "no response returned",
    "sorry, no response",
    "server disconnected",
    "connection closed",
    "empty response",
];

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct TimeoutConfig {
    pub connect: f64,
    pub first_byte: f64,
    pub sock_read: f64,
    pub total: f64,
}

impl Default for TimeoutConfig {
    fn default() -> Self {
        Self {
            connect: 10.0,
            first_byte: 25.0,
            sock_read: 300.0,
            total: 600.0,
        }
    }
}

impl TimeoutConfig {
    pub fn normalized(mut self) -> Self {
        self.connect = self.connect.max(0.5);
        self.first_byte = self.first_byte.max(0.5);
        self.sock_read = self.sock_read.max(0.5);
        self.total = self.total.max(0.5);
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct RetryPolicy {
    pub enabled: bool,
    pub max_retries: u32,
    pub mode: String,
    pub retry_on_status: Vec<u16>,
    pub retry_on_body_patterns: Vec<String>,
    pub retry_on_empty: bool,
    pub retry_on_disconnect: bool,
    pub retry_on_timeout: bool,
    pub max_retry_after_seconds: f64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            max_retries: 3,
            mode: "immediate".to_string(),
            retry_on_status: vec![429, 502, 503, 504, 529],
            retry_on_body_patterns: DEFAULT_RETRY_BODY_PATTERNS
                .iter()
                .map(|s| s.to_string())
                .collect(),
            retry_on_empty: true,
            retry_on_disconnect: true,
            retry_on_timeout: false,
            max_retry_after_seconds: 10.0,
        }
    }
}

impl RetryPolicy {
    pub fn normalized(mut self) -> Self {
        self.enabled = self.enabled && self.max_retries > 0;
        let m = self.mode.trim().to_ascii_lowercase();
        self.mode = match m.as_str() {
            "linear" | "exponential" | "immediate" => m,
            _ => "immediate".to_string(),
        };
        if self.retry_on_status.is_empty() {
            self.retry_on_status = vec![429, 502, 503, 504, 529];
        }
        let mut seen: HashSet<String> = HashSet::new();
        let mut pats: Vec<String> = Vec::new();
        for p in self.retry_on_body_patterns.drain(..) {
            let trimmed = p.trim().to_ascii_lowercase();
            if !trimmed.is_empty() && seen.insert(trimmed.clone()) {
                pats.push(trimmed);
            }
        }
        for dp in DEFAULT_RETRY_BODY_PATTERNS {
            let s = dp.to_ascii_lowercase();
            if seen.insert(s.clone()) {
                pats.push(s);
            }
        }
        self.retry_on_body_patterns = pats;
        self.max_retry_after_seconds = self.max_retry_after_seconds.max(0.0);
        self
    }

    pub fn effective_max_retries(&self) -> u32 {
        if self.enabled {
            self.max_retries
        } else {
            0
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct CircuitBreakerConfig {
    pub enabled: bool,
    pub consecutive_failures_threshold: u32,
    pub quota_cooldown_seconds: f64,
    pub outage_cooldown_seconds: f64,
    pub backoff_multiplier: f64,
    pub max_cooldown_seconds: f64,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            consecutive_failures_threshold: 3,
            quota_cooldown_seconds: 1800.0,
            outage_cooldown_seconds: 300.0,
            backoff_multiplier: 1.5,
            max_cooldown_seconds: 7200.0,
        }
    }
}

impl CircuitBreakerConfig {
    pub fn normalized(mut self) -> Self {
        self.consecutive_failures_threshold = self.consecutive_failures_threshold.max(1);
        self.quota_cooldown_seconds = self.quota_cooldown_seconds.max(1.0);
        self.outage_cooldown_seconds = self.outage_cooldown_seconds.max(1.0);
        self.max_cooldown_seconds = self.max_cooldown_seconds.max(1.0);
        self.backoff_multiplier = self.backoff_multiplier.max(1.0);
        self
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum RewriteAction {
    Allow,
    Rename,
    MapValues,
    Set,
    Drop,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RewriteRule {
    #[serde(default)]
    pub id: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub param: String,
    pub action: RewriteAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<String>,
    #[serde(default = "default_source")]
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub values: Option<BTreeMap<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub learned_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hits: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_applied: Option<String>,
}

fn default_true() -> bool {
    true
}

fn default_source() -> String {
    "manual".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct LimiterStatsDto {
    pub max_concurrent: usize,
    pub active: usize,
    pub queued: usize,
    pub slot_cooldown_ms: u64,
    pub max_rpm: i64,
    pub current_rpm: usize,
    pub total_admitted: u64,
    pub total_queued: u64,
    pub total_retries_429: u64,
    pub total_retries_attempted: u64,
    pub total_retries_absorbed: u64,
    pub total_retries_failed: u64,
    pub peak_active: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RouteConfigDto {
    pub id: String,
    pub name: String,
    pub pattern: String,
    pub upstream_url: String,
    #[serde(default)]
    pub api_key_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    pub enabled: bool,
    pub priority: i64,
    pub max_concurrent: usize,
    pub slot_cooldown_ms: u64,
    pub max_rpm: i64,
    pub timeout: TimeoutConfig,
    pub fallback_upstream_url: Option<String>,
    pub retry_policy: RetryPolicy,
    pub circuit_breaker: CircuitBreakerConfig,
    pub exclude_pattern: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_model: Option<String>,
    pub request_rewrites: Vec<RewriteRule>,
    pub is_default: bool,
}

impl Default for RouteConfigDto {
    fn default() -> Self {
        Self {
            id: "default".to_string(),
            name: "Default Upstream (e-INFRA)".to_string(),
            pattern: ".*".to_string(),
            upstream_url: DEFAULT_UPSTREAM_URL.to_string(),
            api_key_env: None,
            api_key: None,
            enabled: true,
            priority: 0,
            max_concurrent: 4,
            slot_cooldown_ms: 50,
            max_rpm: -1,
            timeout: TimeoutConfig::default(),
            fallback_upstream_url: None,
            retry_policy: RetryPolicy::default(),
            circuit_breaker: CircuitBreakerConfig::default(),
            exclude_pattern: None,
            upstream_model: None,
            request_rewrites: Vec::new(),
            is_default: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteLiveDto {
    pub id: String,
    pub name: String,
    pub pattern: String,
    pub upstream_url: String,
    pub api_key: Option<String>,
    pub api_key_env: Option<String>,
    pub has_api_key: bool,
    pub enabled: bool,
    pub priority: i64,
    pub strategy: String,
    pub max_concurrent: usize,
    pub slot_cooldown_ms: u64,
    pub max_rpm: i64,
    pub timeout: TimeoutConfig,
    pub fallback_upstream_url: Option<String>,
    pub retry_policy: RetryPolicy,
    pub circuit_breaker: CircuitBreakerConfig,
    pub exclude_pattern: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_model: Option<String>,
    pub request_rewrites: Vec<RewriteRule>,
    pub is_default: bool,
    pub circuit_state: String,
    pub is_cooling_down: bool,
    pub cooldown_remaining_seconds: f64,
    pub cooldown_reason: Option<String>,
    pub consecutive_failures: u32,
    pub limiter_stats: LimiterStatsDto,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct RoutesConfigFileDto {
    pub default_route: RouteConfigDto,
    pub routes: Vec<RouteConfigDto>,
}

pub fn build_upstream_url(upstream_base: &str, path: &str) -> String {
    let base = upstream_base.trim_end_matches('/');
    let req_path = if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    };
    if base.ends_with("/v1") && req_path.starts_with("/v1/") {
        format!("{base}{}", &req_path[3..])
    } else if base.ends_with("/v1") && req_path == "/v1" {
        base.to_string()
    } else if base.ends_with("/v1") && req_path.starts_with("/api/") {
        format!("{}{req_path}", &base[..base.len() - 3])
    } else if base.ends_with("/vllm") && req_path.starts_with("/v1/") {
        format!("{base}{}", &req_path[3..])
    } else if base.ends_with("/vllm") && req_path == "/v1" {
        base.to_string()
    } else {
        format!("{base}{req_path}")
    }
}

pub fn mask_api_key(key: Option<&str>) -> Option<String> {
    let k = key?.trim();
    if k.is_empty() {
        return None;
    }
    let chars: Vec<char> = k.chars().collect();
    if chars.len() > 10 {
        let prefix: String = chars[..4].iter().collect();
        let suffix: String = chars[chars.len() - 4..].iter().collect();
        Some(format!("{prefix}...{suffix}"))
    } else {
        Some("***".to_string())
    }
}

pub fn looks_masked(value: Option<&str>) -> bool {
    let Some(v) = value.map(str::trim) else {
        return false;
    };
    if v == "***" {
        return true;
    }
    let chars: Vec<char> = v.chars().collect();
    if chars.len() == 11 && chars[4] == '.' && chars[5] == '.' && chars[6] == '.' {
        return true;
    }
    false
}

pub fn parse_retry_after(header_val: Option<&str>) -> Option<f64> {
    let s = header_val?.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(sec) = s.parse::<f64>() {
        if sec.is_finite() {
            return Some(sec.max(0.0));
        }
    }
    if let Ok(dt) = DateTime::parse_from_rfc2822(s) {
        let delta = dt.with_timezone(&Utc) - Utc::now();
        let secs = delta.num_milliseconds() as f64 / 1000.0;
        return Some(secs.max(0.0));
    }
    None
}

pub fn calculate_retry_delay(
    policy: &RetryPolicy,
    attempt: u32,
    parsed_after: Option<f64>,
) -> f64 {
    let max_retry_after = policy.max_retry_after_seconds;
    let mode = policy.mode.to_ascii_lowercase();
    if mode == "immediate" {
        return 0.0;
    }
    if let Some(after) = parsed_after {
        if after >= 0.0 && after <= max_retry_after {
            return after;
        }
    }
    let mut rng = rand::thread_rng();
    if mode == "linear" {
        let base_linear = 0.25 * (attempt as f64 + 1.0);
        let jitter: f64 = rng.gen_range(0.05..=0.25);
        return max_retry_after.min(base_linear + jitter);
    }
    let base_exp = 0.5 * 2.0_f64.powi(attempt as i32);
    let jitter: f64 = rng.gen_range(0.1..=0.4);
    max_retry_after.min(base_exp + jitter)
}

pub fn is_quota_exhaustion(
    status_code: Option<u16>,
    body_json: Option<&Value>,
    body_text: Option<&str>,
    reason: Option<&str>,
) -> (bool, String) {
    if status_code == Some(402) {
        return (
            true,
            "HTTP 402 Payment Required: Quota or credits exhausted".to_string(),
        );
    }
    let mut parts: Vec<String> = Vec::new();
    if let Some(r) = reason {
        if !r.is_empty() {
            parts.push(r.to_string());
        }
    }
    if let Some(val) = body_json {
        if let Some(obj) = val.as_object() {
            if let Some(err) = obj.get("error") {
                if let Some(eobj) = err.as_object() {
                    for k in ["message", "type", "code"] {
                        if let Some(s) = eobj.get(k).and_then(|v| v.as_str()) {
                            parts.push(s.to_string());
                        }
                    }
                } else if let Some(s) = err.as_str() {
                    parts.push(s.to_string());
                }
            }
            for k in ["message", "detail", "error_description"] {
                if let Some(s) = obj.get(k).and_then(|v| v.as_str()) {
                    parts.push(s.to_string());
                }
            }
        }
    } else if let Some(txt) = body_text {
        parts.push(txt.to_string());
    }

    let combined = parts.join(" ").to_ascii_lowercase();
    for pat in QUOTA_ERROR_PATTERNS {
        if combined.contains(pat) {
            return (true, format!("Quota exhaustion detected ({pat})"));
        }
    }
    (false, String::new())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_upstream_url_decision_and_vllm() {
        assert_eq!(
            build_upstream_url("http://127.0.0.1:8004/v1", "/v1/systemone/batch"),
            "http://127.0.0.1:8004/v1/systemone/batch"
        );
        assert_eq!(
            build_upstream_url("http://127.0.0.1:8004/v1", "/api/info"),
            "http://127.0.0.1:8004/api/info"
        );
        assert_eq!(
            build_upstream_url("https://llm.ai.e-infra.cz/vllm", "/v1/systemone/batch"),
            "https://llm.ai.e-infra.cz/vllm/systemone/batch"
        );
        assert_eq!(
            build_upstream_url("https://llm.ai.e-infra.cz/vllm", "/v1/systemone"),
            "https://llm.ai.e-infra.cz/vllm/systemone"
        );
        assert_eq!(
            build_upstream_url("https://llm.ai.e-infra.cz/v1", "/v1/chat/completions"),
            "https://llm.ai.e-infra.cz/v1/chat/completions"
        );
    }
}
