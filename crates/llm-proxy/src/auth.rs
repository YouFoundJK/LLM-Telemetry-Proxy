use crate::secrets::{global_scrubber, EnvSecretStore, SecretScrubber};
use http::{HeaderMap, HeaderName, HeaderValue};
use parking_lot::{Mutex, RwLock};
use regex::Regex;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;

pub const ACCESS_KEYS_ENV: &str = "LLM_PROXY_ACCESS_KEYS";
pub const ACCESS_KEY_ALIAS_ENV: &str = "LLM_PROXY_API_KEY";
pub const PROXY_KEY_HEADER: &str = "X-Proxy-Key";
pub const MIN_KEY_LENGTH: usize = 16;

const STANDARD_AUTH_HEADERS: &[&str] = &["authorization", "x-api-key", "api-key"];
const ALL_SENSITIVE_AUTH_HEADERS: &[&str] = &[
    "authorization",
    "x-api-key",
    "api-key",
    "proxy-authorization",
    "x-auth-token",
];
const FAILURE_WINDOW: Duration = Duration::from_secs(600);
const MAX_FAILURE_ENTRIES: usize = 10_000;
const RELOAD_INTERVAL_MS: u64 = 1_000;

static RE_LABEL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^([A-Za-z0-9_.-]{1,40}):(.+)$").unwrap());

pub fn parse_access_keys(raw: &str, scrubber: &SecretScrubber) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    for (idx, item) in raw.split(',').enumerate() {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            continue;
        }
        let (label, key) = if let Some(caps) = RE_LABEL.captures(trimmed) {
            (caps[1].to_string(), caps[2].trim().to_string())
        } else {
            (format!("key{}", idx + 1), trimmed.to_string())
        };
        if key.len() < MIN_KEY_LENGTH {
            continue;
        }
        scrubber.register_secret(&key);
        out.push((label, key.into_bytes()));
    }
    out
}

#[derive(Default)]
struct AuthSnapshot {
    keys: Vec<(String, Vec<u8>)>,
}

struct AuthStoreState {
    store: EnvSecretStore,
    raw_cache: Option<String>,
}

pub struct ProxyAuthenticator {
    snapshot: RwLock<Arc<AuthSnapshot>>,
    has_keys: AtomicBool,
    boot_instant: Instant,
    last_check_ms: AtomicU64,
    reload_lock: Mutex<AuthStoreState>,
    failures: Mutex<HashMap<String, (u32, Instant)>>,
    scrubber: Arc<SecretScrubber>,
    reload_interval_ms: u64,
}

impl ProxyAuthenticator {
    pub fn new(env_file: Option<PathBuf>) -> Self {
        Self::with_scrubber(env_file, Arc::clone(global_scrubber()))
    }

    pub fn with_scrubber(env_file: Option<PathBuf>, scrubber: Arc<SecretScrubber>) -> Self {
        let store = EnvSecretStore::with_scrubber(env_file, Arc::clone(&scrubber));
        let auth = Self {
            snapshot: RwLock::new(Arc::new(AuthSnapshot::default())),
            has_keys: AtomicBool::new(false),
            boot_instant: Instant::now(),
            last_check_ms: AtomicU64::new(0),
            reload_lock: Mutex::new(AuthStoreState {
                store,
                raw_cache: None,
            }),
            failures: Mutex::new(HashMap::new()),
            scrubber,
            reload_interval_ms: RELOAD_INTERVAL_MS,
        };
        auth.reload_now();
        auth
    }

    fn now_ms(&self) -> u64 {
        // Offset by +1 so 0 means "never checked".
        (self.boot_instant.elapsed().as_millis() as u64).saturating_add(1)
    }

    pub fn set_env_file(&self, env_file: Option<PathBuf>) {
        let mut guard = self.reload_lock.lock();
        guard.store = EnvSecretStore::with_scrubber(env_file, Arc::clone(&self.scrubber));
        guard.raw_cache = None;
        self.reload_locked(&mut guard, true);
    }

    pub fn reload_now(&self) {
        let mut guard = self.reload_lock.lock();
        self.reload_locked(&mut guard, true);
    }

    fn maybe_reload(&self) {
        let now = self.now_ms();
        let last = self.last_check_ms.load(Ordering::Relaxed);
        if last != 0 && now.saturating_sub(last) < self.reload_interval_ms {
            return;
        }
        if let Some(mut guard) = self.reload_lock.try_lock() {
            self.reload_locked(&mut guard, false);
        }
    }

    fn reload_locked(&self, guard: &mut AuthStoreState, force: bool) {
        let now = self.now_ms();
        if !force {
            let last = self.last_check_ms.load(Ordering::Relaxed);
            if last != 0 && now.saturating_sub(last) < self.reload_interval_ms {
                return;
            }
        }
        let raw = guard
            .store
            .get(Some(ACCESS_KEYS_ENV))
            .or_else(|| guard.store.get(Some(ACCESS_KEY_ALIAS_ENV)))
            .unwrap_or_default();

        if guard.raw_cache.as_deref() != Some(raw.as_str()) {
            guard.raw_cache = Some(raw.clone());
            let keys = parse_access_keys(&raw, &self.scrubber);
            let enabled = !keys.is_empty();
            *self.snapshot.write() = Arc::new(AuthSnapshot { keys });
            self.has_keys.store(enabled, Ordering::Release);
        }
        self.last_check_ms.store(now, Ordering::Release);
    }

    pub fn enabled(&self) -> bool {
        self.maybe_reload();
        self.has_keys.load(Ordering::Acquire)
    }

    pub fn verify(&self, presented: Option<&str>) -> Option<String> {
        let presented = presented?;
        self.maybe_reload();
        let snap = Arc::clone(&self.snapshot.read());
        if snap.keys.is_empty() {
            return None;
        }
        let cand = presented.as_bytes();
        let mut matched: Option<String> = None;
        for (label, key) in &snap.keys {
            let len_eq = (cand.len() as u64).ct_eq(&(key.len() as u64));
            let min_len = cand.len().min(key.len());
            let mut pad_cand = [0u8; 256];
            let mut pad_key = [0u8; 256];
            let copy_c = cand.len().min(256);
            let copy_k = key.len().min(256);
            pad_cand[..copy_c].copy_from_slice(&cand[..copy_c]);
            pad_key[..copy_k].copy_from_slice(&key[..copy_k]);
            let bytes_eq = pad_cand.ct_eq(&pad_key);
            let tail_eq = if cand.len() > 256 || key.len() > 256 {
                cand[..min_len].ct_eq(&key[..min_len])
            } else {
                subtle::Choice::from(1u8)
            };
            if bool::from(len_eq & bytes_eq & tail_eq) {
                matched = Some(label.clone());
            }
        }
        matched
    }

    pub fn presented_credentials(headers: &HeaderMap) -> Vec<(String, String)> {
        let mut found = Vec::new();
        if let Some(xk) = headers.get("x-proxy-key").and_then(|v| v.to_str().ok()) {
            let trimmed = xk.trim();
            if !trimmed.is_empty() {
                found.push(("x-proxy-key".to_string(), trimmed.to_string()));
            }
        }
        if let Some(auth) = headers.get(http::header::AUTHORIZATION).and_then(|v| v.to_str().ok()) {
            let mut val = auth.trim();
            if val.len() >= 7 && val[..7].eq_ignore_ascii_case("bearer ") {
                val = val[7..].trim();
            }
            if !val.is_empty() {
                found.push(("authorization".to_string(), val.to_string()));
            }
        }
        for name in ["x-api-key", "api-key"] {
            if let Some(v) = headers.get(name).and_then(|v| v.to_str().ok()) {
                let trimmed = v.trim();
                if !trimmed.is_empty() {
                    found.push((name.to_string(), trimmed.to_string()));
                }
            }
        }
        found
    }

    pub fn authenticate(&self, headers: &HeaderMap) -> Option<(String, String)> {
        for (header, value) in Self::presented_credentials(headers) {
            if let Some(label) = self.verify(Some(&value)) {
                return Some((label, header));
            }
        }
        None
    }

    pub fn note_failure(&self, remote: Option<&str>) -> u32 {
        let ip = remote.unwrap_or("?").to_string();
        let now = Instant::now();
        let mut guard = self.failures.lock();
        let entry = guard.entry(ip).or_insert((0, now));
        if now.duration_since(entry.1) > FAILURE_WINDOW {
            *entry = (0, now);
        }
        entry.0 = entry.0.saturating_add(1);
        let count = entry.0;
        if guard.len() > MAX_FAILURE_ENTRIES {
            guard.clear();
        }
        count
    }

    pub fn prune_expired_failures(&self) {
        let now = Instant::now();
        let mut guard = self.failures.lock();
        guard.retain(|_, (_, ts)| now.duration_since(*ts) <= FAILURE_WINDOW);
        if guard.capacity() > 64 && guard.len() * 4 < guard.capacity() {
            guard.shrink_to_fit();
        }
    }

    pub fn failure_entries_count(&self) -> usize {
        self.failures.lock().len()
    }
}

pub fn strip_proxy_credentials(
    headers: &mut HeaderMap,
    auth_info: Option<&(String, String)>,
    authenticator: Option<&ProxyAuthenticator>,
) {
    headers.remove("x-proxy-key");

    if let Some((_, used)) = auth_info {
        let used_lower = used.to_ascii_lowercase();
        if STANDARD_AUTH_HEADERS.contains(&used_lower.as_str()) {
            if let Ok(name) = HeaderName::from_bytes(used_lower.as_bytes()) {
                headers.remove(name);
            }
        }
    }

    if let Some(auth) = authenticator {
        if auth.enabled() {
            let mut to_remove: Vec<HeaderName> = Vec::new();
            for (name, value) in headers.iter() {
                let lower = name.as_str();
                if ALL_SENSITIVE_AUTH_HEADERS.contains(&lower) {
                    if let Ok(s) = value.to_str() {
                        let mut val = s.trim();
                        if val.len() >= 7 && val[..7].eq_ignore_ascii_case("bearer ") {
                            val = val[7..].trim();
                        }
                        if auth.verify(Some(val)).is_some() {
                            to_remove.push(name.clone());
                        }
                    }
                }
            }
            for name in to_remove {
                headers.remove(name);
            }
        }
    }
}

pub fn apply_upstream_api_key(headers: &mut HeaderMap, api_key: Option<&str>) {
    let Some(raw) = api_key.map(str::trim).filter(|s| !s.is_empty()) else {
        return;
    };
    let bearer_val = if raw.len() >= 7 && raw[..7].eq_ignore_ascii_case("bearer ") {
        raw.to_string()
    } else {
        format!("Bearer {raw}")
    };
    if let Ok(hv) = HeaderValue::from_str(&bearer_val) {
        headers.insert(http::header::AUTHORIZATION, hv);
    }
    let raw_key = if raw.len() >= 7 && raw[..7].eq_ignore_ascii_case("bearer ") {
        raw[7..].trim()
    } else {
        raw
    };
    if let Ok(hv) = HeaderValue::from_str(raw_key) {
        for key_hdr in ["api-key", "x-api-key"] {
            let hn = HeaderName::from_static(key_hdr);
            if headers.contains_key(&hn) {
                headers.insert(hn, hv.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn test_auth_priority_and_constant_time_verify() {
        let tmp_dir = std::env::temp_dir().join(format!("llm_proxy_auth_test_{}", std::process::id()));
        let _ = fs::create_dir_all(&tmp_dir);
        let env_path = tmp_dir.join(".env");
        fs::write(
            &env_path,
            "LLM_PROXY_ACCESS_KEYS=short,laptop:sk-proxy-laptop-1234567890,ci:sk-proxy-ci-0987654321\n",
        )
        .unwrap();

        let scrubber = Arc::new(SecretScrubber::new());
        let auth = ProxyAuthenticator::with_scrubber(Some(env_path.clone()), Arc::clone(&scrubber));
        assert!(auth.enabled());
        assert_eq!(auth.verify(Some("short")), None);
        assert_eq!(auth.verify(Some("sk-proxy-laptop-1234567890")).as_deref(), Some("laptop"));
        assert_eq!(auth.verify(Some("sk-proxy-ci-0987654321")).as_deref(), Some("ci"));
        assert_eq!(auth.verify(Some("wrong-key-1234567890")), None);

        let mut headers = HeaderMap::new();
        headers.insert(http::header::AUTHORIZATION, HeaderValue::from_static("Bearer sk-proxy-ci-0987654321"));
        headers.insert(HeaderName::from_static("x-proxy-key"), HeaderValue::from_static("sk-proxy-laptop-1234567890"));
        let res = auth.authenticate(&headers);
        assert_eq!(res, Some(("laptop".to_string(), "x-proxy-key".to_string())));

        // X-Proxy-Key leaves Authorization intact in BYO-key mode
        strip_proxy_credentials(&mut headers, res.as_ref(), Some(&auth));
        assert!(!headers.contains_key("x-proxy-key"));
        // Note: dual-header leakage protection removes Authorization if it ALSO holds a proxy key
        assert!(!headers.contains_key(http::header::AUTHORIZATION));

        // Real BYO upstream key in Authorization is preserved
        let mut byo_headers = HeaderMap::new();
        byo_headers.insert(http::header::AUTHORIZATION, HeaderValue::from_static("Bearer sk-real-upstream-key-12345"));
        byo_headers.insert(HeaderName::from_static("x-proxy-key"), HeaderValue::from_static("sk-proxy-laptop-1234567890"));
        let byo_res = auth.authenticate(&byo_headers);
        strip_proxy_credentials(&mut byo_headers, byo_res.as_ref(), Some(&auth));
        assert!(!byo_headers.contains_key("x-proxy-key"));
        assert_eq!(
            byo_headers.get(http::header::AUTHORIZATION).unwrap().to_str().unwrap(),
            "Bearer sk-real-upstream-key-12345"
        );

        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn test_apply_upstream_api_key_and_note_failure() {
        let mut headers = HeaderMap::new();
        headers.insert(HeaderName::from_static("x-api-key"), HeaderValue::from_static("old"));
        apply_upstream_api_key(&mut headers, Some("sk-upstream-99999999"));
        assert_eq!(headers.get(http::header::AUTHORIZATION).unwrap(), "Bearer sk-upstream-99999999");
        assert_eq!(headers.get("x-api-key").unwrap(), "sk-upstream-99999999");

        let auth = ProxyAuthenticator::new(None);
        assert_eq!(auth.note_failure(Some("127.0.0.1")), 1);
        assert_eq!(auth.note_failure(Some("127.0.0.1")), 2);
    }
}
