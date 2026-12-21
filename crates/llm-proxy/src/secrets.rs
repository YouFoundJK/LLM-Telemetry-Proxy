use aho_corasick::{AhoCorasick, MatchKind};
use parking_lot::{Mutex, RwLock};
use regex::{Captures, Regex};
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub const MANAGED_KEY_PREFIX: &str = "LLM_PROXY_KEY_";

const SECRET_KEY_MARKERS: &[&str] = &["KEY", "TOKEN", "SECRET", "PASSWORD", "AUTH"];

const SENSITIVE_DICT_KEYS: &[&str] = &[
    "api_key",
    "apikey",
    "access_key",
    "secret",
    "token",
    "authorization",
    "x-api-key",
    "x-proxy-key",
    "proxy-authorization",
    "x-auth-token",
    "anthropic-api-key",
    "x-goog-api-key",
    "x-openai-api-key",
    "cookie",
    "set-cookie",
];

static RE_ENV_LINE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$").unwrap());
static RE_VALID_ENV_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z_][A-Za-z0-9_]*$").unwrap());
static RE_ROUTE_ID_SANITIZE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[^A-Z0-9]+").unwrap());
static RE_NEEDS_QUOTE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"[\s#'"\\]"#).unwrap());

static RE_URL_USERINFO: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(https?://)([^/\s:@]+):([^@\s/]+)@").unwrap());
static RE_URL_QUERY_SECRET: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)([?&](?:api[_-]?key|access[_-]?key|secret|token|key|auth|sig|signature)=)([^&#\s'"]+)"#)
        .unwrap()
});
static RE_AUTH_SCHEME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b(Bearer|Basic)\s+([A-Za-z0-9._~+/=*-]{8,})").unwrap());
static RE_KEY_ECHO: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)(Incorrect API key provided:\s*)([^\s'",.]+)"#).unwrap());
static RE_TOKEN_PREFIX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"\b(?:sk-[A-Za-z0-9_*-]{10,}|AIza[0-9A-Za-z_-]{20,}|gsk_[A-Za-z0-9_-]{16,}|xai-[A-Za-z0-9_-]{16,}|hf_[A-Za-z0-9]{16,}|gh[pousr]_[A-Za-z0-9]{16,}|glpat-[A-Za-z0-9_-]{16,}|eyJ[A-Za-z0-9_-]{12,}\.eyJ[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{8,})\b",
    )
    .unwrap()
});
static RE_KV_SECRET: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)\b(api[_-]?key|access[_-]?key|secret[_-]?key|auth[_-]?token|x-api-key|x-proxy-key|proxy-authorization|authorization|anthropic-api-key|x-goog-api-key)\b(\s*['"]?\s*[:=]\s*['"]?)(?:Bearer\s+|Basic\s+)?([A-Za-z0-9._~+/=*-]{8,})"#,
    )
    .unwrap()
});

static GLOBAL_SCRUBBER: LazyLock<Arc<SecretScrubber>> = LazyLock::new(|| Arc::new(SecretScrubber::new()));

pub fn global_scrubber() -> &'static Arc<SecretScrubber> {
    &GLOBAL_SCRUBBER
}

fn is_secret_var_name(name: &str) -> bool {
    let up = name.to_ascii_uppercase();
    up.starts_with("LLM_PROXY_") || SECRET_KEY_MARKERS.iter().any(|m| up.contains(m))
}

fn url_encode_component(s: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }
    out
}

#[derive(Default)]
struct ScrubberInner {
    secrets: HashSet<String>,
    ac_str: Option<AhoCorasick>,
    ac_bytes: Option<AhoCorasick>,
}

pub struct SecretScrubber {
    inner: RwLock<Arc<ScrubberInner>>,
}

impl Default for SecretScrubber {
    fn default() -> Self {
        Self::new()
    }
}

impl SecretScrubber {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(Arc::new(ScrubberInner::default())),
        }
    }

    pub fn register_secret(&self, secret: &str) {
        let s = secret.trim();
        if s.len() < 8 {
            return;
        }
        let mut candidates = vec![s.to_string()];
        let quoted = url_encode_component(s);
        if quoted != s && quoted.len() >= 8 {
            candidates.push(quoted);
        }

        // Fast read check first
        {
            let guard = self.inner.read();
            if candidates.iter().all(|c| guard.secrets.contains(c)) {
                return;
            }
        }

        let mut guard = self.inner.write();
        if guard.secrets.len() >= 4096 {
            return;
        }
        let mut secrets = guard.secrets.clone();
        let mut added = false;
        for c in candidates {
            if secrets.insert(c) {
                added = true;
            }
        }
        if !added {
            return;
        }

        let mut sorted: Vec<String> = secrets.iter().cloned().collect();
        sorted.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));

        let ac_str = AhoCorasick::builder()
            .match_kind(MatchKind::LeftmostLongest)
            .build(&sorted)
            .ok();
        let byte_pats: Vec<&[u8]> = sorted.iter().map(|p| p.as_bytes()).collect();
        let ac_bytes = AhoCorasick::builder()
            .match_kind(MatchKind::LeftmostLongest)
            .build(&byte_pats)
            .ok();

        *guard = Arc::new(ScrubberInner {
            secrets,
            ac_str,
            ac_bytes,
        });
    }

    pub fn redact_known_secrets<'a>(&self, text: &'a str) -> Cow<'a, str> {
        if text.is_empty() {
            return Cow::Borrowed(text);
        }
        let inner = Arc::clone(&self.inner.read());
        let Some(ac) = inner.ac_str.as_ref() else {
            return Cow::Borrowed(text);
        };
        if ac.find(text).is_none() {
            return Cow::Borrowed(text);
        }
        let mut out = String::with_capacity(text.len());
        ac.replace_all_with(text, &mut out, |_, _, dst| {
            dst.push_str("[REDACTED]");
            true
        });
        Cow::Owned(out)
    }

    pub fn redact_known_secrets_bytes<'a>(&self, data: &'a [u8]) -> Cow<'a, [u8]> {
        if data.is_empty() {
            return Cow::Borrowed(data);
        }
        let inner = Arc::clone(&self.inner.read());
        let Some(ac) = inner.ac_bytes.as_ref() else {
            return Cow::Borrowed(data);
        };
        if ac.find(data).is_none() {
            return Cow::Borrowed(data);
        }
        let mut out = Vec::with_capacity(data.len());
        ac.replace_all_with_bytes(data, &mut out, |_, _, dst| {
            dst.extend_from_slice(b"[REDACTED]");
            true
        });
        Cow::Owned(out)
    }

    pub fn redact_secrets<'a>(&self, text: &'a str) -> Cow<'a, str> {
        if text.is_empty() {
            return Cow::Borrowed(text);
        }
        let known = self.redact_known_secrets(text);
        if !might_contain_pattern_secret(&known) {
            return known;
        }

        let mut cur = known.into_owned();
        if cur.contains("://") && cur.contains('@') {
            if let Cow::Owned(next) = RE_URL_USERINFO.replace_all(&cur, "${1}${2}:[REDACTED]@") {
                cur = next;
            }
        }
        if (cur.contains('?') || cur.contains('&')) && cur.contains('=') {
            if let Cow::Owned(next) = RE_URL_QUERY_SECRET.replace_all(&cur, "${1}[REDACTED]") {
                cur = next;
            }
        }
        if let Cow::Owned(next) = RE_AUTH_SCHEME.replace_all(&cur, "${1} [REDACTED]") {
            cur = next;
        }
        if let Cow::Owned(next) = RE_KEY_ECHO.replace_all(&cur, "${1}[REDACTED]") {
            cur = next;
        }
        if let Cow::Owned(next) = RE_TOKEN_PREFIX.replace_all(&cur, "[REDACTED]") {
            cur = next;
        }
        if cur.contains(':') || cur.contains('=') {
            if let Cow::Owned(next) = RE_KV_SECRET.replace_all(&cur, |caps: &Captures| {
                let val = caps.get(3).map(|m| m.as_str()).unwrap_or("");
                if is_managed_key_placeholder(val) {
                    caps.get(0).map(|m| m.as_str()).unwrap_or("").to_string()
                } else {
                    format!("{}{}[REDACTED]", &caps[1], &caps[2])
                }
            }) {
                cur = next;
            }
        }
        Cow::Owned(cur)
    }

    pub fn redact_secrets_in_value(&self, val: &Value) -> Value {
        self.redact_value_depth(val, 0)
    }

    fn redact_value_depth(&self, val: &Value, depth: usize) -> Value {
        if depth >= 12 {
            return val.clone();
        }
        match val {
            Value::String(s) => Value::String(self.redact_secrets(s).into_owned()),
            Value::Object(map) => {
                let mut out = Map::with_capacity(map.len());
                for (k, v) in map {
                    let lower = k.to_ascii_lowercase();
                    if SENSITIVE_DICT_KEYS.contains(&lower.as_str()) && !v.is_null() {
                        out.insert(k.clone(), Value::String("[REDACTED]".to_string()));
                    } else {
                        out.insert(k.clone(), self.redact_value_depth(v, depth + 1));
                    }
                }
                Value::Object(out)
            }
            Value::Array(arr) => {
                Value::Array(arr.iter().map(|v| self.redact_value_depth(v, depth + 1)).collect())
            }
            _ => val.clone(),
        }
    }
}

fn is_managed_key_placeholder(val: &str) -> bool {
    let up = val.to_ascii_uppercase();
    if let Some(rest) = up.strip_prefix(MANAGED_KEY_PREFIX) {
        !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
    } else {
        false
    }
}

fn contains_ascii_case_insensitive(haystack: &str, needle_lower: &str) -> bool {
    let hb = haystack.as_bytes();
    let nb = needle_lower.as_bytes();
    if nb.is_empty() || nb.len() > hb.len() {
        return false;
    }
    hb.windows(nb.len()).any(|w| {
        w.iter()
            .zip(nb.iter())
            .all(|(a, b)| a.to_ascii_lowercase() == *b)
    })
}

fn might_contain_pattern_secret(s: &str) -> bool {
    // URL userinfo (https://user:pass@host) or query secret (?key=... / &sig=...)
    if (s.contains("://") && s.contains('@')) || ((s.contains('?') || s.contains('&')) && s.contains('=')) {
        return true;
    }
    // Known token prefixes (zero alloc)
    if s.contains("sk-")
        || s.contains("AIza")
        || s.contains("gsk_")
        || s.contains("xai-")
        || s.contains("hf_")
        || s.contains("ghp_")
        || s.contains("gho_")
        || s.contains("ghu_")
        || s.contains("ghs_")
        || s.contains("ghr_")
        || s.contains("glpat-")
        || s.contains("eyJ")
    {
        return true;
    }
    // Auth headers, echo errors, and KV secret assignments (only scan when keywords exist)
    if contains_ascii_case_insensitive(s, "bearer")
        || contains_ascii_case_insensitive(s, "basic")
        || contains_ascii_case_insensitive(s, "incorrect api key")
    {
        return true;
    }
    if s.contains(':') || s.contains('=') {
        return contains_ascii_case_insensitive(s, "key")
            || contains_ascii_case_insensitive(s, "token")
            || contains_ascii_case_insensitive(s, "secret")
            || contains_ascii_case_insensitive(s, "auth");
    }
    false
}

pub fn route_key_env_name(route_id: Option<&str>) -> String {
    let raw = route_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
        .to_ascii_uppercase();
    let replaced = RE_ROUTE_ID_SANITIZE.replace_all(&raw, "_");
    let trimmed = replaced.trim_matches('_');
    let suffix = if trimmed.is_empty() { "DEFAULT" } else { trimmed };
    format!("{MANAGED_KEY_PREFIX}{suffix}")
}

pub fn is_valid_env_name(name: Option<&str>) -> bool {
    let Some(n) = name else {
        return false;
    };
    !n.is_empty() && RE_VALID_ENV_NAME.is_match(n)
}

pub fn default_env_path_for(config_path: Option<&Path>) -> Option<PathBuf> {
    if let Ok(override_path) = std::env::var("LLM_PROXY_ENV_FILE") {
        let trimmed = override_path.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    let cfg = config_path?;
    let parent = cfg.parent()?;
    if parent.file_name().and_then(|n| n.to_str()) == Some("data") {
        Some(parent.parent().unwrap_or(parent).join(".env"))
    } else {
        Some(parent.join(".env"))
    }
}

pub fn unquote(raw: &str) -> String {
    let val = raw.trim();
    let bytes = val.as_bytes();
    if bytes.len() >= 2 && (bytes[0] == b'\'' || bytes[0] == b'"') {
        let q = bytes[0];
        let mut i = 1;
        let mut end: Option<usize> = None;
        while i < bytes.len() {
            let ch = bytes[i];
            if q == b'"' && ch == b'\\' {
                i += 2;
                continue;
            }
            if ch == q {
                end = Some(i);
                break;
            }
            i += 1;
        }
        if let Some(end_idx) = end {
            let after = val[end_idx + 1..].trim();
            if after.is_empty() || after.starts_with('#') {
                let inner = &val[1..end_idx];
                if q == b'"' {
                    return unescape_double_quoted(inner);
                }
                return inner.to_string();
            }
        }
    }
    if let Some(hash_idx) = val.find(" #") {
        return val[..hash_idx].trim_end().to_string();
    }
    val.to_string()
}

fn unescape_double_quoted(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

pub fn quote(value: &str) -> String {
    if value.is_empty() || RE_NEEDS_QUOTE.is_match(value) {
        let escaped = value.replace('\\', "\\\\").replace('"', "\\\"");
        format!("\"{escaped}\"")
    } else {
        value.to_string()
    }
}

pub fn parse_env_text(text: &str) -> HashMap<String, String> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut out = HashMap::new();
    for line in text.lines() {
        let stripped = line.trim();
        if stripped.is_empty() || stripped.starts_with('#') {
            continue;
        }
        if let Some(caps) = RE_ENV_LINE.captures(line) {
            let k = caps[1].to_string();
            let v = unquote(&caps[2]);
            out.insert(k, v);
        }
    }
    out
}

struct EnvStoreInner {
    cache: HashMap<String, String>,
    cache_mtime: Option<SystemTime>,
}

pub struct EnvSecretStore {
    pub path: Option<PathBuf>,
    inner: Mutex<EnvStoreInner>,
    scrubber: Arc<SecretScrubber>,
}

impl EnvSecretStore {
    pub fn new(path: Option<PathBuf>) -> Self {
        Self::with_scrubber(path, Arc::clone(global_scrubber()))
    }

    pub fn with_scrubber(path: Option<PathBuf>, scrubber: Arc<SecretScrubber>) -> Self {
        Self {
            path,
            inner: Mutex::new(EnvStoreInner {
                cache: HashMap::new(),
                cache_mtime: None,
            }),
            scrubber,
        }
    }

    pub fn scrubber(&self) -> &Arc<SecretScrubber> {
        &self.scrubber
    }

    fn read_file_locked(&self, guard: &mut EnvStoreInner) -> HashMap<String, String> {
        let Some(path) = self.path.as_ref() else {
            guard.cache.clear();
            guard.cache_mtime = None;
            return HashMap::new();
        };
        if !path.exists() {
            guard.cache.clear();
            guard.cache_mtime = None;
            return HashMap::new();
        }
        if let Ok(meta) = fs::metadata(path) {
            if let Ok(mtime) = meta.modified() {
                if guard.cache_mtime == Some(mtime) {
                    return guard.cache.clone();
                }
                if let Ok(text) = fs::read_to_string(path) {
                    let parsed = parse_env_text(&text);
                    for (k, v) in &parsed {
                        if is_secret_var_name(k) {
                            self.scrubber.register_secret(v);
                        }
                    }
                    guard.cache = parsed.clone();
                    guard.cache_mtime = Some(mtime);
                    return parsed;
                }
            }
        }
        guard.cache.clone()
    }

    pub fn get(&self, name: Option<&str>) -> Option<String> {
        let name = name?;
        if !is_valid_env_name(Some(name)) {
            return None;
        }
        let from_file = {
            let mut guard = self.inner.lock();
            self.read_file_locked(&mut guard).get(name).cloned()
        };
        let val = from_file.or_else(|| std::env::var(name).ok())?;
        let trimmed = val.trim().to_string();
        if trimmed.is_empty() {
            return None;
        }
        if is_secret_var_name(name) {
            self.scrubber.register_secret(&trimmed);
        }
        Some(trimmed)
    }

    pub fn all_names(&self) -> HashSet<String> {
        let mut guard = self.inner.lock();
        self.read_file_locked(&mut guard).into_keys().collect()
    }

    fn rewrite_locked(&self, guard: &mut EnvStoreInner, updates: &HashMap<String, Option<String>>) -> bool {
        let Some(path) = self.path.as_ref() else {
            return false;
        };
        if updates.is_empty() {
            return false;
        }

        let lines: Vec<String> = if path.exists() {
            match fs::read_to_string(path) {
                Ok(text) => {
                    let clean = text.strip_prefix('\u{feff}').unwrap_or(&text);
                    clean.lines().map(|l| l.to_string()).collect()
                }
                Err(_) => return false,
            }
        } else {
            Vec::new()
        };

        let mut pending: HashMap<String, Option<String>> = updates.clone();
        let mut new_lines: Vec<String> = Vec::with_capacity(lines.len() + updates.len());
        for line in &lines {
            let trimmed = line.trim();
            if !trimmed.is_empty() && !trimmed.starts_with('#') {
                if let Some(caps) = RE_ENV_LINE.captures(line) {
                    let name = &caps[1];
                    if let Some(val_opt) = pending.remove(name) {
                        if let Some(val) = val_opt {
                            new_lines.push(format!("{name}={}", quote(&val)));
                        }
                        continue;
                    }
                }
            }
            new_lines.push(line.clone());
        }

        let mut additions: Vec<(String, String)> = pending
            .into_iter()
            .filter_map(|(k, v)| v.map(|val| (k, val)))
            .collect();
        additions.sort_by(|a, b| a.0.cmp(&b.0));

        if !additions.is_empty() {
            const HEADER: &str =
                "# Upstream route API keys (managed by LLM proxy, referenced from data/model_routes.json)";
            if !new_lines.iter().any(|l| l.trim() == HEADER) {
                if new_lines.last().map(|l| !l.trim().is_empty()).unwrap_or(false) {
                    new_lines.push(String::new());
                }
                new_lines.push(HEADER.to_string());
            }
            for (k, v) in additions {
                new_lines.push(format!("{k}={}", quote(&v)));
            }
        }

        let mut content = new_lines.join("\n");
        while content.ends_with('\n') {
            content.pop();
        }
        content.push('\n');

        if let Some(parent) = path.parent() {
            if fs::create_dir_all(parent).is_err() {
                return false;
            }
        }

        let ts_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(".env");
        let tmp_path = path.with_file_name(format!("{file_name}.tmp_{}_{}", std::process::id(), ts_nanos));

        if fs::write(&tmp_path, content.as_bytes()).is_err() {
            return false;
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
        }

        if fs::rename(&tmp_path, path).is_err() {
            // Windows fallback when target is momentarily locked
            let direct_ok = fs::write(path, content.as_bytes()).is_ok();
            let _ = fs::remove_file(&tmp_path);
            if !direct_ok {
                return false;
            }
        }

        guard.cache_mtime = None;
        true
    }

    pub fn set(&self, name: &str, value: &str) -> bool {
        if !is_valid_env_name(Some(name)) {
            return false;
        }
        let mut guard = self.inner.lock();
        let current = self.read_file_locked(&mut guard);
        if current.get(name).map(|s| s.as_str()) == Some(value) {
            return true;
        }
        let mut updates = HashMap::new();
        updates.insert(name.to_string(), Some(value.to_string()));
        self.rewrite_locked(&mut guard, &updates)
    }

    pub fn delete(&self, name: &str) -> bool {
        if !is_valid_env_name(Some(name)) {
            return false;
        }
        let mut guard = self.inner.lock();
        let current = self.read_file_locked(&mut guard);
        if !current.contains_key(name) {
            return true;
        }
        let mut updates = HashMap::new();
        updates.insert(name.to_string(), None);
        self.rewrite_locked(&mut guard, &updates)
    }

    pub fn apply(&self, updates: &HashMap<String, Option<String>>) -> bool {
        let mut guard = self.inner.lock();
        let current = self.read_file_locked(&mut guard);
        let mut effective: HashMap<String, Option<String>> = HashMap::new();
        for (k, v) in updates {
            if !is_valid_env_name(Some(k)) {
                continue;
            }
            match v {
                None => {
                    if current.contains_key(k) {
                        effective.insert(k.clone(), None);
                    }
                }
                Some(val) => {
                    if current.get(k).map(|s| s.as_str()) != Some(val.as_str()) {
                        effective.insert(k.clone(), Some(val.clone()));
                    }
                }
            }
        }
        if effective.is_empty() {
            return true;
        }
        self.rewrite_locked(&mut guard, &effective)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_scrubber_known_and_url_encoded() {
        let scrubber = SecretScrubber::new();
        scrubber.register_secret("sk-abc+123/xyz=99");
        let redacted = scrubber.redact_known_secrets("key is sk-abc+123/xyz=99 and encoded sk-abc%2B123%2Fxyz%3D99");
        assert_eq!(redacted, "key is [REDACTED] and encoded [REDACTED]");

        let bytes_redacted = scrubber.redact_known_secrets_bytes(b"raw=sk-abc+123/xyz=99");
        assert_eq!(bytes_redacted.as_ref(), b"raw=[REDACTED]");
    }

    #[test]
    fn test_scrubber_patterns_and_kv_skip_managed_prefix() {
        let scrubber = SecretScrubber::new();
        // Clean URL must borrow zero-alloc
        let clean = "https://openrouter.ai/api/v1/chat/completions";
        assert!(matches!(scrubber.redact_secrets(clean), Cow::Borrowed(_)));
        // Whitespace variants of Bearer/Basic must NOT bypass prefilter
        assert!(!scrubber.redact_secrets("Bearer\tABCDEFGH12345678").contains("ABCDEFGH12345678"));
        assert!(!scrubber.redact_secrets("Basic\ndXNlcm5hbWU6cGFzc3dvcmQ=").contains("dXNlcm5hbWU6cGFzc3dvcmQ="));
        assert!(!scrubber.redact_secrets("Bearer\u{00a0}myOpaqueToken12345").contains("myOpaqueToken12345"));

        let text = "Bearer sk-1234567890abcdef https://user:pass1234@example.com/v1?api_key=mysecret123 api_key=LLM_PROXY_KEY_ROUTE_1 api_key: supersecret99";
        let out = scrubber.redact_secrets(text);
        assert!(!out.contains("sk-1234567890abcdef"));
        assert!(!out.contains("pass1234"));
        assert!(!out.contains("mysecret123"));
        assert!(!out.contains("supersecret99"));
        assert!(out.contains("LLM_PROXY_KEY_ROUTE_1"));
    }

    #[test]
    fn test_redact_secrets_in_value_depth_and_keys() {
        let scrubber = SecretScrubber::new();
        let val = json!({
            "api_key": "sk-secret12345678",
            "nested": {
                "authorization": "Bearer abcdefghijklmnop",
                "note": "token sk-1234567890abcdef leaked"
            }
        });
        let red = scrubber.redact_secrets_in_value(&val);
        assert_eq!(red["api_key"], "[REDACTED]");
        assert_eq!(red["nested"]["authorization"], "[REDACTED]");
        assert_eq!(red["nested"]["note"], "token [REDACTED] leaked");
    }

    #[test]
    fn test_env_parse_quote_unquote_and_store_crud() {
        assert_eq!(unquote("  \"hello \\\"world\\\"\" # comment "), "hello \"world\"");
        assert_eq!(unquote("'single#hash'"), "single#hash");
        assert_eq!(unquote("plain # trailing"), "plain");
        assert_eq!(quote("simple"), "simple");
        assert_eq!(quote("has space"), "\"has space\"");

        let parsed = parse_env_text("\u{feff}# comment\nexport FOO=\"bar baz\"\nBAR=123 # note\n");
        assert_eq!(parsed.get("FOO").map(String::as_str), Some("bar baz"));
        assert_eq!(parsed.get("BAR").map(String::as_str), Some("123"));

        let tmp_dir = std::env::temp_dir().join(format!("llm_proxy_env_test_{}", std::process::id()));
        let _ = fs::create_dir_all(&tmp_dir);
        let env_path = tmp_dir.join(".env");
        let _ = fs::remove_file(&env_path);

        let scrubber = Arc::new(SecretScrubber::new());
        let store = EnvSecretStore::with_scrubber(Some(env_path.clone()), Arc::clone(&scrubber));
        assert!(store.set("LLM_PROXY_KEY_TEST", "secret-val-12345"));
        assert_eq!(store.get(Some("LLM_PROXY_KEY_TEST")).as_deref(), Some("secret-val-12345"));
        assert!(store.all_names().contains("LLM_PROXY_KEY_TEST"));
        assert_eq!(scrubber.redact_known_secrets("secret-val-12345"), "[REDACTED]");

        assert!(store.delete("LLM_PROXY_KEY_TEST"));
        assert!(store.get(Some("LLM_PROXY_KEY_TEST")).is_none());

        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn test_route_key_env_name_and_default_env_path() {
        assert_eq!(route_key_env_name(Some("route_s8fxqii")), "LLM_PROXY_KEY_ROUTE_S8FXQII");
        assert_eq!(route_key_env_name(None), "LLM_PROXY_KEY_DEFAULT");
        assert!(is_valid_env_name(Some("MY_KEY_1")));
        assert!(!is_valid_env_name(Some("1BAD")));

        let p = Path::new("/repo/data/model_routes.json");
        assert_eq!(default_env_path_for(Some(p)), Some(PathBuf::from("/repo/.env")));
    }
}
